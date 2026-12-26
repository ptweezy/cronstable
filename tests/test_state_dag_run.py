"""The DAG runtime driven against a real backend + loopback API.

Where test_state_dag.py exercises the pure state machine, this file drives
:class:`cronstable.dagrun.DagScheduler` end to end: a real
:class:`~cronstable.state.FilesystemStateBackend` in a temp dir, the real
loopback
job-state API bound to an ephemeral port, and real task subprocesses (launched
through the same :class:`~cronstable.job.RunningJob` path a job uses).  A small
in-test pump stands in for ``Cron.run``'s reaper: it awaits each launched task,
routes its completion through ``cron._handle_finished_job`` (which the DAG
scheduler picks up), then flushes the spawned advances, looping until the run
is terminal.

Style: bare ``async def`` tests, ``asyncio_mode = auto``, no frozen clock and
no duration asserts (the drive loop is progress-driven, not time-driven).  Task
commands are ``[sys.executable, ...]`` argv lists (no shell), so they are
cross-platform; the fan-out / XCom test uses the real ``cronstable xcom`` CLI
over the loopback endpoint.
"""

import asyncio
import collections
import contextlib
import copy
import dataclasses
import datetime
import itertools
import json
import logging
import os
import sys
import threading
from unittest.mock import AsyncMock

import pytest

from cronstable import dag, dagrun, jobapi, jobstate, pools
from cronstable.cron import Cron
from cronstable.state import Lease, _TokenBucket
from tests._helpers import (
    start_state,
    _drain_pending,
    _instant_sleep,
    _slow_first_renewal,
    _reap_running,
    _settle_dag_cron,
    _state_cfg,
    _wait_until,
)
from tests.test_state_job_primitives import _break_record_reads

_PY = sys.executable
_UTC = datetime.UTC


def _utcnow():
    return datetime.datetime.now(_UTC)


async def _drive(cron, dag_name, run_key, *, max_rounds=60):
    """Pump the run to a terminal state (or until it parks/blocks)."""
    for _ in range(max_rounds):
        reaped = await _reap_running(cron)
        await _drain_pending(cron)
        body = await cron._dag.get_run(dag_name, run_key)
        if body and body.get("state") in (dag.SUCCESS, dag.FAILED):
            return body
        if not reaped and not any(cron.running_jobs.values()):
            # nothing running and not terminal: force one more advance (a due
            # retry / a just-recorded completion) then re-check.
            await cron._dag.advance_one((dag_name, run_key))
            await _drain_pending(cron)
            body = await cron._dag.get_run(dag_name, run_key)
            if body and body.get("state") in (dag.SUCCESS, dag.FAILED):
                return body
            if not any(cron.running_jobs.values()):
                return body  # blocked (e.g. an approval gate): stop here
    return await cron._dag.get_run(dag_name, run_key)


async def _make_cron(tmp_path, yaml):
    # Kept (with _teardown below) only for the backend-swap test, which
    # builds crons on two DIFFERENT store paths and tears the peer down
    # mid-test; the shared dag_cron fixture (tests/conftest.py) pins the
    # store to tmp_path, so it cannot serve that one. Every other test in
    # this file uses dag_cron.
    state = "state:\n  path: {}\n".format(tmp_path)
    cron = Cron(None, config_yaml=state + yaml)
    await start_state(cron, _state_cfg(state + yaml))
    return cron


async def _teardown(cron):
    # settle first: a still-running advance cancelled by the loop close
    # wedges the whole run (see _settle_dag_cron).
    await _settle_dag_cron(cron)
    await cron._dag.shutdown()
    await cron._stop_job_api()
    if cron.state_backend is not None:
        await cron.state_backend.stop()


def _set_cmd(cron, dag_name, task_id, argv, env=None):
    """Override a task template's command/env with a real argv (no shell)."""
    tmpl = cron.cron_dags[dag_name].task_templates[task_id]
    tmpl.command = argv
    if env is not None:
        tmpl.environment = [{"key": k, "value": v} for k, v in env.items()]


def _states(body):
    return {k: v["state"] for k, v in body["tasks"].items()}


# --------------------------------------------------------------------------
# Linear + failure propagation
# --------------------------------------------------------------------------

_LINEAR = """
dags:
  - name: lin
    tasks:
      - id: a
        command: 'x'
      - id: b
        command: 'x'
        dependsOn:
          - a
"""


async def test_linear_dag_runs_to_success(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS
    assert _states(body) == {"a": dag.SUCCESS, "b": dag.SUCCESS}


async def test_settle_dag_cron_drains_downstream_launches(dag_cron):
    cron = await dag_cron(
        _LINEAR
        + "      - id: c\n        command: 'x'\n"
        "        dependsOn:\n          - b\n"
    )
    for task_id in ("a", "b", "c"):
        _set_cmd(cron, "lin", task_id, [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    try:
        await _settle_dag_cron(cron)
        assert not any(cron.running_jobs.values())
        assert not any(not t.done() for t in cron._pending_state_writes)
        body = await cron._dag.get_run("lin", run_key)
        assert body["state"] == dag.SUCCESS
        assert _states(body) == dict.fromkeys(("a", "b", "c"), dag.SUCCESS)
    finally:
        await _drive(cron, "lin", run_key)


async def test_failure_propagates_downstream(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "import sys; sys.exit(3)"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.FAILED
    assert body["tasks"]["a"]["state"] == dag.FAILED
    assert body["tasks"]["b"]["state"] == dag.UPSTREAM_FAILED


async def test_task_retry_then_success(tmp_path, dag_cron):
    # a: fails on its first attempt (no flag file), succeeds on the retry
    # (flag now exists). retries: 1 -> two attempts.
    flag = tmp_path / "flag"
    script = (
        "import os,sys; f=r'{}';"
        "sys.exit(0) if os.path.exists(f) else "
        "(open(f,'w').close() or sys.exit(1))".format(flag)
    )
    yaml = (
        "dags:\n  - name: r\n    tasks:\n"
        "      - id: a\n        command: 'x'\n        retries: 1\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "r", "a", [_PY, "-c", script])
    run_key = (await cron._dag.trigger("r"))["runKey"]
    body = await _drive(cron, "r", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["a"]["attempt"] == 1  # one retry consumed


# --------------------------------------------------------------------------
# Fan-out + XCom, end to end through the real CLI
# --------------------------------------------------------------------------

_FANOUT = """
dags:
  - name: fan
    tasks:
      - id: gen
        command: 'x'
      - id: work
        command: 'x'
        dependsOn:
          - gen
        expand:
          fromTask: gen
          key: items
      - id: collect
        command: 'x'
        dependsOn:
          - work
      - id: producer
        command: 'x'
      - id: consumer
        command: 'x'
        dependsOn:
          - producer
"""


async def test_e2e_fanout_and_xcom(tmp_path, dag_cron):
    cron = await dag_cron(_FANOUT)
    items_file = tmp_path / "items.json"
    items_file.write_text('["alpha", "beta", "gamma"]')
    msg_file = tmp_path / "msg.txt"
    msg_file.write_text("hello-downstream")
    consumed = tmp_path / "consumed.txt"
    outdir = tmp_path / "work"
    outdir.mkdir()

    # gen publishes the fan-out list through the real
    # `cronstable xcom` CLI.
    _set_cmd(
        cron,
        "fan",
        "gen",
        [
            _PY,
            "-m",
            "cronstable",
            "xcom",
            "push",
            "--key",
            "items",
            str(items_file),
        ],
    )
    # each mapped worker writes its injected item to work/<index>.
    worker = (
        "import os; from pathlib import Path;"
        "Path(r'{}', os.environ['CRONSTABLE_DAG_MAP_INDEX'])"
        ".write_text(os.environ['CRONSTABLE_DAG_MAP_ITEM'])".format(outdir)
    )
    _set_cmd(cron, "fan", "work", [_PY, "-c", worker])
    _set_cmd(cron, "fan", "collect", [_PY, "-c", "pass"])
    _set_cmd(
        cron,
        "fan",
        "producer",
        [
            _PY,
            "-m",
            "cronstable",
            "xcom",
            "push",
            "--key",
            "msg",
            str(msg_file),
        ],
    )
    _set_cmd(
        cron,
        "fan",
        "consumer",
        [
            _PY,
            "-m",
            "cronstable",
            "xcom",
            "pull",
            "--task",
            "producer",
            "--key",
            "msg",
            "-o",
            str(consumed),
        ],
    )

    run_key = (await cron._dag.trigger("fan"))["runKey"]
    body = await _drive(cron, "fan", run_key, max_rounds=80)

    assert body["state"] == dag.SUCCESS, _states(body)
    # fan-out expanded deterministically to the published list
    assert body["mapped"]["work"]["items"] == ["alpha", "beta", "gamma"]
    assert body["tasks"]["work#1"]["mapItem"] == "beta"
    # each worker received and wrote its own item (JSON-encoded string)
    assert json.loads((outdir / "0").read_text()) == "alpha"
    assert json.loads((outdir / "2").read_text()) == "gamma"
    # the XCom hand-off round-tripped through the real pull CLI
    assert consumed.read_text() == "hello-downstream"


# --------------------------------------------------------------------------
# Crash-resume: a task left running by a dead process is resumed from state
# --------------------------------------------------------------------------


async def test_mapped_upstream_publishes_nothing_expands_empty(
    tmp_path, dag_cron
):
    # a mapped task whose upstream SUCCEEDS but never publishes its list must
    # not wedge the run: it fans out to zero instances and its downstream runs.
    yaml = (
        "dags:\n  - name: em\n    tasks:\n"
        "      - id: gen\n        command: 'x'\n"
        "      - id: work\n        command: 'x'\n        dependsOn:\n"
        "          - gen\n        expand:\n"
        "          fromTask: gen\n          key: items\n"
        "      - id: after\n        command: 'x'\n        dependsOn:\n"
        "          - work\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "em", "gen", [_PY, "-c", "pass"])  # publishes nothing
    _set_cmd(cron, "em", "work", [_PY, "-c", "pass"])
    _set_cmd(cron, "em", "after", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("em"))["runKey"]
    body = await _drive(cron, "em", run_key)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert body["mapped"]["work"]["items"] == []
    assert body["tasks"]["after"]["state"] == dag.SUCCESS


async def test_xcom_fanout_parses_bytes_and_offloads_large_payloads(
    tmp_path, monkeypatch, dag_cron
):
    # The fan-out parse must take the artifact's BYTES straight to the
    # decoder (the old decode() forced the slower str branch and a second
    # full copy) and, past the offload floor, run on a worker thread: a
    # multi-MB inline parse stalled the whole event loop per expansion.
    import threading

    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    calls = []
    real_parse = dagrun._parse_portable_xcom

    def spying_parse(data):
        calls.append(
            (
                type(data),
                len(data),
                threading.current_thread() is threading.main_thread(),
            )
        )
        return real_parse(data)

    monkeypatch.setattr(dagrun, "_parse_portable_xcom", spying_parse)

    async def publish_and_read(items, run_id):
        scope = dag.xcom_scope("lin", run_id)
        name = dag.xcom_name("gen", "items")
        await jobstate.artifact_put(
            backend, scope, name, json.dumps(items).encode()
        )
        return await cron._dag._read_xcom_list(run_id, "lin", "gen", "items")

    # small payload: parsed inline on the loop thread, from bytes
    small = ["alpha", "beta"]
    assert await publish_and_read(small, "r-small") == small
    assert calls == [(bytes, len(json.dumps(small)), True)]

    # large payload (past the offload floor, under MAX_MAPPED_ITEMS):
    # same result, parsed on a worker thread, still from bytes
    big = ["item-%04d-%s" % (i, "x" * 80) for i in range(900)]
    assert len(json.dumps(big)) >= dagrun._XCOM_PARSE_OFFLOAD_MIN
    assert await publish_and_read(big, "r-big") == big
    kind, size, on_loop_thread = calls[-1]
    assert kind is bytes
    assert not on_loop_thread


async def test_mapped_expansion_transient_read_error_is_not_an_empty_fanout(
    tmp_path, monkeypatch, dag_cron
):
    # The counterpart to the test above: an upstream that DID publish its list,
    # read at an instant the store cannot answer for (an ESTALE/EIO blip on a
    # shared NFS/EFS mount). Expansion is recorded once and never recomputed,
    # so reading that blip as "published nothing" would freeze it into a
    # vacuously-successful empty fan-out -- the whole task's work silently
    # skipped, with downstream tasks seeing success. It must read as UNKNOWN
    # (None), leaving the task unexpanded to retry on a later pass.
    yaml = (
        "dags:\n  - name: tr\n    tasks:\n"
        "      - id: gen\n        command: 'x'\n"
        "      - id: work\n        command: 'x'\n        dependsOn:\n"
        "          - gen\n        expand:\n"
        "          fromTask: gen\n          key: items\n"
    )
    cron = await dag_cron(yaml)
    backend = cron.state_backend
    scope = dag.xcom_scope("tr", "run-1")
    await jobstate.artifact_put(
        backend, scope, dag.xcom_name("gen", "items"), b'["a", "b"]'
    )
    read = cron._dag._read_xcom_list
    assert await read("run-1", "tr", "gen", "items") == ["a", "b"]

    _break_record_reads(
        monkeypatch, backend, jobstate.ARTIFACT_STREAM_PREFIX + scope
    )
    # the fix: None (unknown -> retry), NOT [] (empty -> permanent)
    assert await read("run-1", "tr", "gen", "items") is None

    # the blip clears and the real fan-out is still there to be found: the
    # run resumes with its work intact rather than having skipped it.
    monkeypatch.undo()
    assert await read("run-1", "tr", "gen", "items") == ["a", "b"]


async def test_mapped_upstream_nonportable_value_does_not_wedge(
    tmp_path, dag_cron
):
    # A mapped task whose upstream publishes a value that PARSES but is not
    # fleet-portable (an int outside the 64-bit window) must not wedge the run.
    # Embedding it in the run document would raise UnsupportedValue on EVERY
    # advance forever, so _read_xcom_list reads the value as an empty fan-out
    # and the run reaches a terminal state.
    yaml = (
        "dags:\n  - name: np\n    tasks:\n"
        "      - id: gen\n        command: 'x'\n"
        "      - id: work\n        command: 'x'\n        dependsOn:\n"
        "          - gen\n        expand:\n"
        "          fromTask: gen\n          key: items\n"
        "      - id: after\n        command: 'x'\n        dependsOn:\n"
        "          - work\n"
    )
    cron = await dag_cron(yaml)
    items_file = tmp_path / "items.json"
    items_file.write_text("[100000000000000000000]")  # 10^20 > 2^64 - 1
    _set_cmd(
        cron,
        "np",
        "gen",
        [
            _PY,
            "-m",
            "cronstable",
            "xcom",
            "push",
            "--key",
            "items",
            str(items_file),
        ],
    )
    _set_cmd(cron, "np", "work", [_PY, "-c", "pass"])
    _set_cmd(cron, "np", "after", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("np"))["runKey"]
    body = await _drive(cron, "np", run_key, max_rounds=80)
    assert body["state"] == dag.SUCCESS, _states(body)  # not wedged
    assert body["tasks"]["after"]["state"] == dag.SUCCESS


async def test_e2e_crash_resume(tmp_path, dag_cron):
    yaml = (
        "dags:\n  - name: cr\n    tasks:\n"
        "      - id: a\n        command: 'x'\n        retries: 2\n"
        "      - id: b\n        command: 'x'\n        dependsOn:\n"
        "          - a\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "cr", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "cr", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("cr"))["runKey"]
    ns = dag.DAG_RUN_NS_PREFIX + "cr"

    # Simulate a crash mid-run: a PRIOR daemon claimed+launched task `a`
    # then died. Rewrite the durable doc so `a` is running under a foreign
    # proc token with a dead pid, and drop this scheduler's ownership (as a
    # restart would). No live subprocess exists for it.
    await _reap_running(cron)  # reap whatever the initial advance launched
    await _drain_pending(cron)

    def _crash(body):
        entry = body["tasks"]["a"]
        entry["state"] = dag.RUNNING
        entry["proc"] = "dead-daemon#deadbeef"
        entry["pid"] = 2147480000  # a pid that is not alive
        entry["host"] = cron._state_host
        entry["finishedAt"] = None
        return body, None

    await cron.state_backend.mutate_document(ns, run_key, _crash)
    cron._dag.forget()  # as if this process is a fresh restart

    # Boot reconciliation adopts the run and recovers `a` from durable
    # state (dead pid -> retryable), then the drive resumes it to success.
    await cron._dag.reconcile_on_boot()
    body = await _drive(cron, "cr", run_key)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert body["tasks"]["a"]["state"] == dag.SUCCESS
    assert body["tasks"]["b"]["state"] == dag.SUCCESS


# --------------------------------------------------------------------------
# Approval gate over the (in-process) control surface
# --------------------------------------------------------------------------


async def test_approval_gate_blocks_then_resumes(tmp_path, dag_cron):
    yaml = (
        "dags:\n  - name: ap\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: gate\n        type: approval\n        dependsOn:\n"
        "          - a\n"
        "      - id: b\n        command: 'x'\n        dependsOn:\n"
        "          - gate\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "ap", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "ap", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("ap"))["runKey"]
    body = await _drive(cron, "ap", run_key)
    # blocked at the gate: not terminal, b not started
    assert body["state"] == dag.RUNNING
    assert body["tasks"]["gate"]["awaitingApproval"] is True
    assert body["tasks"]["b"]["state"] == dag.PENDING
    # a wrong task key is rejected cleanly
    bad = await cron._dag.approve(
        "ap", run_key, "nope", approved=True, by="me"
    )
    assert bad["ok"] is False
    # approve and resume to completion
    ok = await cron._dag.approve(
        "ap", run_key, "gate", approved=True, by="alice"
    )
    assert ok["ok"] is True
    body = await _drive(cron, "ap", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["gate"]["approval"]["by"] == "alice"


async def test_approval_reject_skip_cascades(tmp_path, dag_cron):
    # Shares its name with the pure-logic test in test_state_dag.py but
    # covers different machinery: the YAML onReject wiring through the
    # coordinator's approve() reject branch, and the drive resuming after
    # a rejection to cascade the skip durably. Keep both.
    yaml = (
        "dags:\n  - name: rj\n    tasks:\n"
        "      - id: gate\n        type: approval\n        onReject: skip\n"
        "      - id: b\n        command: 'x'\n        dependsOn:\n"
        "          - gate\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "rj", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("rj"))["runKey"]
    await _drive(cron, "rj", run_key)
    res = await cron._dag.approve(
        "rj", run_key, "gate", approved=False, by="bob"
    )
    assert res["ok"] is True
    body = await _drive(cron, "rj", run_key)
    assert body["state"] == dag.SUCCESS  # skip is not a failure
    assert body["tasks"]["gate"]["state"] == dag.SKIPPED
    assert body["tasks"]["b"]["state"] == dag.SKIPPED


# --------------------------------------------------------------------------
# Manual trigger, introspection, backfill
# --------------------------------------------------------------------------


async def test_trigger_and_introspection(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    dags = await cron._dag.list_dags()
    assert dags[0]["name"] == "lin"
    assert {t["id"] for t in dags[0]["tasks"]} == {"a", "b"}
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    await _drive(cron, "lin", run_key)
    runs = await cron._dag.list_runs("lin")
    assert len(runs) == 1
    assert runs[0]["state"] == dag.SUCCESS
    assert runs[0]["kind"] == "manual"
    one = await cron._dag.get_run("lin", run_key)
    assert one["runKey"] == run_key
    assert await cron._dag.get_run("lin", "nope") is None
    assert await cron._dag.trigger("ghost") is None


async def test_list_dags_caches_terminal_runs(tmp_path, dag_cron):
    # list_dags' rollup must serve immutable terminal runs from cache: after
    # a first pass populates it, a second pass reads no documents at all (no
    # bulk list_documents, no per-run read_document), while the rollup stays
    # correct.
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    for _ in range(3):
        rk = (await cron._dag.trigger("lin"))["runKey"]
        body = await _drive(cron, "lin", rk)
        assert body["state"] == dag.SUCCESS

    backend = cron.state_backend
    calls = {"list_documents": 0, "read_document": 0}
    real_list = backend.list_documents
    real_read = backend.read_document

    async def counting_list(ns):
        calls["list_documents"] += 1
        return await real_list(ns)

    async def counting_read(ns, key):
        calls["read_document"] += 1
        return await real_read(ns, key)

    backend.list_documents = counting_list
    backend.read_document = counting_read

    first = await cron._dag.list_dags()
    lin = next(d for d in first if d["name"] == "lin")
    assert lin["totalRuns"] == 3
    assert lin["runCounts"] == {"success": 3}
    assert lin["latestRun"]["state"] == "success"
    # cold cache: three terminal runs read individually (below the bulk
    # threshold), no full list_documents sweep needed
    assert calls == {"list_documents": 0, "read_document": 3}

    calls["list_documents"] = 0
    calls["read_document"] = 0
    second = await cron._dag.list_dags()
    lin2 = next(d for d in second if d["name"] == "lin")
    # identical rollup, and served entirely from cache (keys listing only)
    assert lin2["totalRuns"] == 3
    assert lin2["runCounts"] == {"success": 3}
    assert lin2["latestRun"] == lin["latestRun"]
    assert calls == {"list_documents": 0, "read_document": 0}


async def test_list_dags_memoizes_the_keys_listing(
    tmp_path, monkeypatch, dag_cron
):
    # The per-run summary cache (above) stops re-PARSING terminal runs, but
    # the namespace keys listing itself still hit the store once per dag per
    # request: the dashboard's ~3s /dags poll on a quiescent store. The
    # short-TTL memo must absorb repeat listings, share them with list_runs,
    # drop out on a local write, and honour its TTL.
    from cronstable import dagrun as dagrun_mod

    # widened so the exact listing counts below cannot be broken by a stall
    # between awaits (CPU steal on a loaded runner under --cov ages the
    # memo out past the real 5s TTL); the expiry step at the end pins the
    # TTL to zero explicitly, so nothing here rides the real value.
    monkeypatch.setattr(dagrun_mod, "DAG_SUMMARY_LIST_TTL", 3600.0)
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    rk = (await cron._dag.trigger("lin"))["runKey"]
    body = await _drive(cron, "lin", rk)
    assert body["state"] == dag.SUCCESS

    backend = cron.state_backend
    listings = []
    real_keys = backend.list_document_keys

    async def counting_keys(ns):
        listings.append(ns)
        return await real_keys(ns)

    backend.list_document_keys = counting_keys

    # the run's own writes popped the memo, so the first poll lists once
    first = await cron._dag.list_dags()
    assert next(d for d in first if d["name"] == "lin")["totalRuns"] == 1
    assert len(listings) == 1

    # repeat polls inside the TTL are served from the memo: no listing,
    # and list_runs rides the same memo as the /dags rollup.
    again = await cron._dag.list_dags()
    assert next(d for d in again if d["name"] == "lin")["totalRuns"] == 1
    runs = await cron._dag.list_runs("lin")
    assert [r["state"] for r in runs] == [dag.SUCCESS]
    assert len(listings) == 1

    # a local write (a new run document) must render on the very next
    # poll: the memo is popped, so the store is listed again.
    await cron._dag.trigger("lin")
    fresh = await cron._dag.list_dags()
    assert next(d for d in fresh if d["name"] == "lin")["totalRuns"] == 2
    assert len(listings) == 2

    # and the memo expires: with the TTL forced to zero every poll
    # lists again (the other-nodes-wrote freshness bound).
    monkeypatch.setattr(dagrun_mod, "DAG_SUMMARY_LIST_TTL", 0.0)
    await cron._dag.list_dags()
    assert len(listings) == 3


async def test_parallel_completions_recorded_in_one_batched_rmw(
    tmp_path, monkeypatch, dag_cron
):
    # Three independent tasks finish together in one reaper batch; the flush
    # must record all three in a SINGLE mark_tasks_finished transform (one
    # document RMW + fsync), not one per task.
    yaml = (
        "dags:\n  - name: fan\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: b\n        command: 'x'\n"
        "      - id: c\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    for t in ("a", "b", "c"):
        _set_cmd(cron, "fan", t, [_PY, "-c", "pass"])
    batch_sizes = []
    real = dagrun.dag.mark_tasks_finished

    def spy(marks, now):
        batch_sizes.append(len(marks))
        return real(marks, now)

    monkeypatch.setattr(dagrun.dag, "mark_tasks_finished", spy)
    run_key = (await cron._dag.trigger("fan"))["runKey"]
    body = await _drive(cron, "fan", run_key)
    assert body["state"] == dag.SUCCESS
    assert all(
        body["tasks"][t]["state"] == dag.SUCCESS for t in ("a", "b", "c")
    )
    # exactly one batched completion RMW, carrying all three tasks
    assert batch_sizes == [3]


async def test_backfill_creates_runs(tmp_path, dag_cron):
    yaml = (
        "dags:\n  - name: bf\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "bf", "a", [_PY, "-c", "pass"])
    # three hourly instants in the window
    res = await cron._dag.backfill(
        "bf", "2026-01-01T00:00:00+00:00", "2026-01-01T02:30:00+00:00"
    )
    assert res["ok"] is True
    assert res["created"] == 3
    assert res["existing"] == 0
    assert res["existingRunKeys"] == []
    first_keys = res["runKeys"]
    assert first_keys == [
        dag.run_key_for_logical("2026-01-01T0{}:00:00+00:00".format(hour))
        for hour in range(3)
    ]
    # idempotent: re-running the same backfill creates no duplicates, and
    # the response says so
    res2 = await cron._dag.backfill(
        "bf", "2026-01-01T00:00:00+00:00", "2026-01-01T02:30:00+00:00"
    )
    assert res2["created"] == 0
    assert res2["runKeys"] == []
    assert res2["existing"] == 3
    assert res2["existingRunKeys"] == first_keys
    runs = await cron._dag.list_runs("bf")
    keys = {r["runKey"] for r in runs}
    assert keys == set(first_keys)  # exactly three distinct runs
    # a wider range reports the new dates apart from the ones it left alone
    res3 = await cron._dag.backfill(
        "bf", "2026-01-01T00:00:00+00:00", "2026-01-01T04:30:00+00:00"
    )
    assert (res3["created"], res3["existing"]) == (2, 3)
    assert res3["existingRunKeys"] == first_keys
    assert set(res3["runKeys"]).isdisjoint(first_keys)
    bad = await cron._dag.backfill("bf", "bad", "worse")
    assert bad["ok"] is False


async def test_backfill_cap_counts_created_and_existing(
    tmp_path, monkeypatch, dag_cron
):
    # DAG_MAX_CATCHUP bounds the instants one call visits, whether each one
    # creates a run or finds one.
    yaml = (
        "dags:\n  - name: bf\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "bf", "a", [_PY, "-c", "pass"])
    monkeypatch.setattr(dagrun, "DAG_MAX_CATCHUP", 2)
    window = ("2026-01-01T00:00:00+00:00", "2026-01-01T05:30:00+00:00")
    first = await cron._dag.backfill("bf", *window)
    assert (first["created"], first["existing"]) == (2, 0)
    again = await cron._dag.backfill("bf", *window)
    assert (again["created"], again["existing"]) == (0, 2)
    assert again["existingRunKeys"] == first["runKeys"]
    # a call that the bound cuts short says so, and names where the next
    # call starts
    assert first["truncated"] is True and again["truncated"] is True
    assert first["nextFrom"] == "2026-01-01T02:00:00+00:00"
    # an offset in the range leaves nextFrom in UTC
    shifted = await cron._dag.backfill(
        "bf", "2026-01-01T01:00:00+01:00", "2026-01-01T06:30:00+01:00"
    )
    assert shifted["nextFrom"] == "2026-01-01T02:00:00+00:00"
    # calls that each start at the last one's nextFrom cover the range
    result, calls = first, 1
    while result["truncated"]:
        result = await cron._dag.backfill("bf", result["nextFrom"], window[1])
        calls += 1
    assert calls == 3 and "nextFrom" not in result
    assert len(await cron._dag.list_runs("bf")) == 6
    # a range that ends on the bound's last instant is whole
    exact = await cron._dag.backfill(
        "bf", "2026-01-01T00:00:00+00:00", "2026-01-01T01:00:00+00:00"
    )
    assert exact["truncated"] is False and "nextFrom" not in exact


async def test_backfill_without_a_backend_raises(tmp_path, dag_cron):
    # an unavailable store must not read as a range of runs that already
    # existed.
    yaml = (
        "dags:\n  - name: bf\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    import aiohttp

    cron = await dag_cron(yaml)
    base = await _start_web(cron)
    window = {
        "from": "2026-01-01T00:00:00+00:00",
        "to": "2026-01-01T02:30:00+00:00",
    }
    backend = cron.state_backend
    cron.state_backend = None
    try:
        with pytest.raises(dagrun.BackfillUnavailable):
            await cron._dag.backfill("bf", window["from"], window["to"])
        # over HTTP that is a 503
        async with aiohttp.ClientSession() as s:
            async with s.post(base + "/dags/bf/backfill", json=window) as r:
                assert r.status == 503
    finally:
        cron.state_backend = backend
        await cron.start_stop_web_app(None)


async def test_backfill_nonutc_range_dedupes_with_utc(tmp_path, dag_cron):
    # A backfill range in a non-UTC offset must derive the SAME (UTC) run keys
    # as the scheduled/catch-up path, or the same logical instant gets a second
    # run document and every task double-fires.
    yaml = (
        "dags:\n  - name: bf\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "bf", "a", [_PY, "-c", "pass"])
    # 00:00, 01:00, 02:00 UTC
    res = await cron._dag.backfill(
        "bf", "2026-01-01T00:00:00+00:00", "2026-01-01T02:30:00+00:00"
    )
    assert res["created"] == 3
    # the SAME instants expressed at -05:00 (prior day 19:00-21:30 local):
    # must dedupe onto the UTC keys, not create three more runs.
    await cron._dag.backfill(
        "bf", "2025-12-31T19:00:00-05:00", "2025-12-31T21:30:00-05:00"
    )
    keys = {r["runKey"] for r in await cron._dag.list_runs("bf")}
    assert len(keys) == 3  # deduped across the offset, not 6
    assert all(k.startswith("2026-01-01T0") for k in keys)  # canonical UTC


_BACKFILL = (
    "dags:\n  - name: bf\n    schedule: '0 * * * *'\n    tasks:\n"
    "      - id: a\n        command: 'x'\n"
)
# five hourly instants
_BACKFILL_RANGE = ("2026-01-01T00:00:00+00:00", "2026-01-01T04:30:00+00:00")


async def test_backfill_is_unavailable_until_the_store_starts(tmp_path):
    # The store's path cannot be created, so the daemon serves without a
    # backend, and every backfill request is unavailable.
    blocked = tmp_path / "file"
    blocked.write_text("")
    cfg = "state:\n  path: {}\n".format(blocked / "store") + _BACKFILL
    cron = Cron(None, config_yaml=cfg)
    await start_state(cron, _state_cfg(cfg))
    assert cron.state_backend is None and cron._state_configured
    requests = {
        "scheduled workflow": ("bf", *_BACKFILL_RANGE),
        "bad range": ("bf", "bad", "worse"),
        "absent workflow": ("ghost", *_BACKFILL_RANGE),
    }
    for name, request in requests.items():
        with pytest.raises(dagrun.BackfillUnavailable) as raised:
            await cron._dag.backfill(*request)
        assert raised.value.message == "backfill state is unavailable", name
        assert str(raised.value) == raised.value.message, name


async def test_backfill_of_a_loaded_workflow_waits_for_its_store(tmp_path):
    # The configuration is applied before its store starts.  The workflow
    # is known by then, so its backfill is unavailable until the store is,
    # and so is a request with a bad range, which creates no run.
    cfg = "state:\n  path: {}\n".format(tmp_path) + _BACKFILL
    cron = Cron(None, config_yaml=cfg)
    assert cron.state_backend is None and not cron._state_configured
    for dates in (_BACKFILL_RANGE, ("bad", "worse")):
        with pytest.raises(dagrun.BackfillUnavailable):
            await cron._dag.backfill("bf", *dates)


async def test_backfill_without_a_state_section_finds_no_workflow():
    # A workflow needs a ``state`` section, so a daemon without one has no
    # workflow to backfill, and no store whose start would change that.
    cron = Cron(
        None,
        config_yaml="jobs:\n  - name: plain\n    command: ignored\n"
        '    schedule: "@reboot"\n',
    )
    assert cron.state_backend is None and not cron._state_configured
    res = await cron._dag.backfill("bf", *_BACKFILL_RANGE)
    assert res == {"ok": False, "reason": "scheduled workflow not found"}


async def test_backfill_counts_no_run_that_it_could_not_write(
    dag_cron, monkeypatch
):
    # A reload stops the store after the second run of five is written.
    # The backfill fails with two runs written, and the same range
    # completes once the store is back.
    cron = await dag_cron(_BACKFILL)
    backend = cron.state_backend

    async def defer(*args):
        return False

    monkeypatch.setattr(cron._dag, "_try_own", defer)
    real = backend.mutate_document
    written = []

    with monkeypatch.context() as patch:

        async def mutate(namespace, key, transform):
            result = await real(namespace, key, transform)
            written.append(key)
            if len(written) == 2:
                patch.setattr(cron, "state_backend", None)
            return result

        patch.setattr(backend, "mutate_document", mutate)
        with pytest.raises(dagrun.BackfillUnavailable):
            await cron._dag.backfill("bf", *_BACKFILL_RANGE)
    assert await backend.list_document_keys("dagrun/bf") == written
    assert len(written) == 2
    # the two runs that the store already holds count as existing
    res = await cron._dag.backfill("bf", *_BACKFILL_RANGE)
    assert (res["ok"], res["created"], res["existing"]) == (True, 3, 2)
    assert res["existingRunKeys"] == written
    assert len(await backend.list_document_keys("dagrun/bf")) == 5


# --------------------------------------------------------------------------
# Scheduling: prompt firing (no busy-spin), reload reseed (no flood)
# --------------------------------------------------------------------------

_SCHED = (
    "dags:\n  - name: sch\n    schedule: '* * * * *'\n    tasks:\n"
    "      - id: a\n        command: 'x'\n"
)


async def test_scheduled_fire_is_prompt_and_advances(tmp_path, dag_cron):
    # regression: a scheduled fire must be a first-class wake source (no
    # busy-spin) and must advance its index when fired (no re-fire).
    # Deterministic: the index is driven with explicit instants rather than a
    # wall-clock boundary, so there is no timing flake.
    cron = await dag_cron(_SCHED)
    _set_cmd(cron, "sch", "a", [_PY, "-c", "pass"])
    # simulate a completed seed pass
    cron._dag._seeded["sch"] = cron._dag._sched_sig(cron.cron_dags["sch"])
    cron._dag._next_sched_check = dagrun._now() + 20.0
    # a FUTURE fire is advertised as a wake candidate -> the loop sleeps a
    # positive interval instead of busy-spinning at 0
    cron._dag._next_logical["sch"] = _utcnow() + datetime.timedelta(minutes=30)
    delay = cron._dag.next_wake_delay()
    assert delay is not None and delay > 0
    # a DUE fire is created directly (not waiting for the seed cadence) and
    # the index advances strictly PAST the fired instant -> it will not
    # re-fire the same instant / busy-spin.
    fired_at = _utcnow() - datetime.timedelta(seconds=70)
    cron._dag._next_logical["sch"] = fired_at
    await cron._dag._fire_scheduled(dagrun._now())
    runs = await cron._dag.list_runs("sch")
    assert len(runs) >= 1
    assert runs[0]["kind"] == "scheduled"
    assert cron._dag._next_logical["sch"] > fired_at
    for r in runs:
        await _drive(cron, "sch", r["runKey"])


async def test_reload_disable_reenable_reseeds_future(tmp_path, dag_cron):
    # regression: disabling then re-enabling a DAG must re-seed strictly-future
    # rather than backfilling every slot of the disabled window.
    yaml = (
        "dags:\n  - name: h\n    schedule: '0 * * * *'\n"
        "    onMissed: run-all\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    now = dagrun._now()
    await cron._dag._seed_dags(now)
    assert "h" in cron._dag._seeded
    # simulate a long disabled window by freezing the index in the past
    cron._dag._next_logical["h"] = _utcnow() - datetime.timedelta(hours=6)
    cron.cron_dags["h"].enabled = False
    await cron._dag._seed_dags(now)
    assert "h" not in cron._dag._next_logical
    assert "h" not in cron._dag._seeded
    cron.cron_dags["h"].enabled = True
    await cron._dag._seed_dags(now)
    assert cron._dag._next_logical["h"] > _utcnow() - datetime.timedelta(
        seconds=1
    )
    # crucially, no run was created for the 6h disabled gap
    assert await cron._dag.list_runs("h") == []


async def test_bounded_schedule_exhausts_without_crash(tmp_path, dag_cron):
    # regression: a fixed-year schedule that runs out of occurrences must DROP
    # its index (not store None), or the loop's .timestamp() sleep/due
    # candidates would crash the whole scheduler on the final occurrence.
    yaml = (
        "dags:\n  - name: once\n    schedule:\n"
        "      minute: '0'\n      hour: '0'\n      dayOfMonth: '1'\n"
        "      month: '1'\n      year: '2020'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "once", "a", [_PY, "-c", "pass"])
    # force the last (only) occurrence to be RECENTLY due (within
    # DAG_CATCHUP_LIMIT: a 2020 instant would be a stall-sized gap now,
    # which resumes past the occurrence instead of firing it), then
    # fire it: computing the following occurrence exhausts the schedule.
    cron._dag._seeded["once"] = cron._dag._sched_sig(cron.cron_dags["once"])
    cron._dag._next_logical["once"] = _utcnow() - datetime.timedelta(seconds=1)
    await cron._dag._fire_scheduled(dagrun._now())
    # the exhausted index was dropped, not poisoned with None ...
    assert "once" not in cron._dag._next_logical
    # ... so neither of the loop's consumers raises
    assert cron._dag.next_wake_delay() is not None
    cron._dag.service()  # must not raise
    runs = await cron._dag.list_runs("once")
    assert len(runs) == 1
    await _drive(cron, "once", runs[0]["runKey"])


async def test_awaiting_approval_polls_promptly(tmp_path, dag_cron):
    # a run blocked on an approval gate must be re-advanced soon (so a decision
    # made on a NON-owning node -- which cannot advance the run itself -- is
    # picked up by the owner within a few seconds, not a full idle cycle).
    cron = await dag_cron(_LINEAR)
    spec = cron.cron_dags["lin"].spec
    now = 1000.0
    body = {
        "tasks": {
            "gate": {"state": dag.RUNNING, "awaitingApproval": True},
            "other": {"state": dag.SUCCESS},
        }
    }
    wake = cron._dag._compute_wake(spec, body, now)
    assert wake == now + dagrun.APPROVAL_POLL_INTERVAL
    assert wake < now + 60.0


async def test_finish_removed_task_is_noop(tmp_path, dag_cron):
    # regression: a completion routed for a task the reload removed must not
    # crash (its spec is gone).
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    await cron._dag._finish_task(
        cron.cron_dags["lin"],
        ("lin", run_key),
        "ghost",
        "ghost",
        success=True,
        exit_code=0,
        fail_reason=None,
    )  # no exception
    await _drive(cron, "lin", run_key)


# --------------------------------------------------------------------------
# Release-review regressions: busy-loops, wedges, stale owners, poisoned dags
# --------------------------------------------------------------------------


async def test_decision_on_unowned_run_does_not_pin_wake(tmp_path, dag_cron):
    # regression: approve() on a node that does NOT own the run (the
    # documented cross-node decision flow) left a permanent 0.0 wake entry;
    # next_wake_delay() then returned 0.0 forever and the main loop busy-spun
    # at 100% CPU until restart.
    yaml = (
        "dags:\n  - name: ap2\n    tasks:\n"
        "      - id: gate\n        type: approval\n"
        "      - id: b\n        command: 'x'\n        dependsOn:\n"
        "          - gate\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "ap2", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("ap2"))["runKey"]
    body = await _drive(cron, "ap2", run_key)
    assert body["tasks"]["gate"]["awaitingApproval"] is True
    ref = ("ap2", run_key)
    # simulate the non-owning peer: this node holds no advance lease
    cron._dag._drop_owned(ref)
    cron._dag._next_sched_check = dagrun._now() + 20.0
    res = await cron._dag.approve(
        "ap2", run_key, "gate", approved=True, by="bob"
    )
    assert res["ok"] is True  # the decision IS durably recorded
    await _drain_pending(cron)
    # the stale wake hint is gone and the loop sleeps a positive interval
    assert ref not in cron._dag._wake
    delay = cron._dag.next_wake_delay()
    assert delay is not None and delay > 0
    body = await cron._dag.get_run("ap2", run_key)
    assert body["tasks"]["gate"]["approval"]["by"] == "bob"


async def test_only_the_first_pass_wakes_the_loop(dag_cron):
    # It finds out when runs are due.  A later pass that fails at once would
    # spin the loop.
    cron = await dag_cron(
        "dags:\n  - name: d\n    schedule: '0 0 1 1 *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    d = cron._dag
    for first in (True, False):
        cron._wake_event.clear()
        d._next_sched_check = 0.0
        d.service()
        await asyncio.wait_for(d._service_task, 10)
        await asyncio.sleep(0)
        assert cron._wake_event.is_set() == first
    assert cron._dag_shortens_sleep  # else housekeeping runs too


async def test_next_wake_delay_prunes_stale_advance_locks(tmp_path, dag_cron):
    # regression: advance_one setdefaults a per-ref Lock -- including for
    # peer-owned runs reached via an approval or a recorded completion --
    # and nothing pruned the map, so a long-lived daemon accumulated one
    # Lock per run it ever touched.  The sweep must also never drop a lock
    # that is held, awaited, or owned: a waiter resumes holding the OLD
    # object, and a fresh setdefault would advance the same run twice.
    cron = await dag_cron(_LINEAR)
    stale = ("lin", "manual-stale")
    held = ("lin", "manual-held")
    cron._dag._locks.setdefault(stale, asyncio.Lock())
    held_lock = cron._dag._locks.setdefault(held, asyncio.Lock())
    await held_lock.acquire()
    cron._dag.next_wake_delay()
    assert stale not in cron._dag._locks  # unowned + idle: swept
    assert held in cron._dag._locks  # held: kept

    # the release window: a waiter has been woken (its future resolved)
    # but has not resumed -- the lock reads unlocked, yet dropping it now
    # would strand the waiter on the old object while a newcomer mints a
    # fresh one.  The sweep must skip it.
    async def _waiter():
        async with held_lock:
            pass

    task = asyncio.ensure_future(_waiter())
    await asyncio.sleep(0)  # _waiter registers itself as a waiter
    held_lock.release()  # wakes the waiter; it has not run yet
    assert not held_lock.locked()
    cron._dag.next_wake_delay()
    assert held in cron._dag._locks  # waiter pending: kept
    await task  # the waiter acquires + releases the SURVIVING lock
    cron._dag.next_wake_delay()
    assert held not in cron._dag._locks  # now truly idle: swept


async def test_wake_ignores_inflight_sensor_poke(tmp_path, dag_cron):
    # regression: a RUNNING sensor whose poke subprocess is in flight kept
    # its stale PAST nextPokeAt as a wake candidate, pinning the loop's sleep
    # at 0 for the poke's whole duration (full advance per iteration).
    cron = await dag_cron(_LINEAR)
    spec = cron.cron_dags["lin"].spec
    now = 1000.0
    inflight = {
        "tasks": {
            "s": {
                "state": dag.RUNNING,
                "nextPokeAt": now - 100.0,  # stale due instant
                "proc": "tok",
                "pid": 4242,
            }
        }
    }
    assert cron._dag._compute_wake(spec, inflight, now) > now
    # an IDLE sensor's due instant still drives the wake
    idle = {
        "tasks": {
            "s": {
                "state": dag.RUNNING,
                "nextPokeAt": now + 30.0,
                "proc": None,
                "pid": None,
            }
        }
    }
    assert cron._dag._compute_wake(spec, idle, now) == now + 30.0


async def test_failed_completion_record_is_retried(tmp_path, dag_cron):
    # regression: a single failed completion RMW (a >10s store stall) left
    # the task RUNNING under our own proc token forever -- protected from
    # reconciliation, its lease renewed indefinitely, the run wedged until a
    # daemon restart.  The completion must be queued and retried until it
    # lands.
    yaml = (
        "dags:\n  - name: fc\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "fc", "a", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("fc"))["runKey"]
    ref = ("fc", run_key)

    # the store stalls exactly when the reaper records the completion
    async def _stalled(dag_name, key, transform):
        raise TimeoutError()

    orig = cron._dag._mutate
    cron._dag._mutate = _stalled
    await _reap_running(cron)
    await _drain_pending(cron)
    cron._dag._mutate = orig
    # the completion was queued, not lost; the entry is still RUNNING
    assert (ref, "a") in cron._dag._pending_completions
    body = await cron._dag.get_run("fc", run_key)
    assert body["tasks"]["a"]["state"] == dag.RUNNING
    assert cron._dag.next_wake_delay() is not None  # retry is a wake
    # a later service pass (store healthy again) lands it
    for pc in cron._dag._pending_completions.values():
        pc["nextTryAt"] = 0.0
    await cron._dag._retry_completions(dagrun._now())
    await _drain_pending(cron)
    assert not cron._dag._pending_completions
    body = await _drive(cron, "fc", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["a"]["state"] == dag.SUCCESS


async def test_stale_sensor_poke_completion_retry_is_fenced(
    tmp_path, dag_cron
):
    # regression: a sensor completion whose mutate TIMED OUT but actually
    # landed (partial landing: wait_for raised while the executor's write
    # still committed) was queued for retry; the next poke was then claimed
    # under the SAME proc token and attempt (a re-poke bumps only pokeCount),
    # so the stale retry passed the proc+attempt fence and cleared the LIVE
    # poke's proc under its running subprocess.  The poke-number fence must
    # drop it, and the settled queue entry must not retry forever.
    yaml = (
        "dags:\n  - name: sn\n    tasks:\n"
        "      - id: s\n        type: sensor\n        command: 'x'\n"
        "        pokeIntervalSeconds: 0\n"
    )
    cron = await dag_cron(yaml)
    flag = tmp_path / "cond"
    _set_cmd(
        cron,
        "sn",
        "s",
        [
            _PY,
            "-c",
            "import os,sys; sys.exit(0 if os.path.exists({!r}) else 1)".format(
                str(flag)
            ),
        ],
    )
    run_key = (await cron._dag.trigger("sn"))["runKey"]
    ref = ("sn", run_key)

    # poke 0's completion mutate COMMITS but the caller times out
    async def _partial(dag_name, key, transform):
        await orig(dag_name, key, transform)
        raise TimeoutError()

    orig = cron._dag._mutate
    cron._dag._mutate = _partial
    await _reap_running(cron)
    cron._dag._mutate = orig
    # the completion was queued (as a poke-0 completion) even though it
    # landed on disk
    pc = cron._dag._pending_completions.get((ref, "s"))
    assert pc is not None and pc["poke"] == 0
    # pokeIntervalSeconds 0 < COMPLETION_RETRY_DELAY: the next poke is
    # claimed BEFORE the retry fires
    await _drain_pending(cron)
    body = await cron._dag.get_run("sn", run_key)
    entry = body["tasks"]["s"]
    assert entry["pokeCount"] == 1  # poke 0's completion DID land
    assert entry["proc"] == cron._proc_token  # poke 1 is in flight
    # the stale queued completion fires: the poke fence must drop it (the
    # live poke keeps its claim) and settle the queue entry
    for q in cron._dag._pending_completions.values():
        q["nextTryAt"] = 0.0
    await cron._dag._retry_completions(dagrun._now())
    assert not cron._dag._pending_completions
    body = await cron._dag.get_run("sn", run_key)
    entry = body["tasks"]["s"]
    assert entry["state"] == dag.RUNNING
    assert entry["proc"] == cron._proc_token  # NOT cleared by the retry
    assert entry["pokeCount"] == 1
    await _drain_pending(cron)
    # the live poke's own completion still lands and the run converges
    flag.write_text("ok")
    body = await _drive(cron, "sn", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["s"]["state"] == dag.SUCCESS


async def test_lost_claim_is_released_and_relaunched(tmp_path, dag_cron):
    # A claim RMW that LANDS while its awaiter has timed out (the worker
    # thread finishes the write after wait_for gives up) leaves the claimed
    # task RUNNING under our own proc token with nothing launched: the
    # LaunchIntents ride the abandoned result.  Reconcile trusts the token
    # and the quiescence pre-scan keeps the document, so nothing else would
    # ever touch that entry.  The driver recognizes the claim it never
    # received, releases it, and re-claims it with no attempt spent.
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    ref = ("lin", run_key)
    assert ("a", 0, 0) in cron._dag._launched[ref]
    fired = []

    # the claim of b COMMITS but the caller times out (once)
    async def _partial(dag_name, key, transform):
        body, result = await orig(dag_name, key, transform)
        adv = getattr(result, "advance", None) or result
        launches = getattr(adv, "launches", None) or []
        if not fired and any(li.taskkey == "b" for li in launches):
            fired.append(1)
            raise TimeoutError()
        return body, result

    orig = cron._dag._mutate
    cron._dag._mutate = _partial
    # a finishes; its completion's advance claims b and loses the intents
    await _reap_running(cron)
    await _drain_pending(cron)
    cron._dag._mutate = orig
    assert fired
    body = await cron._dag.get_run("lin", run_key)
    entry = body["tasks"]["b"]
    assert entry["state"] == dag.RUNNING
    assert entry["proc"] == cron._proc_token
    assert entry["pid"] is None
    assert not any(cron.running_jobs.values())  # nothing was launched
    assert ref not in cron._dag._launched  # a settled; b never registered
    # the following advance releases the lost claim, re-runs at once, and
    # launches b under a fresh claim of the SAME attempt
    await cron._dag.advance_one(ref)
    await _drain_pending(cron)
    assert any(cron.running_jobs.values())
    assert ("b", 0, 0) in cron._dag._launched[ref]
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["b"]["state"] == dag.SUCCESS
    assert body["tasks"]["b"]["attempt"] == 0
    assert ref not in cron._dag._launched  # pruned with the terminal run


async def test_lost_claim_release_is_fenced_to_the_live_entry(
    tmp_path, dag_cron
):
    # the release RMW re-checks the document: an entry that moved since the
    # scan (here: b is still pending on disk) is left alone, and a fenced-out
    # release does not latch another pass.
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    ref = ("lin", run_key)
    body = await cron._dag.get_run("lin", run_key)
    stale = copy.deepcopy(body)
    stale["tasks"]["b"]["state"] = dag.RUNNING
    stale["tasks"]["b"]["proc"] = cron._proc_token
    await cron._dag._repair_lost_claims(
        cron.cron_dags["lin"].spec, ref, stale, cron._proc_token
    )
    assert ref not in cron._dag._advance_again
    body = await cron._dag.get_run("lin", run_key)
    assert body["tasks"]["b"]["state"] == dag.PENDING
    assert body["tasks"]["b"]["proc"] is None
    assert body["tasks"]["a"]["proc"] == cron._proc_token  # a: registered
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS


async def test_lost_claim_release_cancellation_is_not_swallowed(
    tmp_path, dag_cron
):
    # a cancelled release RMW (shutdown mid-advance) is not a store failure
    # to retry: it propagates out of the repair like any other cancelled RMW
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    ref = ("lin", run_key)
    body = await cron._dag.get_run("lin", run_key)
    stale = copy.deepcopy(body)
    stale["tasks"]["b"]["state"] = dag.RUNNING
    stale["tasks"]["b"]["proc"] = cron._proc_token

    async def _cancelled(dag_name, key, transform):
        raise asyncio.CancelledError()

    orig = cron._dag._mutate
    cron._dag._mutate = _cancelled
    with pytest.raises(asyncio.CancelledError):
        await cron._dag._repair_lost_claims(
            cron.cron_dags["lin"].spec, ref, stale, cron._proc_token
        )
    cron._dag._mutate = orig
    assert ref not in cron._dag._advance_again
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS


async def test_own_claim_awaiting_its_completion_is_not_released(
    tmp_path, dag_cron
):
    # An entry RUNNING under our token with no RunningJob is still ours
    # while its completion sits in the reaper's buffer (or is in flight, or
    # queued for retry): the lost-claim repair keys off the launch registry,
    # never off cron.running_jobs, so an advance in that window leaves it
    # alone.  Also pins the registry's lifecycle: a settled completion drops
    # only its own key, a later claim joins the keys still live.
    yaml = (
        "dags:\n  - name: bc\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: b\n        command: 'x'\n"
        "      - id: c\n        command: 'x'\n        dependsOn:\n"
        "          - a\n"
    )
    cron = await dag_cron(yaml)
    for tid in ("a", "b", "c"):
        _set_cmd(cron, "bc", tid, [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("bc"))["runKey"]
    ref = ("bc", run_key)
    assert cron._dag._launched[ref].keys() == {("a", 0, 0), ("b", 0, 0)}
    # reap a WITHOUT flushing: its completion is buffered, its RunningJob
    # is gone
    rjs = [rj for jobs in cron.running_jobs.values() for rj in jobs]
    (rj_a,) = [rj for rj in rjs if rj.dag_ref.taskkey == "a"]
    await rj_a.wait()
    await cron._handle_finished_job(rj_a)
    assert ref in cron._dag._completion_buffer
    await cron._dag.advance_one(ref)
    await _drain_pending(cron)
    body = await cron._dag.get_run("bc", run_key)
    assert body["tasks"]["a"]["state"] == dag.RUNNING
    assert body["tasks"]["a"]["proc"] == cron._proc_token  # not released
    assert body["tasks"]["c"]["state"] == dag.PENDING
    assert cron._dag._launched[ref].keys() == {("a", 0, 0), ("b", 0, 0)}
    # the buffered completion lands: a's key settles, the advance it spawns
    # claims c beside b's still-live key
    await cron._dag.flush_completions()
    await _drain_pending(cron)
    assert cron._dag._launched[ref].keys() == {("b", 0, 0), ("c", 0, 0)}
    body = await _drive(cron, "bc", run_key)
    assert body["state"] == dag.SUCCESS
    assert ref not in cron._dag._launched


async def _reap_task(cron, taskkey):
    """Reap ONE running task by key and route its completion."""
    rjs = [rj for jobs in cron.running_jobs.values() for rj in jobs]
    (rj,) = [rj for rj in rjs if rj.dag_ref.taskkey == taskkey]
    await rj.wait()
    await cron._handle_finished_job(rj)
    await cron._dag.flush_completions()
    await _drain_pending(cron)


@pytest.mark.parametrize("answer", ["none in time", "there is no store"])
async def test_failed_lost_claim_release_still_launches_the_pass(
    tmp_path, dag_cron, answer
):
    # A pass that claims a new task AND repairs an earlier lost claim
    # registers the new intents before the release RMW.  That RMW failing
    # (here: landed, awaiter timed out) must not abort the pass, or the
    # fresh claims would sit registered and unlaunched, shielded by their
    # own keys from the repair meant for that shape.  The launch loop runs
    # regardless, and the lost claim is retried on the advance-failed
    # backoff.
    yaml = (
        "dags:\n  - name: two\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: b\n        command: 'x'\n        dependsOn:\n"
        "          - a\n"
        "      - id: d\n        command: 'x'\n"
        "      - id: c\n        command: 'x'\n        dependsOn:\n"
        "          - d\n"
    )
    cron = await dag_cron(yaml)
    for tid in ("a", "b", "c"):
        _set_cmd(cron, "two", tid, [_PY, "-c", "pass"])
    flag = tmp_path / "go"
    _set_cmd(cron, "two", "d", [_PY, "-c", _wait_for_flag_script(flag)])
    run_key = (await cron._dag.trigger("two"))["runKey"]
    ref = ("two", run_key)
    timed_out = []

    # the claim of b, then the release of b, each COMMIT but time out
    async def _partial(dag_name, key, transform):
        body, result = await orig(dag_name, key, transform)
        adv = getattr(result, "advance", None) or result
        launches = getattr(adv, "launches", None) or []
        if not timed_out and any(li.taskkey == "b" for li in launches):
            timed_out.append("claim")
            raise TimeoutError()
        if timed_out == ["claim"] and result == ["b"]:
            timed_out.append("release")
            if answer == "there is no store":
                return None, None
            raise TimeoutError()
        return body, result

    orig = cron._dag._mutate
    cron._dag._mutate = _partial
    await _reap_task(cron, "a")  # its advance claims b, loses the intents
    assert timed_out == ["claim"]
    flag.write_text("go")
    await _reap_task(cron, "d")  # its advance claims c and releases b
    cron._dag._mutate = orig
    assert timed_out == ["claim", "release"]
    body = await cron._dag.get_run("two", run_key)
    assert body["tasks"]["b"]["state"] == dag.PENDING  # the release landed
    assert body["tasks"]["c"]["state"] == dag.RUNNING
    assert body["tasks"]["c"]["pid"] is not None  # c was launched
    assert ("c", 0, 0) in cron._dag._launched[ref]
    assert ref not in cron._dag._advance_again
    assert cron._dag._wake[ref] <= dagrun._now() + dagrun.ADVANCE_RETRY_DELAY
    body = await _drive(cron, "two", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["b"]["attempt"] == 0
    assert body["tasks"]["c"]["attempt"] == 0
    assert ref not in cron._dag._launched


async def test_superseded_owner_stops_advancing_after_lease_lapse(
    tmp_path, dag_cron
):
    # regression: after a lease lapse + peer takeover (store unreachable, so
    # the renew loop never positively learned of it), the stale owner kept
    # advancing and would reconcile-fail the new owner's LIVE tasks.  An
    # expired local lease must be verified against the store's fence before
    # any mutate; positively superseded -> drop ownership, touch nothing.
    yaml = (
        "dags:\n  - name: st\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    dagcfg = cron.cron_dags["st"]
    run_key = "manual-takeover"
    assert await cron._dag._create_doc(dagcfg, run_key, None, "manual")
    ref = ("st", run_key)
    lease_name = cron._dag._lease_name(ref)
    lease = await cron.state_backend.acquire_lease(
        lease_name, cron._slot_holder(), 30.0
    )
    cron._dag._owned[ref] = lease
    cron._dag._locks.setdefault(ref, asyncio.Lock())
    # the peer re-claimed task `a` under its own proc token; its
    # subprocess is live on the peer host (the pid is dead HERE)
    ns = dag.DAG_RUN_NS_PREFIX + "st"

    def _peer_claims(body):
        entry = body["tasks"]["a"]
        entry["state"] = dag.RUNNING
        entry["proc"] = "peer-proc#1"
        entry["host"] = "peer-host"
        entry["pid"] = 2147480000
        return body, None

    await cron.state_backend.mutate_document(ns, run_key, _peer_claims)
    # our lease lapsed while the store was unreachable, and the peer took
    # it over (expire-in-place + acquire bumps the fence, as a real
    # expiry takeover does)
    lease.expires_at = dagrun._now() - 5.0
    await cron.state_backend.release_lease(lease)
    peer = await cron.state_backend.acquire_lease(
        lease_name, "peer-node", 30.0
    )
    assert peer is not None and peer.fence == lease.fence + 1
    # the stale owner's next advance must NOT touch the run
    await cron._dag.advance_one(ref)
    assert ref not in cron._dag._owned  # ownership dropped
    body = await cron._dag.get_run("st", run_key)
    entry = body["tasks"]["a"]
    assert entry["state"] == dag.RUNNING  # the live task was NOT failed
    assert entry["proc"] == "peer-proc#1"
    assert entry["failReason"] is None
    assert not any(cron.running_jobs.values())  # nothing launched here


async def test_noncrontab_schedule_does_not_crash_service(tmp_path, dag_cron):
    # regression: a schedule string the parser passes through verbatim (the
    # documented "@reboot") crashed the seed/backfill paths (an
    # AttributeError once -OO strips the assert in _compute_next_fire),
    # starving every other dag's service work.  It must degrade to "never
    # fires" plus a clean backfill refusal.
    yaml = (
        "dags:\n"
        "  - name: bad\n    schedule: '* * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "  - name: good\n    schedule: '* * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    cron.cron_dags["bad"].schedule_job.schedule = "@reboot"
    await cron._dag._seed_dags(dagrun._now())  # must not raise
    assert "good" in cron._dag._seeded
    assert "bad" not in cron._dag._next_logical  # it simply never fires
    res = await cron._dag.backfill(
        "bad", "2026-01-01T00:00:00+00:00", "2026-01-01T01:00:00+00:00"
    )
    assert res["ok"] is False  # clean refusal, not an exception/500


async def test_one_dag_seed_failure_does_not_starve_others(tmp_path, dag_cron):
    # regression: one dag's raising seed aborted the WHOLE service pass
    # (fire/adopt/advance/GC for every other dag) every cycle, spamming the
    # log.  It must be isolated, and logged/attempted once per signature.
    yaml = (
        "dags:\n"
        "  - name: p\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "  - name: q\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    calls = {"p": 0}
    orig = cron._dag._seed_dag

    async def flaky(dagcfg, *times):
        if dagcfg.name == "p":
            calls["p"] += 1
            raise RuntimeError("poisoned")
        return await orig(dagcfg, *times)

    cron._dag._seed_dag = flaky
    await cron._dag._seed_dags(dagrun._now())
    assert "q" in cron._dag._seeded  # the healthy dag still seeded
    assert "p" in cron._dag._seed_failed
    # the poisoned dag is not re-attempted (and re-logged) every cadence
    await cron._dag._seed_dags(dagrun._now())
    assert calls["p"] == 1


async def test_trigger_with_backend_down_raises(tmp_path, dag_cron):
    # regression: trigger returned a runKey (-> HTTP 200 + a success
    # toast) even when the run document was never written because no state
    # backend was available; the run silently never existed.
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    cron.state_backend = None  # the store failed to start / is down
    with pytest.raises(RuntimeError, match="could not be recorded"):
        await cron._dag.trigger("lin")
    cron.state_backend = backend
    assert await cron._dag.trigger("ghost") is None  # unknown: 404


# --------------------------------------------------------------------------
# HTTP control API (real server)
# --------------------------------------------------------------------------


async def _start_web(cron):
    await cron.start_stop_web_app(
        {"listen": ["http://127.0.0.1:0"], "ui": False}
    )
    port = cron.web_runner.addresses[0][1]
    return "http://127.0.0.1:{}".format(port)


async def test_http_dag_introspection_and_trigger(tmp_path, dag_cron):
    import aiohttp

    cron = await dag_cron(_LINEAR)
    base = await _start_web(cron)
    # the try/finally stays for the web app only (dag_cron cannot stop it);
    # the state teardown itself is the fixture's.
    try:
        _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
        _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
        async with aiohttp.ClientSession() as s:
            async with s.get(base + "/dags") as r:
                assert r.status == 200
                assert (await r.json())[0]["name"] == "lin"
            async with s.post(base + "/dags/lin/trigger") as r:
                assert r.status == 200
                run_key = (await r.json())["runKey"]
            await _drive(cron, "lin", run_key)
            async with s.get(base + "/dags/lin/runs") as r:
                assert r.status == 200
                runs = (await r.json())["runs"]
                assert runs[0]["state"] == dag.SUCCESS
            url = base + "/dags/lin/runs/" + run_key
            async with s.get(url) as r:
                assert r.status == 200
                assert (await r.json())["runKey"] == run_key
            async with s.get(base + "/dags/ghost/runs") as r:
                assert r.status == 404
            async with s.post(base + "/dags/ghost/trigger") as r:
                assert r.status == 404
    finally:
        await cron.start_stop_web_app(None)


async def test_http_approval_decision_and_backfill(tmp_path, dag_cron):
    import aiohttp

    yaml = (
        "dags:\n  - name: g\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: gate\n        type: approval\n"
        "      - id: b\n        command: 'x'\n        dependsOn:\n"
        "          - gate\n"
    )
    cron = await dag_cron(yaml)
    base = await _start_web(cron)
    # as above: the try/finally survives only to stop the web app.
    try:
        _set_cmd(cron, "g", "b", [_PY, "-c", "pass"])
        run_key = (await cron._dag.trigger("g"))["runKey"]
        await _drive(cron, "g", run_key)
        async with aiohttp.ClientSession() as s:
            dec = base + "/dags/g/runs/{}/tasks/gate/decision".format(run_key)
            # not-awaiting task key -> 409
            bad = base + "/dags/g/runs/{}/tasks/none/decision".format(run_key)
            async with s.post(bad, json={"decision": "approve"}) as r:
                assert r.status == 409
            # bad decision value -> 400
            async with s.post(dec, json={"decision": "maybe"}) as r:
                assert r.status == 400
            # approve -> 200, then the run completes
            async with s.post(
                dec, json={"decision": "approve", "by": "carol"}
            ) as r:
                assert r.status == 200
            body = await _drive(cron, "g", run_key)
            assert body["state"] == dag.SUCCESS
            assert body["tasks"]["gate"]["approval"]["by"] == "carol"
            # backfill over the API
            async with s.post(
                base + "/dags/g/backfill",
                json={
                    "from": "2026-03-01T00:00:00+00:00",
                    "to": "2026-03-01T01:30:00+00:00",
                },
            ) as r:
                assert r.status == 200
                result = await r.json()
                assert result["created"] == 2
                assert result["existing"] == 0
                assert len(result["runKeys"]) == 2
                assert result["existingRunKeys"] == []
    finally:
        await cron.start_stop_web_app(None)


# --------------------------------------------------------------------------
# Retention / removed-dag GC and XCom blob reclamation
# --------------------------------------------------------------------------

_RETAIN_ONE = """
dags:
  - name: rt
    retainRuns: 1
    tasks:
      - id: a
        command: 'x'
"""


async def test_retention_prune_releases_xcom_blobs_to_the_sweep(
    tmp_path, dag_cron
):
    # THE leak from the GC review: dagrun's retention pruned XCom RECORD
    # streams (keep=0) but the content-addressed payload blobs they named
    # were never unlinked -- a dag pushing unique XCom payloads leaked one
    # blob per run forever.  Once records are pruned, the daemon sweep must
    # reclaim exactly the pruned run's blobs and keep the retained run's.
    import os

    import cronstable.state as state_mod
    from cronstable import jobstate

    cron = await dag_cron(_RETAIN_ONE)
    _set_cmd(cron, "rt", "a", [_PY, "-c", "pass"])
    backend = cron.state_backend
    keys, digests = [], []
    for i in range(2):
        run_key = (await cron._dag.trigger("rt"))["runKey"]
        body = await _drive(cron, "rt", run_key)
        assert body["state"] == dag.SUCCESS
        keys.append(run_key)
        scope = dag.xcom_scope("rt", str(body["runId"]))
        rec = await jobstate.artifact_put(
            backend, scope, "a#0/k", "unique-{}".format(i).encode()
        )
        digests.append(rec["sha256"])
    # retainRuns 1: the older run's document AND its XCom stream go.
    await cron._dag._gc_one_dag(backend, "rt", cron.cron_dags["rt"])
    docs = await backend.list_documents("dagrun/rt")
    assert [b["runKey"] for b in docs] == [keys[1]]
    # both payloads are old enough to sweep; only the orphan may go.
    old = state_mod._now() - 7200.0
    for digest in digests:
        os.utime(backend._blob_path(digest), (old, old))
    await cron._sweep_orphan_artifact_blobs(backend, 3600.0)
    assert await backend.get_blob(digests[0]) is None
    assert await backend.get_blob(digests[1]) == b"unique-1"


async def test_gc_removed_dags_grace_and_active_run_protection(
    tmp_path, dag_cron
):
    # a dag briefly removed during a config edit must not lose run history:
    # gc_removed_dags takes only a TERMINAL run older than the grace, never
    # a recent or an active one -- and a dag still in config is untouched
    # even when named.
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    backend = cron.state_backend
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS
    # still configured: nothing may be collected even when named.
    await cron._dag.gc_removed_dags(backend, {"lin"}, 3600.0)
    assert len(await backend.list_documents("dagrun/lin")) == 1
    cron.cron_dags.clear()  # the dag is removed from config
    # terminal but recent (within the grace): kept.
    await cron._dag.gc_removed_dags(backend, {"lin"}, 3600.0)
    assert len(await backend.list_documents("dagrun/lin")) == 1

    def _age(cur):
        cur["updatedAt"] = cur["updatedAt"] - 7200.0
        return cur, None

    await backend.mutate_document("dagrun/lin", run_key, _age)

    # an ACTIVE (non-terminal) aged run of the removed dag: kept too.
    def _activate(cur):
        cur["state"] = dag.RUNNING
        return cur, None

    await backend.mutate_document("dagrun/lin", run_key, _activate)
    await cron._dag.gc_removed_dags(backend, {"lin"}, 3600.0)
    assert len(await backend.list_documents("dagrun/lin")) == 1

    # terminal AND aged past the grace: collected.
    def _finish(cur):
        cur["state"] = dag.SUCCESS
        return cur, None

    await backend.mutate_document("dagrun/lin", run_key, _finish)
    await cron._dag.gc_removed_dags(backend, {"lin"}, 3600.0)
    assert await backend.list_documents("dagrun/lin") == []


async def test_removed_dag_history_collected_by_daemon_gc_pass(
    tmp_path, monkeypatch, dag_cron
):
    # end to end through cron._collect_state_garbage: a dag removed from
    # config has its aged terminal run document deleted, its XCom stream
    # pruned, and the pruned records' payload blob swept -- while an active
    # run of the same removed dag survives untouched.
    import os

    import cronstable.state as state_mod
    from cronstable import jobstate

    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    backend = cron.state_backend
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS
    scope = dag.xcom_scope("lin", str(body["runId"]))
    old_epoch = state_mod._now() - 7200.0
    monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
    try:
        rec = await jobstate.artifact_put(
            backend, scope, "a#0/k", b"xcom-payload"
        )
    finally:
        monkeypatch.undo()
    os.utime(backend._blob_path(rec["sha256"]), (old_epoch, old_epoch))

    def _age(cur):
        cur["updatedAt"] = old_epoch
        return cur, None

    await backend.mutate_document("dagrun/lin", run_key, _age)
    # a second, still-active run: trigger only, never driven.
    run_key2 = (await cron._dag.trigger("lin"))["runKey"]
    await _drain_pending(cron)
    cron.cron_dags.clear()  # the dag is removed from config
    now = _utcnow()
    await backend.append_record(
        "manifests/old-host",
        {
            "jobSetId": "v1:old",
            "host": "old-host",
            "jobs": [],
            "at": (now - datetime.timedelta(seconds=7200)).isoformat(),
        },
    )
    await backend.append_record(
        "manifests/other-host",
        {
            "jobSetId": "v1:other",
            "host": "other-host",
            "jobs": [],
            "scopes": [],
            "dags": [],
            "at": now.isoformat(),
        },
    )
    cron._state_gc_grace = 3600.0
    await cron._collect_state_garbage()
    docs = await backend.list_documents("dagrun/lin")
    assert [b["runKey"] for b in docs] == [run_key2]
    assert await backend.list_records("artifacts/" + scope) == []
    assert await backend.get_blob(rec["sha256"]) is None


async def test_monitored_task_resources_land_in_run_record(tmp_path, dag_cron):
    # a finished DAG task's sampled usage (RunningJob.resource_usage) must be
    # recorded on its task record in the dag_run document and ride the run
    # API (get_run returns the raw document, which _web_dag_run serves).
    from cronstable.resources import ResourceUsage

    yaml = (
        "dags:\n  - name: mon\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "        monitorResources: true\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "mon", "a", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("mon"))["runKey"]
    await _drain_pending(cron)
    if not any(cron.running_jobs.values()):
        await cron._dag.advance_one(("mon", run_key))
        await _drain_pending(cron)
    rjs = [rj for jobs in cron.running_jobs.values() for rj in jobs]
    assert len(rjs) == 1
    rj = rjs[0]
    await rj.wait()
    # the run is far too short for the sampler to capture anything
    # reliably, so stand in for the ResourceMonitor: inject the finished
    # usage it would have produced (wait() has already finalised the real
    # monitor) and route the completion through the real reaper path.
    usage = ResourceUsage(2.0, 1.0, 2048, 5)
    rj.resource_usage = usage
    await cron._handle_finished_job(rj)
    await _drain_pending(cron)
    body = await _drive(cron, "mon", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["a"]["resources"] == usage.to_dict()
    # and the tolerant parser round-trips what was stored
    stored = body["tasks"]["a"]["resources"]
    assert ResourceUsage.from_dict(stored) == usage
    # an uncapped task carries no limits record
    assert "limits" not in body["tasks"]["a"]


async def test_capped_task_limits_land_in_run_record(tmp_path, dag_cron):
    # a finished task's RunningJob.limits_record rides the completion into
    # its task record, the way verification does.
    from cronstable.limits import LimitsRecord

    yaml = (
        "dags:\n  - name: cap\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: b\n        command: 'x'\n"
        "        dependsOn:\n          - a\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "cap", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "cap", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("cap"))["runKey"]
    await _drain_pending(cron)
    if not any(cron.running_jobs.values()):
        await cron._dag.advance_one(("cap", run_key))
        await _drain_pending(cron)
    (rj,) = [rj for jobs in cron.running_jobs.values() for rj in jobs]
    await rj.wait()
    # the template is uncapped (no real manager); stand in for the record
    # RunningJob would have built
    record = LimitsRecord(
        cpu=None,
        memory_bytes=64 * 1024 * 1024,
        processes=None,
        required=False,
        enforced=True,
        mechanism="cgroup-v2",
        unenforced=(),
        reason=None,
        peak_memory_bytes=1024,
    )
    rj.limits_record = record
    await cron._handle_finished_job(rj)
    await _drain_pending(cron)
    body = await _drive(cron, "cap", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["a"]["limits"] == record.to_dict()
    assert LimitsRecord.from_dict(body["tasks"]["a"]["limits"]) == record
    assert "limits" not in body["tasks"]["b"]


# --------------------------------------------------------------------------
# Advance-pass RMW economy: batched pid stamping, single-RMW quiescence
# --------------------------------------------------------------------------


def _wait_for_flag_script(flag):
    """A bounded wait-for-file command body (so a failed test cannot leak
    an immortal subprocess)."""
    return (
        "import os,sys,time\n"
        "for _ in range(600):\n"
        "    if os.path.exists(r'{}'): sys.exit(0)\n"
        "    time.sleep(0.05)\n"
        "sys.exit(1)"
    ).format(flag)


async def test_launch_batch_stamps_pids_in_one_rmw(tmp_path, dag_cron):
    # regression (performance): the launch loop used to run one full
    # document RMW PER launched task just to record its pid; the whole
    # batch must now land through a single set_task_pids RMW, with every
    # pid actually recorded.
    yaml = (
        "dags:\n  - name: par\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: b\n        command: 'x'\n"
        "      - id: c\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    flag = tmp_path / "go"
    script = _wait_for_flag_script(flag)
    for tid in ("a", "b", "c"):
        _set_cmd(cron, "par", tid, [_PY, "-c", script])
    stamped = []
    orig = cron._dag._set_pids

    async def spy(ref, stamps):
        stamped.append(list(stamps))
        await orig(ref, stamps)

    cron._dag._set_pids = spy
    run_key = (await cron._dag.trigger("par"))["runKey"]
    await _drain_pending(cron)
    # one batched write covered all three launches
    assert len(stamped) == 1
    assert {s[0] for s in stamped[0]} == {"a", "b", "c"}
    body = await cron._dag.get_run("par", run_key)
    for tid in ("a", "b", "c"):
        entry = body["tasks"][tid]
        assert entry["state"] == dag.RUNNING
        assert entry["proc"] == cron._proc_token
        assert isinstance(entry["pid"], int)
    cron._dag._set_pids = orig
    flag.write_text("go")
    body = await _drive(cron, "par", run_key)
    assert body["state"] == dag.SUCCESS


async def test_quiescent_advance_is_single_kept_rmw(tmp_path, dag_cron):
    # regression (performance): an advance of a quiescent run (its one task
    # in flight under our own proc token) used to pay a reconcile RMW plus
    # a claim RMW; the combined transform must make it ONE RMW that keeps
    # the document (no rewrite, updatedAt untouched).
    yaml = (
        "dags:\n  - name: q1\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    flag = tmp_path / "go"
    _set_cmd(cron, "q1", "a", [_PY, "-c", _wait_for_flag_script(flag)])
    run_key = (await cron._dag.trigger("q1"))["runKey"]
    await _drain_pending(cron)
    ref = ("q1", run_key)
    before = await cron._dag.get_run("q1", run_key)
    assert before["tasks"]["a"]["state"] == dag.RUNNING
    calls = []
    orig = cron._dag._mutate

    async def counting(dag_name, key, transform):
        calls.append((dag_name, key))
        return await orig(dag_name, key, transform)

    cron._dag._mutate = counting
    await cron._dag.advance_one(ref)
    cron._dag._mutate = orig
    assert calls == [ref]  # the whole advance was one document RMW
    after = await cron._dag.get_run("q1", run_key)
    assert after["updatedAt"] == before["updatedAt"]  # kept, not rewritten
    assert after["tasks"]["a"]["state"] == dag.RUNNING
    assert cron._dag._wake[ref] > dagrun._now()  # wake floor scheduled
    flag.write_text("go")
    body = await _drive(cron, "q1", run_key)
    assert body["state"] == dag.SUCCESS


async def test_expansion_advance_falls_back_to_two_rmws(tmp_path, dag_cron):
    # the combined transform cannot read XCom, so an advance that finds a
    # mapped task awaiting expansion must flag it and run the classic
    # pre-read + plan_and_claim RMW as a second step, then expand exactly
    # as before.
    yaml = (
        "dags:\n  - name: fb\n    tasks:\n"
        "      - id: gen\n        command: 'x'\n"
        "      - id: work\n        command: 'x'\n        dependsOn:\n"
        "          - gen\n        expand:\n"
        "          fromTask: gen\n          key: items\n"
    )
    cron = await dag_cron(yaml)
    items_file = tmp_path / "items.json"
    items_file.write_text('["only"]')
    _set_cmd(
        cron,
        "fb",
        "gen",
        [
            _PY,
            "-m",
            "cronstable",
            "xcom",
            "push",
            "--key",
            "items",
            str(items_file),
        ],
    )
    _set_cmd(cron, "fb", "work", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("fb"))["runKey"]
    ref = ("fb", run_key)
    # let gen finish and its completion land, WITHOUT the follow-up
    # advance observing it yet
    await _reap_running(cron)
    # cancel the completion's spawned auto-advance (it has not started:
    # _reap_running never yields after creating it) so the counted
    # advance below is the only one and burst coalescing cannot skew
    # the RMW tally
    pend = [t for t in list(cron._pending_state_writes) if not t.done()]
    for t in pend:
        t.cancel()
    await asyncio.gather(*pend, return_exceptions=True)
    body = await cron._dag.get_run("fb", run_key)
    assert body["tasks"]["gen"]["state"] == dag.SUCCESS
    calls = []
    orig = cron._dag._mutate

    async def counting(dag_name, key, transform):
        calls.append((dag_name, key))
        return await orig(dag_name, key, transform)

    cron._dag._mutate = counting
    await cron._dag.advance_one(ref)
    cron._dag._mutate = orig
    body = await cron._dag.get_run("fb", run_key)
    assert body["mapped"]["work"]["items"] == ["only"]
    assert body["tasks"]["work#0"]["state"] == dag.RUNNING
    # combined RMW (flagged expansions) + claim RMW + batched pid RMW
    assert [c for c in calls if c == ref] == [ref, ref, ref]
    body = await _drive(cron, "fb", run_key)
    assert body["state"] == dag.SUCCESS, _states(body)


async def test_combined_advance_reconciles_crashed_task_inline(
    tmp_path, dag_cron
):
    # a crashed foreign claim must be recovered AND re-claimed by the one
    # combined RMW (the old flow needed the reconcile RMW plus the claim
    # RMW to do the same).
    yaml = (
        "dags:\n  - name: rc\n    tasks:\n"
        "      - id: a\n        command: 'x'\n        retries: 1\n"
    )
    cron = await dag_cron(yaml)
    flag = tmp_path / "go"
    _set_cmd(cron, "rc", "a", [_PY, "-c", _wait_for_flag_script(flag)])
    run_key = (await cron._dag.trigger("rc"))["runKey"]
    ref = ("rc", run_key)
    await _drain_pending(cron)

    # a prior daemon's claim: foreign proc token, dead pid, our host
    def _crash(body):
        entry = body["tasks"]["a"]
        entry["proc"] = "dead-daemon#deadbeef"
        entry["pid"] = 2147480000
        entry["host"] = cron._state_host
        return body, None

    ns = dag.DAG_RUN_NS_PREFIX + "rc"
    await cron.state_backend.mutate_document(ns, run_key, _crash)
    await cron._dag.advance_one(ref)
    body = await cron._dag.get_run("rc", run_key)
    entry = body["tasks"]["a"]
    assert entry["state"] == dag.RUNNING
    assert entry["proc"] == cron._proc_token  # re-claimed here
    assert entry["attempt"] == 1  # the crashed attempt was consumed
    flag.write_text("go")
    body = await _drive(cron, "rc", run_key)
    assert body["state"] == dag.SUCCESS


@pytest.mark.parametrize("owned", [True, False])
@pytest.mark.parametrize("pid, attempt", [(os.getpid, 1), (os.getppid, 0)])
async def test_crashed_task_whose_pid_is_in_use(dag_cron, pid, attempt, owned):
    # a restarted container can give the daemon or its jobs the task's pid
    yaml = (
        "dags:\n  - name: up\n    tasks:\n"
        "      - id: a\n        command: 'x'\n        retries: 1\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "up", "a", [_PY, "-c", "pass"])
    dagcfg, ref = cron.cron_dags["up"], ("up", "manual-crashed")
    await cron._dag._create_doc(dagcfg, ref[1], None, "manual")
    if owned:
        assert await cron._dag._try_own(dagcfg, ref, advance=False)

    def _crash(body):
        body["tasks"]["a"].update(
            state=dag.RUNNING,
            proc="dead-daemon#deadbeef",
            pid=pid(),
            host=cron._state_host,
        )
        return body, None

    ns = dag.DAG_RUN_NS_PREFIX + "up"
    await cron.state_backend.mutate_document(ns, ref[1], _crash)
    if owned:
        await cron._dag.advance_one(ref)
    else:
        assert await cron._dag._try_own(dagcfg, ref, advance=False)
    body = await cron._dag.get_run(*ref)
    assert body["tasks"]["a"]["attempt"] == attempt


async def test_failed_batch_pid_write_does_not_fail_tasks(tmp_path, dag_cron):
    # the batched pid stamp stays best-effort, like the old per-task write:
    # a store hiccup on it must neither abort the advance nor fail the
    # already-running tasks (the claim-time proc token protects them).
    yaml = (
        "dags:\n  - name: bp\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    flag = tmp_path / "go"
    _set_cmd(cron, "bp", "a", [_PY, "-c", _wait_for_flag_script(flag)])

    async def broken(ref, stamps):
        raise RuntimeError("store on fire")

    orig = cron._dag._set_pids
    cron._dag._set_pids = broken
    run_key = (await cron._dag.trigger("bp"))["runKey"]
    await _drain_pending(cron)
    body = await cron._dag.get_run("bp", run_key)
    entry = body["tasks"]["a"]
    assert entry["state"] == dag.RUNNING  # launched despite the failure
    assert entry["proc"] == cron._proc_token  # still owned/protected
    assert entry["pid"] is None  # only the optimisation was lost
    cron._dag._set_pids = orig
    flag.write_text("go")
    body = await _drive(cron, "bp", run_key)
    assert body["state"] == dag.SUCCESS


async def test_one_launch_failure_does_not_skip_the_batch(tmp_path, dag_cron):
    # one task's launch blowing up must fail exactly that task (exit 127)
    # while the rest of the claimed batch still launches, and its pid still
    # lands through the batched stamp.
    yaml = (
        "dags:\n  - name: lf\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: b\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "lf", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lf", "b", [_PY, "-c", "pass"])
    orig = cron._dag._launch_task

    async def flaky(dagcfg, ref, run_id, intent, *rest):
        if intent.task_id == "a":
            raise RuntimeError("boom")
        return await orig(dagcfg, ref, run_id, intent, *rest)

    cron._dag._launch_task = flaky
    run_key = (await cron._dag.trigger("lf"))["runKey"]
    await _drain_pending(cron)
    body = await cron._dag.get_run("lf", run_key)
    assert body["tasks"]["a"]["state"] == dag.FAILED
    assert body["tasks"]["a"]["exitCode"] == 127
    # the one never-started vocabulary, shared with the start()-blew-up
    # path (test_subprocess_start_failure_fails_task_cleanly below);
    # this arm used to say "launch error" while that one said
    # "launch failed" for the same operator-visible situation.
    assert body["tasks"]["a"]["failReason"] == "launch failed"
    # b was still launched (and its pid recorded) despite a's failure
    assert body["tasks"]["b"]["state"] in (dag.RUNNING, dag.SUCCESS)
    cron._dag._launch_task = orig
    body = await _drive(cron, "lf", run_key)
    assert body["state"] == dag.FAILED
    assert body["tasks"]["b"]["state"] == dag.SUCCESS


async def test_subprocess_start_failure_fails_task_cleanly(
    tmp_path, monkeypatch, dag_cron
):
    # a launch whose start() blows up is failed explicitly with exit 127 by
    # the launch path itself, contributes NO pid stamp to the batch, and the
    # run still terminalises.
    from cronstable.job import RunningJob

    yaml = (
        "dags:\n  - name: sf\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "sf", "a", [_PY, "-c", "pass"])

    async def boom(self):
        raise RuntimeError("start blew up")

    monkeypatch.setattr(RunningJob, "start", boom)
    run_key = (await cron._dag.trigger("sf"))["runKey"]
    monkeypatch.undo()
    await _drain_pending(cron)
    body = await _drive(cron, "sf", run_key)
    assert body["state"] == dag.FAILED
    entry = body["tasks"]["a"]
    assert entry["state"] == dag.FAILED
    assert entry["exitCode"] == 127
    assert entry["failReason"] == "launch failed"
    assert entry["pid"] is None


async def test_cancelled_launch_is_not_recorded_as_task_failure(
    tmp_path, monkeypatch, dag_cron
):
    # A CancelledError out of the launch (shutdown/restart while queued
    # behind the daemon-wide spawn gate) is NOT a launch failure: the task
    # never started, so recording FAILED exit 127 would persist a wrong
    # terminal state and burn a retry attempt, and swallowing the cancel
    # would let the launch loop keep launching the rest of the batch
    # mid-shutdown.  The launch path must clean up and re-raise, like
    # maybe_launch_job.
    from cronstable.job import RunningJob

    yaml = (
        "dags:\n  - name: cl\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "cl", "a", [_PY, "-c", "pass"])

    async def cancelled(self):
        raise asyncio.CancelledError()

    monkeypatch.setattr(RunningJob, "start", cancelled)
    run_key = None
    try:
        run_key = (await cron._dag.trigger("cl"))["runKey"]
    except asyncio.CancelledError:
        pass  # propagated out of an inline advance: the fix working
    monkeypatch.undo()
    await _drain_pending(cron)
    if run_key is None:
        keys = list((await cron._dag.list_runs("cl", limit=10)) or [])
        assert keys
        run_key = keys[0]["runKey"]
    body = await cron._dag.get_run("cl", run_key)
    entry = (body or {}).get("tasks", {}).get("a", {})
    assert entry.get("failReason") != "launch failed"
    assert entry.get("state") != dag.FAILED
    assert (body or {}).get("state") != dag.FAILED


async def test_cancelled_launch_drops_its_registry_key_and_is_relaunched(
    tmp_path, monkeypatch, dag_cron
):
    # A launch cancelled before its subprocess exists (a state-section
    # reload while it waits behind the spawn gate) leaves the claim RUNNING
    # under our token with nothing launched, the shape of a lost claim; its
    # registry key goes with the cancel, so the next advance releases and
    # re-claims it with no attempt spent.
    from cronstable.job import RunningJob

    yaml = (
        "dags:\n  - name: cl\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "cl", "a", [_PY, "-c", "pass"])

    async def cancelled(self):
        raise asyncio.CancelledError()

    monkeypatch.setattr(RunningJob, "start", cancelled)
    run_key = None
    try:
        run_key = (await cron._dag.trigger("cl"))["runKey"]
    except asyncio.CancelledError:
        pass
    monkeypatch.undo()
    await _drain_pending(cron)
    if run_key is None:
        keys = list((await cron._dag.list_runs("cl", limit=10)) or [])
        run_key = keys[0]["runKey"]
    ref = ("cl", run_key)
    body = await cron._dag.get_run("cl", run_key)
    assert body["tasks"]["a"]["state"] == dag.RUNNING
    assert body["tasks"]["a"]["proc"] == cron._proc_token
    assert ref not in cron._dag._launched  # the key went with the cancel
    await cron._dag.advance_one(ref)
    await _drain_pending(cron)
    assert ("a", 0, 0) in cron._dag._launched[ref]
    body = await _drive(cron, "cl", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["a"]["attempt"] == 0


async def test_cancel_after_the_spawn_keeps_the_registry_key(
    tmp_path, monkeypatch, dag_cron
):
    # a cancel that lands once the subprocess exists is a live launch: its
    # key stays, so the next advance leaves the claim alone
    from cronstable.job import RunningJob

    yaml = (
        "dags:\n  - name: cl\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "cl", "a", [_PY, "-c", "pass"])
    real_start = RunningJob.start
    spawned = []

    async def spawned_then_cancelled(self):
        await real_start(self)
        spawned.append(self)
        raise asyncio.CancelledError()

    monkeypatch.setattr(RunningJob, "start", spawned_then_cancelled)
    run_key = None
    try:
        run_key = (await cron._dag.trigger("cl"))["runKey"]
    except asyncio.CancelledError:
        pass
    monkeypatch.undo()
    await _drain_pending(cron)
    if run_key is None:
        keys = list((await cron._dag.list_runs("cl", limit=10)) or [])
        run_key = keys[0]["runKey"]
    assert ("a", 0, 0) in cron._dag._launched[("cl", run_key)]
    (rj,) = spawned
    await rj.wait()


_CAPPED_POOLED = """
pools:
  database:
    slots: 1
dags:
  - name: cl
    tasks:
      - id: a
        command: 'x'
        pool: database
        resourceLimits:
          cpu: 1
"""


async def test_a_start_discarded_during_its_attach_is_released(
    tmp_path, monkeypatch, dag_cron
):
    # A capped start cancelled during its limits attach kills its child
    # (start_discarded): the launch never happened.  Its pool slot goes
    # back and its registry key with it, so the next advance re-claims the
    # task with no attempt spent.
    import os
    import signal
    import threading

    from cronstable import limits
    from cronstable.job import RunningJob
    from tests.test_job import _FakeLimitsBackend

    backend = _FakeLimitsBackend()
    monkeypatch.setattr(limits, "_MANAGER", limits.LimitsManager(backend))
    entered = threading.Event()
    gate = threading.Event()
    real_create = backend.create

    def create(caps, name):
        container = real_create(caps, name)
        attach = container.attach

        def blocking_attach(pid, *, required):
            container.pid = pid
            entered.set()
            assert gate.wait(10)
            return attach(pid, required=required)

        def kill():
            container.calls.append(("kill",))
            os.kill(
                container.pid,
                signal.SIGTERM if sys.platform == "win32" else signal.SIGKILL,
            )
            return True

        container.attach = blocking_attach
        container.kill = kill
        return container

    backend.create = create
    cron = await dag_cron(_CAPPED_POOLED)
    monkeypatch.setattr(cron._pools, "service", lambda: None)
    _set_cmd(cron, "cl", "a", [_PY, "-c", "import time; time.sleep(30)"])
    real_start = RunningJob.start
    launches = []

    async def start(self):
        launches.append((self, asyncio.current_task()))
        await real_start(self)

    run_key = None
    with monkeypatch.context() as patch:
        patch.setattr(RunningJob, "start", start)
        trigger = asyncio.ensure_future(cron._dag.trigger("cl"))
        try:
            assert await asyncio.to_thread(entered.wait, 10)
            ((running, launching),) = launches
            launching.cancel()
        finally:
            gate.set()
        try:
            run_key = (await trigger)["runKey"]
        except asyncio.CancelledError:
            pass  # the launch ran inline in the trigger
        await _drain_pending(cron)
    if run_key is None:
        keys = list((await cron._dag.list_runs("cl", limit=10)) or [])
        run_key = keys[0]["runKey"]
    ref = ("cl", run_key)
    assert running.start_discarded
    # a 30 s sleeper: it exits this soon only because it was killed
    await asyncio.wait_for(running.proc.wait(), 10)
    assert backend.container.calls[-2:] == [("kill",), ("abort",)]
    body = await cron._dag.get_run("cl", run_key)
    assert body["tasks"]["a"]["state"] == dag.RUNNING
    assert body["tasks"]["a"]["proc"] == cron._proc_token
    assert ref not in cron._dag._launched
    assert not cron._pools.held
    (entry,) = (await cron._pools.snapshot())[0]["entries"]
    assert (entry["state"], entry["reason"]) == (
        "queued",
        "launch interrupted",
    )
    _set_cmd(cron, "cl", "a", [_PY, "-c", "pass"])
    await cron._dag.advance_one(ref)
    await _drain_pending(cron)
    assert ("a", 0, 0) in cron._dag._launched[ref]
    body = await _drive(cron, "cl", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["tasks"]["a"]["attempt"] == 0


async def test_adopt_scan_prunes_the_registry_of_runs_finished_elsewhere(
    tmp_path, dag_cron
):
    # a run this node launched tasks for and never advanced again (its
    # lease lapsed and a peer finished it) keeps no registry entry once the
    # adopt scan sees the store show it terminal, on the full pass and the
    # keys-only pass alike; the GC's own delete drops it too
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS
    ref = ("lin", run_key)
    d = cron._dag
    assert ref not in d._launched
    d._launched[ref] = {("a", 0, 0)}  # as if a peer finished the run
    d._next_full_adopt = 0.0  # the full pass
    await d._adopt_orphans()
    assert ref not in d._launched
    d._launched[ref] = {("a", 0, 0)}
    d._next_full_adopt = float("inf")  # the keys-only pass
    await d._adopt_orphans()
    assert ref not in d._launched
    d._launched[ref] = {("a", 0, 0)}
    await _delete_one(
        cron, "lin", run_key, body.get("runId"), body.get("createdAt")
    )
    assert ref not in d._launched


async def test_advance_of_missing_document_releases_ownership(
    tmp_path, dag_cron
):
    # the combined RMW observing NO document (a GC'd or never-created run)
    # must release the ref, exactly like the old reconcile step did.
    cron = await dag_cron(_LINEAR)
    ref = ("lin", "manual-ghost")
    cron._dag._owned[ref] = Lease(
        "dagadvance/lin/manual-ghost", "h#1", 1, 9e18
    )
    cron._dag._locks.setdefault(ref, asyncio.Lock())
    await cron._dag.advance_one(ref)
    assert ref not in cron._dag._owned


# ===========================================================================
# Scheduler internals: catch-up replay, lease upkeep, orphan adoption,
# XCom fan-out reads, and the degraded-store guards.
# ===========================================================================

_HOURLY = (
    "dags:\n  - name: cu\n    schedule: '0 * * * *'\n"
    "    onMissed: run-all\n    tasks:\n"
    "      - id: a\n        command: 'x'\n"
    "  - name: cu1\n    schedule: '0 * * * *'\n"
    "    onMissed: run-once\n    tasks:\n"
    "      - id: a\n        command: 'x'\n"
)


def test_jitter_bounds():
    assert dagrun._jitter(0) == 0.0
    assert dagrun._jitter(-1) == 0.0
    assert 0.0 <= dagrun._jitter(5.0) <= 5.0


async def test_scheduler_tolerates_missing_backend():
    # a Cron without a state section still builds the DAG scheduler; every
    # store-touching entry point must degrade, not crash
    cron = Cron(None, config_yaml=_LINEAR)
    assert await cron._dag._read("lin", "k") is None
    await cron._dag._adopt_orphans()
    assert await cron._dag._read_xcom_list("rid", "lin", "a", "k") is None


async def test_catch_up_replays_missed_slots(tmp_path, dag_cron):
    cron = await dag_cron(_HOURLY)
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    for name, expected_kinds in (
        ("cu", 3),  # run-all: 01:00, 02:00 and 03:00 all replayed
        ("cu1", 1),  # run-once: only the newest missed slot
    ):
        dagcfg = cron.cron_dags[name]
        await cron._dag._create_run(dagcfg, base, "scheduled")
        await cron._dag._catch_up(dagcfg, now_dt)
        runs = await cron._dag.list_runs(name, limit=10)
        kinds = [r["kind"] for r in runs]
        assert kinds.count("catchup") == expected_kinds, name


async def test_catch_up_honours_starting_deadline(tmp_path, dag_cron):
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    sched = dagcfg.schedule_job
    sched.startingDeadlineSeconds = 3600.0
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    await cron._dag._catch_up(dagcfg, now_dt)
    runs = await cron._dag.list_runs("cu", limit=10)
    # only 03:00 is younger than the 1h deadline window
    assert [r["kind"] for r in runs].count("catchup") == 1


async def test_catch_up_cap_truncation_is_loud(
    tmp_path, monkeypatch, caplog, dag_cron
):
    # DAG_MAX_CATCHUP truncating a run-all replay used to be silent, while
    # the job engine's twin cap (cron.MAX_CATCHUP_OCCURRENCES) warns and
    # names the escape hatches; dropping a dag's owed runs must be exactly
    # as loud.
    cron = await dag_cron(_HOURLY)
    monkeypatch.setattr(dagrun, "DAG_MAX_CATCHUP", 2)
    dagcfg = cron.cron_dags["cu"]
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    with caplog.at_level(logging.WARNING, logger="cronstable.dagrun"):
        await cron._dag._catch_up(dagcfg, now_dt)
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 2
    warned = [
        r for r in caplog.records if "missed at least 2 runs" in r.getMessage()
    ]
    assert warned, "the truncated replay must warn"
    # run-once coalesces by design: one launch is the contract, so the
    # cap dropping the older slots is not a truncation worth warning on.
    caplog.clear()
    dagcfg1 = cron.cron_dags["cu1"]
    await cron._dag._create_run(dagcfg1, base, "scheduled")
    with caplog.at_level(logging.WARNING, logger="cronstable.dagrun"):
        await cron._dag._catch_up(dagcfg1, now_dt)
    assert not [
        r for r in caplog.records if "missed at least" in r.getMessage()
    ]


async def test_catch_up_applies_the_dag_jitter_offset(
    tmp_path, monkeypatch, dag_cron
):
    # catchupJitterSeconds is accepted and validated on dag schedules
    # (config copies it onto the synthetic schedule job), but the DAG
    # engine used to fire every replayed run inline, jitter or not.  The
    # replay now defers onto a spawned task by the same deterministic
    # per-name offset the job engine uses (Cron._catchup_offset).
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    dagcfg.schedule_job.catchupJitterSeconds = 300
    seen = []
    real_offset = Cron._catchup_offset

    def spy_offset(name, jitter):
        seen.append((name, jitter, real_offset(name, jitter)))
        return 0.01  # keep the test fast; the real spread is pinned below

    monkeypatch.setattr(Cron, "_catchup_offset", staticmethod(spy_offset))
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    await cron._dag._catch_up(dagcfg, now_dt)
    # deferred onto a spawned task: nothing replayed inline
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 0
    assert cron._dag._catchup_tasks
    await asyncio.gather(*cron._dag._catchup_tasks)
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 3
    # the offset came from the shared deterministic spread, fed with
    # the dag's own name and configured jitter
    assert seen == [("cu", 300, real_offset("cu", 300))]
    assert 0.0 <= seen[0][2] < 300.0


async def test_deferred_catch_up_skips_a_dag_removed_meanwhile(
    tmp_path, monkeypatch, dag_cron
):
    # a reload can remove (or disable) the dag while its jitter offset
    # elapses; the deferred replay must then write nothing.
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    dagcfg.schedule_job.catchupJitterSeconds = 300
    monkeypatch.setattr(
        Cron, "_catchup_offset", staticmethod(lambda name, jitter: 0.01)
    )
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    await cron._dag._catch_up(dagcfg, now_dt)
    del cron.cron_dags["cu"]  # as a reload dropping the dag would
    await asyncio.gather(*cron._dag._catchup_tasks)
    cron.cron_dags["cu"] = dagcfg  # restore so list_runs resolves
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 0


async def test_deferred_catch_up_aborts_when_the_daemon_is_stopping(
    tmp_path, monkeypatch, dag_cron
):
    # The sleeper used to hold a bare asyncio.sleep, so a jitter window
    # elapsing during a graceful stop created the whole backfill (and
    # forked its task subprocesses) mid-shutdown, after the reaper had
    # already been told to wind down. It now waits on the stop event, so
    # setting the event both wakes it AT ONCE and makes it write nothing;
    # the checkpoint stays open so the next boot resumes the owed slots.
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    dagcfg.schedule_job.catchupJitterSeconds = 300
    # a long offset: only the stop event can end this sleep in time
    monkeypatch.setattr(
        Cron, "_catchup_offset", staticmethod(lambda name, jitter: 3600.0)
    )
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    await cron._dag._catch_up(dagcfg, now_dt)
    assert cron._dag._catchup_tasks  # a sleeper is parked
    cron._stop_event.set()
    # with the old bare sleep this waits out the full hour
    await asyncio.wait_for(
        asyncio.gather(*cron._dag._catchup_tasks), timeout=5
    )
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 0


async def test_deferred_catch_up_replays_the_reloaded_dag(
    tmp_path, monkeypatch, dag_cron
):
    # A reload during the jitter offset can rewrite the graph as well as
    # remove the dag. The replay re-reads the dag after the sleep and
    # materialises runs from THAT object, so it cannot seed runs against a
    # spec the daemon no longer has. The missed instants still come from the
    # original computation: that is the schedule that was actually missed.
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    dagcfg.schedule_job.catchupJitterSeconds = 300
    monkeypatch.setattr(
        Cron, "_catchup_offset", staticmethod(lambda name, jitter: 0.01)
    )
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    await cron._dag._catch_up(dagcfg, now_dt)

    seen = []
    real_create = cron._dag._create_run

    async def spy_create(cfg, when, kind):
        seen.append(cfg)
        return await real_create(cfg, when, kind)

    monkeypatch.setattr(cron._dag, "_create_run", spy_create)
    # as a reload swapping the definition would
    replacement = copy.copy(dagcfg)  # a distinct object, same definition
    cron.cron_dags["cu"] = replacement
    await asyncio.gather(*cron._dag._catchup_tasks)

    assert seen  # the replay did run
    assert all(cfg is replacement for cfg in seen)
    assert not any(cfg is dagcfg for cfg in seen)
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 3


async def test_deferred_catch_up_checkpoint_survives_a_restart(
    tmp_path, monkeypatch, dag_cron
):
    # The replay targets live only in task memory across the jitter sleep
    # while the scheduled path keeps landing NEWER run documents.  A restart
    # mid-sleep used to recompute "nothing missed" from the advanced
    # document watermark and silently lose the whole backfill; the open
    # checkpoint (written BEFORE the sleeper spawns, like the job engine's)
    # now pins the owed watermark durably, and the next boot's catch-up
    # hoists back to it.
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    dagcfg.schedule_job.catchupJitterSeconds = 300
    monkeypatch.setattr(
        Cron,
        "_catchup_offset",
        staticmethod(lambda name, jitter: 3600.0 if jitter else 0.0),
    )
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    with monkeypatch.context() as patch:
        # the store refuses the checkpoint, and the next pass writes it
        patch.setattr(cron.state_backend, "append_record", _refuse)
        await cron._dag._catch_up(dagcfg, now_dt)
    await cron._dag._catch_up(dagcfg, now_dt)
    # the intent is durable before the sleeper has done anything
    assert await cron._dag._pending_catchup_watermark("cu") is not None
    # the restart: the sleeper dies mid-jitter...
    for task in list(cron._dag._catchup_tasks):
        task.cancel()
    await asyncio.gather(*cron._dag._catchup_tasks, return_exceptions=True)
    cron._dag._catchup_tasks.clear()
    cron._dag._replays.clear()
    # ...and a scheduled fire leapfrogs the un-replayed slots, advancing
    # the document-derived watermark past them
    leap = datetime.datetime(2026, 1, 1, 4, 0, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, leap, "scheduled")
    # next boot, no jitter: the recompute must resume from the
    # checkpoint, not trust the leapfrogged document watermark
    dagcfg.schedule_job.catchupJitterSeconds = 0
    await cron._dag._catch_up(
        dagcfg, datetime.datetime(2026, 1, 1, 4, 30, tzinfo=_UTC)
    )
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 3
    # the resumed cycle closed its checkpoint: nothing left to resume
    assert await cron._dag._pending_catchup_watermark("cu") is None


async def test_deferred_catch_up_closes_its_checkpoint(
    tmp_path, monkeypatch, dag_cron
):
    # a replay that runs to completion must close the cycle it opened, or
    # every later boot would re-walk (and re-dedup) the same slots forever.
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    dagcfg.schedule_job.catchupJitterSeconds = 300
    monkeypatch.setattr(
        Cron, "_catchup_offset", staticmethod(lambda name, jitter: 0.01)
    )
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    with monkeypatch.context() as patch:
        # one that fails leaves the cycle to the next search
        refuse = AsyncMock(side_effect=OSError)
        patch.setattr(cron._dag, "_create_run", refuse)
        await cron._dag._catch_up(dagcfg, now_dt)
        await asyncio.gather(*cron._dag._catchup_tasks)
    assert await cron._dag._pending_catchup_watermark("cu") is not None
    await cron._dag._catch_up(dagcfg, now_dt)
    await asyncio.gather(*cron._dag._catchup_tasks)
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 3
    assert await cron._dag._pending_catchup_watermark("cu") is None


async def test_deferred_catch_up_honours_onmissed_flipped_to_skip(
    tmp_path, monkeypatch, dag_cron
):
    # a reload can flip onMissed to "skip" (the operator saying "do not
    # backfill") while the jitter elapses; the old revalidation checked only
    # removed/disabled, so the replay fired anyway.  The job twin has always
    # dropped here (Cron._run_catch_up); the dag replay must too.
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    dagcfg.schedule_job.catchupJitterSeconds = 300
    monkeypatch.setattr(
        Cron, "_catchup_offset", staticmethod(lambda name, jitter: 0.01)
    )
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    await cron._dag._catch_up(dagcfg, now_dt)
    dagcfg.schedule_job.onMissed = "skip"  # as a reload edit would
    await asyncio.gather(*cron._dag._catchup_tasks)
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 0


async def test_catch_up_without_prior_run_is_noop(tmp_path, dag_cron):
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    await cron._dag._catch_up(
        dagcfg, datetime.datetime(2026, 1, 1, tzinfo=_UTC)
    )
    assert await cron._dag.list_runs("cu", limit=10) == []


async def test_catch_up_ignores_a_manual_runs_logical_date(tmp_path, dag_cron):
    # A manual run records the logical date its caller chose, which says
    # nothing about the slots before it: the three hours the schedule
    # missed are owed.
    cron = await dag_cron(_HOURLY)
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    for name, owed in (("cu", 3), ("cu1", 1)):  # run-all, run-once
        dagcfg = cron.cron_dags[name]
        await cron._dag._create_run(dagcfg, base, "scheduled")
        await cron._dag.trigger(name, logical_date="2026-01-02T00:00:00Z")
        await cron._dag._catch_up(dagcfg, now_dt)
        runs = await cron._dag.list_runs(name, limit=10)
        assert [r["kind"] for r in runs].count("catchup") == owed, name


async def test_catch_up_does_not_start_from_a_manual_run(tmp_path, dag_cron):
    # the schedule has created no run, so it has missed none
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await cron._dag.trigger("cu", logical_date="2025-12-31T22:00:00Z")
    await cron._dag._catch_up(dagcfg, now_dt)
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs] == ["manual"]


async def test_boot_seed_replays_past_a_manual_run_dated_year_9999(
    tmp_path, caplog, dag_cron
):
    # The restart: a second scheduler seeds from the documents the first
    # one left on the store. No schedule arithmetic starts from the manual
    # run's date, so the last second of the calendar cannot overflow it.
    first = await dag_cron(_HOURLY)
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await first._dag._create_run(first.cron_dags["cu"], base, "scheduled")
    await first._dag.trigger("cu", logical_date="9999-12-31T23:59:59Z")
    second = await dag_cron(_HOURLY)
    with caplog.at_level(logging.ERROR, logger="cronstable.dagrun"):
        await second._dag._seed_dag(second.cron_dags["cu"], now_dt)
    assert "catch-up seed failed" not in caplog.text
    runs = await second._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 3


@pytest.mark.parametrize(
    ("expires_at", "seen", "launched"),
    [
        (0.0, None, True),
        (9e18, Lease("", "peer#1", 2, 9e18), False),  # its clock is ahead
        (9e18, Lease("", "h#1", 3, 9e18), False),
    ],
    ids=["unreadable", "peer", "fence"],
)
async def test_renew_loop_retries_then_drops_on_takeover(
    tmp_path, monkeypatch, dag_cron, expires_at, seen, launched
):
    cron = await dag_cron(_LINEAR)
    ref = ("lin", "rk1")
    first = Lease("dag-run/lin/rk1", "h#1", 1, dagrun._now() + 15)
    fresh = Lease("dag-run/lin/rk1", "h#1", 2, expires_at)
    cron._dag._owned[ref] = first
    # The store can't write the lease, but it is still ours, even after it
    # has expired. At the end, another node can have it.
    outcomes = [TimeoutError(), RuntimeError("blip")] + [None] * 3
    outcomes += [fresh, None, None]
    holders = [RuntimeError("blip"), None, first, fresh, seen]
    # At first, an edit's backend can't start. The previous one renews the
    # lease of a run that has a task here.
    if launched:
        cron._dag._launched[ref] = {("a", 0, 0): True}
    backends = [None] + [cron.state_backend] * (7 if launched else 8)
    monkeypatch.setattr(cron._dag, "_backend", lambda: backends.pop(0))

    def scripted(outcomes):
        async def answer(*args):
            outcome = outcomes.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome

        return answer

    monkeypatch.setattr(cron.state_backend, "renew_lease", scripted(outcomes))
    monkeypatch.setattr(cron.state_backend, "read_lease", scripted(holders))
    delays = _instant_sleep(monkeypatch)
    _slow_first_renewal(monkeypatch)
    await asyncio.wait_for(cron._dag._renew_loop(ref), 5)
    # the fresh lease was adopted on the way, then the takeover dropped it
    assert ref not in cron._dag._owned
    assert outcomes == holders == backends == []
    # It tries again before the lease expires, but a slow try slows it down.
    assert max(delays[0], delays[2]) <= 7.5 < delays[1] == 10


@pytest.mark.parametrize("outcome", [None, Lease("l", "h#1", 1, 9e18)])
async def test_a_late_renewal_changes_nothing(monkeypatch, dag_cron, outcome):
    cron = await dag_cron(_LINEAR)
    ref, fresh = ("lin", "rk1"), Lease("l", "h#1", 2, 9e18)

    async def renew(lease, ttl):
        cron._dag._owned[ref] = fresh
        return outcome

    monkeypatch.setattr(cron.state_backend, "renew_lease", renew)
    cron._dag._owned[ref] = Lease("l", "h#1", 1, 0.0)
    await cron._dag._renew(ref)
    assert cron._dag._owned[ref] is fresh


async def test_release_swallows_backend_errors(
    tmp_path, monkeypatch, dag_cron
):
    # Same name as a test in test_state_job_api.py, but not a duplicate:
    # DagCoordinator._release (dagrun.py) has its own swallow, separate
    # from JobLockManager._release_hold (jobapi.py). Keep both.
    cron = await dag_cron(_LINEAR)
    ref = ("lin", "rk1")
    cron._dag._owned[ref] = Lease("dag-run/lin/rk1", "h#1", 1, 9e18)

    async def broken(lease):
        raise RuntimeError("store on fire")

    monkeypatch.setattr(cron.state_backend, "release_lease", broken)
    await cron._dag._release(ref)
    assert ref not in cron._dag._owned


async def test_try_own_shortcuts_and_failures(tmp_path, monkeypatch, dag_cron):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    ref = ("lin", "rk1")
    # already owned: no store round-trip
    cron._dag._owned[ref] = Lease("dag-run/lin/rk1", "h#1", 1, 9e18)
    assert await cron._dag._try_own(dagcfg, ref) is True
    del cron._dag._owned[ref]

    async def denied(name, holder, ttl):
        return None  # a peer holds it

    monkeypatch.setattr(cron.state_backend, "acquire_lease", denied)
    assert await cron._dag._try_own(dagcfg, ref) is False

    async def hanging(name, holder, ttl):
        await asyncio.Event().wait()

    monkeypatch.setattr(cron.state_backend, "acquire_lease", hanging)
    monkeypatch.setattr(dagrun, "STATE_OP_TIMEOUT", 0.05)
    assert await cron._dag._try_own(dagcfg, ref) is False


async def test_advance_releases_run_of_removed_dag(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    ref = ("ghost", "rk1")
    cron._dag._owned[ref] = Lease("dag-run/ghost/rk1", "h#1", 1, 9e18)
    await cron._dag.advance_one(ref)
    assert ref not in cron._dag._owned


async def test_adopt_orphans_keys_pass_and_full_pass(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    done_key = (await cron._dag.trigger("lin"))["runKey"]
    await _drive(cron, "lin", done_key)  # terminal
    open_key = (await cron._dag.trigger("lin"))["runKey"]
    # simulate this daemon losing every hold (a restarted peer's view)
    for ref in list(cron._dag._owned):
        cron._dag._drop_owned(ref)
    backend = cron.state_backend
    dagcfg = cron.cron_dags["lin"]
    await cron._dag._adopt_one_dag(backend, "lin", dagcfg, full=False)
    assert ("lin", open_key) in cron._dag._owned
    assert done_key in cron._dag._terminal_run_keys["lin"]
    # a second keys-only pass skips both via the caches
    await cron._dag._adopt_one_dag(backend, "lin", dagcfg, full=False)
    # and the periodic full pass re-verifies from the bodies
    for ref in list(cron._dag._owned):
        cron._dag._drop_owned(ref)
    await cron._dag._adopt_one_dag(backend, "lin", dagcfg, full=True)
    assert ("lin", open_key) in cron._dag._owned


async def test_compute_wake_prefers_due_retry(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    spec = cron.cron_dags["lin"].spec
    now = 1000.0
    body = {
        "tasks": {
            "a": {"state": dag.UP_FOR_RETRY, "nextRetryAt": 1010.0},
            "b": {"state": dag.PENDING},
        }
    }
    assert cron._dag._compute_wake(spec, body, now) == 1010.0


# ===========================================================================
# XCom read-side helpers and list_dags run rollups: driven directly against a
# real backend (no task subprocesses, no scheduler loop). Run documents are
# minted with _create_doc and XCom records seeded through jobstate.artifact_*,
# then xcom_for_run / _read_xcom_list / the _bulk_rollup + _dag_run_rollup pair
# are called and their merged/aggregated results asserted.
# ===========================================================================

_XC_YAML = (
    "dags:\n  - name: xc\n    tasks:\n"
    "      - id: a\n        command: 'x'\n"
    "      - id: b\n        command: 'x'\n"
)


async def _mint_run(cron, run_key):
    """Create a bare (running) run document and return its runId."""
    dagcfg = cron.cron_dags["xc"]
    created = await cron._dag._create_doc(dagcfg, run_key, None, "manual")
    assert created
    body = await cron._dag.get_run("xc", run_key)
    return body["runId"]


# --------------------------------------------------------------------------
# xcom_for_run: assemble the dashboard's flat XCom list from the artifact store
# --------------------------------------------------------------------------


async def test_xcom_for_run_inlines_and_flags_values(tmp_path, dag_cron):
    cron = await dag_cron(_XC_YAML)
    run_id = await _mint_run(cron, "r1")
    scope = dag.xcom_scope("xc", str(run_id))
    await jobstate.artifact_put(cron.state_backend, scope, "a/small", b"hi")
    await jobstate.artifact_put(
        cron.state_backend, scope, "b/big", b"0123456789"
    )
    await jobstate.artifact_put(
        cron.state_backend, scope, "c/bin", b"\xff\xfe"
    )

    # max_value_bytes 4: "hi" inlines, the 10-byte value is oversize, and
    # the 2-byte non-UTF-8 value is fetched but flagged binary.
    res = await cron._dag.xcom_for_run("xc", "r1", max_value_bytes=4)
    assert res["dag"] == "xc"
    assert res["runKey"] == "r1"
    assert res["runId"] == run_id
    assert res["truncated"] is False

    by = {(e["taskkey"], e["key"]): e for e in res["entries"]}
    assert by[("a", "small")]["value"] == "hi"
    assert by[("a", "small")]["size"] == 2
    assert by[("b", "big")].get("oversize") is True
    assert "value" not in by[("b", "big")]
    assert by[("c", "bin")].get("binary") is True
    assert "value" not in by[("c", "bin")]
    # every entry carries the record's digest through
    assert all(e["sha256"] for e in res["entries"])


async def test_xcom_for_run_truncates_beyond_max_entries(tmp_path, dag_cron):
    cron = await dag_cron(_XC_YAML)
    run_id = await _mint_run(cron, "r1")
    scope = dag.xcom_scope("xc", str(run_id))
    for i in range(3):
        await jobstate.artifact_put(
            cron.state_backend, scope, "t/k{}".format(i), b"v"
        )
    res = await cron._dag.xcom_for_run("xc", "r1", max_entries=1)
    assert res["truncated"] is True
    assert len(res["entries"]) == 1


async def test_xcom_for_run_unknown_dag_or_run_returns_none(
    tmp_path, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    # unknown dag: not in the configured set
    assert await cron._dag.xcom_for_run("ghost", "r1") is None
    # known dag, unknown run key: no document
    assert await cron._dag.xcom_for_run("xc", "nope") is None


async def test_xcom_for_run_without_run_id_returns_empty(tmp_path, dag_cron):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    ns = dag.DAG_RUN_NS_PREFIX + "xc"

    def _strip(body):
        body["runId"] = ""
        return body, None

    await cron.state_backend.mutate_document(ns, "r1", _strip)
    # a run with no runId cannot address an XCom scope: empty, not an error
    res = await cron._dag.xcom_for_run("xc", "r1")
    assert res["runId"] == ""
    assert res["entries"] == []
    assert res["truncated"] is False


async def test_xcom_for_run_backend_hiccup_degrades(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    run_id = await _mint_run(cron, "r1")
    scope = dag.xcom_scope("xc", str(run_id))
    await jobstate.artifact_put(cron.state_backend, scope, "a/k", b"hi")

    async def _boom(*a, **k):
        raise OSError("store hiccup")

    monkeypatch.setattr(jobstate, "artifact_list", _boom)
    # a store blip listing the stream degrades to an empty result rather
    # than 500-ing the XCom tab.
    res = await cron._dag.xcom_for_run("xc", "r1")
    assert res["runId"] == run_id
    assert res["entries"] == []
    assert res["truncated"] is False


async def test_xcom_for_run_swept_blob_has_no_value(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    run_id = await _mint_run(cron, "r1")
    scope = dag.xcom_scope("xc", str(run_id))
    await jobstate.artifact_put(cron.state_backend, scope, "a/k", b"hi")

    async def _unreadable(digest):
        raise OSError("blob read failed")  # swept / unreadable payload

    monkeypatch.setattr(cron.state_backend, "get_blob", _unreadable)
    # a small-enough record whose blob is unreadable reads back as no value
    # at all (neither inlined nor flagged binary), skipped like any other
    # unreadable value rather than failing the tab.
    res = await cron._dag.xcom_for_run("xc", "r1")
    entry = res["entries"][0]
    assert entry["taskkey"] == "a" and entry["key"] == "k"
    assert "value" not in entry
    assert "binary" not in entry


# --------------------------------------------------------------------------
# _read_xcom_list: the list a mapped task fans out over, with strict absence
# --------------------------------------------------------------------------


# The definitively-answered payload shapes, one row per former standalone
# test (the deleted test_read_xcom_list_guards superset walked the same
# branches back to back).
@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        # a real list expands to itself
        pytest.param(
            b'["a", "b", "c"]', ["a", "b", "c"], id="parses-published-list"
        ),
        # upstream succeeded but never published this key -> no items to map
        pytest.param(None, [], id="absent-key-is-empty"),
        # junk payloads definitively map to an empty fan-out
        pytest.param(b"this is not json", [], id="invalid-json-is-empty"),
        pytest.param(b'{"a": 1}', [], id="non-list-json-is-empty"),
    ],
)
async def test_read_xcom_list_definitive_payloads(dag_cron, payload, expected):
    cron = await dag_cron(_XC_YAML)
    if payload is not None:
        await jobstate.artifact_put(
            cron.state_backend,
            dag.xcom_scope("xc", "run-x"),
            dag.xcom_name("gen", "items"),
            payload,
        )
    got = await cron._dag._read_xcom_list("run-x", "xc", "gen", "items")
    assert got == expected


async def test_read_xcom_list_broken_record_reads_is_none(
    monkeypatch, dag_cron
):
    # Kept from the deleted test_read_xcom_list_guards superset (its other
    # branches are the parametrize rows above): a store that cannot be read
    # leaves the fan-out unknown (None)
    cron = await dag_cron(_XC_YAML)
    scope = dag.xcom_scope("xc", "run-x")
    await jobstate.artifact_put(
        cron.state_backend, scope, dag.xcom_name("gen", "items"), b"[1, 2, 3]"
    )
    read = cron._dag._read_xcom_list
    assert await read("run-x", "xc", "gen", "items") == [1, 2, 3]
    _break_record_reads(
        monkeypatch,
        cron.state_backend,
        jobstate.ARTIFACT_STREAM_PREFIX + scope,
    )
    assert await read("run-x", "xc", "gen", "items") is None


async def test_read_xcom_list_oversized_blob_is_empty(
    tmp_path, monkeypatch, dag_cron
):
    # A fan-out blob larger than MAX_MAPPED_XCOM_BYTES is refused BEFORE the
    # blob is fetched/decoded (the OOM guard) and mapped to empty, like the
    # other definitively-unusable outputs. Shrink the ceiling so a tiny blob
    # trips it without materialising megabytes in the test.
    monkeypatch.setattr(dag, "MAX_MAPPED_XCOM_BYTES", 4)
    cron = await dag_cron(_XC_YAML)
    scope = dag.xcom_scope("xc", "run-x")
    await jobstate.artifact_put(
        cron.state_backend,
        scope,
        dag.xcom_name("gen", "items"),
        b'["a", "b", "c"]',  # 15 bytes > the 4-byte ceiling
    )
    got = await cron._dag._read_xcom_list("run-x", "xc", "gen", "items")
    assert got == []


async def test_read_xcom_list_over_item_cap_returns_unchanged(
    tmp_path, monkeypatch, dag_cron
):
    # Past MAX_MAPPED_ITEMS the list is returned as-is for _apply_expansion to
    # fail the task; _read_xcom_list must skip the O(len) portability walk here
    # rather than map to empty. Shrink the cap so a short list trips it.
    monkeypatch.setattr(dag, "MAX_MAPPED_ITEMS", 3)
    cron = await dag_cron(_XC_YAML)
    scope = dag.xcom_scope("xc", "run-x")
    await jobstate.artifact_put(
        cron.state_backend,
        scope,
        dag.xcom_name("gen", "items"),
        b"[1, 2, 3, 4, 5]",  # 5 > 3
    )
    got = await cron._dag._read_xcom_list("run-x", "xc", "gen", "items")
    assert got == [1, 2, 3, 4, 5]


async def test_read_xcom_list_timeout_is_none(tmp_path, monkeypatch, dag_cron):
    cron = await dag_cron(_XC_YAML)

    async def _slow(*a, **k):
        raise TimeoutError()

    monkeypatch.setattr(jobstate, "artifact_get", _slow)
    # a transient store timeout must NOT read as "published nothing": it
    # stays unknown (None) so the mapped task retries on a later pass.
    got = await cron._dag._read_xcom_list("run-x", "xc", "gen", "items")
    assert got is None


async def test_read_xcom_list_missing_blob_is_empty(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)

    async def _gone(*a, **k):
        raise jobstate.JobStateError("blob missing", status=410)

    monkeypatch.setattr(jobstate, "artifact_get", _gone)
    # the record survives but its payload blob is gone (410): definitively
    # unrecoverable -> empty fan-out, not an infinite retry.
    got = await cron._dag._read_xcom_list("run-x", "xc", "gen", "items")
    assert got == []


async def test_read_xcom_list_store_error_is_none(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)

    async def _err(*a, **k):
        raise RuntimeError("unreadable record")

    monkeypatch.setattr(jobstate, "artifact_get", _err)
    # an I/O error / a record only a newer node understands leaves the
    # fan-out unknown (None), never empty.
    got = await cron._dag._read_xcom_list("run-x", "xc", "gen", "items")
    assert got is None


async def test_read_xcom_list_non_portable_value_is_empty(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    scope = dag.xcom_scope("xc", "run-x")
    await jobstate.artifact_put(
        cron.state_backend,
        scope,
        dag.xcom_name("gen", "items"),
        b'["a", "b"]',
    )

    # Force the portability check to reject the parsed list, standing in
    # for a value nested too deep for the store.
    def _reject(_value):
        raise dagrun._json.UnsupportedValue("not fleet-portable")

    monkeypatch.setattr(dagrun._json, "ensure_portable", _reject)
    got = await cron._dag._read_xcom_list("run-x", "xc", "gen", "items")
    assert got == []  # mapped to empty rather than wedging every advance


async def test_read_expansions_remembers_an_empty_list_of_a_run_it_owns(
    monkeypatch, dag_cron
):
    cron = await dag_cron(_EXPAND)
    d = cron._dag
    dagcfg = cron.cron_dags["xd"]
    ref = ("xd", "rk")
    body = dag.new_run_body(
        dag="xd",
        run_key="rk",
        run_id="rid",
        logical_date=None,
        kind="manual",
        now=0.0,
        spec=dagcfg.spec,
    )
    body["tasks"]["gen"]["state"] = dag.SUCCESS
    answers = {"rid": [], "blip": None, "other": ["a"]}
    reads = []

    async def read_list(run_id, *_):
        reads.append(run_id)
        return answers[run_id]

    monkeypatch.setattr(d, "_read_xcom_list", read_list)

    async def twice(run_id):
        return [
            (await d._read_expansions(dagcfg, ref, run_id, body))["work"]
            for _ in range(2)
        ]

    # nothing drops an entry for a run this node does not own, so every
    # pass reads the store
    assert await twice("rid") == [[], []]
    assert reads == ["rid", "rid"] and not d._empty_expansions
    d._owned[ref] = Lease(
        name="l", holder="h", fence=1, expires_at=dagrun._now() + 3600.0
    )
    # owned: the passes that follow reuse the first empty answer
    assert await twice("rid") == [[], []]
    assert reads == ["rid"] * 3
    # the driver retries a read the store could not answer, and that read
    # never comes back as empty
    assert await twice("blip") == [None, None]
    # the entry names the run by its id: another run under the same key
    # reads the store, and a list with items leaves no entry
    assert await twice("other") == [["a"], ["a"]]
    assert reads == ["rid"] * 3 + ["blip", "blip", "other", "other"]
    d._drop_owned(ref)
    assert not d._empty_expansions


# --------------------------------------------------------------------------
# list_dags run rollups: _bulk_rollup (full sweep) + _dag_run_rollup (cached)
# --------------------------------------------------------------------------


async def test_bulk_rollup_builds_cache_and_rollup(tmp_path, dag_cron):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    await _mint_run(cron, "r2")
    ns = cron._dag._ns("xc")
    roll = await cron._dag._bulk_rollup(cron.state_backend, ns, "xc")
    assert roll["totalRuns"] == 2
    assert roll["runCounts"] == {"running": 2}
    assert roll["latestRun"]["runKey"] in {"r1", "r2"}
    # the sweep also (re)builds the per-dag summary cache keyed by run key
    cache = cron._dag._dag_summary_cache["xc"]
    assert set(cache) == {"r1", "r2"}


async def test_dag_run_rollup_reads_and_caches(tmp_path, dag_cron):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    await _mint_run(cron, "r2")
    roll = await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    assert roll["totalRuns"] == 2
    assert roll["runCounts"] == {"running": 2}
    assert set(cron._dag._dag_summary_cache["xc"]) == {"r1", "r2"}


async def test_dag_run_rollup_serves_terminal_from_cache(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    # cold pass reads and caches the one run
    await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    # mark it terminal in the cache so the next pass may skip the re-read
    cron._dag._dag_summary_cache["xc"]["r1"]["terminal"] = True

    reads = {"n": 0}
    real = cron.state_backend.read_document

    async def counting(ns, key):
        reads["n"] += 1
        return await real(ns, key)

    monkeypatch.setattr(cron.state_backend, "read_document", counting)
    roll = await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    assert roll["totalRuns"] == 1
    assert reads["n"] == 0  # terminal run served entirely from cache


async def test_dag_run_rollup_keys_none_falls_back_to_bulk(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")

    async def _no_keys(ns):
        return None

    monkeypatch.setattr(cron.state_backend, "list_document_keys", _no_keys)
    # a backend that cannot list keys only degrades to a full parse
    roll = await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    assert roll["totalRuns"] == 1
    assert roll["runCounts"] == {"running": 1}


async def test_dag_run_rollup_threshold_falls_back_to_bulk(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    await _mint_run(cron, "r2")
    # a large read delta (more than the threshold) takes the single bulk
    # sweep rather than N per-run reads
    monkeypatch.setattr(dagrun, "DAG_ROLLUP_BULK_THRESHOLD", 0)
    roll = await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    assert roll["totalRuns"] == 2
    assert set(cron._dag._dag_summary_cache["xc"]) == {"r1", "r2"}


async def test_dag_run_rollup_degrades_on_keys_error(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")

    async def _boom(ns):
        raise OSError("keys listing failed")

    monkeypatch.setattr(cron.state_backend, "list_document_keys", _boom)
    # a hiccup omits the rollup (None) rather than failing /dags
    assert await cron._dag._dag_run_rollup(cron.state_backend, "xc") is None


async def test_bulk_rollup_degrades_on_error(tmp_path, monkeypatch, dag_cron):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")

    async def _boom(ns):
        raise OSError("list failed")

    monkeypatch.setattr(cron.state_backend, "list_documents", _boom)
    ns = cron._dag._ns("xc")
    assert await cron._dag._bulk_rollup(cron.state_backend, ns, "xc") is None


async def test_dag_run_rollup_prunes_gone_cache_keys(tmp_path, dag_cron):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    # a stale cache entry for a run that no longer exists must be dropped
    cron._dag._dag_summary_cache["xc"] = {
        "stale": {
            "runKey": "stale",
            "state": "success",
            "kind": "manual",
            "createdAt": 1.0,
            "updatedAt": 1.0,
            "terminal": True,
        }
    }
    roll = await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    assert "stale" not in cron._dag._dag_summary_cache["xc"]
    assert roll["totalRuns"] == 1
    assert roll["latestRun"]["runKey"] == "r1"


async def test_run_summary_carries_the_newest_task_start_per_host(
    tmp_path, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    body = {
        "tasks": {
            # a peer that reconciles h1's task stamps the later updatedAt
            "a": {"host": "h1", "startedAt": 10.0, "updatedAt": 99.0},
            "b": {"host": "h1", "startedAt": 20.0},
            "c": {"host": "h1", "startedAt": 15.0},
            "d": {"host": "h2", "startedAt": 5.0},
            "gate": {"host": None, "startedAt": 50.0},  # an approval gate
            "freed": {"host": "h3", "startedAt": None},  # a released claim
        }
    }
    assert cron._dag._summarize_run(body)["taskStarts"] == {
        "h1": 20.0,
        "h2": 5.0,
    }
    # the map feeds the fleet check and stays out of every listing
    await _mint_run(cron, "r1")
    (run,) = await cron._dag.list_runs("xc")
    assert "taskStarts" not in run
    assert "taskStarts" not in str(await cron._dag.list_dags())


async def test_dag_run_rollup_degrades_on_read_error(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")

    async def _boom(ns, key):
        raise OSError("read failed")

    monkeypatch.setattr(cron.state_backend, "read_document", _boom)
    # a per-run read that errors omits the rollup (None), not a 500
    assert await cron._dag._dag_run_rollup(cron.state_backend, "xc") is None


async def test_dag_run_rollup_missing_body_is_skipped(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")

    async def _gone(ns, key):
        return None  # deleted between the listing and the read

    monkeypatch.setattr(cron.state_backend, "read_document", _gone)
    # a key that vanished after the listing is dropped, not fatal: with
    # nothing readable the rollup is empty
    roll = await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    assert roll == {}
    assert "r1" not in cron._dag._dag_summary_cache["xc"]


async def test_run_summaries_mid_rebuild_write_is_not_memoized(
    tmp_path, monkeypatch, dag_cron
):
    # The uncached rebuild spans awaits, so a local write can land between
    # two of them: its _mutate pop finds no memo entry (a no-op) and, without
    # the generation guard, the rebuild would memoize its pre-write reads
    # under a fresh stamp, hiding the write until the TTL aged it out.
    #
    # The TTL is widened so a wrongly-stored entry cannot expire on its own
    # and mask the regression: the second call below must rebuild because
    # nothing was memoized, not because the TTL ran out.
    monkeypatch.setattr(dagrun, "DAG_SUMMARY_LIST_TTL", 3600.0)
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")

    backend = cron.state_backend
    real_read = backend.read_document
    fired = []

    def _finish(body):
        body["state"] = dag.SUCCESS
        return body, None

    async def racing_read(ns, key):
        body = await real_read(ns, key)
        if not fired:
            fired.append(key)
            # the run finishes mid-rebuild through the real _mutate path
            # (pop + generation bump); ``body`` above is the pre-write
            # read the rebuild goes on to summarize.
            await cron._dag._mutate("xc", "r1", _finish)
        return body

    backend.read_document = racing_read

    # the racing rebuild still returns its (pre-write) result to the
    # caller...
    first = await cron._dag._run_summaries(backend, "xc")
    assert fired == ["r1"]
    assert [s["state"] for s in first] == [dag.RUNNING]
    # ...but must not memoize it under a fresh stamp
    assert "xc" not in cron._dag._summaries_memo
    # so the very next call rebuilds and reflects the write at once,
    # without waiting out the (here: huge) TTL.
    second = await cron._dag._run_summaries(backend, "xc")
    assert [s["state"] for s in second] == [dag.SUCCESS]


async def test_run_summaries_invalidated_when_the_write_times_out(
    tmp_path, monkeypatch, dag_cron
):
    # asyncio.wait_for CANCELS the await but cannot undo the work: the
    # store call runs on a worker thread that keeps going, so a timed-out
    # (or otherwise raised) mutate may still have LANDED. Invalidating
    # only on the success path therefore served the pre-write summary for
    # the whole TTL, on a document that had in fact changed.
    monkeypatch.setattr(dagrun, "DAG_SUMMARY_LIST_TTL", 3600.0)
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    backend = cron.state_backend

    # prime the memo so there is a stale entry to serve
    primed = await cron._dag._run_summaries(backend, "xc")
    assert [s["state"] for s in primed] == [dag.RUNNING]
    assert "xc" in cron._dag._summaries_memo

    def _finish(body):
        body["state"] = dag.SUCCESS
        return body, None

    real_mutate = backend.mutate_document

    async def landing_but_timing_out(ns, key, transform):
        await real_mutate(ns, key, transform)  # the write lands ...
        raise TimeoutError  # ... and the caller still sees a timeout

    backend.mutate_document = landing_but_timing_out
    with pytest.raises(TimeoutError):
        await cron._dag._mutate("xc", "r1", _finish)
    backend.mutate_document = real_mutate

    assert "xc" not in cron._dag._summaries_memo
    after = await cron._dag._run_summaries(backend, "xc")
    assert [s["state"] for s in after] == [dag.SUCCESS]


# --------------------------------------------------------------------------
# forget() on a move to another store: every per-store cache is dropped, so
# /dags stops serving the OLD store's finished run for the NEW store's live
# one.
# --------------------------------------------------------------------------


async def test_forget_clears_every_per_store_cache(tmp_path, dag_cron):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")
    await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    assert cron._dag._dag_summary_cache["xc"]

    d = cron._dag
    ref = ("xc", "r1")
    # every attribute scoped to the CURRENT store, dirtied by hand so
    # forget() has something to drop in each one. This is the cheap guard
    # for the next attribute added to the class and forgotten here; the
    # user-visible consequence of missing one is the test below.
    d._owned[ref] = Lease(
        name="l", holder="h", fence=1, expires_at=dagrun._now() + 3600.0
    )
    renewer = asyncio.ensure_future(asyncio.sleep(3600))
    d._renewers[ref] = renewer
    d._locks[ref] = asyncio.Lock()
    d._wake[ref] = 1.0
    d._empty_expansions[ref] = {("rid", "a", "items")}
    d._next_logical["xc"] = _utcnow()
    d._seeded["xc"] = "sig"
    d._seed_failed["xc"] = "sig"
    d._pending_completions[(ref, "a")] = {"attempt": 0, "poke": 0}
    d._completion_buffer[ref] = [{"taskId": "a"}]
    d._terminal_run_keys["xc"] = {"r1"}
    d._advance_again.add(ref)
    d._replays["xc", "watermark"] = ([_utcnow()], [])
    d._firing = "xc"
    d._service_task = asyncio.ensure_future(asyncio.sleep(3600))
    # ALL four cadence fields are pushed into the future, not just the
    # full-adopt one: they default to 0.0, so asserting they are 0.0 after
    # forget() without dirtying them first passes whether or not forget()
    # touches them.
    d._next_full_adopt = dagrun._now() + 3600.0
    d._next_adopt = dagrun._now() + 3600.0
    d._next_sched_check = dagrun._now() + 3600.0
    d._next_gc = dagrun._now() + 3600.0

    d.forget()

    assert not d._owned
    assert not d._renewers
    assert not d._locks
    assert not d._wake
    assert not d._empty_expansions
    assert not d._next_logical
    assert not d._seeded
    assert not d._seed_failed
    assert not d._pending_completions
    assert not d._completion_buffer
    assert not d._terminal_run_keys
    assert not d._dag_summary_cache
    assert not d._advance_again
    assert not d._replays
    assert not d._firing
    # every cadence is brought forward to now: the next adopt pass has to
    # be a FULL one (that is what rebuilds _terminal_run_keys from the new
    # store's bodies).
    assert d._next_full_adopt == 0.0
    assert d._next_adopt == 0.0
    assert d._next_sched_check == 0.0
    assert d._next_gc == 0.0
    # renewing a lease against a store that is gone is pointless
    with pytest.raises(asyncio.CancelledError):
        await renewer


async def test_forget_drops_stale_terminal_summary_across_backend_swap(
    tmp_path,
):
    store_a = tmp_path / "store-a"
    store_b = tmp_path / "store-b"
    store_a.mkdir()
    store_b.mkdir()
    cron = await _make_cron(store_a, _LINEAR)
    try:
        _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
        _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])

        # store A: one run driven to SUCCESS, then rolled up so its summary is
        # cached. A terminal summary is immutable, so nothing ever re-reads it.
        run_key = (await cron._dag.trigger("lin"))["runKey"]
        assert (await _drive(cron, "lin", run_key))["state"] == dag.SUCCESS
        roll = await cron._dag._dag_run_rollup(cron.state_backend, "lin")
        assert roll["runCounts"] == {dag.SUCCESS: 1}
        assert cron._dag._dag_summary_cache["lin"][run_key]["terminal"]
        assert run_key in cron._dag._terminal_run_keys["lin"]

        # store B: a PEER node creates a live run under the SAME key (run keys
        # are deterministic: dag name + logical date), so it collides with what
        # store A left in this node's caches. It has to be a peer, since this
        # node's own _create_doc evicts the key from both caches on the way in.
        peer = await _make_cron(store_b, _LINEAR)
        try:
            assert await peer._dag._create_doc(
                peer.cron_dags["lin"], run_key, None, "manual"
            )
        finally:
            await _teardown(peer)

        # dirty the remaining per-store bookkeeping so the swap has something
        # to clear in each of them.
        ref = ("lin", run_key)
        cron._dag._completion_buffer[ref] = [{"taskId": "a"}]
        cron._dag._advance_again.add(ref)
        cron._dag._pending_completions[(ref, "a")] = {
            "attempt": 0,
            "poke": 0,
        }
        cron._dag._next_full_adopt = dagrun._now() + 3600.0

        # the swap: a different path is a different store config, which is what
        # drives Cron.start_stop_state through _dag.forget().
        swap = "state:\n  path: {}\n".format(store_b) + _LINEAR
        await start_state(cron, _state_cfg(swap))
        assert cron.state_backend is not None

        # the user-visible symptom, asserted first because it is the whole
        # point: /dags must report the new store's RUNNING run, not the old
        # store's finished one. With the summary cache left standing this key
        # is skipped as "terminal, immutable" and never re-read, so the stale
        # success is served indefinitely (nothing rebuilds that cache on a
        # timer, unlike _terminal_run_keys, which the full adopt pass heals).
        live = await cron._dag.get_run("lin", run_key)
        assert live["state"] == dag.RUNNING  # the peer's run, in store B
        roll = await cron._dag._dag_run_rollup(cron.state_backend, "lin")
        assert roll["runCounts"] == {dag.RUNNING: 1}
        assert roll["latestRun"]["state"] == dag.RUNNING

        # and nothing else the old store populated survived. (Ownership and
        # the wake/lock maps are NOT asserted empty here: the swap ends in
        # _rehydrate_from_state, which legitimately re-adopts the new store's
        # live run. test_forget_clears_every_per_store_cache pins those.)
        d = cron._dag
        assert run_key not in d._terminal_run_keys.get("lin", set())
        assert not d._completion_buffer
        assert not d._pending_completions
        assert not d._advance_again

        await _drive(cron, "lin", run_key)  # reap the re-adopted launch
    finally:
        await _teardown(cron)


# ===========================================================================
# DagScheduler lifecycle plumbing: scheduled firing, orphan adoption,
# advance-lease usability, task-run preparation, completion flushing, boot
# reconciliation, and removed-dag GC. The individual lifecycle methods are
# called directly so their store-error / reload / takeover branches run
# deterministically -- no wall-clock races, no real network.
# ===========================================================================


# --------------------------------------------------------------------------
# _fire_scheduled: fires due seeded dags, skips unseeded / unscheduled ones,
# and isolates a per-dag firing failure.
# --------------------------------------------------------------------------


async def test_fire_scheduled_fires_due_skips_unseeded_and_isolates_errors(
    tmp_path, monkeypatch, dag_cron
):
    yaml = (
        "dags:\n"
        "  - name: s1\n    schedule: '* * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "  - name: s2\n    schedule: '* * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "  - name: plain\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "s1", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "s2", "a", [_PY, "-c", "pass"])
    due = _utcnow() - datetime.timedelta(seconds=90)

    # s1 is seeded and due -> a scheduled run is created.
    cron._dag._seeded["s1"] = cron._dag._sched_sig(cron.cron_dags["s1"])
    cron._dag._next_logical["s1"] = due
    # s2 is due but NOT seeded -> skipped (waits for the seed cadence).
    cron._dag._next_logical["s2"] = due
    # `plain` has no schedule -> skipped (schedule_job is None).

    await cron._dag._fire_scheduled(dagrun._now())

    s1_runs = await cron._dag.list_runs("s1")
    assert len(s1_runs) >= 1
    assert all(r["kind"] == "scheduled" for r in s1_runs)
    assert await cron._dag.list_runs("s2") == []  # unseeded: never fired
    assert await cron._dag.list_runs("plain") == []  # unscheduled

    # One dag's firing raising must NOT abort the whole pass: seed s2 and
    # make s1's _fire_forward blow up; s2 still fires.
    cron._dag._seeded["s2"] = cron._dag._sched_sig(cron.cron_dags["s2"])
    cron._dag._next_logical["s2"] = due
    real_fire = cron._dag._fire_forward

    async def flaky(dagcfg, now_dt):
        if dagcfg.name == "s1":
            raise RuntimeError("firing s1 blew up")
        return await real_fire(dagcfg, now_dt)

    monkeypatch.setattr(cron._dag, "_fire_forward", flaky)
    await cron._dag._fire_scheduled(dagrun._now())  # must not raise
    monkeypatch.undo()
    assert len(await cron._dag.list_runs("s2")) >= 1  # healthy dag fired

    # Reap every launched task so the run docs settle and nothing leaks.
    for name in ("s1", "s2"):
        for r in await cron._dag.list_runs(name):
            await _drive(cron, name, r["runKey"])


# --------------------------------------------------------------------------
# _adopt_one_dag: the incremental (keys-only) pass owns an orphaned active run
# and caches a terminal one; the full pass rebuilds the terminal cache.
# --------------------------------------------------------------------------


async def test_adopt_one_dag_keys_only_then_full(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    dagcfg = cron.cron_dags["lin"]
    backend = cron.state_backend

    # one terminal run, plus an active run created directly (unowned, no
    # subprocess launched).
    term_key = (await cron._dag.trigger("lin"))["runKey"]
    assert (await _drive(cron, "lin", term_key))["state"] == dag.SUCCESS
    assert await cron._dag._create_doc(dagcfg, "full-active", None, "manual")
    full_ref = ("lin", "full-active")

    # a fresh scan starts with no ownership, and its terminal cache names a
    # run that is active again.
    cron._dag.forget()
    cron._dag._terminal_run_keys["lin"] = {"full-active"}

    # FULL pass: parses every body, claims the active run, and rebuilds the
    # terminal cache from truth.
    await cron._dag._adopt_one_dag(backend, "lin", dagcfg, full=True)
    assert full_ref in cron._dag._owned  # active run claimed
    assert cron._dag._terminal_run_keys["lin"] == {term_key}

    # drive the claimed run to completion, then a second active run drives
    # the incremental (keys-only) pass.
    await _drive(cron, "lin", "full-active")
    assert await cron._dag._create_doc(dagcfg, "keys-active", None, "manual")
    keys_ref = ("lin", "keys-active")
    cron._dag.forget()
    cron._dag._terminal_run_keys.pop("lin", None)

    # keys-only pass: reads only the not-known-terminal bodies, owns the
    # active run, and records the terminal runs in the cache.
    await cron._dag._adopt_one_dag(backend, "lin", dagcfg, full=False)
    assert keys_ref in cron._dag._owned
    assert cron._dag._terminal_run_keys["lin"] == {term_key, "full-active"}
    assert "keys-active" not in cron._dag._terminal_run_keys["lin"]
    await _drive(cron, "lin", "keys-active")  # reap the adopted launch


# --------------------------------------------------------------------------
# _lease_usable: live -> usable; expired + store down -> fail closed (kept);
# expired but still ours -> fail closed (kept); expired + peer took over ->
# ownership dropped.
# --------------------------------------------------------------------------


async def test_lease_usable_live_stale_and_taken_over(
    tmp_path, monkeypatch, dag_cron
):
    yaml = (
        "dags:\n  - name: lu\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    dagcfg = cron.cron_dags["lu"]
    run_key = "manual-lu"
    assert await cron._dag._create_doc(dagcfg, run_key, None, "manual")
    ref = ("lu", run_key)
    lease_name = cron._dag._lease_name(ref)
    lease = await cron.state_backend.acquire_lease(
        lease_name, cron._slot_holder(), 30.0
    )
    cron._dag._owned[ref] = lease

    # 1. a live (unexpired) lease gates the run, also during a slow renewal.
    # A lease that is about to run out can already have done so by the clock
    # of a peer.
    for left, usable in ((30.0, True), (12.0, True), (5.0, False)):
        lease.expires_at = dagrun._now() + left
        assert await cron._dag._lease_usable(ref, lease) is usable
    assert ref in cron._dag._owned

    # 2. expired + store unreachable: unverifiable -> fail closed, but
    # ownership is retained (the renew loop can still recover it).
    lease.expires_at = dagrun._now() - 5.0
    backend = cron.state_backend
    cron.state_backend = None
    assert await cron._dag._lease_usable(ref, lease) is False
    cron.state_backend = backend
    assert ref in cron._dag._owned

    # 3. expired but the store still shows OUR holder+fence (untaken):
    # fail closed, ownership retained.
    assert await cron._dag._lease_usable(ref, lease) is False
    assert ref in cron._dag._owned

    # 3b. expired and the store cannot answer (read_lease raises):
    # unverifiable -> fail closed, ownership retained.
    async def _boom_read(name):
        raise RuntimeError("store unreachable")

    monkeypatch.setattr(cron.state_backend, "read_lease", _boom_read)
    assert await cron._dag._lease_usable(ref, lease) is False
    assert ref in cron._dag._owned

    # 3c. this node takes the run back during the read, after an edit.
    retaken = Lease(lease_name, lease.holder, lease.fence + 1, 9e18)

    async def _late_read(name):
        cron._dag._owned[ref] = retaken
        return retaken

    monkeypatch.setattr(cron.state_backend, "read_lease", _late_read)
    assert await cron._dag._lease_usable(ref, lease) is False
    assert cron._dag._owned[ref] is retaken
    cron._dag._owned[ref] = lease
    monkeypatch.undo()

    # 4. expired AND a peer took the lease over (fence bumped): positively
    # superseded -> drop ownership here.
    await cron.state_backend.release_lease(lease)
    peer = await cron.state_backend.acquire_lease(
        lease_name, "peer-node", 30.0
    )
    assert peer.fence == lease.fence + 1
    assert await cron._dag._lease_usable(ref, lease) is False
    assert ref not in cron._dag._owned  # dropped: at-least-once handoff


# --------------------------------------------------------------------------
# _prepare_task_run: the no-jobApi early return, and the secret-resolution loop
# (a good secret is staged; a broken one is skipped, not fatal).
# --------------------------------------------------------------------------


async def test_prepare_task_run_env_and_secrets(tmp_path, caplog, dag_cron):
    missing = tmp_path / "nope.secret"  # never created -> fromFile raises
    yaml = (
        "dags:\n  - name: sec\n    tasks:\n"
        "      - id: a\n        command: 'x'\n        secrets:\n"
        "          - name: GOOD\n            value: sval\n"
        "          - name: BAD\n            fromFile: {}\n".format(missing)
    )
    cron = await dag_cron(yaml)
    dagcfg = cron.cron_dags["sec"]
    template = dagcfg.task_templates["a"]
    intent = dag.LaunchIntent(
        task_id="a",
        taskkey="a",
        map_index=None,
        map_item=None,
        attempt=0,
        is_sensor=False,
        poke_number=0,
    )
    run_id = "0123456789abcdef"

    # With the loopback API down there is no run to register: the DAG env
    # is still returned, token is None.
    api = cron._job_api
    cron._job_api = None
    token, env = await cron._dag._prepare_task_run(
        dagcfg, run_id, "manual-1", intent, template
    )
    assert token is None
    assert env[dag.ENV_DAG_NAME] == "sec"
    assert env[dag.ENV_DAG_TASK] == "a"
    assert env[dag.ENV_DAG_RUN_ID] == run_id
    cron._job_api = api

    # With the API up, the secret loop stages GOOD and skips the broken
    # BAD (its fromFile cannot be read) rather than failing the launch,
    # and the skip is logged rather than silent.
    with caplog.at_level(logging.WARNING, logger="cronstable.jobapi"):
        token, env = await cron._dag._prepare_task_run(
            dagcfg, run_id, "manual-1", intent, template
        )
    assert any("could not stage secret" in r.message for r in caplog.records)
    assert token is not None
    ctx = cron._job_api._runs[token]
    assert ctx.secrets == {"GOOD": "sval"}  # BAD dropped, not fatal
    assert env[dag.ENV_DAG_NAME] == "sec"
    await cron._job_api.finish_run(token)  # unregister; no leak

    # the logical date is exported as the run document holds it, and a
    # run with none, or with a damaged one, exports the empty string
    cron._job_api = None
    for stored, exported in (
        ("2026-01-05T02:00:00+00:00", "2026-01-05T02:00:00+00:00"),
        (None, ""),
        (20260105, ""),
    ):
        _token, env = await cron._dag._prepare_task_run(
            dagcfg, run_id, "manual-1", intent, template, None, stored
        )
        assert env[dag.ENV_DAG_LOGICAL_DATE] == exported
    cron._job_api = api


async def test_a_task_reads_the_logical_date_of_its_run(tmp_path, dag_cron):
    # a backfill run reads the date it was created for, whatever day its
    # task runs on
    out = tmp_path / "dates.txt"
    yaml = (
        "dags:\n  - name: ld\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    script = (
        "import os\n"
        "date = os.environ['CRONSTABLE_DAG_LOGICAL_DATE']\n"
        "with open({!r}, 'a') as f:\n"
        "    f.write(date + '\\n')\n".format(str(out))
    )
    _set_cmd(cron, "ld", "a", [_PY, "-c", script])
    res = await cron._dag.backfill(
        "ld", "2026-01-04T05:00:00+00:00", "2026-01-04T05:30:00+00:00"
    )
    (backfilled,) = res["runKeys"]
    assert (await _drive(cron, "ld", backfilled))["state"] == dag.SUCCESS
    # a trigger that names a date exports it in UTC, as the run stores it
    named = await cron._dag.trigger(
        "ld", logical_date="2026-01-05T01:00:00+02:00"
    )
    assert (await _drive(cron, "ld", named["runKey"]))["state"] == dag.SUCCESS
    # a manual run that names none exports the empty string
    bare = await cron._dag.trigger("ld")
    assert (await _drive(cron, "ld", bare["runKey"]))["state"] == dag.SUCCESS
    assert out.read_text().splitlines() == [
        "2026-01-04T05:00:00+00:00",
        "2026-01-04T23:00:00+00:00",
        "",
    ]


# --------------------------------------------------------------------------
# flush_completions: a run whose flush raises has its WHOLE batch re-queued for
# retry (never dropped), and one run's failure never loses another's.
# --------------------------------------------------------------------------


async def test_flush_completions_requeues_batch_on_failure(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    ref = ("lin", "manual-fc")
    cron._dag._completion_buffer[ref] = [
        {
            "taskkey": "a",
            "taskId": "a",
            "success": True,
            "exitCode": 0,
            "failReason": None,
            "proc": "tok",
            "attempt": 0,
            "poke": None,
            "resources": None,
        }
    ]

    async def _boom(r, entries):
        raise RuntimeError("store stall on flush")

    monkeypatch.setattr(cron._dag, "_flush_run_completions", _boom)
    await cron._dag.flush_completions()  # swallows + re-queues

    assert (ref, "a") in cron._dag._pending_completions  # queued, not lost
    assert cron._dag._completion_buffer == {}  # buffer was consumed


# --------------------------------------------------------------------------
# _flush_run_completions: a completion for a task the reload removed is dropped
# (and its queued retry purged); a completion for a whole removed dag drops the
# whole batch.
# --------------------------------------------------------------------------


async def test_flush_run_completions_drops_removed_task_and_dag(
    tmp_path, dag_cron
):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    run_key = "manual-drop"
    assert await cron._dag._create_doc(dagcfg, run_key, None, "manual")
    ref = ("lin", run_key)

    def _entry(taskkey, task_id):
        return {
            "taskkey": taskkey,
            "taskId": task_id,
            "success": True,
            "exitCode": 0,
            "failReason": None,
            "proc": "tok",
            "attempt": 0,
            "poke": None,
            "resources": None,
        }

    # a completion for a task the DAG no longer defines: dropped, along with
    # any queued retry of it (which would otherwise re-run forever). Nothing
    # to record -> no advance, no crash.
    cron._dag._queue_completion(
        ref,
        "ghost",
        "ghost",
        success=True,
        exit_code=0,
        fail_reason=None,
        proc="tok",
        attempt=0,
        poke=None,
    )
    assert (ref, "ghost") in cron._dag._pending_completions
    await cron._dag._flush_run_completions(ref, [_entry("ghost", "ghost")])
    assert (ref, "ghost") not in cron._dag._pending_completions

    # a completion for a dag the reload removed entirely: the whole batch's
    # queued retries are purged and nothing is recorded.
    cron._dag._queue_completion(
        ref,
        "a",
        "a",
        success=True,
        exit_code=0,
        fail_reason=None,
        proc="tok",
        attempt=0,
        poke=None,
    )
    assert (ref, "a") in cron._dag._pending_completions
    del cron.cron_dags["lin"]
    await cron._dag._flush_run_completions(ref, [_entry("a", "a")])
    assert (ref, "a") not in cron._dag._pending_completions


# --------------------------------------------------------------------------
# _flush_run_completions: a failed RMW re-queues every live entry for retry; a
# fenced-out (stale/duplicate) completion is settled, not retried forever.
# --------------------------------------------------------------------------


async def test_flush_run_completions_requeues_on_stall_and_settles_stale(
    tmp_path, dag_cron
):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    run_key = "manual-live"
    assert await cron._dag._create_doc(dagcfg, run_key, None, "manual")
    ref = ("lin", run_key)
    entry = {
        "taskkey": "a",
        "taskId": "a",
        "success": True,
        "exitCode": 0,
        "failReason": None,
        "proc": "tok",
        "attempt": 0,
        "poke": None,
        "resources": None,
    }

    # the recording RMW stalls: the live entry is queued for retry, never
    # dropped (unrecorded, it would stay RUNNING under our proc forever).
    real_mutate = cron._dag._mutate

    async def _stalled(name, key, transform):
        raise TimeoutError()

    cron._dag._mutate = _stalled
    await cron._dag._flush_run_completions(ref, [entry])
    cron._dag._mutate = real_mutate
    assert (ref, "a") in cron._dag._pending_completions
    await _drain_pending(cron)  # let the trailing advance settle

    # the RMW now succeeds, but task `a` was never claimed (still PENDING,
    # proc None): the completion's proc="tok" fails the fence, so nothing is
    # applied and the settled queue entry is popped (not retried forever).
    cron._dag._pending_completions[(ref, "a")] = {
        "ref": ref,
        "taskkey": "a",
        "taskId": "a",
        "success": True,
        "exitCode": 0,
        "failReason": None,
        "proc": "tok",
        "attempt": 0,
        "poke": None,
        "resources": None,
        "delay": 1.0,
        "nextTryAt": 0.0,
    }
    await cron._dag._flush_run_completions(ref, [entry])
    assert (ref, "a") not in cron._dag._pending_completions  # settled
    body = await cron._dag.get_run("lin", run_key)
    assert body["tasks"]["a"]["state"] == dag.PENDING  # fence held: no-op
    await _drain_pending(cron)


# --------------------------------------------------------------------------
# reconcile_on_boot: adopts this node's active runs, skips terminal ones, and
# swallows a per-dag listing timeout.
# --------------------------------------------------------------------------


async def test_reconcile_on_boot_adopts_active_and_tolerates_timeout(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    dagcfg = cron.cron_dags["lin"]

    term_key = (await cron._dag.trigger("lin"))["runKey"]
    assert (await _drive(cron, "lin", term_key))["state"] == dag.SUCCESS
    assert await cron._dag._create_doc(dagcfg, "manual-active", None, "manual")
    active_ref = ("lin", "manual-active")
    cron._dag.forget()  # a fresh restart owns nothing

    await cron._dag.reconcile_on_boot()
    assert active_ref in cron._dag._owned  # active run adopted here
    assert ("lin", term_key) not in cron._dag._owned  # terminal skipped
    await _drive(cron, "lin", "manual-active")  # reap the adopted launch

    # a listing timeout for a dag is logged and skipped, never raised.
    async def _timeout(namespace):
        raise TimeoutError()

    monkeypatch.setattr(cron.state_backend, "list_documents", _timeout)
    cron._dag.forget()
    await cron._dag.reconcile_on_boot()  # must not raise
    monkeypatch.undo()


async def test_a_task_launched_at_startup_reaches_the_job_api(dag_cron):
    # Opening the store launches the task that an earlier daemon left, so
    # the job API has to be up by then for the task to read its secret.
    argv = [_PY, "-m", "cronstable", "secret", "get", "pw"]
    yaml = (
        "dags:\n  - name: d\n    tasks:\n      - id: a\n"
        "        secrets:\n          - name: pw\n            value: s\n"
        "        command:\n"
        + "".join("          - '{}'\n".format(arg) for arg in argv)
    )
    earlier = await dag_cron(yaml)
    await earlier._dag._create_doc(
        earlier.cron_dags["d"], "run-1", None, "manual"
    )
    cron = await dag_cron(yaml)
    body = await _drive(cron, "d", "run-1")
    assert body["state"] == dag.SUCCESS, _states(body)


@pytest.mark.parametrize("mapped", [False, True])
async def test_a_stopping_daemon_leaves_the_next_task_to_the_next_one(
    tmp_path, dag_cron, mapped
):
    # The stop ends the reaper and the job API, so a task launched during it
    # would lose its result and its secret.
    items = tmp_path / "items.json"
    items.write_text("[1, 2]")
    argv = {
        "a": _push("items", items),
        "b": [_PY, "-m", "cronstable", "secret", "get", "pw"],
    }
    yaml = (
        "dags:\n  - name: d\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: b\n        command: 'x'\n        dependsOn:\n"
        "          - a\n"
        "        secrets:\n          - name: pw\n            value: s\n"
    )
    if mapped:
        yaml += "        expand:\n          fromTask: a\n          key: items\n"
    stopping = await dag_cron(yaml)
    for task, command in argv.items():
        _set_cmd(stopping, "d", task, command)
    run_key = (await stopping._dag.trigger("d"))["runKey"]
    stopping._stop_event.set()
    body = await _drive(stopping, "d", run_key)
    assert body["tasks"]["a"]["state"] == dag.SUCCESS
    later = {k: v for k, v in body["tasks"].items() if k.startswith("b#")}
    later = later or {"b": body["tasks"]["b"]}
    # a claim would leave the host in the entry
    assert {(t["state"], t["host"]) for t in later.values()} == {
        (dag.PENDING, None)
    }
    await stopping._dag.shutdown()

    following = await dag_cron(yaml)
    _set_cmd(following, "d", "b", argv["b"])
    body = await _drive(following, "d", run_key)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert {body["tasks"][key]["attempt"] for key in later} == {0}


async def test_a_stopping_daemon_starts_the_next_task_while_another_runs(
    dag_cron,
):
    cron = await dag_cron(_LINEAR + "      - id: c\n        command: 'x'\n")
    for task in "abc":
        _set_cmd(cron, "lin", task, [_PY, "-c", "pass"])
    await cron._dag.trigger("lin")

    def running():
        jobs = [job for jobs in cron.running_jobs.values() for job in jobs]
        return {job.dag_ref.taskkey: job for job in jobs}

    assert set(running()) == {"a", "c"}
    cron._stop_event.set()
    await cron._dag.finish_passes()
    job = running()["a"]
    await job.wait()
    await cron._handle_finished_job(job)
    await cron._dag.flush_completions()
    await _drain_pending(cron)
    assert set(running()) == {"b", "c"}


@pytest.mark.parametrize("catch_up", [False, True])
async def test_a_stopping_daemon_gives_back_a_task_it_cannot_watch(
    monkeypatch, dag_cron, catch_up
):
    # A secret file can answer after the stop has given up on the pass.
    cron = await dag_cron(
        _LINEAR.replace("dependsOn:\n          - a", "").replace(
            "    tasks:", "    schedule: '0 * * * *'\n    tasks:"
        )
    )
    prepare = cron._dag._prepare_task_run
    prepared = []

    async def stop_meanwhile(*args):
        prepared.append(args)
        cron._stop_event.set()
        cron._cancel_coordination_tasks()
        return await prepare(*args)

    monkeypatch.setattr(cron._dag, "_prepare_task_run", stop_meanwhile)
    if catch_up:
        dagcfg = cron.cron_dags["lin"]
        dagcfg.schedule_job.onMissed = "run-once"
        replay = asyncio.create_task(
            cron._dag._replay_catch_up(dagcfg, [_utcnow()], 0, "")
        )
        cron._dag._catchup_tasks.add(replay)
        await replay
    else:
        await cron._dag.trigger("lin")
    assert not cron.running_jobs
    assert len(prepared) == 1
    [run] = await cron._dag.list_runs("lin", limit=10)
    body = await cron._dag.get_run("lin", run["runKey"])
    assert _states(body) == {"a": dag.PENDING, "b": dag.PENDING}


async def test_startup_does_not_wait_for_a_secret_file(
    tmp_path, monkeypatch, dag_cron
):
    # A secret on a mount that doesn't answer keeps neither the daemon nor
    # the next run from starting.
    answer = threading.Event()
    stage, staged = jobapi._stage_secrets_sync, []

    def stage_the_first_late(specs, owner):
        staged.append(owner)
        if len(staged) == 1:
            answer.wait(60)
        return stage(specs, owner)

    monkeypatch.setattr(jobapi, "_stage_secrets_sync", stage_the_first_late)
    monkeypatch.setattr(dagrun, "ADOPTED_TURN", 0.05)
    (tmp_path / "pw").write_text("s")
    argv = [_PY, "-m", "cronstable", "secret", "get", "pw"]
    yaml = (
        "dags:\n  - name: d\n    tasks:\n      - id: a\n"
        "        secrets:\n          - name: pw\n"
        "            fromFile: '{}'\n"
        "        command:\n".format(tmp_path / "pw")
        + "".join("          - '{}'\n".format(arg) for arg in argv)
    )
    earlier = await dag_cron(yaml)
    for run_key in ("run-1", "run-2"):
        await earlier._dag._create_doc(
            earlier.cron_dags["d"], run_key, None, "manual"
        )
    try:
        cron = await asyncio.wait_for(dag_cron(yaml), 10)
        async with asyncio.timeout(10):
            while not cron.running_jobs:
                await asyncio.sleep(0.01)
    finally:
        answer.set()
    for run_key in ("run-1", "run-2"):
        body = await _drive(cron, "d", run_key)
        assert body["state"] == dag.SUCCESS, _states(body)


async def test_runs_that_wait_for_a_secret_file_hold_up_no_others(
    tmp_path, monkeypatch, dag_cron
):
    # Only some of them wait at a time, because each keeps a worker thread,
    # which jobs need too.
    answer = threading.Event()
    stage, staged = jobapi._stage_secrets_sync, []

    def stage_late(specs, owner):
        if specs:
            staged.append(owner)
            answer.wait(60)
        return stage(specs, owner)

    monkeypatch.setattr(jobapi, "_stage_secrets_sync", stage_late)
    monkeypatch.setattr(dagrun, "ADOPTED_TURN", 0.05)
    (tmp_path / "pw").write_text("s")
    command = "        command:\n" + "".join(
        "          - '{}'\n".format(arg) for arg in (_PY, "-c", "pass")
    )
    yaml = (
        "pools:\n  p:\n    slots: 1\n"
        "dags:\n  - name: waits\n    tasks:\n      - id: a\n"
        "        secrets:\n          - name: pw\n"
        "            fromFile: '{}'\n".format(tmp_path / "pw")
        + command
        + "  - name: other\n    schedule: '0 0 1 1 *'\n"
        "    onMissed: run-once\n    tasks:\n      - id: a\n"
        + command
    )
    earlier = await dag_cron(yaml)
    waiting = [str(n) for n in range(dagrun.ADOPTED_WAITING + 1)]
    for run_key in waiting:
        await earlier._dag._create_doc(
            earlier.cron_dags["waits"], run_key, None, "manual"
        )
    since = (_utcnow() - datetime.timedelta(days=400)).isoformat()
    await earlier._dag._create_doc(
        earlier.cron_dags["other"], "interrupted", since, "scheduled"
    )
    try:
        cron = await dag_cron(yaml)
        states = []
        async with asyncio.timeout(20):
            await cron._wake_event.wait()  # the main loop can go on
            while states != [dag.SUCCESS] * 2:
                # a pass of the service creates the run that was missed
                cron._dag.service()
                await _reap_running(cron)
                await asyncio.sleep(0.01)
                runs = await cron._dag.list_runs("other", limit=10)
                states = [run["state"] for run in runs]
        assert len(staged) == dagrun.ADOPTED_WAITING
    finally:
        answer.set()
    for run_key in waiting:
        body = await _drive(cron, "waits", run_key)
        assert body["state"] == dag.SUCCESS, _states(body)


@pytest.mark.parametrize("leave", ["shutdown", "forget"])
async def test_leaving_the_store_ends_the_walk_of_startup(
    leave, monkeypatch, dag_cron
):
    earlier = await dag_cron(_LINEAR)
    await earlier._dag._create_doc(
        earlier.cron_dags["lin"], "interrupted", None, "manual"
    )
    began, ended = asyncio.Event(), asyncio.Event()

    async def advance(self, ref):
        began.set()
        await ended.wait()

    monkeypatch.setattr(dagrun.DagScheduler, "advance_one", advance)
    d = (await dag_cron(_LINEAR))._dag
    try:
        [walk] = d._catchup_tasks
        await asyncio.wait_for(began.wait(), 10)
        await d.reconcile_on_boot()  # an edit begins no second walk
        assert d._catchup_tasks == {walk}
        left = getattr(d, leave)()
        if left is not None:
            await left
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(walk, 10)
        assert not d._adopted  # the next store can hold the same run
    finally:
        ended.set()


@pytest.mark.parametrize(
    ("policy", "deadline", "earlier_kind", "elected", "store", "late_runs"),
    [
        ("skip", "", "scheduled", None, "single-node", 1),
        ("skip", 60, "scheduled", None, "single-node", 0),
        ("run-once", "", "scheduled", None, "single-node", 1),
        # the schedule has run nothing yet
        ("run-once", "", "manual", None, "single-node", 1),
        ("skip", "", "scheduled", "EveryNode", "single-node", 1),
        # another node can have run it, which only a shared store shows
        ("skip", "", "scheduled", "Leader", "single-node", 0),
        ("skip", "", "scheduled", "Leader", "shared", 1),
    ],
)
async def test_a_slot_that_falls_due_at_startup_is_not_lost(
    policy,
    deadline,
    earlier_kind,
    elected,
    store,
    late_runs,
    monkeypatch,
    dag_cron,
):
    # Startup can take longer than the gap that counts as a stall.  Without
    # pools, the schedule doesn't wait for the interrupted runs.  No slot is
    # near now.
    now, hour = _utcnow(), datetime.timedelta(hours=1)
    yaml = (
        "dags:\n  - name: d\n    schedule: '{}-59/10 * * * *'\n"
        "    onMissed: {}\n    startingDeadlineSeconds: {}\n"
        "    clusterPolicy: {}\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    ).format((now.minute + 5) % 10, policy, deadline, elected or "Leader")
    earlier = await dag_cron(yaml)
    await earlier._dag._create_doc(
        earlier.cron_dags["d"],
        "interrupted",
        (now - 2 * hour).isoformat(),
        earlier_kind,
    )
    advance, ended = dagrun.DagScheduler.advance_one, asyncio.Event()

    async def advance_late(self, ref):
        if ref[1] == "interrupted":
            await ended.wait()
        await advance(self, ref)

    begin = dagrun.DagScheduler._begin_startup

    def begin_an_hour_ago(self, began):
        begin(self, began - hour.total_seconds())

    monkeypatch.setattr(dagrun.DagScheduler, "advance_one", advance_late)
    monkeypatch.setattr(
        dagrun.DagScheduler, "_begin_startup", begin_an_hour_ago
    )
    cron = await dag_cron(yaml, extra_state="  topology: " + store + "\n")
    if elected:
        cron._elect_leader_configured = True
        monkeypatch.setattr(cron, "_cluster_allows", lambda job: True)
    d = cron._dag
    try:
        d.service()
        await asyncio.wait_for(d._service_task, 10)
    finally:
        ended.set()
    runs = await d.list_runs("d", limit=10)
    late = [run for run in runs if run["runKey"] != "interrupted"]
    assert len(late) == late_runs
    for run in late:  # the last of the six slots
        due = datetime.datetime.fromisoformat(run["logicalDate"])
        assert now - due < datetime.timedelta(minutes=10)
    assert not d._startup_sigs  # later checks look back no further


@pytest.mark.parametrize(
    ("now", "before", "undone"),
    [
        ("name: d", "name: other", False),
        ("enabled: true", "enabled: false", False),
        ("* * * *", "0 1 1 *", False),
        # one reload changes it, and the next one undoes that
        ("enabled: true", "enabled: false", True),
        ("", "", True),  # the first one removes every workflow
    ],
)
async def test_a_reload_during_startup_brings_no_late_slot(
    now, before, undone, dag_cron
):
    yaml = (
        "dags:\n  - name: d\n    enabled: true\n"
        "    schedule: '{}-59/10 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    ).format((_utcnow().minute + 5) % 10)
    other = await dag_cron(yaml.replace(now, before))
    cron = await dag_cron(yaml) if undone else other
    d = cron._dag
    d._startup_began -= 3600
    if undone:
        d._service_task = asyncio.Future()  # startup isn't over
        cron.cron_dags = other.cron_dags if now else {}
        d.service()
        d._service_task = None
    cron.cron_dags = (await dag_cron(yaml)).cron_dags
    d.service()
    await asyncio.wait_for(d._service_task, 10)
    assert await d.list_runs("d", limit=10) == []
    d.forget()  # another store begins like a new daemon
    assert "d" in d._startup_sigs
    d.service()
    await asyncio.wait_for(d._service_task, 10)
    assert "d" in d._next_logical


async def test_runs_continued_at_startup_enter_a_pool_in_turn(
    monkeypatch, dag_cron
):
    # Side by side, runs can wait for one another's next poll, so each enters
    # after the one before it, even on a slow store.  The first service pass
    # creates the runs that the schedule missed.
    enqueue, slow = pools.PoolScheduler.enqueue, [0.2]

    async def enqueue_the_first_slowly(self, *args, **options):
        entry = await enqueue(self, *args, **options)
        if slow:
            await asyncio.sleep(slow.pop())
        return entry

    monkeypatch.setattr(
        pools.PoolScheduler, "enqueue", enqueue_the_first_slowly
    )
    monkeypatch.setattr(dagrun, "ADOPTED_TURN", 0.05)
    yaml = (
        "pools:\n  p:\n    slots: 9\n"
        "dags:\n  - name: d\n    schedule: '0 0 1 1 *'\n"
        "    onMissed: run-once\n    tasks:\n      - id: a\n"
        "        pool: p\n        command:\n"
        + "".join("          - '{}'\n".format(x) for x in (_PY, "-c", "pass"))
    )
    earlier = await dag_cron(yaml)
    since = (_utcnow() - datetime.timedelta(days=400)).isoformat()
    for run_key in ("run-1", "run-2"):
        await earlier._dag._create_doc(
            earlier.cron_dags["d"], run_key, since, "scheduled"
        )
    cron = await dag_cron(yaml)
    # no pass can start, and each look would read the pool's file
    assert cron._dag.next_wake_delay() is None
    cron._dag.service()
    await asyncio.wait_for(cron._wake_event.wait(), 10)
    for _ in range(2):
        cron._dag.service()
        await _drain_pending(cron)
        assert not cron._dag._pool_waiting
    runs = await cron._dag.list_runs("d", limit=10)
    kinds = sorted(run["kind"] for run in runs)
    assert kinds == ["catchup", "scheduled", "scheduled"]
    for run in runs:
        body = await _drive(cron, "d", run["runKey"])
        assert body["state"] == dag.SUCCESS, _states(body)


async def test_a_stop_during_startup_leaves_the_waiting_runs(
    monkeypatch, dag_cron
):
    earlier = await dag_cron(_LINEAR)
    for run_key in ("run-1", "run-2"):
        await earlier._dag._create_doc(
            earlier.cron_dags["lin"], run_key, None, "manual"
        )
    advanced = []

    async def stop_meanwhile(self, ref):
        advanced.append(ref)
        self._cron._stop_event.set()

    monkeypatch.setattr(
        dagrun.DagScheduler, "_advance_locked", stop_meanwhile
    )
    await _drain_pending(await dag_cron(_LINEAR))
    assert len(advanced) == 1


async def test_a_stop_waits_for_a_pass_that_starts_as_another_one_ends(
    dag_cron,
):
    d = (await dag_cron(_LINEAR))._dag
    lock = d._locks[("lin", "r")] = asyncio.Lock()
    passes, ended = [], []

    async def next_pass():
        async with lock:
            await asyncio.sleep(0.01)
            ended.append(True)

    def end_this_pass():
        lock.release()
        passes.append(asyncio.ensure_future(next_pass()))

    await lock.acquire()
    asyncio.get_running_loop().call_soon(end_this_pass)
    await d.finish_passes()
    assert ended


@pytest.mark.parametrize("scan", ["_adopt_orphans", "_gc_runs"])
async def test_a_scan_neither_drops_nor_repeats_a_failure_alert(
    monkeypatch, dag_cron, scan
):
    # At startup, a scan reads the runs while passes still end them.
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "raise SystemExit(3)"])
    d, backend, sent = cron._dag, cron.state_backend, []
    monkeypatch.setattr(
        cron, "_dispatch_notify", lambda event, **_: sent.append(event)
    )
    end, listing = d._on_terminal, backend.list_documents

    async def scan_all():
        d._next_full_adopt = 0.0
        await getattr(d, scan)()

    async def scan_first(ref, body):
        await scan_all()
        await end(ref, body)

    # it lists the ended run before the pass sends the alert
    monkeypatch.setattr(d, "_on_terminal", scan_first)
    ref = ("lin", (await d.trigger("lin"))["runKey"])
    running = await listing(d._ns("lin"))
    await _drive(cron, *ref)
    assert sent == ["dag_failure"]

    # it lists the running run, and the alert goes out before the scan ends
    async def end_meanwhile(namespace):
        docs = await listing(namespace)
        if namespace != d._ns("lin"):
            return docs
        await end(ref, docs[0])
        return running

    monkeypatch.setattr(d, "_on_terminal", end)
    monkeypatch.setattr(backend, "list_documents", end_meanwhile)
    d._terminal_run_keys.clear()
    await scan_all()
    await d._try_own(cron.cron_dags["lin"], ref)
    assert sent == ["dag_failure"] * 2


# --------------------------------------------------------------------------
# gc_removed_dags: a terminal run of a dag gone from every config is deleted
# once older than the grace; a recent one, and an actively-owned one, are kept.
# --------------------------------------------------------------------------


async def test_gc_removed_dags_deletes_old_terminal_keeps_recent_and_owned(
    tmp_path, monkeypatch, dag_cron
):
    yaml = (
        "dags:\n  - name: gc\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "gc", "a", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("gc"))["runKey"]
    assert (await _drive(cron, "gc", run_key))["state"] == dag.SUCCESS
    dagcfg = cron.cron_dags["gc"]
    backend = cron.state_backend
    ns = dag.DAG_RUN_NS_PREFIX + "gc"

    # a still-active run of the removed dag is never collected (only a
    # terminal run is), so a re-added dag resumes it where it stopped.
    assert await cron._dag._create_doc(dagcfg, "gc-active", None, "manual")
    active_keys = {run_key, "gc-active"}

    del cron.cron_dags["gc"]  # gone from every live config

    # a large grace keeps the still-recent terminal run (and the active).
    await cron._dag.gc_removed_dags(backend, {"gc"}, grace=100000.0)
    docs = await backend.list_documents(ns)
    assert {b["runKey"] for b in docs} == active_keys

    # an owned terminal run is never collected, even when old enough.
    cron._dag._owned[("gc", run_key)] = object()  # sentinel lease
    await cron._dag.gc_removed_dags(backend, {"gc"}, grace=0.0)
    docs = await backend.list_documents(ns)
    assert {b["runKey"] for b in docs} == active_keys
    del cron._dag._owned[("gc", run_key)]

    # a per-dag failure is isolated, not raised, so the pass survives it.
    real_list = backend.list_documents

    async def _boom(namespace):
        raise RuntimeError("listing blew up")

    monkeypatch.setattr(backend, "list_documents", _boom)
    await cron._dag.gc_removed_dags(backend, {"gc"}, grace=0.0)  # no raise
    monkeypatch.setattr(backend, "list_documents", real_list)

    # unowned + past the grace: the terminal run is deleted; the still
    # active run survives.
    await cron._dag.gc_removed_dags(backend, {"gc"}, grace=0.0)
    assert {b["runKey"] for b in await backend.list_documents(ns)} == {
        "gc-active"
    }


# ===========================================================================
# service() / _run_service() gating, cadence branches, and error isolation.
# ===========================================================================


async def test_service_skips_when_a_pass_is_in_flight_or_nothing_due(
    tmp_path, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag

    # a pass already in flight: service() is a no-op (does not spawn a
    # second one).
    async def _sleep():
        await asyncio.sleep(3600)

    running = asyncio.ensure_future(_sleep())
    d._service_task = running
    d._next_sched_check = 0.0  # would otherwise be due
    d.service()
    assert d._service_task is running  # not replaced
    running.cancel()
    try:
        await running
    except asyncio.CancelledError:
        pass
    d._service_task = None

    # nothing due: every cadence is in the future and no wake / completion /
    # logical fire is pending, so service() returns without spawning.
    future = dagrun._now() + 3600.0
    d._next_sched_check = future
    d._next_adopt = future
    d._next_gc = future
    d._wake.clear()
    d._pending_completions.clear()
    d._next_logical.clear()
    d.service()
    assert d._service_task is None


async def test_run_service_cadence_branches(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    # defaults (all cadences 0.0): seed, adopt and gc all run.
    await d._run_service()
    # all cadences pushed into the future: each guard's false branch is
    # taken (fire_scheduled / retry_completions / advance_owned still run).
    future = dagrun._now() + 3600.0
    d._next_sched_check = future
    d._next_adopt = future
    d._next_gc = future
    await d._run_service()


async def test_run_service_isolates_and_propagates_errors(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag

    async def _boom(now):
        raise RuntimeError("seed blew up")

    monkeypatch.setattr(d, "_seed_dags", _boom)
    d._next_sched_check = 0.0
    await d._run_service()  # a bad pass is logged, never kills the loop

    async def _cancel(now):
        raise asyncio.CancelledError()

    monkeypatch.setattr(d, "_seed_dags", _cancel)
    d._next_sched_check = 0.0
    with pytest.raises(asyncio.CancelledError):
        await d._run_service()  # cancellation propagates


async def test_next_wake_delay_prunes_unowned_wake(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    ref = ("lin", "manual-unowned")
    d._wake[ref] = 0.0  # a stale wake for a run this node does not own
    assert ref not in d._owned
    d.next_wake_delay()
    assert ref not in d._wake  # pruned so it cannot pin the loop at 0


# ===========================================================================
# Seeding branches: seed_failed pruning, cluster denial, catch-up isolation.
# ===========================================================================


async def test_seed_dags_prunes_failed_denies_cluster_and_propagates_cancel(
    tmp_path, monkeypatch, dag_cron
):
    yaml = (
        "dags:\n  - name: sd\n    schedule: '0 * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    d = cron._dag
    # a stale seed_failed entry for a dag no longer present is pruned.
    d._seed_failed["ghost"] = "old-sig"
    # this node's cluster does not own the schedule: the dag is skipped.
    monkeypatch.setattr(cron, "_cluster_allows", lambda sched: False)
    await d._seed_dags(dagrun._now())
    assert "ghost" not in d._seed_failed
    assert "sd" not in d._seeded  # cluster denied
    monkeypatch.undo()

    # a seed raising CancelledError propagates out of the pass.
    async def _cancel(dagcfg, now_dt, since):
        raise asyncio.CancelledError()

    monkeypatch.setattr(d, "_seed_dag", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await d._seed_dags(dagrun._now())


async def test_seed_dag_catch_up_error_is_isolated(
    tmp_path, monkeypatch, dag_cron
):
    yaml = (
        "dags:\n  - name: cs\n    schedule: '0 * * * *'\n"
        "    onMissed: run-all\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    d = cron._dag
    dagcfg = cron.cron_dags["cs"]
    now_dt = _utcnow()

    async def _boom(*args):
        raise RuntimeError("catch-up blew up")

    monkeypatch.setattr(d, "_catch_up", _boom)
    await d._seed_dag(dagcfg, now_dt)  # swallowed: the dag still seeds
    assert "cs" in d._seeded

    async def _cancel(*args):
        raise asyncio.CancelledError()

    monkeypatch.setattr(d, "_catch_up", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await d._seed_dag(dagcfg, now_dt)


async def test_fire_scheduled_cluster_deny_and_cancel(
    tmp_path, monkeypatch, dag_cron
):
    yaml = (
        "dags:\n  - name: fs\n    schedule: '* * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    d = cron._dag
    d._seeded["fs"] = d._sched_sig(cron.cron_dags["fs"])
    d._next_logical["fs"] = _utcnow() - datetime.timedelta(seconds=90)
    d._next_sched_check = d._next_adopt = d._next_gc = dagrun._now() + 60
    # cluster denies: the seeded, due dag is skipped (no run created), and
    # the main loop looks at it again after a second.
    monkeypatch.setattr(cron, "_cluster_allows", lambda sched: False)
    d.service()
    assert d._service_task is None
    await d._fire_scheduled(dagrun._now())
    assert await d.list_runs("fs") == []
    assert 0.5 < d.next_wake_delay() <= 1
    monkeypatch.undo()
    assert d.next_wake_delay() == 0
    cron.cron_dags["fs"].enabled = False  # until the next schedule check
    assert d.next_wake_delay() > 0
    cron.cron_dags["fs"].enabled = True

    # a firing raising CancelledError propagates.
    async def _cancel(dagcfg, now_dt):
        raise asyncio.CancelledError()

    monkeypatch.setattr(d, "_fire_forward", _cancel)
    d.service()
    with pytest.raises(asyncio.CancelledError):
        await d._service_task


async def test_fire_forward_gap_resumes_instead_of_replaying(
    tmp_path, monkeypatch, dag_cron
):
    # regression: a next-fire far behind now (suspend, stall, forward clock
    # jump WHILE RUNNING) used to replay every missed occurrence as a
    # backdated scheduled run (DAG_MAX_CATCHUP per pass, each pass
    # immediately due again until the whole gap drained) regardless of
    # onMissed, whose default is skip. It must resume like the boot seed
    # instead: fire the current slot only if now itself matches, resync
    # strictly future, and (below) leave the gap to onMissed.
    yaml = (
        "dags:\n  - name: ff\n    schedule: '* * * * *'\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    d = cron._dag
    dagcfg = cron.cron_dags["ff"]
    created = []
    caught_up = []

    async def _noop(cfg, when, kind):
        created.append((when, kind))

    async def _catch(cfg, nd):
        caught_up.append(cfg.name)

    monkeypatch.setattr(d, "_create_run", _noop)
    monkeypatch.setattr(d, "_catch_up", _catch)
    # a fixed pass instant makes the fired slot exact (no wall-clock
    # dependence); the per-minute schedule always matches its minute.
    now_dt = datetime.datetime(2026, 3, 3, 12, 30, 45, tzinfo=_UTC)
    d._next_logical["ff"] = now_dt - datetime.timedelta(hours=5)
    with monkeypatch.context() as patch:
        # without a store, the run stays due
        patch.setattr(cron, "state_backend", None)
        await d._fire_forward(dagcfg, now_dt)
    created.clear()
    await d._fire_forward(dagcfg, now_dt)
    # exactly ONE run (the current slot, as a normal scheduled fire),
    # not the ~300 backdated occurrences of the 5h gap...
    assert created == [
        (datetime.datetime(2026, 3, 3, 12, 30, tzinfo=_UTC), "scheduled")
    ]
    # ...the index resynced strictly past the pass instant, so the next
    # pass cannot re-enter the gap...
    assert d._next_logical["ff"] > now_dt
    # ...and onMissed: skip (this dag's default) replayed nothing.
    assert caught_up == []


async def test_fire_forward_gap_hands_the_gap_to_onmissed(
    tmp_path, monkeypatch, dag_cron
):
    # the other half of the resume rule: a dag that ASKED for catch-up
    # (onMissed: run-all) hands the gap to the same catch-up the boot seed
    # uses (deadline, run-once coalesce and DAG_MAX_CATCHUP all apply
    # there), and an hourly schedule whose minute does not match now fires
    # no current slot at all.
    yaml = (
        "dags:\n  - name: fh\n    schedule: '0 * * * *'\n"
        "    onMissed: run-all\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    d = cron._dag
    dagcfg = cron.cron_dags["fh"]
    created = []
    caught_up = []

    async def _noop(cfg, when, kind):
        created.append((when, kind))

    async def _catch(cfg, nd, current):
        caught_up.append((cfg.name, nd))
        raise OSError("unreadable")  # which doesn't stop the schedule

    monkeypatch.setattr(d, "_create_run", _noop)
    monkeypatch.setattr(d, "_catch_up", _catch)
    now_dt = datetime.datetime(2026, 3, 3, 12, 30, 45, tzinfo=_UTC)
    d._next_logical["fh"] = now_dt - datetime.timedelta(hours=6)
    await d._fire_forward(dagcfg, now_dt)
    assert created == []  # 12:30 is not an occurrence of '0 * * * *'
    assert caught_up == [("fh", now_dt)]  # the gap went to onMissed
    # resynced to the NEXT hourly occurrence (a range, not an exact
    # instant: a schedule with no timezone fires in local time, and a
    # half-hour-offset host would shift the exact minute).
    assert (
        now_dt < d._next_logical["fh"] <= now_dt + datetime.timedelta(hours=1)
    )


async def test_fire_forward_gap_replays_past_a_manual_runs_logical_date(
    tmp_path, dag_cron
):
    # the gap path reads the same watermark as the boot seed
    cron = await dag_cron(_HOURLY)
    d = cron._dag
    dagcfg = cron.cron_dags["cu"]
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 3, 45, tzinfo=_UTC)
    await d._create_run(dagcfg, base, "scheduled")
    await d.trigger("cu", logical_date="2026-01-02T00:00:00Z")
    d._next_logical["cu"] = base + datetime.timedelta(hours=1)
    await d._fire_forward(dagcfg, now_dt)
    runs = await d.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 3


@pytest.mark.parametrize(
    ("lands", "replays"), [(False, [[1, 2, 3, 4]]), (True, [[1], [3, 4]])]
)
async def test_a_refused_run_leaves_one_replay(
    monkeypatch, dag_cron, lands, replays
):
    # The store refuses the current run of the first gap in two passes, and
    # each pass finds the missed run. The replay of the first pass takes on
    # what later ones find, even while it closes the checkpoint. If the
    # current run lands anyway, but not the checkpoint, only that replay knows
    # the missed run.
    cron = await dag_cron(_HOURLY)
    monkeypatch.setattr(cron, "_catchup_offset", lambda *args: 0.001)
    d, dagcfg = cron._dag, cron.cron_dags["cu"]
    dagcfg.schedule_job.timezone = _UTC
    slots = [
        datetime.datetime(2026, 1, 1, hour, tzinfo=_UTC) for hour in range(6)
    ]
    await d._create_run(dagcfg, slots[0], "scheduled")
    d._next_logical["cu"] = slots[1]
    create_run, refusals = d._create_run, [lands] * 2
    checkpoint, replayed = d._checkpoint_catchup, collections.defaultdict(list)
    closing, go = asyncio.Event(), asyncio.Event()

    async def create(dagcfg, slot, kind):
        if kind == "catchup":
            replayed[asyncio.current_task()].append(slot.hour)
        elif refusals:
            if refusals.pop():
                await create_run(dagcfg, slot, kind)
            _refuse()
        return await create_run(dagcfg, slot, kind)

    async def write(name, kind, watermark):
        if kind == "close":
            closing.set()
            await go.wait()
        await checkpoint(name, kind, watermark)

    monkeypatch.setattr(d, "_create_run", create)
    monkeypatch.setattr(d, "_checkpoint_catchup", write)
    if lands:
        monkeypatch.setattr(cron.state_backend, "append_record", _refuse)
    for slot in (slots[2], slots[5]):
        while d._next_logical["cu"] <= slot:
            with contextlib.suppress(OSError):
                await d._fire_forward(
                    dagcfg, slot + datetime.timedelta(seconds=20)
                )
            await asyncio.wait_for(closing.wait(), 10)
    go.set()
    await asyncio.gather(*d._catchup_tasks)
    # A replay leaves out the current run, because the cleanup of old runs
    # can delete it before the replay starts.
    assert sorted(replayed.values()) == replays
    runs = await d.list_runs("cu", limit=10)
    assert sorted(run["logicalDate"][11:13] for run in runs) == [
        "0{}".format(slot.hour) for slot in slots
    ]
    # "open", and "close" once the last run of each gap exists
    records = await cron.state_backend.list_records(d._catchup_stream("cu"))
    assert len(records) == (0 if lands else 3)


@pytest.mark.parametrize(
    ("deadline", "refused", "ends", "hours"),
    [
        (None, 1, (2, 4, 6), [0, 1, 2, 3, 4, 5, 6]),
        (7200, 1, (2, 4, 6), [0, 2, 4, 5, 6]),
        (1800, 1, (1.3, 3.3, 5.8), [0]),
        (None, 2, (2, 4, 6), [0, 2, 4, 6]),
    ],
)
async def test_a_failed_replay_is_repeated_after_another_gap(
    monkeypatch, dag_cron, deadline, refused, ends, hours
):
    # The store refuses the first run after the replay of the first gap has
    # taken on the runs of two later ones. The next try, which is the last
    # one, starts only what wasn't too old at the last gap.
    cron = await dag_cron(_HOURLY)
    monkeypatch.setattr(cron, "_catchup_offset", lambda *args: 0.001)
    d, dagcfg = cron._dag, cron.cron_dags["cu"]
    dagcfg.schedule_job.timezone = _UTC
    dagcfg.schedule_job.startingDeadlineSeconds = deadline
    start = datetime.datetime(2026, 1, 1, tzinfo=_UTC)
    await d._create_run(dagcfg, start, "scheduled")
    first = d._next_logical["cu"] = start + datetime.timedelta(hours=1)
    create_run, taken = d._create_run, asyncio.Event()
    refusals = [first] * refused

    async def create(dagcfg, slot, kind):
        if slot in refusals:
            await taken.wait()
            _refuse(refusals.pop())
        return await create_run(dagcfg, slot, kind)

    monkeypatch.setattr(d, "_create_run", create)
    for end in ends:
        now_dt = start + datetime.timedelta(hours=end, seconds=20)
        await d._fire_forward(dagcfg, now_dt)
    taken.set()
    await asyncio.gather(*d._catchup_tasks)
    runs = await d.list_runs("cu", limit=10)
    assert sorted(run["logicalDate"][11:13] for run in runs) == [
        "0{}".format(hour) for hour in hours
    ]
    assert not d._replays


@pytest.mark.parametrize(
    ("name", "elects", "end", "hours"),
    [
        ("cu", False, 2, [0, 1, 2]),
        ("cu", True, 2, [0, 2]),  # another leader may have started 1
        ("cu1", False, 2, [0, 2]),
        ("cu1", False, 1.5, [0, 1]),
    ],
)
async def test_fire_forward_gap_replays_the_runs_before_the_current_one(
    monkeypatch, dag_cron, name, elects, end, hours
):
    monkeypatch.setattr(dagrun, "DAG_MAX_CATCHUP", 1)  # finds only 1
    cron = await dag_cron(_HOURLY.replace("'0 *", "'0 0-9"))
    monkeypatch.setattr(cron, "_runs_on_one_node", lambda sched: elects)
    for dagcfg in cron.cron_dags.values():
        dagcfg.schedule_job.timezone = _UTC
    d = cron._dag
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    await d._create_run(cron.cron_dags[name], base, "scheduled")
    d._next_logical[name] = base + datetime.timedelta(hours=1)
    now_dt = base + datetime.timedelta(hours=end, seconds=20)
    await d._fire_forward(cron.cron_dags[name], now_dt)
    runs = await d.list_runs(name, limit=10)
    assert sorted(run["logicalDate"][11:13] for run in runs) == [
        "0{}".format(hour) for hour in hours
    ]


# ===========================================================================
# Catch-up + durable watermark branches.
# ===========================================================================


async def test_catch_up_deadline_not_binding(tmp_path, dag_cron):
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    sched = dagcfg.schedule_job
    sched.startingDeadlineSeconds = 1000000.0  # far wider than the gap
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    now_dt = datetime.datetime(2026, 1, 1, 2, 30, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, base, "scheduled")
    await cron._dag._catch_up(dagcfg, now_dt)
    # the cutoff falls before the watermark, so it never advances `after`:
    # both missed slots (01:00, 02:00) are still replayed.
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 2


async def test_catch_up_no_missed_slots_returns(tmp_path, dag_cron):
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    # the only prior run is the current slot; the next fire is in the
    # future, so nothing is missed.
    now_dt = datetime.datetime(2026, 1, 1, 3, 0, tzinfo=_UTC)
    await cron._dag._create_run(dagcfg, now_dt, "scheduled")
    await cron._dag._catch_up(dagcfg, now_dt)
    runs = await cron._dag.list_runs("cu", limit=10)
    assert [r["kind"] for r in runs].count("catchup") == 0


async def test_durable_watermark_counts_scheduled_and_catchup_runs(
    tmp_path, dag_cron
):
    cron = await dag_cron(_HOURLY)
    dagcfg = cron.cron_dags["cu"]
    backend = cron.state_backend
    cron.state_backend = None
    assert await cron._dag._durable_watermark(dagcfg) is None
    cron.state_backend = backend

    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    later = datetime.datetime(2026, 1, 2, 0, 0, tzinfo=_UTC)
    # the scan skips an undated run and the dated runs whose date a caller
    # chose; the scheduled run's date is the watermark.
    await cron._dag._create_doc(dagcfg, "manual-x", None, "manual")
    for kind in ("manual", "backfill", "recovery"):
        await cron._dag._create_doc(
            dagcfg, kind + "-later", later.isoformat(), kind
        )
    assert await cron._dag._durable_watermark(dagcfg) is None
    await cron._dag._create_doc(
        dagcfg, "sched-x", base.isoformat(), "scheduled"
    )
    assert await cron._dag._durable_watermark(dagcfg) == base
    # a catch-up run is the schedule's own, like a scheduled one
    await cron._dag._create_doc(dagcfg, "cu-x", later.isoformat(), "catchup")
    assert await cron._dag._durable_watermark(dagcfg) == later


_HOURLY_RETAIN_3 = (
    "dags:\n  - name: cu\n    schedule: '0 * * * *'\n"
    "    onMissed: run-all\n    retainRuns: 3\n    tasks:\n"
    "      - id: a\n        command: 'x'\n"
)


async def _finish_at(cron, run_key, created_at):
    """Finish run ``run_key`` of dag ``cu`` with the given ``createdAt``."""

    def _done(current):
        current["state"] = dag.SUCCESS
        current["createdAt"] = created_at
        return current, None

    await cron._dag._mutate("cu", run_key, _done)
    await cron._dag._release(("cu", run_key))


async def test_gc_keeps_the_catch_up_reference_behind_a_backfill(
    tmp_path, dag_cron
):
    # The backfill's runs are the newest by createdAt, so retention's
    # excess holds every scheduled run, the reference among them.
    cron = await dag_cron(_HOURLY_RETAIN_3)
    d = cron._dag
    backend = cron.state_backend
    dagcfg = cron.cron_dags["cu"]
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    for i, hours in enumerate((-2, -1, 0)):
        when = base + datetime.timedelta(hours=hours)
        ref, _ = await d._create_run(dagcfg, when, "scheduled")
        await _finish_at(cron, ref[1], 1000.0 + i)
    result = await d.backfill(
        "cu", "2025-12-01T01:00:00+00:00", "2025-12-01T03:00:00+00:00"
    )
    assert result["created"] == 3
    for i, run_key in enumerate(result["runKeys"]):
        await _finish_at(cron, run_key, 2000.0 + i)
    await d._gc_one_dag(backend, "cu", dagcfg)
    docs = await backend.list_documents("dagrun/cu")
    # one run past retainRuns: the reference
    assert sorted((b["kind"], b["logicalDate"]) for b in docs) == [
        ("backfill", "2025-12-01T01:00:00+00:00"),
        ("backfill", "2025-12-01T02:00:00+00:00"),
        ("backfill", "2025-12-01T03:00:00+00:00"),
        ("scheduled", base.isoformat()),
    ]
    assert await d._durable_watermark(dagcfg) == base
    # a restart at 03:30 owes 01:00, 02:00, and 03:00
    d._seeded.pop("cu", None)
    await d._seed_dag(dagcfg, base + datetime.timedelta(hours=3, minutes=30))
    docs = await backend.list_documents("dagrun/cu")
    catchups = sorted(b["logicalDate"] for b in docs if b["kind"] == "catchup")
    assert catchups == [
        (base + datetime.timedelta(hours=h)).isoformat() for h in (1, 2, 3)
    ]


async def test_gc_reference_is_the_latest_logical_date(tmp_path, dag_cron):
    cron = await dag_cron(_HOURLY_RETAIN_3)
    d = cron._dag
    backend = cron.state_backend
    dagcfg = cron.cron_dags["cu"]
    base = datetime.datetime(2026, 1, 1, 0, 0, tzinfo=_UTC)
    # in creation order; s04 has the latest logical date of the
    # schedule's runs and the second oldest createdAt
    runs = (
        ("s00", 0, "scheduled"),
        ("s04", 4, "scheduled"),
        ("c01", 1, "catchup"),
        ("c02", 2, "catchup"),
        ("c03", 3, "catchup"),
        ("m24", 24, "manual"),
    )
    for i, (run_key, hours, kind) in enumerate(runs):
        when = base + datetime.timedelta(hours=hours)
        await d._create_doc(dagcfg, run_key, when.isoformat(), kind)
        await _finish_at(cron, run_key, 1000.0 + i)
    # the excess is s00, s04, and c01; ordinary retention takes the
    # other two
    await d._gc_one_dag(backend, "cu", dagcfg)
    docs = await backend.list_documents("dagrun/cu")
    assert sorted(b["runKey"] for b in docs) == ["c02", "c03", "m24", "s04"]
    assert await d._durable_watermark(dagcfg) == base + datetime.timedelta(
        hours=4
    )
    # the newest three by createdAt plus the reference are all that remain
    await d._gc_one_dag(backend, "cu", dagcfg)
    assert len(await backend.list_documents("dagrun/cu")) == 4
    # a DAG gone from the configuration keeps no reference
    cron.cron_dags.clear()
    await d.gc_removed_dags(backend, {"cu"}, 0.0)
    assert await backend.list_documents("dagrun/cu") == []


async def test_create_run_naive_datetime_is_read_as_utc(tmp_path, dag_cron):
    cron = await dag_cron(_HOURLY)
    _set_cmd(cron, "cu", "a", [_PY, "-c", "pass"])
    dagcfg = cron.cron_dags["cu"]
    naive = datetime.datetime(2026, 5, 1, 12, 0)  # no tzinfo
    ref, created = await cron._dag._create_run(dagcfg, naive, "backfill")
    assert created
    assert ref[1].startswith("2026-05-01T12")  # keyed canonically as UTC
    await _drive(cron, "cu", ref[1])


# ===========================================================================
# Ownership plumbing: _try_own / _renew_loop / _release degraded branches.
# ===========================================================================


async def test_try_own_without_backend_fails_closed(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    backend = cron.state_backend
    cron.state_backend = None
    assert await cron._dag._try_own(dagcfg, ("lin", "rk")) is False
    cron.state_backend = backend


async def test_renew_loop_exits_when_ref_no_longer_owned(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    _instant_sleep(monkeypatch)
    # the ref is not in _owned, so there is nothing to renew.
    await asyncio.wait_for(cron._dag._renew_loop(("lin", "gone")), 5)


async def test_renew_loop_propagates_cancel(tmp_path, monkeypatch, dag_cron):
    cron = await dag_cron(_LINEAR)
    ref = ("lin", "rk-cancel")
    cron._dag._owned[ref] = Lease("dagadvance/lin/rk-cancel", "h#1", 1, 9e18)

    async def _cancel(lease, ttl):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron.state_backend, "renew_lease", _cancel)
    _instant_sleep(monkeypatch)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(cron._dag._renew_loop(ref), 5)


async def test_release_unowned_is_noop_and_propagates_cancel(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    # a ref this node never owned: nothing to release, no crash.
    await cron._dag._release(("lin", "never-owned"))

    ref = ("lin", "rk-rel")
    cron._dag._owned[ref] = Lease("dagadvance/lin/rk-rel", "h#1", 1, 9e18)

    async def _cancel(lease):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron.state_backend, "release_lease", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag._release(ref)


# ===========================================================================
# Adoption: full/incremental gating, error isolation, degraded read branches.
# ===========================================================================


async def test_adopt_orphans_incremental_pass_and_isolation(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    # push the full refresh into the future so this pass is incremental.
    d._next_full_adopt = dagrun._now() + 3600.0
    seen = []

    async def _spy(backend, name, dagcfg, *, full):
        seen.append(full)

    monkeypatch.setattr(d, "_adopt_one_dag", _spy)
    await d._adopt_orphans()
    assert seen == [False]
    monkeypatch.undo()

    # a per-dag adoption failure is isolated, not raised.
    async def _boom(backend, name, dagcfg, *, full):
        raise RuntimeError("adopt blew up")

    monkeypatch.setattr(d, "_adopt_one_dag", _boom)
    await d._adopt_orphans()
    monkeypatch.undo()

    # a CancelledError propagates.
    async def _cancel(backend, name, dagcfg, *, full):
        raise asyncio.CancelledError()

    monkeypatch.setattr(d, "_adopt_one_dag", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await d._adopt_orphans()


async def test_adopt_one_dag_keys_timeout_returns(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]

    async def _timeout(ns):
        raise TimeoutError()

    monkeypatch.setattr(cron.state_backend, "list_document_keys", _timeout)
    await cron._dag._adopt_one_dag(
        cron.state_backend, "lin", dagcfg, full=False
    )


async def test_adopt_one_dag_keys_none_falls_back_to_full(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    d = cron._dag
    dagcfg = cron.cron_dags["lin"]
    open_key = (await d.trigger("lin"))["runKey"]
    for ref in list(d._owned):
        d._drop_owned(ref)

    async def _no_keys(ns):
        return None

    monkeypatch.setattr(cron.state_backend, "list_document_keys", _no_keys)
    # keys None: the pass falls through to the full body listing, which
    # still adopts the active run.
    await d._adopt_one_dag(cron.state_backend, "lin", dagcfg, full=False)
    assert ("lin", open_key) in d._owned
    monkeypatch.undo()
    await _drive(cron, "lin", open_key)


async def test_adopt_one_dag_read_timeout_returns(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    dagcfg = cron.cron_dags["lin"]
    assert await d._create_doc(dagcfg, "active-k", None, "manual")
    d._terminal_run_keys.pop("lin", None)

    async def _timeout(ns, key):
        raise TimeoutError()

    monkeypatch.setattr(cron.state_backend, "read_document", _timeout)
    await d._adopt_one_dag(cron.state_backend, "lin", dagcfg, full=False)


async def test_adopt_one_dag_skips_deleted_and_nonstr_runkey(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    dagcfg = cron.cron_dags["lin"]
    assert await d._create_doc(dagcfg, "gone-k", None, "manual")
    assert await d._create_doc(dagcfg, "weird-k", None, "manual")
    d._terminal_run_keys.pop("lin", None)

    async def _read(ns, key):
        if key == "gone-k":
            return None  # deleted since the listing
        return {"state": dag.RUNNING, "runKey": 123, "tasks": {}}

    monkeypatch.setattr(cron.state_backend, "read_document", _read)
    await d._adopt_one_dag(cron.state_backend, "lin", dagcfg, full=False)
    assert ("lin", "weird-k") not in d._owned  # non-str runKey never owned


async def test_adopt_one_dag_full_timeout_and_nonstr_runkeys(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    dagcfg = cron.cron_dags["lin"]

    async def _timeout(ns):
        raise TimeoutError()

    monkeypatch.setattr(cron.state_backend, "list_documents", _timeout)
    await d._adopt_one_dag(cron.state_backend, "lin", dagcfg, full=True)
    monkeypatch.undo()

    async def _docs(ns):
        return [
            {"state": dag.SUCCESS, "runKey": 1, "tasks": {}},  # terminal
            {"state": dag.RUNNING, "runKey": 2, "tasks": {}},  # active
        ]

    monkeypatch.setattr(cron.state_backend, "list_documents", _docs)
    await d._adopt_one_dag(cron.state_backend, "lin", dagcfg, full=True)
    # neither non-str run key is cached or owned.
    assert d._terminal_run_keys["lin"] == set()


# ===========================================================================
# Advancing: _advance_owned, unusable-lease back-off, exception-after-drop,
# _lease_usable cancel.
# ===========================================================================


async def test_advance_owned_advances_due_ref(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    ref = ("lin", run_key)
    if ref in cron._dag._owned:
        cron._dag._wake[ref] = 0.0
        await cron._dag._advance_owned(dagrun._now())
    await _drive(cron, "lin", run_key)


async def test_a_pass_lets_an_advance_under_way_go_on(dag_cron, monkeypatch):
    # Otherwise, a pass does the next round of a large fan-out itself, and all
    # other runs wait for it.
    d = (await dag_cron(_LINEAR))._dag
    ref, rounds, answer = ("lin", "run"), [], asyncio.Event()

    async def one_round(ref):
        rounds.append(ref)
        await answer.wait()

    monkeypatch.setattr(d, "_advance_locked", one_round)
    d._owned[ref] = Lease("dagadvance/lin/run", "h#1", 1, 9e18)
    advance = asyncio.create_task(d.advance_one(ref))
    await asyncio.sleep(0)
    await asyncio.wait_for(d._advance_owned(dagrun._now()), 10)
    answer.set()
    await advance
    assert rounds == [ref] * 2


async def test_advance_locked_backs_off_on_unusable_lease(tmp_path, dag_cron):
    yaml = (
        "dags:\n  - name: ul\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    dagcfg = cron.cron_dags["ul"]
    run_key = "manual-ul"
    assert await cron._dag._create_doc(dagcfg, run_key, None, "manual")
    ref = ("ul", run_key)
    lease_name = cron._dag._lease_name(ref)
    lease = await cron.state_backend.acquire_lease(
        lease_name, cron._slot_holder(), 30.0
    )
    cron._dag._owned[ref] = lease
    cron._dag._locks.setdefault(ref, asyncio.Lock())
    # expired but nobody took it over: _lease_usable fails closed yet keeps
    # ownership, so the advance backs off instead of touching the run.
    lease.expires_at = dagrun._now() - 5.0
    await cron._dag.advance_one(ref)
    assert ref in cron._dag._owned
    assert cron._dag._wake[ref] > dagrun._now()


async def test_advance_locked_exception_after_ownership_lost(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    ref = ("lin", "rk-exc")
    d._owned[ref] = Lease("dagadvance/lin/rk-exc", "h#1", 1, 9e18)
    d._locks.setdefault(ref, asyncio.Lock())

    async def _boom(dagcfg, r):
        d._drop_owned(r)  # ownership lost mid-advance
        raise RuntimeError("advance blew up")

    monkeypatch.setattr(d, "_do_advance", _boom)
    await d.advance_one(ref)  # swallowed; no wake set (no longer owned)
    assert ref not in d._owned
    assert ref not in d._wake


async def test_lease_usable_propagates_cancel(tmp_path, monkeypatch, dag_cron):
    yaml = (
        "dags:\n  - name: lc\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    ref = ("lc", "rk")
    lease = Lease(cron._dag._lease_name(ref), "h#1", 1, dagrun._now() - 5.0)

    async def _cancel(name):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron.state_backend, "read_lease", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag._lease_usable(ref, lease)


# ===========================================================================
# _do_advance: expansion second-RMW edge cases, wide fan-out defer, empty
# fan-out terminalising after the claim, and a launch CancelledError.
# ===========================================================================

_EXPAND = (
    "dags:\n  - name: xd\n    tasks:\n"
    "      - id: gen\n        command: 'x'\n"
    "      - id: work\n        command: 'x'\n        dependsOn:\n"
    "          - gen\n        expand:\n"
    "          fromTask: gen\n          key: items\n"
)


async def _advance_expand_setup(cron, tmp_path):
    """Push a one-item list from gen, let gen finish, and quiesce the
    spawned auto-advance so a counted advance is the only one that runs."""
    items_file = tmp_path / "items.json"
    items_file.write_text('["only"]')
    _set_cmd(
        cron,
        "xd",
        "gen",
        [
            _PY,
            "-m",
            "cronstable",
            "xcom",
            "push",
            "--key",
            "items",
            str(items_file),
        ],
    )
    _set_cmd(cron, "xd", "work", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("xd"))["runKey"]
    await _reap_running(cron)  # gen finishes; its completion lands
    pend = [t for t in list(cron._pending_state_writes) if not t.done()]
    for t in pend:
        t.cancel()
    await asyncio.gather(*pend, return_exceptions=True)
    return run_key


async def test_do_advance_expansion_second_rmw_edge_cases(tmp_path, dag_cron):
    cron = await dag_cron(_EXPAND)
    run_key = await _advance_expand_setup(cron, tmp_path)
    ref = ("xd", run_key)
    body = await cron._dag.get_run("xd", run_key)
    assert body["tasks"]["gen"]["state"] == dag.SUCCESS
    orig = cron._dag._mutate

    # 1. the plan_and_claim RMW gets no backend answer (result None): the
    # advance returns without expanding.
    calls = {"n": 0}

    async def _no_answer(dag_name, key, transform):
        calls["n"] += 1
        if calls["n"] == 2:
            return None, None
        return await orig(dag_name, key, transform)

    cron._dag._mutate = _no_answer
    await cron._dag.advance_one(ref)
    body = await cron._dag.get_run("xd", run_key)
    assert "work" not in body.get("mapped", {})

    # 2. the plan_and_claim RMW returns a result but no stored body
    # (claimed None): the launch loop runs over an empty result and the
    # advance schedules a wake without crashing.
    calls2 = {"n": 0}

    async def _no_body(dag_name, key, transform):
        calls2["n"] += 1
        if calls2["n"] == 2:
            return None, dag.AdvanceResult()
        return await orig(dag_name, key, transform)

    cron._dag._mutate = _no_body
    await cron._dag.advance_one(ref)
    cron._dag._mutate = orig

    # the blips clear and the run finishes normally.
    body = await _drive(cron, "xd", run_key)
    assert body["state"] == dag.SUCCESS, _states(body)


async def test_launch_cancel_propagates_out_of_advance(
    tmp_path, monkeypatch, dag_cron
):
    yaml = (
        "dags:\n  - name: lp\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "lp", "a", [_PY, "-c", "pass"])

    async def _cancel(dagcfg, ref, run_id, intent, *rest):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron._dag, "_launch_task", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag.trigger("lp")


async def test_wide_fanout_defers_then_completes(tmp_path, dag_cron):
    cron = await dag_cron(_EXPAND)
    n = dag.MAX_CLAIMS_PER_PASS + 2
    items_file = tmp_path / "items.json"
    items_file.write_text(json.dumps(list(range(n))))
    _set_cmd(
        cron,
        "xd",
        "gen",
        [
            _PY,
            "-m",
            "cronstable",
            "xcom",
            "push",
            "--key",
            "items",
            str(items_file),
        ],
    )
    _set_cmd(cron, "xd", "work", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("xd"))["runKey"]
    # a fan-out wider than the claim quota defers the surplus to a prompt
    # re-service, then converges.
    body = await _drive(cron, "xd", run_key, max_rounds=200)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert len(body["mapped"]["work"]["items"]) == n


async def test_empty_fanout_terminalises_after_claim(tmp_path, dag_cron):
    yaml = (
        "dags:\n  - name: ez\n    tasks:\n"
        "      - id: gen\n        command: 'x'\n"
        "      - id: work\n        command: 'x'\n        dependsOn:\n"
        "          - gen\n        expand:\n"
        "          fromTask: gen\n          key: items\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "ez", "gen", [_PY, "-c", "pass"])  # publishes nothing
    _set_cmd(cron, "ez", "work", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("ez"))["runKey"]
    # gen succeeds without a list, so the mapped task expands to zero
    # instances and the run terminalises on the claim RMW.
    body = await _drive(cron, "ez", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["mapped"]["work"]["items"] == []


# ===========================================================================
# Completion routing: unknown-dag no-op, flush/finish/queue/retry branches.
# ===========================================================================


async def test_on_task_finished_unknown_dag_is_noop(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)

    class _FakeRunning:
        dag_ref = dagrun._DagRef(
            dag_name="ghost",
            run_key="rk",
            run_id="rid",
            task_id="a",
            taskkey="a",
            proc="p",
            attempt=0,
        )
        fail_reason = None
        resource_usage = None
        retcode = 0

    await cron._dag.on_task_finished(_FakeRunning())
    assert not cron._dag._completion_buffer


async def test_flush_completions_propagates_cancel(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    ref = ("lin", "rk-fc")
    cron._dag._completion_buffer[ref] = [{"taskkey": "a", "taskId": "a"}]

    async def _cancel(r, entries):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron._dag, "_flush_run_completions", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag.flush_completions()


async def test_flush_run_completions_propagates_cancel(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    run_key = "manual-frc"
    assert await cron._dag._create_doc(dagcfg, run_key, None, "manual")
    ref = ("lin", run_key)
    entry = {
        "taskkey": "a",
        "taskId": "a",
        "success": True,
        "exitCode": 0,
        "failReason": None,
        "proc": "tok",
        "attempt": 0,
        "poke": None,
        "resources": None,
    }

    async def _cancel(name, key, transform):
        raise asyncio.CancelledError()

    cron._dag._mutate = _cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._dag._flush_run_completions(ref, [entry])


async def test_finish_task_queues_on_error_and_propagates_cancel(
    tmp_path, dag_cron
):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    run_key = "manual-ft"
    assert await cron._dag._create_doc(dagcfg, run_key, None, "manual")
    ref = ("lin", run_key)
    orig = cron._dag._mutate

    async def _boom(name, key, transform):
        raise RuntimeError("store stall")

    cron._dag._mutate = _boom
    await cron._dag._finish_task(
        dagcfg,
        ref,
        "a",
        "a",
        success=True,
        exit_code=0,
        fail_reason=None,
        proc="tok",
        attempt=0,
    )
    assert (ref, "a") in cron._dag._pending_completions

    async def _cancel(name, key, transform):
        raise asyncio.CancelledError()

    cron._dag._mutate = _cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._dag._finish_task(
            dagcfg,
            ref,
            "a",
            "a",
            success=True,
            exit_code=0,
            fail_reason=None,
            proc="tok",
            attempt=0,
        )
    cron._dag._mutate = orig
    await _drain_pending(cron)


async def test_queue_completion_backs_off_on_repeat(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    ref = ("lin", "rk-q")
    d._queue_completion(
        ref,
        "a",
        "a",
        success=True,
        exit_code=0,
        fail_reason=None,
        proc="tok",
        attempt=0,
        poke=None,
    )
    first = d._pending_completions[(ref, "a")]["delay"]
    d._queue_completion(
        ref,
        "a",
        "a",
        success=True,
        exit_code=0,
        fail_reason=None,
        proc="tok",
        attempt=0,
        poke=None,
    )
    second = d._pending_completions[(ref, "a")]["delay"]
    assert second == min(first * 2.0, dagrun.COMPLETION_RETRY_MAX_DELAY)
    assert second > first


async def test_retry_completions_skips_not_due_and_removed_dag(
    tmp_path, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    # not yet due: left queued.
    not_due = (("lin", "rk"), "a")
    d._pending_completions[not_due] = {
        "ref": ("lin", "rk"),
        "taskkey": "a",
        "taskId": "a",
        "success": True,
        "exitCode": 0,
        "failReason": None,
        "proc": "tok",
        "attempt": 0,
        "poke": None,
        "resources": None,
        "delay": 5.0,
        "nextTryAt": dagrun._now() + 3600.0,
    }
    # due, but for a dag the reload removed: dropped.
    gone = (("ghost", "rk"), "a")
    d._pending_completions[gone] = {
        "ref": ("ghost", "rk"),
        "taskkey": "a",
        "taskId": "a",
        "success": True,
        "exitCode": 0,
        "failReason": None,
        "proc": "tok",
        "attempt": 0,
        "poke": None,
        "resources": None,
        "delay": 5.0,
        "nextTryAt": 0.0,
    }
    # a dropped completion keeps its launch key (the task ran, so its
    # RUNNING entry is not a lost claim), as does a queued one
    d._launched[("lin", "rk")] = {("a", 0, 0): True}
    d._launched[("ghost", "rk")] = {("a", 0, 0): True}
    await d._retry_completions(dagrun._now())
    assert not_due in d._pending_completions
    assert gone not in d._pending_completions
    assert d._launched == {
        ("lin", "rk"): {("a", 0, 0): True},
        ("ghost", "rk"): {("a", 0, 0): True},
    }


# ===========================================================================
# reconcile_on_boot / approve / backfill / get_run degraded guards.
# ===========================================================================


async def test_reconcile_on_boot_no_backend_and_nonstr_runkey(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    cron.state_backend = None
    await cron._dag.reconcile_on_boot()  # no backend: early return
    cron.state_backend = backend

    async def _docs(ns):
        return [{"state": dag.RUNNING, "runKey": 123, "tasks": {}}]

    monkeypatch.setattr(cron.state_backend, "list_documents", _docs)
    cron._dag.forget()
    await cron._dag.reconcile_on_boot()  # non-str runKey skipped
    assert not cron._dag._owned


async def test_approve_unknown_dag(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    res = await cron._dag.approve("ghost", "rk", "gate", approved=True, by="x")
    assert res == {"ok": False, "reason": "workflow not found"}


async def test_backfill_unscheduled_or_unknown_dag(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)  # lin has no schedule
    res = await cron._dag.backfill(
        "lin", "2026-01-01T00:00:00+00:00", "2026-01-01T01:00:00+00:00"
    )
    assert res == {"ok": False, "reason": "scheduled workflow not found"}
    res2 = await cron._dag.backfill(
        "ghost", "2026-01-01T00:00:00+00:00", "2026-01-01T01:00:00+00:00"
    )
    assert res2["ok"] is False


async def test_get_run_unknown_dag_is_none(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    assert await cron._dag.get_run("ghost", "rk") is None


# ===========================================================================
# Rollup / xcom_for_run cancellation propagation (never swallowed).
# ===========================================================================


async def test_bulk_rollup_propagates_cancel(tmp_path, monkeypatch, dag_cron):
    cron = await dag_cron(_XC_YAML)

    async def _cancel(ns):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron.state_backend, "list_documents", _cancel)
    ns = cron._dag._ns("xc")
    with pytest.raises(asyncio.CancelledError):
        await cron._dag._bulk_rollup(cron.state_backend, ns, "xc")


async def test_dag_run_rollup_propagates_cancel_on_keys_and_read(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    await _mint_run(cron, "r1")

    async def _cancel_keys(ns):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron.state_backend, "list_document_keys", _cancel_keys)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag._dag_run_rollup(cron.state_backend, "xc")
    monkeypatch.undo()

    async def _cancel_read(ns, key):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron.state_backend, "read_document", _cancel_read)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag._dag_run_rollup(cron.state_backend, "xc")


async def test_xcom_for_run_propagates_cancel_on_list_and_blob(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_XC_YAML)
    run_id = await _mint_run(cron, "r1")
    scope = dag.xcom_scope("xc", str(run_id))
    await jobstate.artifact_put(cron.state_backend, scope, "a/k", b"hi")

    async def _cancel_list(*a, **k):
        raise asyncio.CancelledError()

    monkeypatch.setattr(jobstate, "artifact_list", _cancel_list)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag.xcom_for_run("xc", "r1")
    monkeypatch.undo()

    async def _cancel_blob(digest):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron.state_backend, "get_blob", _cancel_blob)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag.xcom_for_run("xc", "r1")


# ===========================================================================
# GC branches: no-backend, isolation, empty run key, prune-error swallow,
# removed-dag non-str run key + cancellation.
# ===========================================================================


async def test_gc_runs_no_backend_isolation_and_cancel(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    backend = cron.state_backend
    cron.state_backend = None
    await d._gc_runs()  # no backend: early return
    cron.state_backend = backend

    async def _boom(backend_, name, dagcfg):
        raise RuntimeError("gc blew up")

    monkeypatch.setattr(d, "_gc_one_dag", _boom)
    await d._gc_runs()  # a per-dag failure is isolated
    monkeypatch.undo()

    async def _cancel(backend_, name, dagcfg):
        raise asyncio.CancelledError()

    monkeypatch.setattr(d, "_gc_one_dag", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await d._gc_runs()


async def test_gc_one_dag_skips_empty_run_key(tmp_path, monkeypatch, dag_cron):
    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    dagcfg = cron.cron_dags["rt"]

    async def _docs(ns):
        return [
            {
                "runKey": "",
                "state": dag.SUCCESS,
                "createdAt": 1.0,
                "tasks": {},
            },
            {
                "runKey": "keep",
                "state": dag.SUCCESS,
                "createdAt": 2.0,
                "tasks": {},
            },
        ]

    monkeypatch.setattr(cron.state_backend, "list_documents", _docs)
    deleted = []

    async def _spy_delete(backend, name, runs):
        deleted.extend(runs)

    monkeypatch.setattr(cron._dag, "_delete_run_batch", _spy_delete)
    # excess is 1; the oldest terminal run has an empty run key and is
    # skipped rather than deleted.
    await cron._dag._gc_one_dag(cron.state_backend, "rt", dagcfg)
    assert deleted == []


async def test_delete_run_swallows_prune_error(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    (key,) = await _seed_terminal_runs(cron.state_backend, "lin", 1)
    pruned = []

    async def _boom(stream, keep):
        pruned.append(stream)
        raise RuntimeError("prune blew up")

    monkeypatch.setattr(cron.state_backend, "prune_records", _boom)
    # a run_id present means the XCom prune is attempted; its failure is
    # swallowed while the document itself is still deleted.
    await _delete_one(cron, "lin", key, "id000")
    assert len(pruned) == 1
    assert await cron._dag.get_run("lin", key) is None


async def test_gc_removed_dags_nonstr_runkey_and_cancel(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    del cron.cron_dags["lin"]  # gone from every live config

    async def _docs(ns):
        return [{"state": dag.SUCCESS, "runKey": 123, "tasks": {}}]

    monkeypatch.setattr(cron.state_backend, "list_documents", _docs)
    deleted = []

    async def _spy(backend, name, runs):
        deleted.extend(runs)

    monkeypatch.setattr(cron._dag, "_delete_run_batch", _spy)
    await cron._dag.gc_removed_dags(cron.state_backend, {"lin"}, grace=0.0)
    assert deleted == []  # non-str run key skipped
    monkeypatch.undo()

    async def _cancel(ns):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cron.state_backend, "list_documents", _cancel)
    with pytest.raises(asyncio.CancelledError):
        await cron._dag.gc_removed_dags(cron.state_backend, {"lin"}, grace=0.0)


async def _seed_terminal_runs(backend, name, count, first=0):
    """Write ``count`` finished run documents of dag ``name``; their keys."""
    keys = []
    for i in range(first, first + count):
        key = "r%03d" % i
        body = {
            "dag": name,
            "runKey": key,
            "runId": "id%03d" % i,
            "state": dag.SUCCESS,
            "kind": "scheduled",
            "createdAt": 1000.0 + i,
            "updatedAt": 1000.0 + i,
            "tasks": {},
            "mapped": {},
        }
        await backend.mutate_document(
            "dagrun/" + name, key, lambda _cur, b=body: (b, None)
        )
        keys.append(key)
    return keys


def _listed(keys):
    """The runs that :func:`_seed_terminal_runs` wrote under ``keys``, as a
    retention pass lists them, without their run IDs."""
    return [(key, None, 1000.0 + int(key[1:])) for key in keys]


async def _delete_one(cron, name, run_key, run_id, created_at=1000.0):
    """Run retention's delete of one run: a batch of one.  ``created_at``
    defaults to that of the first run of :func:`_seed_terminal_runs`."""
    await cron._dag._delete_run_batch(
        cron.state_backend, name, [(run_key, run_id, created_at)]
    )


def _count_full_listings(monkeypatch, backend):
    """Count ``list_documents`` calls per namespace on ``backend``."""
    calls = {}
    real = backend.list_documents

    async def _counted(namespace, **kwargs):
        calls[namespace] = calls.get(namespace, 0) + 1
        return await real(namespace, **kwargs)

    monkeypatch.setattr(backend, "list_documents", _counted)
    return calls


def _count_keyed_listings(monkeypatch, backend):
    """Count ``list_documents_keyed`` calls per namespace on ``backend``."""
    calls = {}
    real = backend.list_documents_keyed

    async def _counted(namespace, key_prefix, **kwargs):
        calls[namespace] = calls.get(namespace, 0) + 1
        return await real(namespace, key_prefix, **kwargs)

    monkeypatch.setattr(backend, "list_documents_keyed", _counted)
    return calls


@pytest.mark.parametrize("excess, batches", [(2, 1), (7, 3)])
async def test_gc_pass_lists_the_runs_once_however_many_runs_go(
    excess, batches, monkeypatch, dag_cron
):
    monkeypatch.setattr(dagrun, "GC_LEASE_BATCH", 3)
    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 1 + excess)
    calls = _count_full_listings(monkeypatch, backend)
    keyed = _count_keyed_listings(monkeypatch, backend)
    await cron._dag._gc_one_dag(backend, "rt", cron.cron_dags["rt"])
    assert await backend.list_document_keys("dagrun/rt") == [keys[-1]]
    # One listing of the runs and one of the recovery batches for the
    # whole pass.  Under the leases of each batch of deleted runs, one
    # call reads the recovery runs and one the recovery batches.
    assert calls == {"dagrun/rt": 1, "recoverybatch/rt": 1}
    assert keyed == {"dagrun/rt": batches, "recoverybatch/rt": batches}


async def test_delete_run_batch_holds_every_lease_through_the_check(
    monkeypatch, dag_cron
):
    # The references are read while every run of the batch is leased, and
    # each lease is released once its own run is deleted.  A run whose
    # lease is held elsewhere stays.
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "lin", 3)
    busy = await backend.acquire_lease(
        cron._dag._lease_name(("lin", keys[1])), "someone-else", 60
    )
    assert busy is not None
    events = []
    real_acquire = backend.acquire_lease
    real_release = backend.release_lease
    real_keyed = backend.list_documents_keyed
    real_delete = backend.mutate_document

    async def acquire(name, holder, ttl):
        lease = await real_acquire(name, holder, ttl)
        events.append("lease" if lease is not None else "busy")
        return lease

    async def release(lease):
        events.append("release")
        return await real_release(lease)

    async def keyed(namespace, key_prefix, **kwargs):
        events.append("check")
        return await real_keyed(namespace, key_prefix, **kwargs)

    async def delete(namespace, key, transform):
        events.append("delete")
        return await real_delete(namespace, key, transform)

    monkeypatch.setattr(backend, "acquire_lease", acquire)
    monkeypatch.setattr(backend, "release_lease", release)
    monkeypatch.setattr(backend, "list_documents_keyed", keyed)
    monkeypatch.setattr(backend, "mutate_document", delete)
    await cron._dag._delete_run_batch(backend, "lin", _listed(keys))
    assert events == [
        "lease",
        "busy",
        "lease",
        "check",
        "check",
        "delete",
        "release",
        "delete",
        "release",
    ]
    assert await backend.list_document_keys("dagrun/lin") == [keys[1]]


async def test_delete_run_batch_stops_deleting_at_half_the_lease_ttl(
    monkeypatch, dag_cron
):
    # A slow store must not carry a delete past the run's lease, so the
    # batch leaves the runs it has not reached for the next pass.
    from types import SimpleNamespace

    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "lin", 3)
    clock = [1000.0]
    # the module's own clock: the event loop keeps the real one
    monkeypatch.setattr(
        dagrun,
        "time",
        SimpleNamespace(time=dagrun.time.time, monotonic=lambda: clock[0]),
    )
    real_delete = backend.mutate_document

    async def slow_delete(namespace, key, transform):
        clock[0] += dagrun.GC_LEASE_TTL / 2
        return await real_delete(namespace, key, transform)

    monkeypatch.setattr(backend, "mutate_document", slow_delete)
    await cron._dag._delete_run_batch(backend, "lin", _listed(keys))
    assert await backend.list_document_keys("dagrun/lin") == keys[1:]
    # the leases went back, so the next batch takes the runs
    monkeypatch.undo()
    await cron._dag._delete_run_batch(backend, "lin", _listed(keys))
    assert await backend.list_document_keys("dagrun/lin") == []


async def test_delete_run_batch_deletes_past_a_release_that_fails(
    monkeypatch, dag_cron
):
    # A lease that cannot be released lapses with its TTL.  The batch
    # deletes the runs behind it and releases their leases at the end.
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "lin", 3)
    events = []
    real_release = backend.release_lease
    real_delete = backend.mutate_document

    async def release(lease):
        events.append("release")
        if events.count("release") == 1:
            raise OSError("store went away")
        return await real_release(lease)

    async def delete(namespace, key, transform):
        events.append("delete")
        return await real_delete(namespace, key, transform)

    monkeypatch.setattr(backend, "release_lease", release)
    monkeypatch.setattr(backend, "mutate_document", delete)
    await cron._dag._delete_run_batch(backend, "lin", _listed(keys))
    assert events == ["delete", "release", "delete", "delete"] + [
        "release"
    ] * 2
    assert await backend.list_document_keys("dagrun/lin") == []


def _slow_lease_clock(monkeypatch, backend):
    """A clock for dagrun that each lease acquire moves on by an eighth
    of the lease TTL."""
    from types import SimpleNamespace

    clock = [1000.0]
    # the module's own clock: the event loop keeps the real one
    monkeypatch.setattr(
        dagrun,
        "time",
        SimpleNamespace(time=dagrun.time.time, monotonic=lambda: clock[0]),
    )
    real_acquire = backend.acquire_lease

    async def slow_acquire(name, holder, ttl):
        clock[0] += dagrun.GC_LEASE_TTL / 8
        return await real_acquire(name, holder, ttl)

    monkeypatch.setattr(backend, "acquire_lease", slow_acquire)
    return clock


async def test_delete_run_batch_deletes_on_a_store_slow_to_lease(
    monkeypatch, dag_cron
):
    # Leasing the whole batch would take longer than half the lease TTL.
    # The batch stops taking leases after a quarter of the TTL and deletes
    # the runs it holds.  The runs it left go to a later batch.
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "lin", 5)
    runs = _listed(keys)
    _slow_lease_clock(monkeypatch, backend)
    await cron._dag._delete_run_batch(backend, "lin", runs)
    assert await backend.list_document_keys("dagrun/lin") == keys[2:]
    await cron._dag._delete_run_batch(backend, "lin", runs[2:])
    assert await backend.list_document_keys("dagrun/lin") == keys[4:]


async def test_delete_run_batch_times_each_delete_from_its_own_lease(
    monkeypatch, dag_cron
):
    # The reference read ends half a lease TTL after the first acquire and
    # sooner than that after the second.  The second run is deleted inside
    # its lease, and the first stays for the next pass.
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "lin", 2)
    runs = _listed(keys)
    clock = _slow_lease_clock(monkeypatch, backend)
    real_keyed = backend.list_documents_keyed

    async def slow_keyed(namespace, key_prefix, **kwargs):
        clock[0] += dagrun.GC_LEASE_TTL / 8
        return await real_keyed(namespace, key_prefix, **kwargs)

    monkeypatch.setattr(backend, "list_documents_keyed", slow_keyed)
    await cron._dag._delete_run_batch(backend, "lin", runs)
    assert await backend.list_document_keys("dagrun/lin") == keys[:1]
    # its lease went back, so the next batch takes the run
    monkeypatch.undo()
    await cron._dag._delete_run_batch(backend, "lin", runs)
    assert await backend.list_document_keys("dagrun/lin") == []


def test_recovery_references_names_the_runs_a_recovery_still_needs():
    # One rule serves the retention pass's first cut and the check that it
    # repeats under the leases.
    runs = [
        {"recovery": {"status": "preparing", "sourceRunKey": "preparing"}},
        {"recovery": {"status": "failed", "sourceRunKey": "prepared"}},
        {"runKey": "plain"},
    ]
    batches = [
        {"plans": [{"sourceRunKey": "open"}], "expiresAt": 200.0},
        {
            "plans": [{"sourceRunKey": "complete"}],
            "expiresAt": 200.0,
            "complete": True,
        },
        {"plans": [{"sourceRunKey": "expired"}], "expiresAt": 50.0},
        {"plans": [{"sourceRunKey": "undated"}]},
    ]
    assert dagrun._recovery_references(runs, batches, 100.0) == {
        "preparing",
        "open",
        "undated",
    }


async def test_gc_removed_dag_lists_its_namespace_once(monkeypatch, dag_cron):
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    await _seed_terminal_runs(backend, "lin", 5)
    del cron.cron_dags["lin"]  # gone from every live config
    calls = _count_full_listings(monkeypatch, backend)
    keyed = _count_keyed_listings(monkeypatch, backend)
    await cron._dag.gc_removed_dags(backend, {"lin"}, grace=0.0)
    assert await backend.list_document_keys("dagrun/lin") == []
    assert calls == {"dagrun/lin": 1}
    # the references are read once, under the leases of the deleted runs
    assert keyed == {"dagrun/lin": 1, "recoverybatch/lin": 1}


async def test_gc_removed_dag_keeps_a_key_that_holds_a_run_created_later(
    monkeypatch, dag_cron
):
    # After the listing, the first key holds a finished run with the listed
    # run ID and a later createdAt.  A recovery that is accepted again on a
    # node that still configures the workflow creates such a run.
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "lin", 2)
    del cron.cron_dags["lin"]  # gone from every live config
    real = backend.list_documents

    def created_later(body):
        body["createdAt"] = 9000.0
        return body, None

    async def _then_replace(namespace, **kwargs):
        docs = await real(namespace, **kwargs)
        await backend.mutate_document("dagrun/lin", keys[0], created_later)
        return docs

    monkeypatch.setattr(backend, "list_documents", _then_replace)
    await cron._dag.gc_removed_dags(backend, {"lin"}, grace=0.0)
    monkeypatch.undo()
    assert await backend.list_document_keys("dagrun/lin") == keys[:1]


def _preparing_recovery(name, source_key, status="preparing"):
    """A recovery run document of dag ``name`` that replays ``source_key``."""
    return {
        "dag": name,
        "runKey": "recovery-abc",
        "runId": "abc",
        "state": dag.RUNNING,
        "kind": "recovery",
        "createdAt": 5000.0,
        "updatedAt": 5000.0,
        "tasks": {},
        "mapped": {},
        "recovery": {"status": status, "sourceRunKey": source_key},
    }


async def test_delete_run_spares_the_source_of_a_preparing_recovery(dag_cron):
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    (source,) = await _seed_terminal_runs(backend, "lin", 1)

    async def _write(status):
        body = _preparing_recovery("lin", source, status)
        await backend.mutate_document(
            "dagrun/lin", body["runKey"], lambda _cur: (body, None)
        )

    await _write("preparing")
    await _delete_one(cron, "lin", source, "id000")
    assert await cron._dag._read("lin", source) is not None
    # a recovery of ANOTHER run does not hold this one
    other = _preparing_recovery("lin", "someone-else")
    other["runKey"] = "recovery-def"
    await backend.mutate_document(
        "dagrun/lin", other["runKey"], lambda _cur: (other, None)
    )
    await _write("ready")
    await _delete_one(cron, "lin", source, "id000")
    assert await cron._dag._read("lin", source) is None


async def test_delete_run_keeps_the_source_of_an_unreadable_recovery(
    dag_cron, monkeypatch
):
    # A preparing recovery whose document cannot be read just now still
    # holds its source: the delete fails where a best-effort read would
    # take the document for absent.
    import errno
    import os

    from cronstable import state

    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    (source,) = await _seed_terminal_runs(backend, "lin", 1)
    body = _preparing_recovery("lin", source)
    await backend.mutate_document(
        "dagrun/lin", body["runKey"], lambda _cur: (body, None)
    )
    _lock, doc_path = backend._doc_paths("dagrun/lin", body["runKey"])
    held = os.path.normpath(doc_path)
    real_open = open

    def flaky_open(path, *args, **kwargs):
        if os.path.normpath(str(path)) == held:
            raise OSError(errno.EIO, "transient I/O error", str(path))
        return real_open(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(state, "open", flaky_open, raising=False)
        assert await cron._dag._read("lin", body["runKey"]) is None
        with pytest.raises(state._DocumentUnreadable):
            await _delete_one(cron, "lin", source, "id000")
    assert await cron._dag._read("lin", source) is not None
    # the failed delete released the run's lease: after the recovery is
    # readable and prepared, the next delete takes the run
    body["recovery"]["status"] = "ready"
    await backend.mutate_document(
        "dagrun/lin", body["runKey"], lambda _cur: (body, None)
    )
    await _delete_one(cron, "lin", source, "id000")
    assert await cron._dag._read("lin", source) is None


def _unreadable_documents(monkeypatch, paths):
    """Make the document files in ``paths`` fail every read with EIO."""
    import errno
    import os

    from cronstable import state

    held = {os.path.normpath(path) for path in paths}
    real_open = open

    def flaky_open(path, *args, **kwargs):
        if os.path.normpath(str(path)) in held:
            raise OSError(errno.EIO, "transient I/O error", str(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(state, "open", flaky_open, raising=False)


@pytest.mark.parametrize("kind", ["recovery", "batch"])
async def test_delete_run_keeps_the_source_of_every_unreadable_reference(
    kind, monkeypatch, dag_cron
):
    # A recovery batch that cannot be read holds its sources as a recovery
    # run does.
    from cronstable import state

    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    (source,) = await _seed_terminal_runs(backend, "lin", 1)
    if kind == "recovery":
        namespace, body = "dagrun/lin", _preparing_recovery("lin", source)
        key = body["runKey"]
    else:
        namespace, key = "recoverybatch/lin", "tok"
        body = {
            "planToken": key,
            "plans": [{"sourceRunKey": source}],
            "results": {},
            "complete": False,
            "expiresAt": dagrun._now() + 3600.0,
        }
    await backend.mutate_document(namespace, key, lambda _cur: (body, None))
    _lock, doc_path = backend._doc_paths(namespace, key)
    with monkeypatch.context() as patch:
        _unreadable_documents(patch, [doc_path])
        with pytest.raises(state._DocumentUnreadable):
            await _delete_one(cron, "lin", source, "id000")
    assert await cron._dag._read("lin", source) is not None


@pytest.mark.parametrize("kind", ["recovery", "batch"])
async def test_gc_pass_stops_waiting_for_a_recovery_document_after_its_ttl(
    kind, dag_cron
):
    # A recovery document that stays unreadable holds the workflow's runs
    # for RECOVERY_BATCH_TTL after its last write, the longest that it can
    # reference one.  The pass then deletes down to the retention bound.
    import os

    from cronstable import state

    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 3)
    if kind == "recovery":
        namespace, key = "dagrun/rt", "recovery-abc"
    else:
        namespace, key = "recoverybatch/rt", "tok"
    await backend.mutate_document(
        namespace, key, lambda _cur: ({"v": 1}, None)
    )
    _lock, doc_path = backend._doc_paths(namespace, key)
    with open(doc_path, "w") as fobj:
        fobj.write("{not json")

    async def runs_left():
        left = await backend.list_document_keys("dagrun/rt")
        return sorted(set(left) - {"recovery-abc"})

    await cron._dag._gc_runs()
    assert await runs_left() == keys
    written = state._now() - dagrun.RECOVERY_BATCH_TTL - 60.0
    os.utime(doc_path, (written, written))
    await cron._dag._gc_runs()
    assert await runs_left() == [keys[-1]]


async def test_recovery_reference_check_takes_no_document_lock(
    monkeypatch, dag_cron
):
    # The check reads each recovery run without the document lock, so a
    # retention pass neither waits behind a run's own advance nor resets
    # the idle clock of the run's lock file.
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    (source,) = await _seed_terminal_runs(backend, "lin", 1)
    body = _preparing_recovery("lin", "someone-else")
    await backend.mutate_document(
        "dagrun/lin", body["runKey"], lambda _cur: (body, None)
    )
    mutated = []
    real = backend.mutate_document

    async def _recording(namespace, key, transform):
        mutated.append(key)
        return await real(namespace, key, transform)

    monkeypatch.setattr(backend, "mutate_document", _recording)
    await _delete_one(cron, "lin", source, "id000")
    assert await cron._dag._read("lin", source) is None
    assert body["runKey"] not in mutated


async def test_gc_pass_waits_for_an_unreadable_recovery_with_one_warning(
    monkeypatch, caplog, dag_cron
):
    # One unreadable recovery holds every run of its workflow, so the pass
    # says so once and ends, where each further batch would say it again.
    monkeypatch.setattr(dagrun, "GC_LEASE_BATCH", 1)
    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 4)
    body = _preparing_recovery("rt", "someone-else")
    await backend.mutate_document(
        "dagrun/rt", body["runKey"], lambda _cur: (body, None)
    )
    _lock, doc_path = backend._doc_paths("dagrun/rt", body["runKey"])
    attempts = []
    real_delete = cron._dag._delete_run_batch

    async def _counted_delete(*args):
        attempts.append(args[2])
        return await real_delete(*args)

    monkeypatch.setattr(cron._dag, "_delete_run_batch", _counted_delete)
    with monkeypatch.context() as patch:
        _unreadable_documents(patch, [doc_path])
        with caplog.at_level(logging.WARNING, logger="cronstable.dagrun"):
            await cron._dag._gc_runs()
    assert len(attempts) == 1
    warned = [
        record
        for record in caplog.records
        if "run retention waits" in record.getMessage()
    ]
    assert len(warned) == 1
    assert warned[0].levelno == logging.WARNING
    assert warned[0].exc_info is None
    assert "'recovery-abc.doc' in 'dagrun/rt'" in warned[0].getMessage()
    assert not [r for r in caplog.records if "run GC failed" in r.getMessage()]
    assert len(await backend.list_document_keys("dagrun/rt")) == len(keys) + 1
    # readable again, the next pass deletes down to the retention bound
    del attempts[:]
    await cron._dag._gc_runs()
    assert len(attempts) == 3
    assert await backend.list_document_keys("dagrun/rt") == sorted(
        [keys[-1], body["runKey"]]
    )


async def test_gc_pass_reports_a_failed_delete_of_the_run_as_its_own(
    monkeypatch, caplog, dag_cron
):
    # The run's own document cannot be read at its delete.  It is no
    # recovery document, so the pass reports the failure with its
    # traceback and names no recovery to wait for.
    from cronstable import state

    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 2)

    async def _unreadable(namespace, key, transform):
        raise state._DocumentUnreadable("unknown-schema-or-not-a-document")

    monkeypatch.setattr(backend, "mutate_document", _unreadable)
    with caplog.at_level(logging.WARNING, logger="cronstable.dagrun"):
        await cron._dag._gc_runs()
    messages = [record.getMessage() for record in caplog.records]
    assert not [m for m in messages if "run retention waits" in m]
    failed = [r for r in caplog.records if "run GC failed" in r.getMessage()]
    assert len(failed) == 1
    assert failed[0].exc_info is not None
    assert await backend.list_document_keys("dagrun/rt") == keys


@pytest.mark.parametrize(
    "batch, kept",
    [
        pytest.param({"complete": False}, True, id="open"),
        pytest.param({"complete": True}, False, id="complete"),
        pytest.param(
            {"complete": False, "expiresAt": 1.0}, False, id="expired"
        ),
        pytest.param(
            {"complete": False, "plans": [{"sourceRunKey": "x"}]},
            False,
            id="other-source",
        ),
    ],
)
async def test_delete_run_spares_the_sources_of_an_open_recovery_batch(
    batch, kept, dag_cron
):
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    (source,) = await _seed_terminal_runs(backend, "lin", 1)
    body = {
        "planToken": "tok",
        "plans": [{"sourceRunKey": source}],
        "results": {},
        "expiresAt": dagrun._now() + 3600.0,
        **batch,
    }
    await backend.mutate_document(
        "recoverybatch/lin", "tok", lambda _cur: (body, None)
    )
    await _delete_one(cron, "lin", source, "id000")
    assert (await cron._dag._read("lin", source) is not None) is kept


async def test_delete_run_reads_each_kind_of_reference_in_one_call(
    monkeypatch, dag_cron
):
    # One store call reads the recovery runs and one the recovery batches,
    # however many the workflow holds, so the check fits the run's lease.
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    (source,) = await _seed_terminal_runs(backend, "lin", 1)
    for i in range(3):
        run = _preparing_recovery("lin", "someone-else")
        run["runKey"] = "recovery-%d" % i
        await backend.mutate_document(
            "dagrun/lin", run["runKey"], lambda _cur, b=run: (b, None)
        )
        batch = {
            "planToken": "tok%d" % i,
            "plans": [{"sourceRunKey": "someone-else"}],
            "results": {},
            "complete": False,
            "expiresAt": dagrun._now() + 3600.0,
        }
        await backend.mutate_document(
            "recoverybatch/lin",
            batch["planToken"],
            lambda _cur, b=batch: (b, None),
        )
    keyed = _count_keyed_listings(monkeypatch, backend)
    reads = []
    real_read = backend.read_document

    async def _counted_read(namespace, key, **kwargs):
        reads.append(namespace)
        return await real_read(namespace, key, **kwargs)

    monkeypatch.setattr(backend, "read_document", _counted_read)
    await _delete_one(cron, "lin", source, "id000")
    assert keyed == {"dagrun/lin": 1, "recoverybatch/lin": 1}
    assert reads == []
    assert await cron._dag._read("lin", source) is None


@pytest.mark.parametrize("kind", ["recovery", "batch"])
async def test_gc_spares_a_run_referenced_after_the_first_listing(
    kind, monkeypatch, dag_cron
):
    # The reference lands between the pass's listing and the delete, as a
    # recovery accepted on another node would.  The check under each run's
    # lease still sees it.
    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 4)
    held = keys[1]
    real = backend.list_documents
    listed = []

    async def _then_reference(namespace, **kwargs):
        docs = await real(namespace, **kwargs)
        listed.append(namespace)
        if listed == ["dagrun/rt", "recoverybatch/rt"]:
            if kind == "recovery":
                body = _preparing_recovery("rt", held)
                await backend.mutate_document(
                    "dagrun/rt", body["runKey"], lambda _cur: (body, None)
                )
            else:
                body = {
                    "planToken": "tok",
                    "plans": [{"sourceRunKey": held}],
                    "results": {},
                    "complete": False,
                    "expiresAt": dagrun._now() + 3600.0,
                }
                await backend.mutate_document(
                    "recoverybatch/rt", "tok", lambda _cur: (body, None)
                )
        return docs

    monkeypatch.setattr(backend, "list_documents", _then_reference)
    await cron._dag._gc_one_dag(backend, "rt", cron.cron_dags["rt"])
    monkeypatch.undo()
    left = set(await backend.list_document_keys("dagrun/rt"))
    assert left - {"recovery-abc"} == {held, keys[-1]}


@pytest.mark.parametrize("fate", ["running", "finished", "recovered", "gone"])
async def test_gc_keeps_a_key_that_no_longer_holds_the_listed_run(
    fate, monkeypatch, dag_cron
):
    # A peer's pass deletes the oldest run after this pass listed it, and a
    # backfill of that date may create the key again.  A recovery that is
    # accepted again creates it with the listed run ID.  The delete under
    # the lease takes the listed run only.  A key that holds another run
    # keeps the listed run's stream and launch registry, and a key that
    # holds no document gives both up.
    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    cron._dag._terminal_run_keys["rt"] = {"stale"}
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 3)
    # this node has served the runs, so it holds their summaries
    await cron._dag.list_runs("rt")
    real = backend.list_documents
    listed = []

    async def _then_replace(namespace, **kwargs):
        docs = await real(namespace, **kwargs)
        listed.append(namespace)
        if listed == ["dagrun/rt"]:
            await backend.delete_document("dagrun/rt", keys[0])
            if fate != "gone":
                fresh = dag.new_run_body(
                    dag="rt",
                    run_key=keys[0],
                    run_id="id000" if fate == "recovered" else "backfilled",
                    logical_date=None,
                    kind="backfill",
                    now=9000.0,
                    spec=cron.cron_dags["rt"].spec,
                )
                if fate != "running":
                    fresh["state"] = dag.SUCCESS
                await backend.mutate_document(
                    "dagrun/rt", keys[0], lambda _cur: (fresh, None)
                )
        return docs

    pruned = []
    real_prune = backend.prune_records

    async def _prune(stream, **kwargs):
        pruned.append(stream)
        return await real_prune(stream, **kwargs)

    monkeypatch.setattr(backend, "list_documents", _then_replace)
    monkeypatch.setattr(backend, "prune_records", _prune)
    launched = {("a", 1, 0)}
    cron._dag._launched[("rt", keys[0])] = launched
    await cron._dag._gc_one_dag(backend, "rt", cron.cron_dags["rt"])
    monkeypatch.undo()
    left = await backend.list_document_keys("dagrun/rt")
    streams = [
        jobstate.ARTIFACT_STREAM_PREFIX + dag.xcom_scope("rt", run_id)
        for run_id in ("id000", "id001")
    ]
    rows = {row["runKey"]: row for row in await cron._dag.list_runs("rt")}
    if fate == "gone":
        assert left == [keys[2]]
        assert pruned == streams
        assert ("rt", keys[0]) not in cron._dag._launched
        assert list(rows) == [keys[2]]
    else:
        assert left == [keys[0], keys[2]]
        body = await backend.read_document("dagrun/rt", keys[0])
        assert body["createdAt"] == 9000.0
        assert pruned == streams[1:]
        assert cron._dag._launched[("rt", keys[0])] is launched
        # the run listing shows the run that the key holds
        row = rows[keys[0]]
        assert (row["state"], row["createdAt"]) == (body["state"], 9000.0)
    # the key reads as unknown, so the adopt scan reads the run it holds
    assert cron._dag._terminal_run_keys["rt"] == {keys[2]}


async def test_delete_run_without_a_run_id_takes_any_finished_run(dag_cron):
    cron = await dag_cron(_LINEAR)
    backend = cron.state_backend
    (done,) = await _seed_terminal_runs(backend, "lin", 1)
    assert await cron._dag._create_doc(
        cron.cron_dags["lin"], "live", None, "manual"
    )
    live = await backend.read_document("dagrun/lin", "live")
    await cron._dag._delete_run_batch(
        backend, "lin", _listed([done]) + [("live", None, live["createdAt"])]
    )
    assert await backend.list_document_keys("dagrun/lin") == ["live"]


async def _run_leases_free(cron, name, keys):
    """Whether another holder can take the lease of each run in ``keys``."""
    backend = cron.state_backend
    free = []
    for key in keys:
        lease = await backend.acquire_lease(
            cron._dag._lease_name((name, key)), "probe", 60
        )
        free.append(lease is not None)
        if lease is not None:
            await backend.release_lease(lease)
    return free


async def test_gc_pass_frees_every_lease_when_an_acquire_fails(
    monkeypatch, dag_cron
):
    # The third acquire of a four-run batch raises with two leases held.
    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 5)
    real = backend.acquire_lease
    calls = []

    async def acquire(name, holder, ttl):
        calls.append(name)
        if len(calls) == 3:
            raise OSError("store went away")
        return await real(name, holder, ttl)

    with monkeypatch.context() as patch:
        patch.setattr(backend, "acquire_lease", acquire)
        await cron._dag._gc_runs()
    assert len(calls) == 3
    assert await _run_leases_free(cron, "rt", keys[:4]) == [True] * 4
    assert await backend.list_document_keys("dagrun/rt") == keys


@pytest.mark.parametrize("ending", ["timeout", "builtin", "cancelled"])
async def test_gc_pass_keeps_the_lease_of_a_delete_that_can_still_land(
    ending, monkeypatch, dag_cron
):
    # The second delete of a four-run batch ends in a timeout or a
    # cancellation, with three leases held.  That delete can still land,
    # so its lease stays until its TTL.  The pass frees the other two.
    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 5)
    real = backend.mutate_document
    entered = asyncio.Event()

    async def delete(namespace, key, transform):
        if key != keys[1]:
            return await real(namespace, key, transform)
        if ending == "timeout":
            raise TimeoutError
        if ending == "builtin":
            raise TimeoutError
        entered.set()
        await asyncio.Event().wait()

    raised = {
        "timeout": TimeoutError,
        "builtin": TimeoutError,
        "cancelled": asyncio.CancelledError,
    }[ending]
    with monkeypatch.context() as patch:
        patch.setattr(backend, "mutate_document", delete)
        task = asyncio.ensure_future(
            cron._dag._gc_one_dag(backend, "rt", cron.cron_dags["rt"])
        )
        if ending == "cancelled":
            await asyncio.wait_for(entered.wait(), 5)
            task.cancel()
        with pytest.raises(raised):
            await task
    free = await _run_leases_free(cron, "rt", keys[:4])
    assert free == [True, False, True, True]
    assert await backend.list_document_keys("dagrun/rt") == keys[1:]


# ===========================================================================
# Lifecycle teardown: shutdown / forget cancel a live service task; _parse_iso.
# ===========================================================================


@pytest.mark.parametrize("catch_up", [False, True])
async def test_shutdown_waits_for_the_pass_that_it_cancels(dag_cron, catch_up):
    cron = await dag_cron(_LINEAR)

    async def _pass():
        try:
            await asyncio.sleep(3600)
        finally:
            await asyncio.sleep(0.01)  # give back a pool slot

    task = asyncio.create_task(_pass())
    await asyncio.sleep(0)
    if catch_up:
        cron._dag._catchup_tasks.add(task)
    else:
        cron._dag._service_task = task
    await cron._dag.shutdown()
    assert task.cancelled()


async def test_forget_cancels_live_service_task(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)

    async def _sleep():
        await asyncio.sleep(3600)

    task = asyncio.ensure_future(_sleep())
    cron._dag._service_task = task
    cron._dag.forget()
    assert cron._dag._service_task is None
    try:
        await task
    except asyncio.CancelledError:
        pass
    assert task.cancelled()


def test_parse_iso_edge_cases():
    assert dagrun._parse_iso(None) is None
    assert dagrun._parse_iso("") is None
    assert dagrun._parse_iso("not-a-date") is None
    dt = dagrun._parse_iso("2026-01-01T00:00:00")  # naive: read as UTC
    assert dt.tzinfo == datetime.UTC


def _at(*fields, offset=0, micro=0):
    zone = datetime.timezone(datetime.timedelta(minutes=offset))
    return datetime.datetime(*fields, micro, zone)


def test_parse_iso_reads_one_grammar_on_every_python():
    # Each half pins the grammar against one side of the interpreter's own
    # parser: an older datetime.fromisoformat refuses most of the first
    # table, and a newer one reads the forms the second table opens with.
    noon = (2026, 10, 9, 12, 0, 0)
    reads = {
        # an RFC 3339 date-time, with any number of fraction digits
        "2026-10-09T12:00:00Z": _at(*noon),
        "2026-10-09t12:00:00z": _at(*noon),
        "2026-10-09T12:00:00+00:00": _at(*noon),
        "2026-10-09T12:00:00-00:00": _at(*noon),
        "2026-10-09T07:00:00-05:00": _at(2026, 10, 9, 7, 0, 0, offset=-300),
        "2026-10-09T17:30:00+05:30": _at(2026, 10, 9, 17, 30, 0, offset=330),
        "2026-10-09T12:00:00.5Z": _at(*noon, micro=500000),
        "2026-10-09T12:00:00.12Z": _at(*noon, micro=120000),
        "2026-10-09T12:00:00.500Z": _at(*noon, micro=500000),
        "2026-10-09T12:00:00.123456Z": _at(*noon, micro=123456),
        "2026-10-09T12:00:00.5+00:00": _at(*noon, micro=500000),
        # the fraction keeps its first six digits
        "2026-10-09T12:00:00.123456789Z": _at(*noon, micro=123456),
        "2026-10-09T12:00:00." + "9" * 5000 + "Z": _at(*noon, micro=999999),
        # an offset without its colon, or without its minutes
        "2026-10-09T12:00:00+0000": _at(*noon),
        "2026-10-09T12:00:00+00": _at(*noon),
        "2026-10-09T12:00:00-0530": _at(*noon, offset=-330),
        # the shorter forms: no offset (read as UTC), a space, less time
        "2026-10-09T12:00:00": _at(*noon),
        "2026-10-09 12:00:00": _at(*noon),
        "2026-10-09T12:00": _at(*noon),
        "2026-10-09T12": _at(*noon),
        "2026-10-09T12:00Z": _at(*noon),
        "2026-10-09": _at(2026, 10, 9, 0, 0, 0),
        # the edges of the calendar
        "0001-01-01T00:00:00+00:01": _at(1, 1, 1, 0, 0, 0, offset=1),
        "9999-12-31T23:59:59-05:00": _at(
            9999, 12, 31, 23, 59, 59, offset=-300
        ),
    }
    for text, expected in reads.items():
        got = dagrun._parse_iso(text)
        assert got == expected, text
        assert got.utcoffset() == expected.utcoffset(), text
    refused = (
        # forms only a newer datetime.fromisoformat reads
        "20261009T120000Z",
        "20261009",
        "2026-W41-5",
        "2026-10-09T12:00:00,5Z",
        "2026-10-09T24:00:00Z",
        # forms only an older one reads
        "2026-10-09T12:00:00.Z",
        "2026-10-09T12:00:00ZZ",
        # forms every one reads, two of them as another instant
        "2026-10-09+05:30",
        "2026-10-09T12:00:00+05:60",
        "2026-10-09_12:00:00",
        "2026-10-09T12:00:00 Z",
        "2026-10-09T12:00:00+05:30:15",
        # no date and time at all
        "2026-10-09T",
        "2026-10-09T12:00:00.",
        "2026-13-01T00:00:00Z",
        "2026-02-30T00:00:00Z",
        "2026-10-09T12:60:00Z",
        "2026-10-09T12:00:60Z",
        "2026-10-09T12:00:00+24:00",
        "2026-10-9T12:00:00Z",
        " 2026-10-09T12:00:00Z",
        "2026-10-09T12:00:00Z\n",
        "٢٠٢٦-10-09T12:00:00Z",  # digits, but not ASCII
    )
    for text in refused:
        assert dagrun._parse_iso(text) is None, text


async def test_reconcile_on_boot_isolates_a_failing_run(
    tmp_path, monkeypatch, dag_cron
):
    # One stalled or unreadable run document must not abort boot
    # reconciliation: the loop runs inside the state-rehydration tail, and
    # an escaping raise used to skip every remaining run AND the
    # _start_job_api call after it, for the life of the backend generation.
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    dagcfg = cron.cron_dags["lin"]
    assert await cron._dag._create_doc(dagcfg, "boom-run", None, "manual")
    assert await cron._dag._create_doc(dagcfg, "ok-run", None, "manual")
    cron._dag.forget()  # a fresh restart owns nothing

    real = cron._dag._try_own

    async def flaky(dagcfg_, ref, **options):
        if ref[1] == "boom-run":
            raise TimeoutError()  # a stalled adoption RMW
        return await real(dagcfg_, ref, **options)

    monkeypatch.setattr(cron._dag, "_try_own", flaky)
    await cron._dag.reconcile_on_boot()  # must not raise
    assert ("lin", "ok-run") in cron._dag._owned  # the healthy run won
    assert ("lin", "boom-run") not in cron._dag._owned
    monkeypatch.undo()
    await _drive(cron, "lin", "ok-run")  # reap the adopted launch


async def test_dropped_completion_keeps_its_launch_key(tmp_path, dag_cron):
    # A completion the driver drops (the store moves while a finished
    # task's completion is still buffered) is NOT a lost claim: the task
    # ran here.  Its launch key stays, so the next advance leaves the
    # RUNNING entry alone instead of releasing it to PENDING and running
    # the task twice.
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    ref = ("lin", run_key)
    # a finishes; the reaper hands its completion over but the flush
    # never runs before the store moves
    orig_flush = cron._dag.flush_completions
    cron._dag.flush_completions = _noop_flush
    await _reap_running(cron)
    assert cron._dag._completion_buffer.get(ref)
    cron._dag.flush_completions = orig_flush
    cron._dag.forget()
    assert not cron._dag._completion_buffer
    assert ("a", 0, 0) in cron._dag._launched[ref]
    launched_before = dict(cron.running_jobs)
    await cron._dag.advance_one(ref)
    await _drain_pending(cron)
    body = await cron._dag.get_run("lin", run_key)
    assert body["tasks"]["a"]["state"] == dag.RUNNING  # not released
    assert body["tasks"]["a"]["proc"] == cron._proc_token
    assert dict(cron.running_jobs) == launched_before  # a did not run again


async def _noop_flush():
    return None


# ===========================================================================
# An edit of ``state:`` while workflows run.
# ===========================================================================


def _refuse(*args, **kwargs):
    raise OSError("mount gone")


async def _edit_state(cron, path, *, fails=False, runs=200):
    """Apply an edit of ``state:``, whose backend can fail to start."""
    cfg = "state:\n  path: {}\n  maxRunsPerJob: {}\n".format(path, runs)
    with pytest.MonkeyPatch.context() as patch:
        if fails:
            patch.setattr("cronstable.cron.make_state_backend", _refuse)
        await cron.start_stop_state(_state_cfg(cfg))
    assert (cron.state_backend is None) is fails


@pytest.mark.parametrize("pool", [False, True])
@pytest.mark.parametrize("edit", ["kept", "failed", "undone move"])
async def test_an_edit_during_a_pass_loses_no_task(
    tmp_path, monkeypatch, dag_cron, pool, edit
):
    # The pass has claimed three tasks and started the first one.
    yaml = "pools:\n  p:\n    slots: 9\n" * pool
    yaml += "dags:\n  - name: d\n    tasks:\n"
    for task in "abc":
        yaml += "      - id: {}\n        command: 'x'\n".format(task)
        yaml += "        pool: p\n" * pool
    cron = await dag_cron(yaml)
    ran = tmp_path / "ran"
    # In development mode, Python warns about a file that stays open.
    script = "import sys\nwith open(sys.argv[1], 'a') as f: f.write('1')"
    for task in "abc":
        _set_cmd(cron, "d", task, [_PY, "-c", script, str(ran) + task])
    d = cron._dag
    await d._create_doc(cron.cron_dags["d"], "r", None, "manual")
    prepare, begun, edited = (
        d._prepare_task_run,
        asyncio.Event(),
        asyncio.Event(),
    )

    async def prepare_after_the_edit(*args):
        if args[3].taskkey == "b":
            begun.set()
            await edited.wait()
        return await prepare(*args)

    monkeypatch.setattr(d, "_prepare_task_run", prepare_after_the_edit)
    d.service()
    service_pass = d._service_task
    await asyncio.wait_for(begun.wait(), 10)
    if edit == "undone move":
        await _edit_state(cron, tmp_path / "other")
        await _edit_state(cron, tmp_path)
    else:
        await _edit_state(cron, tmp_path, fails=edit == "failed")
        assert d._service_task is service_pass
    edited.set()
    if edit == "failed":
        # the tasks end before the next housekeeping pass opens the store
        await asyncio.wait_for(service_pass, 10)
        # until then, no other node may take the run and fail a claimed task
        assert ("c", 0, 0) in d._launched["d", "r"]
        await _reap_running(cron)
        await _edit_state(cron, tmp_path)
        await d._retry_completions(float("inf"))
    for _ in range(9):
        d.service()
        await _drain_pending(cron)
        await _reap_running(cron)
    body = await d.get_run("d", "r")
    assert body["state"] == dag.SUCCESS, _states(body)
    for task in "abc":
        assert (tmp_path / ("ran" + task)).read_text() == "1"


@pytest.mark.parametrize(
    ("store", "command"),
    [("fails", _PY), ("hangs", _PY), ("fails", "/missing")],
)
async def test_an_undone_move_starts_tasks_whose_launch_failed(
    tmp_path, monkeypatch, dag_cron, store, command
):
    # The store breaks while a pass starts two tasks, so the failures can't
    # be recorded.
    cron = await dag_cron(
        "dags:\n  - name: d\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "      - id: b\n        command: 'x'\n"
    )
    for task in "ab":
        _set_cmd(cron, "d", task, [command, "-c", "pass"])
    d = cron._dag
    await d._create_doc(cron.cron_dags["d"], "r", None, "manual")
    recording, launch_task = asyncio.Event(), d._launch_task

    async def record(*args):
        recording.set()
        if store == "hangs":
            await asyncio.sleep(3600)
        _refuse()

    async def launch(*args):
        patch.setattr(d, "_mutate", record)
        if command == "/missing":
            return await launch_task(*args)
        _refuse()

    with monkeypatch.context() as patch:
        patch.setattr(d, "_launch_task", launch)
        d.service()
        await asyncio.wait_for(recording.wait(), 10)
        if store == "fails":
            await asyncio.wait_for(d._service_task, 10)
            await _reap_running(cron)
        await _edit_state(cron, tmp_path / "other")
        await _drain_pending(cron)
    await _edit_state(cron, tmp_path)
    for task in "ab":
        _set_cmd(cron, "d", task, [_PY, "-c", "pass"])
    for _ in range(9):
        d.service()
        await _drain_pending(cron)
        await _reap_running(cron)
    body = await d.get_run("d", "r")
    assert body["state"] == dag.SUCCESS, _states(body)
    assert [body["tasks"][task]["attempt"] for task in "ab"] == [0, 0]


@pytest.mark.parametrize(
    ("edit", "late"),
    [
        ("kept", ["skip", "run-all"]),
        ("kept with new schedules", ["started", "skip", "run-all"]),
        ("kept mid-check with new schedules", ["started", "skip", "run-all"]),
        ("failed", ["skip", "run-all"]),
        ("failed with new schedules", ["started", "skip", "run-all"]),
        ("failed with new schedules too late", []),
        ("failed, then new schedules", []),  # none was due before them
        ("moved", ["skip", "run-all"]),
        ("moved, failed", ["skip", "run-all"]),
        ("moved, failed with new schedules too late", []),
        # two edits before or during the next check of the schedules
        ("moved twice", ["skip", "run-all"]),
        ("moved twice, during the check", ["skip", "run-all"]),
        ("kept twice with new schedules", ["started", "skip", "run-all"]),
        ("moved, then kept during the check", ["skip", "run-all"]),
        ("moved too late", []),
        # all fall due during the edit, which changes the schedules, too
        ("moved with new schedules", ["started", "skip", "run-all"]),
        # the pass can have started the other one in the old store
        ("moved during a pass", ["run-all"]),
        ("moved during an earlier pass", ["skip", "run-all"]),
        # the daemon hasn't checked these two since it started
        ("kept during startup", ["skip", "run-all"]),
        ("moved during startup", ["skip", "run-all"]),
    ],
)
async def test_an_edit_keeps_a_run_that_is_due(
    tmp_path, monkeypatch, dag_cron, edit, late
):
    # The edits of the last minute apply before the runs of this one start.
    monkeypatch.setattr(
        dagrun, "DAG_CATCHUP_LIMIT", datetime.timedelta(hours=1)
    )
    due = _utcnow().replace(microsecond=0) - datetime.timedelta(seconds=1)
    earlier = 3 * dagrun.DAG_CATCHUP_LIMIT.total_seconds()
    if "too late" in edit or "during startup" in edit:
        due -= 2 * dagrun.DAG_CATCHUP_LIMIT
    dags = "dags:\n"
    for name in ("started", "skip", "run-all"):
        dags += (
            "  - name: {}\n    schedule: '{:%S %M %H %d %m} * *'\n"
            "    timezone: UTC\n    onMissed: {}\n    tasks:\n"
            "      - id: a\n        command: 'x'\n"
        ).format(name, due, name.replace("started", "skip"))
    cron = await dag_cron(dags)
    d = cron._dag
    d.service()
    await asyncio.wait_for(d._service_task, 10)
    assert set(d._next_logical) == {"started", "skip", "run-all"}

    edited = asyncio.Event()

    async def begin_a_pass_that_hangs_in(step):
        reached = asyncio.Event()

        async def hang(*args):
            reached.set()
            await edited.wait()

        with monkeypatch.context() as patch:
            patch.setattr(d, step, hang)
            d._next_sched_check = 0.0
            d.service()
            await asyncio.wait_for(reached.wait(), 10)

    if edit == "moved during an earlier pass":
        await begin_a_pass_that_hangs_in("_retry_completions")
    if "mid-check" in edit:
        del d._seeded["run-all"]
        await begin_a_pass_that_hangs_in("_seed_dag")
    d._next_logical["skip"] = d._next_logical["run-all"] = due
    if "new schedules" in edit:
        later = _utcnow() + dagrun.DAG_CATCHUP_LIMIT
        d._next_logical = dict.fromkeys(d._next_logical, later)
        d._seeded = dict.fromkeys(d._seeded, "earlier schedule")
    if edit == "moved during a pass":
        await begin_a_pass_that_hangs_in("_create_run")
    if "during startup" in edit:
        d._begin_startup()
        d._startup_began -= earlier
        for name in ("skip", "run-all"):
            del d._seeded[name], d._next_logical[name]
        if edit == "kept during startup":  # and changes the third schedule
            d._seeded["started"] = d._startup_sigs["started"] = "earlier"
    path = tmp_path / "other" if "moved" in edit else tmp_path
    for fails in (True, False) if "failed" in edit else (False,):
        await _edit_state(cron, path, fails=fails)
        if "with new schedules" in edit:
            d._startup_began -= earlier
        if fails:
            d.service()
            if "moved" not in edit:
                await d._run_service()  # a pass that is still under way
            if "then new" in edit:
                d._startup_sigs = dict.fromkeys(d._startup_sigs, "earlier")
    if "moved twice" in edit:
        path = tmp_path / "third"
    if "during the check" in edit:
        await begin_a_pass_that_hangs_in("_seed_dag")
    if "twice" in edit or "then" in edit:
        await _edit_state(cron, path, runs=300)
    edited.set()
    for _ in range(2):  # the pass that is under way, and the next one
        d.service()
        await asyncio.wait_for(d._service_task, 10)
    for name in ("started", "skip", "run-all"):
        runs = await d.list_runs(name, limit=10)
        assert [run["logicalDate"] for run in runs] == (
            [due.isoformat()] * (name in late)
        )
    assert not d._startup_failed


@pytest.mark.parametrize("op", range(1, 17))
async def test_a_failed_edit_loses_no_missed_run(
    tmp_path, monkeypatch, dag_cron, op
):
    # The store goes away before one operation of the search for missed runs.
    # One workflow starts them at once, and the other one a moment later.
    dags = "dags:\n"
    for missed in ("run-all", "run-once"):
        dags += (
            "  - name: {0}\n    schedule: '0 0 1 1 *'\n"
            "    onMissed: {0}\n    tasks:\n"
            "      - id: a\n        command: 'x'\n"
        ).format(missed)
    cron = await dag_cron(dags)
    d = cron._dag
    earlier = "{}-06-01T00:00:00+00:00".format(_utcnow().year - 3)
    for dagcfg in cron.cron_dags.values():
        await d._create_doc(dagcfg, "earlier", earlier, "scheduled")
    offsets = {"run-all": 0.0, "run-once": 0.02}
    monkeypatch.setattr(cron, "_catchup_offset", lambda name, _: offsets[name])

    async def not_mine(*args):
        return False

    monkeypatch.setattr(d, "_try_own", not_mine)  # starts no task
    backend, ops = cron.state_backend, itertools.count(1)
    call = backend._call

    async def call_after_an_edit(*args):
        if next(ops) == op:
            await _edit_state(cron, tmp_path, fails=True)
        return await call(*args)

    async def search():
        d.service()
        for task in [d._service_task, *d._catchup_tasks]:
            await asyncio.wait_for(task, 10)
        await asyncio.gather(*d._catchup_tasks)

    backend._call = call_after_an_edit
    await search()
    await _edit_state(cron, tmp_path)
    await search()
    for name, missed in (("run-all", 3), ("run-once", 1)):
        runs = await d.list_runs(name, limit=10)
        assert len(runs) == 1 + missed


@pytest.mark.parametrize("missed", ["run-once", "run-all"])
async def test_a_failed_edit_leaves_no_schedule_behind(
    tmp_path, dag_cron, missed
):
    # A workflow is due while there is no store, and then removed.
    dags = "dags:\n"
    for name in ("d", "other"):
        dags += (
            "  - name: {}\n    schedule: '0 0 1 1 *'\n"
            "    onMissed: {}\n    tasks:\n"
            "      - id: a\n        command: 'x'\n"
        ).format(name, missed)
    cron = await dag_cron(dags)
    d = cron._dag
    d.service()
    await asyncio.wait_for(d._service_task, 10)
    d._next_logical["d"] = _utcnow() - datetime.timedelta(minutes=1)
    await _edit_state(cron, tmp_path, fails=True)
    await d._run_service()  # a pass that is still under way
    del cron.cron_dags["d"]
    await _edit_state(cron, tmp_path)
    d.service()
    await asyncio.wait_for(d._service_task, 10)
    assert d.next_wake_delay() > 1


@pytest.mark.parametrize("left", [0, 5, 30])
@pytest.mark.parametrize("task", [False, True])
async def test_a_run_goes_on_when_the_store_is_back(
    tmp_path, dag_cron, monkeypatch, task, left
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    ref = ("lin", (await d.trigger("lin"))["runKey"])
    d.service()
    await asyncio.wait_for(d._service_task, 10)
    await _edit_state(cron, tmp_path, fails=True)
    await d.advance_one(ref)
    renewer = d._renewers[ref]  # or else, another node could take the run
    d._owned[ref].expires_at = dagrun._now() + left
    if not task:
        d._launched.clear()
    await _edit_state(cron, tmp_path)
    kept = task or left > 0  # or else, the pass takes the run back
    if kept:
        half = dagrun.DAG_LEASE_TTL / 2
        await _wait_until(
            lambda: d._owned[ref].expires_at > dagrun._now() + half
        )
    advance = AsyncMock()
    monkeypatch.setattr(d, "_do_advance", advance)
    d.service()
    await asyncio.wait_for(d._service_task, 10)
    assert (d._renewers[ref] is renewer) is kept
    assert advance.await_count


async def test_an_edit_renews_the_lease_first_that_runs_out_first(
    tmp_path, dag_cron, monkeypatch
):
    cron = await dag_cron(_LINEAR)
    d = cron._dag
    refs = [("lin", (await d.trigger("lin"))["runKey"]) for _ in "ab"]
    d.service()
    await asyncio.wait_for(d._service_task, 10)
    for ref, left in zip(refs, (9, 3), strict=True):
        d._owned[ref].expires_at = dagrun._now() + left
    renew = AsyncMock()
    monkeypatch.setattr(d, "_renew", renew)
    await _edit_state(cron, tmp_path)
    await _wait_until(lambda: renew.await_count == 2)
    assert [call.args[0] for call in renew.await_args_list] == refs[::-1]


async def test_an_edit_ends_the_rate_limit_of_a_pass(tmp_path, dag_cron):
    # The cleanup of old runs goes on with the backend that the edit replaces.
    cron = await dag_cron(_RETAIN_ONE)  # retainRuns 1
    backend = cron.state_backend
    keys = await _seed_terminal_runs(backend, "rt", 5)
    backend._rate_limit = _TokenBucket(0.001)
    backend._rate_limit._tokens = 0.0
    cleanup = asyncio.create_task(cron._dag._gc_runs())
    await asyncio.sleep(0)  # until it waits for the limit
    await _edit_state(cron, tmp_path)
    await asyncio.wait_for(cleanup, 10)
    assert await backend.list_document_keys("dagrun/rt") == keys[-1:]


async def test_an_edit_keeps_completions(tmp_path, monkeypatch, dag_cron):
    cron = await dag_cron(_LINEAR)
    for task in "ab":
        _set_cmd(cron, "lin", task, [_PY, "-c", "pass"])
    d = cron._dag
    run_key = (await d.trigger("lin"))["runKey"]
    with monkeypatch.context() as patch:
        # the edit comes before the flush
        patch.setattr(d, "flush_completions", _noop_flush)
        await _reap_running(cron)
    await _edit_state(cron, tmp_path)
    await d.flush_completions()
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert body["tasks"]["a"]["attempt"] == 0
    assert ("lin", run_key) not in d._launched


async def test_a_repeated_completion_waits_for_the_store(
    monkeypatch, dag_cron
):
    # An edit's backend can't start while the first of two is recorded.
    cron = await dag_cron(_LINEAR)
    d, ref = cron._dag, ("lin", "r")
    monkeypatch.setattr(dagrun, "COMPLETION_RETRY_DELAY", 0.0)
    for task in "ab":
        d._queue_completion(
            ref,
            task,
            task,
            success=True,
            exit_code=0,
            fail_reason=None,
            proc="p",
            attempt=0,
            poke=None,
        )

    async def record(*args):
        cron.state_backend = None
        return None, True

    backend = cron.state_backend
    d._launched[ref] = {("a", 0, 0): True}
    monkeypatch.setattr(d, "_mutate", record)
    await d._retry_completions(float("inf"))
    assert list(d._pending_completions) == [(ref, "b")]
    assert ref not in d._launched  # another node can take over the run
    cron.state_backend = backend


@pytest.mark.parametrize("kind", ["job", "task"])
@pytest.mark.parametrize("edit", ["listen: 127.0.0.1:0", "enabled: false"])
async def test_a_launch_waits_for_the_new_listener(
    tmp_path, monkeypatch, dag_cron, kind, edit
):
    # An edit replaces the listener of the job API. One launch begins while
    # there is none, and an earlier one has read its secrets by then. Without
    # a new listener, the earlier one goes on without the job API.
    cron = await dag_cron(
        "jobs:\n  - name: j\n    schedule: '@reboot'\n    command: 'x'\n"
        + _LINEAR
    )
    dagcfg = cron.cron_dags["lin"]
    intent = dag.LaunchIntent("a", "a", None, None, 0, False, 0)
    closed, launches = asyncio.Event(), []

    def launch():
        prepared = (
            cron._prepare_job_api_run(cron.cron_jobs["j"], None)
            if kind == "job"
            else cron._dag._prepare_task_run(
                dagcfg, "id", "r", intent, dagcfg.task_templates["a"]
            )
        )
        launches.append(asyncio.create_task(prepared))

    async def stage_secrets(*args):
        await closed.wait()
        return {}

    async def start(api, start=jobapi.JobStateAPI.start):
        closed.set()
        launch()
        await asyncio.sleep(0.01)
        await start(api)

    monkeypatch.setattr(jobapi, "stage_secrets", stage_secrets)
    monkeypatch.setattr(jobapi.JobStateAPI, "start", start)
    launch()
    await asyncio.sleep(0)
    cfg = "state:\n  path: {}\n  jobApi:\n    {}\n"
    await cron.start_stop_state(_state_cfg(cfg.format(tmp_path, edit)))
    closed.set()
    for token, env in await asyncio.gather(*launches):
        assert env.get("CRONSTABLE_STATE_URL") == cron._job_api.base_url
        assert (token in cron._job_api._runs) is ("listen" in edit)
    assert len(launches) == 1 + ("listen" in edit)


# ===========================================================================
# Run engine level: a build adopts and advances only runs at or below
# dag.ENGINE_LEVEL, and warns about live peers below a level its dags need.
# ===========================================================================


async def _raise_engine(cron, dag_name, run_key, level):
    """Rewrite a run document as one a newer build created at ``level``."""

    def _raise(body):
        body["engine"] = level
        return body, None

    await cron._dag._mutate(dag_name, run_key, _raise)


def _refusals(caplog):
    return [
        r.getMessage()
        for r in caplog.records
        if "leaving the run for an upgraded node" in r.getMessage()
    ]


async def test_adopt_scan_leaves_a_run_above_the_engine_level(
    tmp_path, caplog, dag_cron
):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    backend = cron.state_backend
    assert await cron._dag._create_doc(dagcfg, "newer", None, "manual")
    await _raise_engine(cron, "lin", "newer", dag.ENGINE_LEVEL + 1)
    before = await cron._dag.get_run("lin", "newer")
    ref = ("lin", "newer")
    with caplog.at_level(logging.WARNING, logger="cronstable.dagrun"):
        # both scan shapes, twice over: never owned, never rewritten, and
        # one log line for the run however often the scan meets it
        for full in (False, True, False, True):
            await cron._dag._adopt_one_dag(backend, "lin", dagcfg, full=full)
        await cron._dag.reconcile_on_boot()
    assert ref not in cron._dag._owned
    assert await backend.read_lease(cron._dag._lease_name(ref)) is None
    assert await cron._dag.get_run("lin", "newer") == before
    assert not any(cron.running_jobs.values())
    (line,) = _refusals(caplog)
    assert "lin/newer" in line
    assert "level {} and".format(dag.ENGINE_LEVEL + 1) in line
    assert cron._dag._engine_refused == {ref}

    # a newer node finishes the run: the scan drops it from the refused set
    def _finish(body):
        body["state"] = dag.SUCCESS
        return body, None

    await cron._dag._mutate("lin", "newer", _finish)
    await cron._dag._adopt_one_dag(backend, "lin", dagcfg, full=False)
    assert cron._dag._engine_refused == set()


async def test_adopt_full_pass_prunes_a_refused_run_that_was_deleted(
    tmp_path, dag_cron
):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    cron._dag._engine_refused.add(("lin", "gone"))
    cron._dag._engine_refused.add(("removed-dag", "x"))
    await cron._dag._adopt_one_dag(
        cron.state_backend, "lin", dagcfg, full=True
    )
    assert cron._dag._engine_refused == {("removed-dag", "x")}
    # the scan's entry point forgets refused runs of dags no longer loaded
    await cron._dag._adopt_orphans()
    assert cron._dag._engine_refused == set()


async def test_advance_releases_an_owned_run_above_the_engine_level(
    tmp_path, caplog, dag_cron
):
    # the backstop under the scan checks: a run this node already owns
    # turns out to be above its level (the document was re-created under
    # the same key by a newer node).
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    assert await cron._dag._create_doc(dagcfg, "newer", None, "manual")
    await _raise_engine(cron, "lin", "newer", dag.ENGINE_LEVEL + 1)
    before = await cron._dag.get_run("lin", "newer")
    ref = ("lin", "newer")
    with caplog.at_level(logging.WARNING, logger="cronstable.dagrun"):
        assert await cron._dag._try_own(dagcfg, ref)
    await _drain_pending(cron)
    assert ref not in cron._dag._owned
    assert ref not in cron._dag._wake
    # released, not left to lapse out its TTL: a capable node can take the
    # run at once
    lease = await cron.state_backend.read_lease(cron._dag._lease_name(ref))
    assert lease is None
    assert await cron._dag.get_run("lin", "newer") == before
    assert not any(cron.running_jobs.values())
    assert len(_refusals(caplog)) == 1


async def test_recovery_run_above_the_engine_level_is_not_prepared(
    tmp_path, dag_cron
):
    cron = await dag_cron(_LINEAR)
    dagcfg = cron.cron_dags["lin"]
    key = "recovery-" + "0" * 64
    assert await cron._dag._create_doc(dagcfg, key, None, "recovery")

    def _as_newer_recovery(body):
        body["engine"] = dag.ENGINE_LEVEL + 1
        body["recovery"] = {"status": "preparing", "artifacts": []}
        return body, None

    await cron._dag._mutate("lin", key, _as_newer_recovery)
    before = await cron._dag.get_run("lin", key)
    assert await cron._dag._try_own(dagcfg, ("lin", key))
    await _drain_pending(cron)
    # neither prepared nor failed: the document is exactly as the newer
    # node left it
    assert await cron._dag.get_run("lin", key) == before
    assert ("lin", key) not in cron._dag._owned


async def test_run_records_and_completes_at_its_dags_engine_level(
    tmp_path, monkeypatch, dag_cron
):
    monkeypatch.setattr(dag, "ENGINE_LEVEL", 2)
    cron = await dag_cron(_LINEAR)
    _set_cmd(cron, "lin", "a", [_PY, "-c", "pass"])
    _set_cmd(cron, "lin", "b", [_PY, "-c", "pass"])
    dagcfg = cron.cron_dags["lin"]
    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=2)
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    body = await _drive(cron, "lin", run_key)
    assert body["state"] == dag.SUCCESS
    assert body["engine"] == 2
    # a base-level dag's document carries no key at all
    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=1)
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    plain = await _drive(cron, "lin", run_key)
    assert plain["state"] == dag.SUCCESS
    assert "engine" not in plain


async def _manifest(cron, host, *, age=0.0, **fields):
    at = _utcnow() - datetime.timedelta(seconds=age)
    record = {"host": host, "at": at.isoformat(), **fields}
    await cron.state_backend.append_record("manifests/" + host, record)


async def _task_start(cron, run_key, host, *, age=0.0, dag_name="lin"):
    """A run of ``dag_name`` whose task ``a`` was started by ``host``."""
    dagcfg = cron.cron_dags[dag_name]
    assert await cron._dag._create_doc(dagcfg, run_key, None, "manual")

    def _claim(body):
        entry = body["tasks"]["a"]
        entry["state"] = dag.RUNNING
        entry["host"] = host
        entry["startedAt"] = dagrun._now() - age
        return body, None

    await cron._dag._mutate(dag_name, run_key, _claim)


async def _fleet_check(cron):
    """Run one fleet check, whatever the interval says."""
    cron._dag._next_fleet_check = 0.0
    await cron._dag._check_fleet(dagrun._now())


def _fleet_exits(caplog):
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.INFO
        and "leaves the fleet warning" in r.getMessage()
    ]


# `lin` plus a second dag, for a fleet whose dags need different levels
_TWO_DAGS = (
    _LINEAR
    + """
  - name: other
    tasks:
      - id: a
        command: 'x'
"""
)


async def test_manifest_advertises_the_engine_level(tmp_path, dag_cron):
    cron = await dag_cron(_LINEAR)
    await cron._persist_manifest()
    records = await cron.state_backend.list_records(
        cron._manifest_stream(), limit=1, newest_first=True
    )
    assert records[0]["dagEngine"] == dag.ENGINE_LEVEL


async def test_peer_dag_engines_reads_each_live_hosts_newest_manifest(
    tmp_path, monkeypatch, dag_cron
):
    from cronstable import cron as cron_mod

    cron = await dag_cron(_LINEAR)
    await cron._persist_manifest()  # this node's own stream is not a peer
    await _manifest(cron, "pre-engine")  # a build with no dagEngine key
    await _manifest(cron, "upgraded", age=60.0, dagEngine=1)
    await _manifest(cron, "upgraded", dagEngine=3)  # the newest record wins
    await _manifest(cron, "garbled", dagEngine="3")
    await _manifest(
        cron, "stopped", age=cron_mod.MANIFEST_LIVE_SECONDS + 60, dagEngine=1
    )
    await cron.state_backend.append_record("manifests/no-clock", {"x": 1})
    assert await cron._peer_dag_engines({}) == {
        "pre-engine": 1,
        "upgraded": 3,
        "garbled": 1,
    }

    async def _boom(prefix):
        raise OSError("mount gone")

    monkeypatch.setattr(cron.state_backend, "list_stream_names_audit", _boom)
    assert await cron._peer_dag_engines({}) is None
    monkeypatch.undo()
    backend = cron.state_backend
    cron.state_backend = None
    try:
        assert await cron._peer_dag_engines({}) is None
    finally:
        cron.state_backend = backend


async def test_peer_dag_engines_counts_a_task_start_as_a_sign_of_life(
    tmp_path, monkeypatch, dag_cron
):
    from cronstable import cron as cron_mod

    cron = await dag_cron(_LINEAR)
    await cron._persist_manifest()
    lapsed = cron_mod.MANIFEST_LIVE_SECONDS + 60
    await _manifest(cron, "silent", age=lapsed)  # a build with no dagEngine
    await _manifest(cron, "upgraded", age=lapsed, dagEngine=2)
    await _manifest(cron, "stopped", age=lapsed, dagEngine=1)
    now = dagrun._now()
    started = {
        "silent": now - 30,  # its manifest lapsed and it still starts tasks
        "upgraded": now - 30,  # live, at the level its manifest advertises
        "stopped": now - lapsed,  # nothing inside the window
        "streamless": now - 30,  # garbage collection took its manifests
        cron._state_host: now,  # this node is not its own peer
    }
    assert await cron._peer_dag_engines(started) == {
        "silent": 1,
        "upgraded": 2,
        "streamless": 1,
    }
    # the base level is for a host with no stream: one whose stream gave no
    # level has a manifest this read could not use, which is no answer
    await cron.state_backend.append_record("manifests/no-clock", {"x": 1})
    assert await cron._peer_dag_engines({"no-clock": now}) is None

    # a listing that cannot name every stream answers from the manifests it
    # read, unless a live host has none: the stream left out may be that
    # host's.  One that names no stream at all is no answer.
    def _lists(*streams):
        async def _partial(prefix):
            return list(streams), False

        monkeypatch.setattr(
            cron.state_backend, "list_stream_names_audit", _partial
        )

    _lists("manifests/upgraded")
    assert await cron._peer_dag_engines({"upgraded": now}) == {"upgraded": 2}
    assert await cron._peer_dag_engines(started) is None
    _lists()
    assert await cron._peer_dag_engines({}) is None


async def test_peer_dag_engines_reads_the_manifests_a_batch_at_a_time(
    tmp_path, monkeypatch, dag_cron
):
    from cronstable import cron as cron_mod

    cron = await dag_cron(_LINEAR)
    batch = cron_mod._REHYDRATE_CONCURRENCY
    hosts = ["h{:02d}".format(i) for i in range(batch + 3)]
    for host in hosts:
        await _manifest(cron, host, dagEngine=2)
    backend = cron.state_backend
    list_records = backend.list_records
    live = peak = 0

    async def _counted(stream, **kwargs):
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        try:
            await asyncio.sleep(0)  # let the rest of the batch start
            return await list_records(stream, **kwargs)
        finally:
            live -= 1

    monkeypatch.setattr(backend, "list_records", _counted)
    assert await cron._peer_dag_engines({}) == dict.fromkeys(hosts, 2)
    assert peak == batch

    # one unreadable stream fails the read: a partial answer would clear
    # the warning about a host it left out
    async def _one_down(stream, **kwargs):
        if stream.endswith("h03"):
            raise OSError("mount gone")
        return await list_records(stream, **kwargs)

    monkeypatch.setattr(backend, "list_records", _one_down)
    assert await cron._peer_dag_engines({}) is None

    # ...and so does one whose records the store skips as unreadable, when
    # its host started a task: the base level would misreport that host
    async def _one_skipped(stream, **kwargs):
        if stream.endswith("h03"):
            return []
        return await list_records(stream, **kwargs)

    monkeypatch.setattr(backend, "list_records", _one_skipped)
    assert await cron._peer_dag_engines({"h03": dagrun._now()}) is None


async def test_peer_dag_engines_reads_a_working_hosts_manifest_past_the_cap(
    tmp_path, monkeypatch, dag_cron
):
    from cronstable import cron as cron_mod

    cron = await dag_cron(_LINEAR)
    await cron._persist_manifest()  # the own stream does not use the cap up
    monkeypatch.setattr(cron_mod, "MANIFEST_HOSTS_CAP", 2)
    for host in ("a", "b", "zz-working"):
        await _manifest(cron, host, dagEngine=2)
    assert await cron._peer_dag_engines({}) == {"a": 2, "b": 2}
    # by name alone the cap leaves zz-working unread, and the level of a
    # host that starts tasks is in its manifest
    now = dagrun._now()
    assert await cron._peer_dag_engines({"zz-working": now}) == {
        "a": 2,
        "zz-working": 2,
    }
    # more working hosts than the cap leave one of them unread, which is no
    # answer: the base level would misreport a host at level 2
    working = dict.fromkeys(("a", "b", "zz-working"), now)
    assert await cron._peer_dag_engines(working) is None


async def test_fleet_check_waits_out_the_interval_after_an_unreadable_store(
    tmp_path, monkeypatch, dag_cron
):
    cron = await dag_cron(_LINEAR)
    sched = cron._dag
    dagcfg = cron.cron_dags["lin"]
    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=2)
    reads = []

    async def _unreadable(started):
        reads.append(1)
        return None

    monkeypatch.setattr(cron, "_peer_dag_engines", _unreadable)
    # the first check a dag's level asks for finds the store down: the next
    # passes leave it alone until the interval is over
    for _ in range(3):
        await sched._check_fleet(dagrun._now())
    assert len(reads) == 1
    sched._next_fleet_check = 0.0
    await sched._check_fleet(dagrun._now())
    assert len(reads) == 2


async def test_fleet_check_warns_about_peers_below_a_dags_level(
    tmp_path, monkeypatch, caplog, dag_cron
):
    cron = await dag_cron(_LINEAR)
    sched = cron._dag
    dagcfg = cron.cron_dags["lin"]
    reads = []
    read_peers = cron._peer_dag_engines

    async def _counted(started):
        reads.append(1)
        return await read_peers(started)

    monkeypatch.setattr(cron, "_peer_dag_engines", _counted)

    # every dag at the base level: no store read, no warning
    await sched._check_fleet(dagrun._now())
    assert reads == []
    assert "fleetWarnings" not in (await sched.list_dags())[0]

    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=2)
    await _manifest(cron, "old-host")
    await _manifest(cron, "new-host", dagEngine=2)
    with caplog.at_level(logging.WARNING, logger="cronstable.dagrun"):
        await sched._check_fleet(dagrun._now())
        assert len(reads) == 1
        (entry,) = await sched.list_dags()
        (warning,) = entry["fleetWarnings"]
        assert "old-host" in warning and "level 1" in warning
        assert "needs level 2" in warning
        # inside the interval nothing is re-read...
        await sched._check_fleet(dagrun._now())
        assert len(reads) == 1
        # ...and past it the same finding is not logged again
        sched._next_fleet_check = 0.0
        await sched._check_fleet(dagrun._now())
        assert len(reads) == 2
    logged = [r for r in caplog.records if "old-host" in r.getMessage()]
    assert len(logged) == 1

    # a store that cannot answer keeps the last result
    async def _unreadable(started):
        return None

    monkeypatch.setattr(cron, "_peer_dag_engines", _unreadable)
    sched._next_fleet_check = 0.0
    await sched._check_fleet(dagrun._now())
    assert (await sched.list_dags())[0]["fleetWarnings"] == [warning]
    monkeypatch.setattr(cron, "_peer_dag_engines", _counted)

    # ...and so do runs that cannot be read, or that the summary walk
    # cannot take (a foreign document whose `tasks` is not a mapping): the
    # manifests are left alone, and the error stays inside the check
    async def _no_summaries(backend, name):
        return None

    async def _foreign_run(backend, name):
        raise AttributeError("'NoneType' object has no attribute 'values'")

    for unreadable in (_no_summaries, _foreign_run):
        with monkeypatch.context() as patch:
            patch.setattr(sched, "_run_summaries", unreadable)
            await _fleet_check(cron)
        assert len(reads) == 2
        assert sched._fleet_warnings == {"lin": [warning]}

    # the peer upgrades: the warning clears at the next check
    await _manifest(cron, "old-host", dagEngine=2)
    sched._next_fleet_check = 0.0
    await sched._check_fleet(dagrun._now())
    assert "fleetWarnings" not in (await sched.list_dags())[0]
    assert sched._fleet_logged == set()


async def test_fleet_check_keeps_a_host_that_starts_tasks_without_manifesting(
    tmp_path, caplog, dag_cron
):
    from cronstable import cron as cron_mod

    lapsed = cron_mod.MANIFEST_LIVE_SECONDS + 60
    cron = await dag_cron(_LINEAR)
    sched = cron._dag
    dagcfg = cron.cron_dags["lin"]
    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=2)

    def _warned(host):
        return [
            r
            for r in caplog.records
            if r.levelno == logging.WARNING and host in r.getMessage()
        ]

    # a build with no engine levels refused the configuration that needs
    # level 2: it records no manifest from then on and keeps advancing the
    # runs of the dag it loaded earlier
    await _manifest(cron, "old-host", age=lapsed)
    with caplog.at_level(logging.INFO, logger="cronstable.dagrun"):
        await _fleet_check(cron)
        assert sched._fleet_warnings == {}
        await _task_start(cron, "r1", "old-host", age=30.0)
        await _fleet_check(cron)
        (warning,) = (await sched.list_dags())[0]["fleetWarnings"]
        assert "old-host" in warning and "level 1" in warning
        # a host whose manifest stream garbage collection has removed is
        # listed the same way, at the base level
        await _task_start(cron, "r0", "collected-host", age=30.0)
        await _fleet_check(cron)
        collected, again = sched._fleet_warnings["lin"]
        assert again == warning
        assert "collected-host" in collected and "level 1" in collected
        assert len(_warned("old-host")) == 1
        assert _fleet_exits(caplog) == []

        # no sign of life for the whole window: it leaves, and the log says
        # what the store shows
        def _age(body):
            body["tasks"]["a"]["startedAt"] = dagrun._now() - lapsed
            return body, None

        await sched._mutate("lin", "r1", _age)
        await _fleet_check(cron)
        assert sched._fleet_warnings == {"lin": [collected]}
        assert _fleet_exits(caplog) == [
            "dag lin: host old-host leaves the fleet warning: this node "
            "finds no manifest or task start from it in the last 12 hours"
        ]
        # its next task start lists it again, and logs it again
        await _task_start(cron, "r2", "old-host", age=5.0)
        await _fleet_check(cron)
        assert sched._fleet_warnings == {"lin": [collected, warning]}
        assert len(_warned("old-host")) == 2

    # without a backend there are no runs to read
    backend = cron.state_backend
    cron.state_backend = None
    try:
        assert await sched._task_starts() is None
    finally:
        cron.state_backend = backend


async def test_fleet_check_reads_task_starts_from_every_loaded_dag(
    tmp_path, dag_cron
):
    from cronstable import cron as cron_mod

    cron = await dag_cron(_TWO_DAGS)
    sched = cron._dag
    dagcfg = cron.cron_dags["other"]
    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=2)
    await _manifest(cron, "old-host", age=cron_mod.MANIFEST_LIVE_SECONDS + 60)
    # the host's only recent work is in `lin`, which every build advances:
    # it is running all the same, so `other` names it
    await _task_start(cron, "r1", "old-host", age=30.0)
    await _fleet_check(cron)
    assert list(sched._fleet_warnings) == ["other"]
    (warning,) = sched._fleet_warnings["other"]
    assert "old-host" in warning
    # the newest start counts, whichever run or dag the store lists last
    await _task_start(cron, "r0", "old-host", age=90.0)
    await _task_start(cron, "r2", "old-host", age=60.0)
    await _task_start(cron, "r1", "old-host", age=45.0, dag_name="other")
    newest = (await sched.get_run("lin", "r1"))["tasks"]["a"]["startedAt"]
    assert await sched._task_starts() == {"old-host": newest}


async def test_fleet_check_logs_why_a_host_left(tmp_path, caplog, dag_cron):
    cron = await dag_cron(_TWO_DAGS)
    sched = cron._dag

    def _need(name, level):
        dagcfg = cron.cron_dags[name]
        dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=level)

    _need("lin", 3)
    _need("other", 3)
    await _manifest(cron, "peer", dagEngine=1)
    with caplog.at_level(logging.INFO, logger="cronstable.dagrun"):
        await _fleet_check(cron)
        assert sorted(sched._fleet_warnings) == ["lin", "other"]
        # still short, at another level: warned about anew, nothing leaves
        await _manifest(cron, "peer", dagEngine=2)
        await _fleet_check(cron)
        # a reload ends what `lin` needs: the operator's own change
        _need("lin", 1)
        await _fleet_check(cron)
        assert sorted(sched._fleet_warnings) == ["other"]
        assert _fleet_exits(caplog) == []
        # the peer upgrades in place
        await _manifest(cron, "peer", dagEngine=3)
        await _fleet_check(cron)
    assert sched._fleet_warnings == {}
    assert _fleet_exits(caplog) == [
        "dag other: host peer leaves the fleet warning: its manifest "
        "advertises run engine level 3"
    ]


async def test_fleet_check_runs_at_once_when_a_reload_changes_the_needs(
    tmp_path, dag_cron
):
    cron = await dag_cron(_LINEAR)
    sched = cron._dag
    dagcfg = cron.cron_dags["lin"]
    await _manifest(cron, "peer", dagEngine=2)
    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=2)
    await sched._check_fleet(dagrun._now())
    assert sched._fleet_warnings == {}
    # a reload raises what the dag needs: checked on the next pass, well
    # inside FLEET_CHECK_INTERVAL
    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=3)
    await sched._check_fleet(dagrun._now())
    assert list(sched._fleet_warnings) == ["lin"]
    # ...and a reload back to the base level clears it without a read
    dagcfg.spec = dataclasses.replace(dagcfg.spec, engine=1)
    await sched._check_fleet(dagrun._now())
    assert sched._fleet_warnings == {} and sched._fleet_needs == {}
    # a move to another store drops the old one's findings and re-anchors the
    # check
    sched._fleet_warnings = {"lin": ["stale"]}
    sched._engine_refused.add(("lin", "x"))
    sched.forget()
    assert sched._fleet_warnings == {} and sched._engine_refused == set()
    assert sched._next_fleet_check == 0.0


# ===========================================================================
# Branching: skip exit codes and the join rules, with real task processes
# ===========================================================================

_BRANCH = """
dags:
  - name: load
    tasks:
      - id: extract
        command: 'x'
      - id: full
        command: 'x'
        dependsOn:
          - extract
        skipExitCodes:
          - 99
      - id: incremental
        command: 'x'
        dependsOn:
          - extract
        skipExitCodes:
          - 99
      - id: publish
        command: 'x'
        dependsOn:
          - full
          - incremental
        triggerRule: none_failed_min_one_success
      - id: alert
        command: 'x'
        dependsOn:
          - full
          - incremental
          - publish
        triggerRule: all_done_min_one_failed
"""

_OK = [_PY, "-c", "pass"]


def _exit(code):
    return [_PY, "-c", "import sys; sys.exit({})".format(code)]


async def _branch_cron(dag_cron, **commands):
    cron = await dag_cron(_BRANCH)
    for task_id in ("extract", "full", "incremental", "publish", "alert"):
        _set_cmd(cron, "load", task_id, commands.get(task_id, _OK))
    return cron


async def test_branch_runs_the_side_whose_guard_did_not_skip(
    tmp_path, dag_cron
):
    cron = await _branch_cron(dag_cron, incremental=_exit(99))
    run_key = (await cron._dag.trigger("load"))["runKey"]
    body = await _drive(cron, "load", run_key)
    assert body["state"] == dag.SUCCESS
    assert _states(body) == {
        "extract": dag.SUCCESS,
        "full": dag.SUCCESS,
        "incremental": dag.SKIPPED,
        "publish": dag.SUCCESS,
        "alert": dag.SKIPPED,
    }
    skipped = body["tasks"]["incremental"]
    assert skipped["exitCode"] == 99
    assert skipped["failReason"] is None
    assert skipped["skipReason"] == {
        "kind": "exit_code",
        "detail": "exit code 99",
    }
    assert body["tasks"]["alert"]["skipReason"]["kind"] == "trigger_rule"
    # the run records the level a node needs to advance it
    assert body["engine"] == dag.BRANCHING_PARAMS_ENGINE_LEVEL
    assert cron._dag._summarize_run(body)["taskStates"] == {
        "success": 3,
        "skipped": 2,
    }


async def test_branch_failure_reaches_the_handler_and_fails_the_run(
    tmp_path, dag_cron
):
    cron = await _branch_cron(
        dag_cron, full=_exit(1), incremental=_exit(99)
    )
    run_key = (await cron._dag.trigger("load"))["runKey"]
    body = await _drive(cron, "load", run_key)
    assert _states(body) == {
        "extract": dag.SUCCESS,
        "full": dag.FAILED,
        "incremental": dag.SKIPPED,
        "publish": dag.UPSTREAM_FAILED,
        "alert": dag.SUCCESS,
    }
    # the handler ran and succeeded, and the run is still failed
    assert body["state"] == dag.FAILED
    assert "skipReason" not in body["tasks"]["full"]


async def test_both_guards_skipping_ends_the_run_successful_with_no_work(
    tmp_path, dag_cron
):
    cron = await _branch_cron(dag_cron, full=_exit(99), incremental=_exit(99))
    run_key = (await cron._dag.trigger("load"))["runKey"]
    body = await _drive(cron, "load", run_key)
    assert body["state"] == dag.SUCCESS
    assert _states(body)["publish"] == dag.SKIPPED
    assert body["tasks"]["publish"]["skipReason"] == {
        "kind": "trigger_rule",
        "detail": "none_failed_min_one_success: no upstream succeeded",
    }


async def test_an_unlisted_exit_code_still_fails(tmp_path, dag_cron):
    cron = await _branch_cron(dag_cron, full=_exit(98))
    run_key = (await cron._dag.trigger("load"))["runKey"]
    body = await _drive(cron, "load", run_key)
    assert _states(body)["full"] == dag.FAILED
    assert body["tasks"]["full"]["exitCode"] == 98
    assert body["state"] == dag.FAILED


async def test_list_dags_exports_rules_and_skip_codes(tmp_path, dag_cron):
    cron = await dag_cron(_BRANCH + _LINEAR.replace("dags:\n", ""))
    by_name = {d["name"]: d for d in await cron._dag.list_dags()}
    tasks = {t["id"]: t for t in by_name["load"]["tasks"]}
    assert tasks["full"]["skipExitCodes"] == [99]
    assert tasks["publish"]["triggerRule"] == "none_failed_min_one_success"
    assert tasks["alert"]["triggerRule"] == "all_done_min_one_failed"
    # the key appears only on a task that sets it
    assert "skipExitCodes" not in tasks["extract"]
    assert "skipExitCodes" not in tasks["publish"]
    for task in by_name["lin"]["tasks"]:
        assert "skipExitCodes" not in task
        assert task["triggerRule"] == "all_success"


async def test_a_skip_runs_no_verify_step(tmp_path, dag_cron):
    marker = tmp_path / "verified"
    yaml = (
        "dags:\n  - name: v\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "        skipExitCodes:\n          - 99\n"
        "        verify:\n          command: 'x'\n"
    )
    cron = await dag_cron(yaml)
    template = cron.cron_dags["v"].task_templates["a"]
    template.verify["command"] = [
        _PY,
        "-c",
        "open({!r}, 'w').close()".format(str(marker)),
    ]
    _set_cmd(cron, "v", "a", _exit(99))
    body = await _drive(cron, "v", (await cron._dag.trigger("v"))["runKey"])
    assert _states(body) == {"a": dag.SKIPPED}
    assert not marker.exists()
    assert body["tasks"]["a"]["verification"] == {
        "outcome": "skipped",
        "fail_reason": "command skipped the task",
    }
    # the same task without the skip does run its check
    _set_cmd(cron, "v", "a", _OK)
    body = await _drive(cron, "v", (await cron._dag.trigger("v"))["runKey"])
    assert _states(body) == {"a": dag.SUCCESS}
    assert marker.exists()


async def test_a_skip_after_a_failed_attempt_uses_no_further_attempt(
    tmp_path, dag_cron
):
    marker = tmp_path / "second-attempt"
    yaml = (
        "dags:\n  - name: r\n    tasks:\n"
        "      - id: a\n        command: 'x'\n        retries: 2\n"
        "        skipExitCodes:\n          - 99\n"
    )
    cron = await dag_cron(yaml)
    # attempt 0 fails; attempt 1 exits with the skip code
    script = (
        "import sys; from pathlib import Path; p = Path({!r}); "
        "code = 99 if p.exists() else 1; p.touch(); sys.exit(code)"
    ).format(str(marker))
    _set_cmd(cron, "r", "a", [_PY, "-c", script])
    body = await _drive(cron, "r", (await cron._dag.trigger("r"))["runKey"])
    entry = body["tasks"]["a"]
    assert entry["state"] == dag.SKIPPED
    assert entry["attempt"] == 1  # one failed attempt, and the skip used none
    assert body["state"] == dag.SUCCESS


async def test_a_sensor_poke_that_exits_with_a_skip_code_skips_the_sensor(
    tmp_path, dag_cron
):
    yaml = (
        "dags:\n  - name: s\n    tasks:\n"
        "      - id: wait\n        type: sensor\n        command: 'x'\n"
        "        pokeIntervalSeconds: 0\n"
        "        skipExitCodes:\n          - 99\n"
        "      - id: after\n        command: 'x'\n"
        "        dependsOn:\n          - wait\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "s", "wait", _exit(99))
    _set_cmd(cron, "s", "after", _OK)
    body = await _drive(cron, "s", (await cron._dag.trigger("s"))["runKey"])
    assert _states(body) == {"wait": dag.SKIPPED, "after": dag.SKIPPED}
    assert body["tasks"]["wait"]["pokeCount"] == 1
    assert body["tasks"]["after"]["skipReason"] == {
        "kind": "upstream",
        "detail": "upstream skipped: wait",
    }
    assert body["state"] == dag.SUCCESS


async def test_skip_codes_travel_with_the_launch_across_a_reload(
    tmp_path, dag_cron
):
    # an exit code means what the command that produced it was configured
    # to mean, so a reload changes the codes of instances launched after it
    cron = await _branch_cron(dag_cron, full=_exit(99), incremental=_exit(99))
    dagcfg = cron.cron_dags["load"]
    run_key = (await cron._dag.trigger("load"))["runKey"]
    # `extract` is running; finish it so both guards launch
    await _reap_running(cron)
    await _drain_pending(cron)
    running = {
        rj.dag_ref.task_id: rj
        for jobs in cron.running_jobs.values()
        for rj in jobs
    }
    assert set(running) == {"full", "incremental"}
    assert running["full"].skip_exit_codes == (99,)
    # the reload: `full` no longer lists any skip code
    tasks = [
        dataclasses.replace(t, skip_exit_codes=()) if t.id == "full" else t
        for t in dagcfg.spec.tasks
    ]
    dagcfg.spec = dag.DagSpec.build("load", tasks)
    body = await _drive(cron, "load", run_key)
    # the in-flight instance keeps the codes it launched with
    assert _states(body)["full"] == dag.SKIPPED
    # an instance launched after the reload fails on the same exit
    run_key = (await cron._dag.trigger("load"))["runKey"]
    body = await _drive(cron, "load", run_key)
    assert _states(body)["full"] == dag.FAILED
    assert _states(body)["incremental"] == dag.SKIPPED


async def test_a_queued_skip_completion_is_retried_as_a_skip(
    tmp_path, dag_cron
):
    # the retry queue carries the skip: a completion RMW that failed must
    # not come back as the failure its exit code would otherwise be
    yaml = (
        "dags:\n  - name: q\n    tasks:\n"
        "      - id: a\n        command: 'x'\n"
        "        skipExitCodes:\n          - 99\n"
    )
    cron = await dag_cron(yaml)
    _set_cmd(cron, "q", "a", _exit(99))
    run_key = (await cron._dag.trigger("q"))["runKey"]
    ref = ("q", run_key)

    async def _stalled(dag_name, key, transform):
        raise asyncio.TimeoutError()

    orig = cron._dag._mutate
    cron._dag._mutate = _stalled
    await _reap_running(cron)
    await _drain_pending(cron)
    cron._dag._mutate = orig
    queued = cron._dag._pending_completions[(ref, "a")]
    assert queued["skipped"] is True and queued["exitCode"] == 99
    queued["nextTryAt"] = 0.0
    await cron._dag._retry_completions(dagrun._now())
    await _drain_pending(cron)
    assert not cron._dag._pending_completions
    body = await _drive(cron, "q", run_key)
    assert _states(body) == {"a": dag.SKIPPED}
    assert body["state"] == dag.SUCCESS


# ===========================================================================
# successExitCodes: the exit codes that end a task as a success
# ===========================================================================

_ACCEPTS_ONE = """
dags:
  - name: sync
    tasks:
      - id: copy
        command: 'x'
        successExitCodes:
          - 0
          - 1
      - id: report
        command: 'x'
        dependsOn:
          - copy
"""


async def _accepts_one_cron(dag_cron, copy):
    cron = await dag_cron(_ACCEPTS_ONE)
    _set_cmd(cron, "sync", "copy", copy)
    _set_cmd(cron, "sync", "report", _OK)
    return cron


async def test_a_listed_exit_code_ends_the_task_as_a_success(
    tmp_path, dag_cron
):
    cron = await _accepts_one_cron(dag_cron, _exit(1))
    run_key = (await cron._dag.trigger("sync"))["runKey"]
    body = await _drive(cron, "sync", run_key)
    assert body["state"] == dag.SUCCESS
    assert _states(body) == {"copy": dag.SUCCESS, "report": dag.SUCCESS}
    copy = body["tasks"]["copy"]
    # the entry keeps the code that the command returned
    assert copy["exitCode"] == 1
    assert copy["failReason"] is None
    assert "skipReason" not in copy


async def test_an_exit_code_off_the_list_fails_the_task(tmp_path, dag_cron):
    cron = await _accepts_one_cron(dag_cron, _exit(2))
    run_key = (await cron._dag.trigger("sync"))["runKey"]
    body = await _drive(cron, "sync", run_key)
    assert body["state"] == dag.FAILED
    assert _states(body) == {
        "copy": dag.FAILED,
        "report": dag.UPSTREAM_FAILED,
    }
    copy = body["tasks"]["copy"]
    assert copy["exitCode"] == 2
    assert copy["failReason"] == (
        "command exited with code 2 (successExitCodes accepts 0, 1)"
    )


async def test_a_task_inherits_the_success_exit_codes_of_defaults(
    tmp_path, dag_cron
):
    yaml = (
        "defaults:\n  successExitCodes:\n    - 0\n    - 3\n"
        + _LINEAR
        + "        successExitCodes:\n          - 0\n"
    )
    cron = await dag_cron(yaml)
    # `a` takes the list from defaults; `b` replaces it with its own
    _set_cmd(cron, "lin", "a", _exit(3))
    _set_cmd(cron, "lin", "b", _exit(3))
    run_key = (await cron._dag.trigger("lin"))["runKey"]
    body = await _drive(cron, "lin", run_key)
    assert _states(body) == {"a": dag.SUCCESS, "b": dag.FAILED}
    assert body["tasks"]["a"]["exitCode"] == 3
    assert body["tasks"]["b"]["failReason"] == "command exited with code 3"
    assert body["state"] == dag.FAILED


# ===========================================================================
# when: conditions over parameters and XCom, with real task processes
# ===========================================================================

_WHEN = """
dags:
  - name: cond
    params:
      - name: mode
        default: incremental
        allowed:
          - incremental
          - full
    tasks:
      - id: extract
        command: 'x'
      - id: full
        command: 'x'
        dependsOn:
          - extract
        when:
          - param: mode
            equals: full
      - id: incremental
        command: 'x'
        dependsOn:
          - extract
        when:
          - param: mode
            notEquals: full
          - xcom:
              task: extract
              key: row_count
            notIn:
              - '0'
      - id: publish
        command: 'x'
        dependsOn:
          - full
          - incremental
        triggerRule: none_failed_min_one_success
"""


def _push(key, path):
    return [_PY, "-m", "cronstable", "xcom", "push", "--key", key, str(path)]


async def _when_cron(dag_cron, tmp_path, published):
    """The `cond` workflow with `extract` publishing ``published`` (bytes)
    as ``row_count``, or nothing when it is ``None``."""
    cron = await dag_cron(_WHEN)
    for task_id in ("full", "incremental", "publish"):
        _set_cmd(cron, "cond", task_id, _OK)
    if published is None:
        _set_cmd(cron, "cond", "extract", _OK)
    else:
        value = tmp_path / "row_count"
        value.write_bytes(published)
        _set_cmd(cron, "cond", "extract", _push("row_count", value))
    return cron


async def _trigger_when(cron, mode):
    started = await cron._dag.trigger("cond", params={"mode": mode})
    return await _drive(cron, "cond", started["runKey"])


async def test_when_on_a_parameter_picks_the_branch(tmp_path, dag_cron):
    cron = await _when_cron(dag_cron, tmp_path, b"12\n")
    body = await _trigger_when(cron, "full")
    assert body["state"] == dag.SUCCESS
    assert _states(body) == {
        "extract": dag.SUCCESS,
        "full": dag.SUCCESS,
        "incremental": dag.SKIPPED,
        "publish": dag.SUCCESS,
    }
    assert body["engine"] == dag.BRANCHING_PARAMS_ENGINE_LEVEL
    assert body["tasks"]["full"]["whenMet"] is True
    skipped = body["tasks"]["incremental"]
    assert skipped["skipReason"] == {
        "kind": "condition",
        "detail": "param mode notEquals full: the value is full",
    }
    # no process started for it: no attempt, no pid, no exit code
    assert skipped["attempt"] == 0 and skipped["startedAt"] is None
    assert skipped["exitCode"] is None and "whenMet" not in skipped


async def test_a_trigger_settles_a_workflow_listed_last_task_first(
    tmp_path, dag_cron
):
    yaml = (
        "dags:\n  - name: lf\n    params:\n"
        "      - name: mode\n        default: incremental\n"
        "    tasks:\n"
        "      - id: last\n        command: 'x'\n"
        "        dependsOn:\n          - mid\n"
        "      - id: report\n        command: 'x'\n"
        "        dependsOn:\n          - gate\n"
        "        triggerRule: all_done\n"
        "      - id: mid\n        command: 'x'\n"
        "        dependsOn:\n          - gate\n"
        "      - id: gate\n        command: 'x'\n"
        "        when:\n          - param: mode\n            equals: full\n"
    )
    cron = await dag_cron(yaml)
    for task_id in ("last", "report", "mid", "gate"):
        _set_cmd(cron, "lf", task_id, _OK)
    started = await cron._dag.trigger("lf")
    ref = ("lf", started["runKey"])
    # read before anything forces another advance: the trigger's own pass
    # skips `gate` and everything below it and starts `report`, so nothing
    # waits for the run's idle floor
    body = await cron._dag.get_run(*ref)
    assert _states(body) == {
        "last": dag.SKIPPED,
        "report": dag.RUNNING,
        "mid": dag.SKIPPED,
        "gate": dag.SKIPPED,
    }
    body = await _drive(cron, *ref)
    assert body["state"] == dag.SUCCESS
    # the listing keeps the order the configuration gives
    listed = (await cron._dag.list_dags())[0]["tasks"]
    assert [t["id"] for t in listed] == ["last", "report", "mid", "gate"]


async def test_when_on_an_xcom_value_runs_the_task(tmp_path, dag_cron):
    # the published bytes end in one newline, which the comparison drops
    cron = await _when_cron(dag_cron, tmp_path, b"12\n")
    body = await _trigger_when(cron, "incremental")
    assert _states(body) == {
        "extract": dag.SUCCESS,
        "full": dag.SKIPPED,
        "incremental": dag.SUCCESS,
        "publish": dag.SUCCESS,
    }
    assert body["tasks"]["incremental"]["whenMet"] is True
    assert body["tasks"]["full"]["skipReason"]["detail"] == (
        "param mode equals full: the value is incremental"
    )


@pytest.mark.parametrize(
    "published, incremental, detail",
    [
        pytest.param(b"0\n", dag.SKIPPED, "the value is 0", id="a-value-listed"),
        pytest.param(b"0\r\n", dag.SKIPPED, "the value is 0", id="crlf"),
        # only one trailing newline is dropped
        pytest.param(b"0\n\n", dag.SUCCESS, None, id="two-newlines"),
        # no usable value passes notIn
        pytest.param(None, dag.SUCCESS, None, id="unpublished"),
        pytest.param(b"0" * 4097, dag.SUCCESS, None, id="oversized"),
        pytest.param(b"\xff\xfe0", dag.SUCCESS, None, id="not-utf-8"),
    ],
)
async def test_when_xcom_values_the_comparison_reads(
    tmp_path, dag_cron, published, incremental, detail
):
    cron = await _when_cron(dag_cron, tmp_path, published)
    body = await _trigger_when(cron, "incremental")
    assert _states(body)["incremental"] == incremental
    if detail is None:
        assert _states(body)["publish"] == dag.SUCCESS
    else:
        assert body["tasks"]["incremental"]["skipReason"] == {
            "kind": "condition",
            "detail": "xcom extract/row_count notIn 0: " + detail,
        }
        # both branches skipped, so the join has nothing to publish
        assert _states(body)["publish"] == dag.SKIPPED
    assert body["state"] == dag.SUCCESS


# The same branch on a count: the load runs when `extract` published more
# rows than the run's `floor` parameter, and at least one row.
_COUNTED = """
dags:
  - name: counted
    params:
      - name: floor
        type: integer
        default: 0
    tasks:
      - id: extract
        command: 'x'
      - id: load
        command: 'x'
        dependsOn:
          - extract
        when:
          - xcom:
              task: extract
              key: rows
            greaterThan: '0'
          - param: floor
            lessThan: '10'
"""


@pytest.mark.parametrize(
    "published, floor, detail",
    [
        pytest.param(b"12\n", 0, None, id="rows-above-zero"),
        pytest.param(
            b"0\n",
            0,
            "xcom extract/rows greaterThan 0: the value is 0",
            id="no-rows",
        ),
        pytest.param(
            b"none\n",
            0,
            "xcom extract/rows greaterThan 0: the value is none, which is "
            "not a number",
            id="not-a-number",
        ),
        pytest.param(
            None,
            0,
            "xcom extract/rows greaterThan 0: the key is not published",
            id="unpublished",
        ),
        pytest.param(
            b"12\n",
            10,
            "param floor lessThan 10: the value is 10",
            id="parameter-at-the-bound",
        ),
    ],
)
async def test_when_compares_numbers(
    tmp_path, dag_cron, published, floor, detail
):
    cron = await dag_cron(_COUNTED)
    _set_cmd(cron, "counted", "load", _OK)
    if published is None:
        _set_cmd(cron, "counted", "extract", _OK)
    else:
        value = tmp_path / "rows"
        value.write_bytes(published)
        _set_cmd(cron, "counted", "extract", _push("rows", value))
    started = await cron._dag.trigger("counted", params={"floor": floor})
    body = await _drive(cron, "counted", started["runKey"])
    assert body["state"] == dag.SUCCESS
    load = body["tasks"]["load"]
    if detail is None:
        assert load["state"] == dag.SUCCESS and load["whenMet"] is True
    else:
        assert load["state"] == dag.SKIPPED
        assert load["skipReason"] == {"kind": "condition", "detail": detail}
    # GET /dags serves each comparison with its number
    (listed,) = await cron._dag.list_dags()
    assert listed["tasks"][1]["when"] == [
        {"xcom": {"task": "extract", "key": "rows"}, "greaterThan": 0},
        {"param": "floor", "lessThan": 10},
    ]


async def test_read_xcom_text_outcomes(tmp_path, dag_cron, monkeypatch):
    cron = await dag_cron(_WHEN)
    backend = cron.state_backend
    scope = dag.xcom_scope("cond", "run-1")

    async def put(key, data):
        await jobstate.artifact_put(
            backend, scope, dag.xcom_name("extract", key), data
        )

    read = cron._dag._read_xcom_text
    await put("plain", b"full")
    await put("line", b"full\n")
    await put("crlf", b"full\r\n")
    await put("lines", b"a\nb\n")
    await put("empty", b"")
    await put("edge", b"x" * dag.MAX_CONDITION_XCOM_BYTES)
    await put("big", b"x" * (dag.MAX_CONDITION_XCOM_BYTES + 1))
    await put("binary", b"\xff\xfe")
    await put("accent", "café\n".encode())
    assert await read("run-1", "cond", "extract", "plain") == "full"
    assert await read("run-1", "cond", "extract", "line") == "full"
    assert await read("run-1", "cond", "extract", "crlf") == "full"
    assert await read("run-1", "cond", "extract", "lines") == "a\nb"
    assert await read("run-1", "cond", "extract", "empty") == ""
    assert await read("run-1", "cond", "extract", "edge") == "x" * 4096
    assert await read("run-1", "cond", "extract", "accent") == "café"
    assert await read("run-1", "cond", "extract", "big") is dag.XCOM_TOO_LARGE
    assert (
        await read("run-1", "cond", "extract", "binary") is dag.XCOM_NOT_TEXT
    )
    assert (
        await read("run-1", "cond", "extract", "never")
        is dag.XCOM_UNPUBLISHED
    )
    # another run's value is not this run's
    assert (
        await read("run-2", "cond", "extract", "plain")
        is dag.XCOM_UNPUBLISHED
    )
    # a store that cannot answer is unknown, never "not published"
    _break_record_reads(
        monkeypatch, backend, jobstate.ARTIFACT_STREAM_PREFIX + scope
    )
    assert await read("run-1", "cond", "extract", "plain") is None
    monkeypatch.undo()
    assert await read("run-1", "cond", "extract", "plain") == "full"

    async def _hang(*args, **kwargs):
        raise asyncio.TimeoutError()

    monkeypatch.setattr(jobstate, "artifact_get", _hang)
    assert await read("run-1", "cond", "extract", "plain") is None


async def test_a_condition_read_that_fails_is_retried_not_guessed(
    tmp_path, dag_cron
):
    cron = await _when_cron(dag_cron, tmp_path, b"12\n")
    started = await cron._dag.trigger("cond", params={"mode": "incremental"})
    ref = ("cond", started["runKey"])
    real = cron._dag._read_xcom_text
    calls = []

    async def _unanswered(run_id, dag_name, taskkey, key):
        calls.append((taskkey, key))
        return None

    cron._dag._read_xcom_text = _unanswered
    # `extract` finishes; the advance that follows cannot read the value
    await _reap_running(cron)
    await _drain_pending(cron)
    body = await cron._dag.get_run(*ref)
    assert calls and set(calls) == {("extract", "row_count")}
    assert _states(body)["incremental"] == dag.PENDING
    assert "whenMet" not in body["tasks"]["incremental"]
    # the parameter comparison on the other branch needed no read
    assert _states(body)["full"] == dag.SKIPPED
    # the read is retried on the advance-failed backoff, not the idle floor
    wake = cron._dag._wake[ref] - dagrun._now()
    assert 0 < wake <= dagrun.ADVANCE_RETRY_DELAY
    # the store answers on the next pass and the task runs
    cron._dag._read_xcom_text = real
    body = await _drive(cron, *ref)
    assert _states(body) == {
        "extract": dag.SUCCESS,
        "full": dag.SKIPPED,
        "incremental": dag.SUCCESS,
        "publish": dag.SUCCESS,
    }
    assert body["state"] == dag.SUCCESS


async def test_a_mapped_task_with_a_met_condition_expands_without_a_wait(
    tmp_path, dag_cron
):
    yaml = (
        "dags:\n  - name: mw\n    params:\n"
        "      - name: go\n        type: boolean\n        default: true\n"
        "    tasks:\n"
        "      - id: gen\n        command: 'x'\n"
        "      - id: work\n        command: 'x'\n"
        "        dependsOn:\n          - gen\n"
        "        expand:\n          fromTask: gen\n          key: items\n"
        "        when:\n          - param: go\n            equals: 'true'\n"
    )
    cron = await dag_cron(yaml)
    items = tmp_path / "items.json"
    items.write_text('["a", "b"]')
    _set_cmd(cron, "mw", "gen", _push("items", items))
    _set_cmd(cron, "mw", "work", _OK)
    started = await cron._dag.trigger("mw")
    ref = ("mw", started["runKey"])
    await _reap_running(cron)
    await _drain_pending(cron)
    body = await cron._dag.get_run(*ref)
    # the placeholder recorded its condition, and the run asked to be
    # advanced again at once: the fan-out does not wait out the idle floor
    assert body["tasks"]["work"]["whenMet"] is True
    assert cron._dag._wake[ref] <= dagrun._now()
    body = await _drive(cron, *ref)
    assert body["state"] == dag.SUCCESS
    assert _states(body) == {
        "gen": dag.SUCCESS,
        "work": dag.EXPANDED,
        "work#0": dag.SUCCESS,
        "work#1": dag.SUCCESS,
    }
    # with the condition unmet, no instance is ever created
    started = await cron._dag.trigger("mw", params={"go": False})
    body = await _drive(cron, "mw", started["runKey"])
    assert _states(body) == {"gen": dag.SUCCESS, "work": dag.SKIPPED}
    assert body["mapped"] == {}
    assert body["tasks"]["work"]["skipReason"] == {
        "kind": "condition",
        "detail": "param go equals true: the value is false",
    }


@pytest.mark.parametrize("items", [[], [1]], ids=["empty", "one-item"])
async def test_a_fan_out_below_a_skipped_branch_skips_the_task_after_it(
    tmp_path, dag_cron, items
):
    # its condition skips `check`, and the skip cascades to `work` and
    # `after` whether `gen` publishes items or an empty list
    yaml = (
        "dags:\n  - name: sk\n    params:\n"
        "      - name: mode\n        default: incremental\n"
        "    tasks:\n"
        "      - id: gen\n        command: 'x'\n"
        "      - id: check\n        command: 'x'\n"
        "        when:\n          - param: mode\n            equals: full\n"
        "      - id: work\n        command: 'x'\n"
        "        dependsOn:\n          - gen\n          - check\n"
        "        expand:\n          fromTask: gen\n          key: items\n"
        "      - id: after\n        command: 'x'\n"
        "        dependsOn:\n          - work\n"
    )
    cron = await dag_cron(yaml)
    published = tmp_path / "items.json"
    published.write_text(json.dumps(items))
    marker = tmp_path / "after-ran"
    _set_cmd(cron, "sk", "gen", _push("items", published))
    for task_id in ("check", "work"):
        _set_cmd(cron, "sk", task_id, _OK)
    _set_cmd(
        cron,
        "sk",
        "after",
        [_PY, "-c", "open(r'{}', 'w').close()".format(marker)],
    )
    started = await cron._dag.trigger("sk")
    body = await _drive(cron, "sk", started["runKey"])
    assert body["state"] == dag.SUCCESS, _states(body)
    assert not marker.exists()  # the command of `after` never ran
    assert body["tasks"]["after"]["state"] == dag.SKIPPED
    assert body["tasks"]["after"]["skipReason"] == {
        "kind": "upstream",
        "detail": "upstream skipped: work",
    }
    below_check = {"kind": "upstream", "detail": "upstream skipped: check"}
    if items:
        assert _states(body)["work"] == dag.EXPANDED
        assert body["tasks"]["work#0"]["state"] == dag.SKIPPED
        assert body["tasks"]["work#0"]["skipReason"] == below_check
    else:
        # no instance exists to take the verdict, so the placeholder does
        assert body["tasks"]["work"]["state"] == dag.SKIPPED
        assert body["tasks"]["work"]["skipReason"] == below_check
        assert body["mapped"] == {}


async def test_an_empty_fan_out_behind_a_parked_gate_reads_its_list_once(
    tmp_path, monkeypatch, caplog, dag_cron
):
    # `gen` publishes an object, which maps to an empty fan-out with a
    # warning. The empty list waits for the gate, and the owner advances a
    # run with a parked gate every few seconds: one read and one warning
    # cover the whole wait
    yaml = (
        "dags:\n  - name: gt\n    tasks:\n"
        "      - id: gen\n        command: 'x'\n"
        "      - id: ok\n        type: approval\n"
        "      - id: work\n        command: 'x'\n"
        "        dependsOn:\n          - gen\n          - ok\n"
        "        expand:\n          fromTask: gen\n          key: items\n"
        "      - id: after\n        command: 'x'\n"
        "        dependsOn:\n          - work\n"
    )
    cron = await dag_cron(yaml)
    published = tmp_path / "items.json"
    published.write_text('{"not": "a list"}')
    _set_cmd(cron, "gt", "gen", _push("items", published))
    for task_id in ("work", "after"):
        _set_cmd(cron, "gt", task_id, _OK)
    reads = []
    read_list = cron._dag._read_xcom_list

    async def counting(*args):
        reads.append(args)
        return await read_list(*args)

    monkeypatch.setattr(cron._dag, "_read_xcom_list", counting)
    with caplog.at_level(logging.WARNING, logger="cronstable.dagrun"):
        started = await cron._dag.trigger("gt")
        ref = ("gt", started["runKey"])
        await _drive(cron, *ref)  # `gen` succeeds and the gate parks
        for _ in range(5):
            await cron._dag.advance_one(ref)
        body = await cron._dag.get_run(*ref)
        assert _states(body) == {
            "gen": dag.SUCCESS,
            "ok": dag.RUNNING,
            "work": dag.PENDING,
            "after": dag.PENDING,
        }
        await cron._dag.approve("gt", ref[1], "ok", approved=True, by="op")
        body = await _drive(cron, *ref)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert body["mapped"]["work"]["items"] == []
    assert len(reads) == 1
    warned = [r for r in caplog.records if "empty fan-out" in r.getMessage()]
    assert len(warned) == 1
    # the run is finished, so the driver holds no remembered read for it
    assert not cron._dag._empty_expansions


async def test_list_dags_exports_when(tmp_path, dag_cron):
    cron = await dag_cron(_WHEN + _LINEAR.replace("dags:\n", ""))
    by_name = {d["name"]: d for d in await cron._dag.list_dags()}
    tasks = {t["id"]: t for t in by_name["cond"]["tasks"]}
    assert tasks["full"]["when"] == [{"param": "mode", "equals": "full"}]
    assert tasks["incremental"]["when"] == [
        {"param": "mode", "notEquals": "full"},
        {"xcom": {"task": "extract", "key": "row_count"}, "notIn": ["0"]},
    ]
    # the key appears only on a task that sets it
    assert "when" not in tasks["extract"] and "when" not in tasks["publish"]
    for task in by_name["lin"]["tasks"]:
        assert "when" not in task


# ===========================================================================
# The advance lease between a pass's store reads and its claim
# ===========================================================================


def _during_first_read(cron, reader, action):
    """Await ``action`` while the first call of the scheduler's ``reader``
    is pending. Returns the list that records every call."""
    real = getattr(cron._dag, reader)
    calls = []

    async def read(*args):
        calls.append(args)
        if len(calls) == 1:
            await action()
        return await real(*args)

    setattr(cron._dag, reader, read)
    return calls


async def _finish_extract(cron):
    """`extract` finishes, and the advance that follows reads its value."""
    await _reap_running(cron)
    await _drain_pending(cron)


async def test_a_lease_that_lapses_during_a_condition_read_starts_no_task(
    tmp_path, dag_cron
):
    # node A's renewals go unanswered while it reads the value that
    # `incremental` compares, so its lease runs out, and node B on another
    # host adopts the run
    marker = tmp_path / "incremental-ran"
    ran = [
        _PY,
        "-c",
        "with open(r'{}', 'a') as f: f.write('x')".format(marker),
    ]
    a = await _when_cron(dag_cron, tmp_path, b"12\n")
    b = await _when_cron(dag_cron, tmp_path, b"12\n")
    b._state_host = "other-host"
    for cron in (a, b):
        _set_cmd(cron, "cond", "incremental", ran)
    started = await a._dag.trigger("cond", params={"mode": "incremental"})
    ref = ("cond", started["runKey"])

    async def lapse():
        a._dag._renewers[ref].cancel()
        a._dag._owned[ref].expires_at = dagrun._now() - 5.0

    reads = _during_first_read(a, "_read_xcom_text", lapse)
    await _finish_extract(a)
    assert len(reads) == 1
    # A claimed nothing on the lapsed lease, so the task has no verdict
    # and no process
    body = await a._dag.get_run(*ref)
    assert _states(body)["incremental"] == dag.PENDING
    assert "whenMet" not in body["tasks"]["incremental"]
    assert not any(a.running_jobs.values())
    # no node took the lease over, so A keeps the run and checks again soon
    assert ref in a._dag._owned
    wake = a._dag._wake[ref] - dagrun._now()
    assert 0 < wake <= dagrun.ADVANCE_RETRY_DELAY
    # B adopts and starts the task, and A's next advance finds B's lease
    await a.state_backend.release_lease(a._dag._owned[ref])
    assert await b._dag._try_own(b.cron_dags["cond"], ref)
    await a._dag.advance_one(ref)
    assert ref not in a._dag._owned
    assert not any(a.running_jobs.values())
    body = await _drive(b, *ref)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert _states(body)["incremental"] == dag.SUCCESS
    assert marker.read_text() == "x"  # one process ran the task


@pytest.mark.parametrize("learned", ["from-the-store", "from-a-renewal"])
async def test_a_lease_taken_over_during_an_expansion_read_expands_nothing(
    tmp_path, dag_cron, learned
):
    cron = await dag_cron(_EXPAND)
    run_key = await _advance_expand_setup(cron, tmp_path)
    ref = ("xd", run_key)
    d = cron._dag

    async def take_over():
        lease = d._owned[ref]
        d._renewers[ref].cancel()
        lease.expires_at = dagrun._now() - 5.0
        await cron.state_backend.release_lease(lease)
        peer = await cron.state_backend.acquire_lease(
            lease.name, "peer-node", dagrun.DAG_LEASE_TTL
        )
        assert peer is not None and peer.fence == lease.fence + 1
        if learned == "from-a-renewal":
            # the store refuses the renewal, and the renew loop ends
            # ownership
            d._drop_owned(ref)

    reads = _during_first_read(cron, "_read_xcom_list", take_over)
    await d.advance_one(ref)
    assert len(reads) == 1
    assert ref not in d._owned and ref not in d._wake
    # the pass read the list and recorded none of it
    body = await d.get_run(*ref)
    assert _states(body) == {"gen": dag.SUCCESS, "work": dag.PENDING}
    assert "work" not in body.get("mapped", {})
    assert not any(cron.running_jobs.values())


async def test_a_lapsed_lease_the_store_cannot_confirm_starts_no_task(
    tmp_path, monkeypatch, dag_cron
):
    cron = await _when_cron(dag_cron, tmp_path, b"12\n")
    d = cron._dag
    started = await d.trigger("cond", params={"mode": "incremental"})
    ref = ("cond", started["runKey"])
    asked = []

    async def _unreachable(name):
        asked.append(name)
        raise RuntimeError("store unreachable")

    async def lapse():
        d._renewers[ref].cancel()
        d._owned[ref].expires_at = dagrun._now() - 5.0
        monkeypatch.setattr(cron.state_backend, "read_lease", _unreachable)
        cron._wake_event.clear()

    reads = _during_first_read(cron, "_read_xcom_text", lapse)
    await _finish_extract(cron)
    assert len(reads) == 1 and asked == [d._lease_name(ref)]
    body = await d.get_run(*ref)
    assert _states(body)["incremental"] == dag.PENDING
    assert not any(cron.running_jobs.values())
    # the run stays with this node, which checks again soon
    assert ref in d._owned
    wake = d._wake[ref] - dagrun._now()
    assert 0 < wake <= dagrun.ADVANCE_RETRY_DELAY
    assert cron._wake_event.is_set()  # even if the main loop sleeps
    # the store answers a renewal, and the next pass starts the task
    monkeypatch.undo()
    d._owned[ref] = await cron.state_backend.renew_lease(
        d._owned[ref], dagrun.DAG_LEASE_TTL
    )
    body = await _drive(cron, *ref)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert _states(body)["incremental"] == dag.SUCCESS


@pytest.mark.parametrize("renewed", [False, True], ids=["held", "renewed"])
async def test_a_condition_read_under_a_live_lease_starts_the_task(
    tmp_path, monkeypatch, dag_cron, renewed
):
    cron = await _when_cron(dag_cron, tmp_path, b"12\n")
    d = cron._dag
    backend = cron.state_backend
    lease_reads = []
    read_lease = backend.read_lease

    async def counting(name):
        lease_reads.append(name)
        return await read_lease(name)

    monkeypatch.setattr(backend, "read_lease", counting)
    started = await d.trigger("cond", params={"mode": "incremental"})
    ref = ("cond", started["runKey"])

    async def renew():
        if renewed:
            # the renew loop stores a new lease, and the one the pass
            # started under runs out
            held = d._owned[ref]
            d._owned[ref] = await backend.renew_lease(
                held, dagrun.DAG_LEASE_TTL
            )
            held.expires_at = dagrun._now() - 5.0

    reads = _during_first_read(cron, "_read_xcom_text", renew)
    await _finish_extract(cron)
    assert len(reads) == 1
    # the pass that read the value recorded the verdict and started the task
    body = await d.get_run(*ref)
    assert body["tasks"]["incremental"]["whenMet"] is True
    assert _states(body)["incremental"] == dag.RUNNING
    assert sum(map(len, cron.running_jobs.values())) == 1
    body = await _drive(cron, *ref)
    assert body["state"] == dag.SUCCESS, _states(body)
    # no pass read the lease back from the store
    assert lease_reads == []


async def test_a_lease_that_lapses_during_recovery_preparation_starts_no_task(
    tmp_path, dag_cron
):
    # node A's lease runs out while it prepares a recovery run, and node B
    # on another host adopts the run
    fixed = tmp_path / "b-fixed"
    marker = tmp_path / "b-ran"
    # `b` fails until `fixed` exists, then records that it ran
    ran = [
        _PY,
        "-c",
        "open(r'{}').close()\nwith open(r'{}', 'a') as f: f.write('x')".format(
            fixed, marker
        ),
    ]
    a = await dag_cron(_LINEAR)
    b = await dag_cron(_LINEAR)
    b._state_host = "other-host"
    for cron in (a, b):
        _set_cmd(cron, "lin", "a", _OK)
        _set_cmd(cron, "lin", "b", ran)
    source = (await a._dag.trigger("lin"))["runKey"]
    body = await _drive(a, "lin", source)
    assert body["state"] == dag.FAILED, _states(body)
    fixed.touch()
    token = (await a._dag.recover("lin", source))["planToken"]
    ref = ("lin", "recovery-" + token)

    async def lapse():
        a._dag._renewers[ref].cancel()
        a._dag._owned[ref].expires_at = dagrun._now() - 5.0

    reads = _during_first_read(a, "_prepare_recovery", lapse)
    # accepting the preview owns the recovery run and advances it once
    accepted = await a._dag.recover("lin", source, plan_token=token)
    await _drain_pending(a)
    assert accepted["runKey"] == ref[1] and reads == [(ref,)]
    # A prepared the run and claimed nothing on the lapsed lease
    body = await a._dag.get_run(*ref)
    assert body["recovery"]["status"] == "ready"
    assert _states(body) == {"a": dag.SUCCESS, "b": dag.PENDING}
    assert not any(a.running_jobs.values())
    # no node took the lease over, so A keeps the run and checks again soon
    assert ref in a._dag._owned
    wake = a._dag._wake[ref] - dagrun._now()
    assert 0 < wake <= dagrun.ADVANCE_RETRY_DELAY
    # B adopts and starts the task, and A's next advance finds B's lease
    await a.state_backend.release_lease(a._dag._owned[ref])
    assert await b._dag._try_own(b.cron_dags["lin"], ref)
    await a._dag.advance_one(ref)
    assert ref not in a._dag._owned
    assert not any(a.running_jobs.values())
    body = await _drive(b, *ref)
    assert body["state"] == dag.SUCCESS, _states(body)
    assert marker.read_text() == "x"  # one process ran the task

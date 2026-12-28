"""Scheduler-side durability features.

Covers restart-surviving retries (absolute-deadline re-arming + per-job digest
invalidation), standalone @reboot dedupe via the durable boot marker, durable
Prometheus counter snapshots, and the /jobs/{name}/trends SLA aggregates --
plus the scheduler hooks:
the onStoreUnavailable policy, the manifest stream, automatic GC's keep-set
assembly, and the dropped-write accounting.  Backend-level mechanics (GC
deletion rules, migrate-schema, op stats, rate limiting) live in
tests/test_state_admin.py.

Style notes: like the other state test files there is no frozen clock here;
tests pass explicit aware datetimes, monkeypatch module seams, and assert
ordering/completion -- never durations (Windows CI has coarse timers).
"""

import asyncio
import datetime
import errno
import json
import os
import signal
import subprocess
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp import web

import cronstable.platform as platform_mod
from cronstable.config import parse_config_string
from cronstable.cron import PEER_STREAM_KEEP, Cron, PauseInfo
from cronstable.fingerprint import job_digest
from cronstable.job import JobRetryState
from cronstable.prometheus import PrometheusMetrics
from tests._helpers import (
    _newest,
    _seed_orphan_open,
    _wait_until,
    start_state,
)
from tests.test_state import (
    _count_launcher,
    _drain_state_writes,
    _info,
    _state_cfg,
)

_UTC = datetime.UTC


def _now_utc() -> datetime.datetime:
    return datetime.datetime.now(_UTC)


_RETRY_JOB = """
jobs:
  - name: j
    command: ls
    schedule: "0 0 * * *"
    onFailure:
      retry:
        maximumRetries: 3
        initialDelay: 1
        maximumDelay: 60
        backoffMultiplier: 2
"""

_RETRY_JOB_DEADLINE = """
jobs:
  - name: j
    command: ls
    schedule: "0 0 * * *"
    startingDeadlineSeconds: 3600
    onFailure:
      retry:
        maximumRetries: 3
        initialDelay: 1
        maximumDelay: 60
        backoffMultiplier: 2
"""

_RETRY_JOB_DISABLED = """
jobs:
  - name: j
    command: ls
    schedule: "0 0 * * *"
    enabled: false
    onFailure:
      retry:
        maximumRetries: 3
        initialDelay: 1
        maximumDelay: 60
        backoffMultiplier: 2
"""

_REBOOT_JOB = """
jobs:
  - name: r
    command: ls
    schedule: "@reboot"
"""

_REBOOT_KEEPALIVE_JOB = """
jobs:
  - name: r
    command: ls
    schedule: "@reboot"
    onFailure:
      retry:
        maximumRetries: -1
        initialDelay: 1
        maximumDelay: 60
        backoffMultiplier: 2
"""

_DEP_JOB = """
jobs:
  - name: d
    command: ls
    schedule: "0 0 * * *"
    onlyIfLastSucceeded: true
"""


# Most tests build their cron through the shared ``stateful_cron`` fixture
# (tests/conftest.py), whose factory and teardown mirror the two helpers
# below.  The locals remain for the sites the fixture cannot express:
# the backend-swap tests and the reload test (stores under paths other than
# plain tmp_path), the GC/manifest tests (mid-test monkeypatch.undo
# interleaving), and the store-error-policy tests whose teardown
# deliberately leaves the broken backend unstopped (``cron.state_backend =
# None``).  Converted restart tests also call _stop_state mid-test:
# stopping the first process there IS the scenario, not cleanup, and the
# fixture's own teardown stays idempotent on an already-stopped cron.


async def _stateful_cron(tmp_path, yaml, extra_state=""):
    cron = Cron(None, config_yaml=yaml)
    cfg = _state_cfg(
        "state:\n  path: {}\n{}".format(tmp_path, extra_state)
    )
    await start_state(cron, cfg)
    assert cron.state_backend is not None
    return cron


async def _stop_state(cron):
    await _drain_state_writes(cron)
    if cron.state_backend is not None:
        await cron.state_backend.stop()
        cron.state_backend = None


# --- durable retries: persistence points ---------------------------------


async def test_retry_pending_record_written(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    state = JobRetryState(1, 2, 60)
    state.next_delay()  # ladder position: arming attempt #1
    cron.retry_state["j"] = state
    task = asyncio.create_task(cron.schedule_retry_job("j", 600.0, 1))
    state.task = task
    await asyncio.sleep(0)  # let the task persist its pending record
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec is not None
    assert rec["kind"] == "pending"
    assert rec["attempt"] == 1
    assert rec["jobDigest"] == job_digest(cron.cron_jobs["j"])
    not_before = datetime.datetime.fromisoformat(rec["notBefore"])
    remaining = (not_before - _now_utc()).total_seconds()
    # absolute deadline about `delay` ahead (generous bounds; never a
    # tight window on Windows CI)
    assert 0 < remaining <= 600
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_retry_settled_on_success(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    state = JobRetryState(1, 2, 60)
    state.next_delay()
    cron.retry_state["j"] = state
    await cron.cancel_job_retries("j", settle="succeeded")
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec is not None
    assert rec["kind"] == "settled"
    assert rec["reason"] == "succeeded"


async def test_cancel_without_a_reason_does_not_settle(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    state = JobRetryState(1, 2, 60)
    state.next_delay()
    cron.retry_state["j"] = state
    await cron.cancel_job_retries("j", settle=None)
    await _drain_state_writes(cron)
    assert await _newest(cron, "retries/j") is None


@pytest.mark.parametrize(
    "count, cancelled, stored, saved",
    [
        (0, False, True, 1),
        (0, False, False, None),
        (3, False, True, None),
        (1, True, True, None),
    ],
    ids=["retries-left", "no-store", "used-up", "cancelled"],
)
async def test_failure_during_a_stop_saves_the_next_retry(
    stateful_cron, monkeypatch, caplog, count, cancelled, stored, saved
):
    cron = await stateful_cron(_RETRY_JOB)
    state = JobRetryState(1, 2, 60)
    state.count, state.cancelled = count, cancelled
    cron.retry_state["j"] = state
    cron.signal_shutdown()
    with caplog.at_level("INFO"), monkeypatch.context() as patch:
        if not stored:
            patch.setattr(cron, "state_backend", None)
        await cron.handle_job_failure(
            SimpleNamespace(config=cron.cron_jobs["j"], retry_state=state)
        )
    assert not cron.running_jobs
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert (rec and rec["attempt"]) == saved
    assert ("(#1) after the next start" in caplog.text) == bool(saved)


async def test_retry_armed_as_the_stop_begins_is_saved(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    state = cron.retry_state["j"] = JobRetryState(1, 2, 60)

    async def report_failure():
        cron.signal_shutdown()

    await cron.handle_job_failure(
        SimpleNamespace(
            config=cron.cron_jobs["j"],
            retry_state=state,
            stdout="",
            stderr="",
            report_failure=report_failure,
        )
    )
    await cron._stop_retries()  # in the same turn of the event loop
    await _drain_state_writes(cron)
    assert (await _newest(cron, "retries/j"))["attempt"] == 1


@pytest.mark.parametrize(
    "canceled, newest",
    [(None, ("pending", 1)), ("before", None), ("meanwhile", ("settled", 0))],
)
async def test_supervised_retry_is_saved_before_the_report(
    stateful_cron, canceled, newest
):
    # a SIGKILL can come while the report goes out
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    state = cron.retry_state["r"] = JobRetryState(1, 2, 60)
    state.cancelled = canceled == "before"
    saved = []

    async def report():
        if canceled == "meanwhile":  # by a start by hand
            await cron.cancel_job_retries("r", settle="cancelled")
        await _drain_state_writes(cron)
        saved.append(await _newest(cron, "retries/r"))
        cron.signal_shutdown()

    await cron.handle_job_failure(
        SimpleNamespace(
            config=cron.cron_jobs["r"],
            retry_state=state,
            stdout="",
            stderr="",
            report_failure=report,
            report_permanent_failure=report,
        )
    )
    rec = saved[0]
    assert (rec and (rec["kind"], rec["attempt"])) == newest


@pytest.mark.parametrize(
    "stopped, recording", [(True, False), (True, True), (False, False)]
)
async def test_retry_cut_at_its_launch(
    monkeypatch, stateful_cron, stopped, recording
):
    cron = await stateful_cron(_RETRY_JOB)
    launching, landed = asyncio.Event(), asyncio.Event()
    loop = asyncio.get_running_loop()
    append = cron.state_backend._append_sync

    def slow_append(stream, record, *args, **kwargs):
        if not recording or record.get("reason") != "launched":
            return append(stream, record, *args, **kwargs)
        loop.call_soon_threadsafe(launching.set)
        time.sleep(0.1)  # the stop comes before the record lands
        name = append(stream, record, *args, **kwargs)
        loop.call_soon_threadsafe(landed.set)
        return name

    monkeypatch.setattr(cron.state_backend, "_append_sync", slow_append)

    async def launch(job):
        launching.set()
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(0.05)  # it hands its slot back

    cron.maybe_launch_job = launch
    state = cron.retry_state["j"] = JobRetryState(1, 2, 60)
    state.count = 1
    state.task = asyncio.create_task(cron.schedule_retry_job("j", 0, 1))
    await launching.wait()
    if not recording:
        assert (await _newest(cron, "retries/j"))["reason"] == "launched"
    if stopped:
        cron.signal_shutdown()
        await cron._stop_retries()
    else:
        await cron._begin_retry_sequence(cron.cron_jobs["j"])
    # what the exit waits for
    await asyncio.wait(cron._pending_state_writes)
    await asyncio.wait({state.task})
    if recording:
        await landed.wait()
    rec = await _newest(cron, "retries/j")
    assert (rec["kind"], rec.get("reason"), rec["attempt"]) == (
        ("pending", None, 1) if stopped else ("settled", "superseded", 1)
    )


async def test_settle_skipped_when_no_retry_was_scheduled(stateful_cron):
    # a ladder armed at launch but never used (count == 0) has nothing
    # durable to settle -- and must not add a write to every successful run.
    cron = await stateful_cron(_RETRY_JOB)
    cron.retry_state["j"] = JobRetryState(1, 2, 60)
    await cron.cancel_job_retries("j", settle="succeeded")
    await _drain_state_writes(cron)
    assert await _newest(cron, "retries/j") is None


async def test_job_removed_mid_retry_settles(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    cron.retry_state["ghost"] = JobRetryState(1, 2, 60)
    await cron.schedule_retry_job("ghost", 0, 1)
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/ghost")
    assert rec is not None
    assert rec["kind"] == "settled"
    assert rec["reason"] == "job-removed"
    assert "ghost" not in cron.retry_state


async def test_abandon_retry_settles_owner_moved(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    state = JobRetryState(1, 2, 60)
    state.next_delay()
    cron.retry_state["j"] = state
    # a single-node store: cross-node resume is inactive, so the
    # abandonment settles the ladder dead (the legacy behaviour).
    cron._abandon_retry(cron.cron_jobs["j"], 1)
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec is not None
    assert rec["kind"] == "settled"
    assert rec["reason"] == "owner-moved"


async def test_abandon_retry_handoff_carries_armed_at(
    monkeypatch, stateful_cron
):
    # The cross-node hand-off must carry the attempt's ORIGINAL arm time in
    # ``armedAt`` (notBefore stays "now" for prompt resume), so the new owner's
    # superseded-by-run guard anchors on the arm, not the hand-off instant.
    cron = await stateful_cron(_RETRY_JOB)
    monkeypatch.setattr(
        cron, "_retry_cross_node_eligible", lambda job: True
    )
    state = JobRetryState(1, 2, 60)
    state.next_delay()
    t_arm = datetime.datetime(2026, 7, 1, 0, 0, 0, tzinfo=_UTC)
    state.armed_at = t_arm
    cron.retry_state["j"] = state
    cron._abandon_retry(cron.cron_jobs["j"], 1)
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec is not None
    assert rec["kind"] == "handoff"
    assert rec["armedAt"] == t_arm.isoformat()
    assert rec["notBefore"] != t_arm.isoformat()  # "now", not the arm


async def test_retry_handoff_armedat_anchors_superseded_guard(stateful_cron):
    # A hand-off whose armedAt predates a run the new owner ALREADY completed
    # must read as RESOLVED (not claimable) -- else the completed retry re-runs
    # across failover. Without armedAt the guard anchors on the (fresh)
    # hand-off instant and mis-reads the earlier run as older: the bug.
    cron = await stateful_cron(_RETRY_JOB)
    job = cron.cron_jobs["j"]
    t_arm = datetime.datetime(2026, 7, 1, 0, 0, 0, tzinfo=_UTC)
    t_handoff = datetime.datetime(2026, 7, 1, 0, 0, 50, tzinfo=_UTC)
    # a run finished at 00:00:30 -- AFTER the arm, BEFORE the hand-off.
    # Recorded through _record_run, not poked into last_run: the guard
    # reads the skip-blind watermark that only _record_run maintains.
    cron._record_run("j", _info(second=30))
    base = {
        "kind": "handoff",
        "attempt": 2,
        "notBefore": t_handoff.isoformat(),
        "jobDigest": job_digest(job),
        "fromHost": "other",
        "at": t_handoff.isoformat(),
    }
    with_armed = dict(base, armedAt=t_arm.isoformat())
    assert cron._retry_record_claimable("j", job, with_armed) is None
    # control: the SAME record without armedAt anchors on the hand-off
    # instant and (wrongly) reads as claimable -- the double-fire the
    # field closes.
    assert cron._retry_record_claimable("j", job, base) is not None


# --- durable retries: restart re-arming -----------------------------------


async def _seed_pending(cron, name, attempt, not_before, digest=None):
    job = cron.cron_jobs.get(name)
    await cron.state_backend.append_record(
        "retries/" + name,
        {
            "kind": "pending",
            "attempt": attempt,
            "notBefore": not_before.isoformat(),
            "jobDigest": (
                digest if digest is not None else job_digest(job)
            ),
            "at": _now_utc().isoformat(),
        },
    )


async def test_rearm_pending_retry_after_restart(stateful_cron):
    # The flagship: a pending retry with a PAST absolute deadline re-arms on
    # boot at its persisted ladder position and launches immediately.
    cron = await stateful_cron(_RETRY_JOB)
    await _seed_pending(
        cron, "j", 2, _now_utc() - datetime.timedelta(seconds=5)
    )
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    state = cron.retry_state.get("j")
    assert state is not None
    # ladder replayed to the persisted position
    assert state.count == 2
    assert state.task is not None
    await state.task
    assert calls == ["j"]
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["kind"] == "settled"
    assert rec["reason"] == "launched"


async def test_rearm_sleeps_only_remaining_delay(stateful_cron):
    # a FUTURE deadline re-arms but does not launch yet
    cron = await stateful_cron(_RETRY_JOB)
    await _seed_pending(
        cron, "j", 1, _now_utc() + datetime.timedelta(seconds=600)
    )
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    state = cron.retry_state.get("j")
    assert state is not None
    await asyncio.sleep(0)
    assert calls == []
    state.task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await state.task


async def test_rearm_invalidated_on_config_digest_mismatch(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    await _seed_pending(
        cron,
        "j",
        1,
        _now_utc() - datetime.timedelta(seconds=5),
        digest="v-something-else",
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "j" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["kind"] == "settled"
    assert rec["reason"] == "config-changed"


async def test_rearm_invalidated_when_exhausted(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    # attempt 4 > maximumRetries 3
    await _seed_pending(
        cron, "j", 4, _now_utc() - datetime.timedelta(seconds=5)
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "j" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["reason"] == "exhausted"


async def test_rearm_invalidated_when_disabled(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB_DISABLED)
    await _seed_pending(
        cron, "j", 1, _now_utc() - datetime.timedelta(seconds=5)
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "j" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["reason"] == "disabled"


@pytest.mark.parametrize(
    "old, new",
    [
        ("", ""),
        # neither one supervises a process
        ('"0 0 * * *"', '"@reboot"'),
        ("maximumRetries: 3", "maximumRetries: -1"),
    ],
)
async def test_rearm_invalidated_past_starting_deadline(
    stateful_cron, old, new
):
    cron = await stateful_cron(_RETRY_JOB_DEADLINE.replace(old, new))
    assert await cron._reboot_boot_gate(cron.cron_jobs["j"])  # the marker
    # two hours stale > startingDeadlineSeconds (1h)
    await _seed_pending(
        cron, "j", 1, _now_utc() - datetime.timedelta(seconds=7200)
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "j" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["reason"] == "deadline-passed"


async def test_rearm_within_the_starting_deadline(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB_DEADLINE)
    await _seed_pending(
        cron, "j", 1, _now_utc() - datetime.timedelta(seconds=60)
    )
    calls, cron.maybe_launch_job = _count_launcher()
    await cron._rehydrate_retries()
    await cron.retry_state["j"].task
    assert calls == ["j"]


async def test_no_starting_deadline_for_a_supervised_process(stateful_cron):
    cron = await stateful_cron(
        _RETRY_JOB_DEADLINE.replace('"0 0 * * *"', '"@reboot"').replace(
            "maximumRetries: 3", "maximumRetries: -1"
        )
    )
    assert await cron._reboot_boot_gate(cron.cron_jobs["j"])  # the marker
    # the daemon was down for two hours
    await _seed_pending(
        cron, "j", 1, _now_utc() - datetime.timedelta(seconds=7200)
    )
    calls, cron.maybe_launch_job = _count_launcher()
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    await cron.retry_state["j"].task
    assert calls == ["j"]


async def test_rearm_ignores_settled_top_and_garbage(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    await _seed_pending(
        cron, "j", 1, _now_utc() - datetime.timedelta(seconds=5)
    )
    await cron.state_backend.append_record(
        "retries/j",
        {"kind": "settled", "reason": "succeeded"},
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "j" not in cron.retry_state
    # a corrupt pending record settles as invalid rather than crashing
    await cron.state_backend.append_record(
        "retries/j",
        {"kind": "pending", "attempt": "NaN", "notBefore": 12},
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "j" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["reason"] == "invalid-record"


async def test_rearm_reboot_keepalive_continuity(monkeypatch, stateful_cron):
    # an @reboot keep-alive (maximumRetries -1) re-arms ONLY when the boot
    # marker proves the boot run already happened this OS boot; a fresh
    # boot's @reboot fire supersedes the stale ladder instead.
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    job = cron.cron_jobs["r"]
    await cron.state_backend.append_record(
        "reboot/r",
        {
            "host": cron._state_host,
            "bootId": "boot-A",
            "bootTime": None,
            "jobDigest": job_digest(job),
            "at": _now_utc().isoformat(),
        },
    )
    await _seed_pending(
        cron, "r", 3, _now_utc() + datetime.timedelta(seconds=600)
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    state = cron.retry_state.get("r")
    assert state is not None and state.count == 3
    state.task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await state.task
    cron.retry_state.pop("r", None)

    # same pending, but the machine rebooted (marker from another boot)
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-B")
    await _seed_pending(
        cron, "r", 3, _now_utc() + datetime.timedelta(seconds=600)
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "r" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/r")
    assert rec["reason"] == "superseded-by-reboot"


async def test_rearm_leaves_a_deferred_boot_run_alone(
    monkeypatch, stateful_cron
):
    # leader election was added after the marker and the retry
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await cron._reboot_boot_gate(cron.cron_jobs["r"])
    await _seed_pending(cron, "r", 3, _now_utc())
    cron._elect_leader_configured = True
    await cron._rehydrate_retries()
    assert "r" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/r")
    assert rec["reason"] == "superseded-by-reboot"


@pytest.mark.parametrize(
    "at_rearm, at_gate",
    [(True, OSError()), (OSError(), True), (OSError(), False)],
)
async def test_one_failed_read_of_the_boot_marker_starts_one_copy(
    stateful_cron, at_rearm, at_gate
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    cron._reboot_marker_covers = AsyncMock(side_effect=[at_rearm, at_gate])
    calls, cron.maybe_launch_job = _count_launcher()
    await _seed_pending(cron, "r", 3, _now_utc())
    await cron._rehydrate_retries()
    await cron.retry_state["r"].task
    await cron.cancel_job_retries("r")  # the retry has succeeded
    await cron._spawn_reboot_jobs()
    assert calls == ["r"]


async def test_a_retry_that_is_armed_after_the_boot_gate_of_its_job(
    stateful_cron,
):
    # the gate of the next job takes longer
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB
        + '  - name: z\n    command: ls\n    schedule: "@reboot"\n'
    )
    await _seed_pending(cron, "r", 3, _now_utc())
    calls, cron.maybe_launch_job = _count_launcher()

    async def gate(job):
        if job.name == "z":
            await cron._rehydrate_retries()
        return True

    cron._reboot_boot_gate = gate
    cron._reboot_marker_covers = AsyncMock(return_value=True)
    await cron._spawn_reboot_jobs()
    await cron.retry_state["r"].task
    assert sorted(calls) == ["r", "z"]


@pytest.mark.parametrize("error", [OSError("boom"), TimeoutError()])
@pytest.mark.parametrize(
    "end, broken, stream",
    [
        ("stop", ["list_records", "newest_record_with"], "retries/r"),
        ("crash", ["list_records", "newest_record_with"], "inflight/r"),
        ("crash", ["append_record"], "retries/r"),
        ("container restart", ["append_record"], "retries/r"),
    ],
)
async def test_a_job_that_the_start_cannot_read_is_read_later(
    stateful_cron, end, broken, stream, error
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    assert await cron._reboot_boot_gate(cron.cron_jobs["r"])  # the marker
    if end == "stop":
        await _seed_pending(cron, "r", 1, _now_utc())
    else:  # a new container has the same pids again
        reused = {"pid": os.getpid()} if end == "container restart" else {}
        await _seed_orphan_open(cron, "r", attempt=0, **reused)
    failures = 2

    def flaky(operation):
        async def wrapped(name, *args, **kwargs):
            nonlocal failures
            if name == stream and failures:
                failures -= 1
                raise error
            return await operation(name, *args, **kwargs)

        return wrapped

    for name in broken:
        operation = getattr(cron.state_backend, name)
        setattr(cron.state_backend, name, flaky(operation))
    calls, cron.maybe_launch_job = _count_launcher()

    async def reconcile_for_an_hour():
        cron._retry_claim_next -= 3600

    cron._dag.reconcile_on_boot = reconcile_for_an_hour
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    cron._state_periodic()
    assert cron._retry_claim_task is None  # the boot launches come first
    for unread_jobs in ({"r"}, set()):
        assert "r" not in cron.retry_state
        cron._retry_claim_next = 0.0
        cron._state_periodic()
        await cron._retry_claim_task
        assert cron._unread_jobs.keys() == unread_jobs
    await cron.retry_state["r"].task
    assert calls == ["r"]


async def test_a_crashed_run_stays_open_until_its_retry_is_saved(
    monkeypatch, stateful_cron
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await _seed_orphan_open(cron, "r", attempt=0)
    rec = await _newest(cron, "inflight/r")
    append = cron.state_backend.append_record
    answers = asyncio.Event()

    async def slow(*args, **kwargs):
        await answers.wait()
        await append(*args, **kwargs)

    cron.state_backend.append_record = slow
    try:
        with monkeypatch.context() as patch:
            patch.setattr("cronstable.cron.STATE_OP_TIMEOUT", 0.01)
            for _ in range(2):
                job = cron.cron_jobs["r"]
                verdict = await cron._reconcile_crashed_run("r", job, rec)
                assert verdict == "unread"
                assert len(cron._pending_state_writes) == 1  # not one per look
    finally:
        answers.set()
    await _drain_state_writes(cron)
    assert (await _newest(cron, "inflight/r"))["kind"] == "open"
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    assert (await _newest(cron, "inflight/r"))["kind"] == "closed"
    assert (await _newest(cron, "retries/r"))["attempt"] == 1


async def test_a_crashed_run_whose_closed_record_is_lost(stateful_cron):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await _seed_orphan_open(cron, "r", attempt=0)
    close, cron._persist_inflight_closed = (
        cron._persist_inflight_closed,
        AsyncMock(),
    )
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    cron._persist_inflight_closed = close
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    assert (await _newest(cron, "inflight/r"))["kind"] == "closed"
    rows = await cron.state_backend.list_records("runs/r")
    assert [row["outcome"] for row in rows] == ["unknown"]


@pytest.mark.parametrize(
    "stream, topology",
    [("retries/r", "auto"), ("retries/r", "shared"), ("inflight/r", "auto")],
)
async def test_a_read_that_hangs_is_not_repeated(
    monkeypatch, stateful_cron, stream, topology
):
    # each one would keep a worker of the store
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB, extra_state=f"  topology: {topology}\n"
    )
    job = cron.cron_jobs["r"]
    assert await cron._reboot_boot_gate(job)  # the marker
    if stream == "retries/r":
        assert await cron._persist_retry_pending(job, 1, _now_utc())
    else:
        await _seed_orphan_open(cron, "r", attempt=0)
    backend = cron.state_backend
    answers = threading.Event()
    reads = []

    def hanging(operation):
        def wrapped(name, *args):
            if name == stream:
                reads.append(name)
                assert answers.wait(30)
            return operation(name, *args)

        return wrapped

    for name in ("_list_sync", "_newest_record_with_sync"):
        setattr(backend, name, hanging(getattr(backend, name)))
    cron._unread_jobs = {"r": cron.cron_jobs["r"]}
    with monkeypatch.context() as patch:
        patch.setattr("cronstable.cron.STATE_OP_TIMEOUT", 0.01)
        for _ in range(3):
            await cron._read_unread_jobs()
            assert "r" in cron._unread_jobs
            # The read can begin after the time limit.
            await _wait_until(lambda: reads)
    assert reads == [stream]
    answers.set()
    await _wait_until(lambda: not backend._busy)
    await cron._read_unread_jobs()
    assert not cron._unread_jobs
    cron.retry_state["r"].task.cancel()


async def test_a_read_whose_thread_cannot_start_is_repeated(
    monkeypatch, stateful_cron
):
    # for example, at a container's process limit
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    assert await cron._reboot_boot_gate(cron.cron_jobs["r"])  # the marker
    await _seed_pending(cron, "r", 1, _now_utc())

    def no_thread():
        raise RuntimeError("can't start new thread")

    cron._unread_jobs = {"r": cron.cron_jobs["r"]}
    with monkeypatch.context() as patch:
        patch.setattr("cronstable.state._take_state_worker", no_thread)
        for step in cron._reconcile_one_inflight, cron._rearm_pending_retry:
            assert await step("r", cron.cron_jobs["r"]) == "unread"
        await cron._read_unread_jobs()
    assert "r" in cron._unread_jobs
    await cron._read_unread_jobs()
    assert not cron._unread_jobs
    cron.retry_state["r"].task.cancel()


@pytest.mark.parametrize("topology", ["auto", "shared"])
@pytest.mark.parametrize("stream", ["retries/r", "inflight/r"])
async def test_a_record_that_cannot_be_opened_is_read_later(
    monkeypatch, stateful_cron, stream, topology
):
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB, extra_state=f"  topology: {topology}\n"
    )
    job = cron.cron_jobs["r"]
    assert await cron._reboot_boot_gate(job)  # the marker
    if stream == "retries/r":
        assert await cron._persist_retry_pending(job, 1, _now_utc())
    else:
        await _seed_orphan_open(cron, "r", attempt=0)
    folder = cron.state_backend._stream_dir(stream)

    def refuse(path, *args, **kwargs):
        if os.path.dirname(path) == folder:
            raise OSError(errno.EIO, "injected")
        return open(path, *args, **kwargs)

    cron._state_rehydrated = False
    with monkeypatch.context() as patch:
        patch.setattr("cronstable.state.open", refuse, raising=False)
        await cron._rehydrate_from_state()
    assert "r" not in cron.retry_state
    await cron._read_unread_jobs()
    cron.retry_state["r"].task.cancel()


async def test_only_the_unread_jobs_are_read_later(stateful_cron):
    cron = await stateful_cron(
        _PAUSE_TWO_JOBS + _REBOOT_KEEPALIVE_JOB.replace("jobs:\n", "")
    )
    job, process = cron.cron_jobs["a-job"], cron.cron_jobs["r"]
    cron._unread_jobs = {"a-job": job, "removed": job, "r": process}
    cron._bounded_boot_scan = scan = AsyncMock()
    await cron._read_unread_jobs()
    # The processes come first. Each scan reads the open records, or then the
    # saved retries.
    assert [call.args[0] for call in scan.await_args_list] == [
        [("r", process)],
        [("r", process)],
        [("a-job", job)],
        [("a-job", job)],
    ]
    for call in scan.await_args_list:
        assert call.kwargs == {"again": True}
    assert not cron._unread_jobs


async def test_a_run_since_the_start_ends_a_retry_that_is_read_later(
    monkeypatch, stateful_cron
):
    # Another node has made the run, so only the ledger knows of it.
    cron = await stateful_cron(_RETRY_JOB)
    now = _now_utc()
    cron._last_completed_at["j"] = now - datetime.timedelta(hours=1)
    await _seed_pending(cron, "j", 1, now)
    later = now + datetime.timedelta(minutes=1)
    await _seed_run_record(cron, "j", later, "success")
    cron._unread_jobs = {"j": cron.cron_jobs["j"]}
    with monkeypatch.context() as patch:
        patch.setattr(
            cron,
            "durable_last_completed_at",
            AsyncMock(side_effect=TimeoutError()),
        )
        await cron._read_unread_jobs()
    assert "j" not in cron.retry_state
    await cron._read_unread_jobs()
    assert "j" not in cron.retry_state
    assert not cron._unread_jobs
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["reason"] == "superseded-by-run"


@pytest.mark.parametrize(
    "retries, later, starts",
    [(-1, False, True), (-1, True, True), (3, False, True), (3, True, False)],
)
async def test_a_saved_retry_whose_ledger_cannot_be_read(
    stateful_cron, retries, later, starts
):
    # Since the start, another node can have run a job, but not a process of
    # this one.
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB.replace("Retries: -1", f"Retries: {retries}")
    )
    cron._reboot_marker_covers = AsyncMock(return_value=True)
    await _seed_pending(cron, "r", 1, _now_utc())
    cron.durable_last_completed_at = AsyncMock(side_effect=OSError("boom"))
    if later:
        cron._unread_jobs = dict(cron.cron_jobs)
        await cron._read_unread_jobs()
    else:
        await cron._rehydrate_retries()
    assert ("r" in cron.retry_state) == starts
    assert ("r" in cron._unread_jobs) != starts


def _process_run(job, **end):
    return SimpleNamespace(
        config=job,
        started_at=_now_utc(),
        proc=SimpleNamespace(pid=7),
        **{"failed": False, "cancelled": False, **end},
    )


@pytest.mark.parametrize(
    "case, kind",
    [
        ("", "settled"),
        ("armed", "pending"),  # the saved retry is this run's
        ("a later attempt", "pending"),
        ("ended", "pending"),
        ("three retries", "pending"),
    ],
)
async def test_a_live_boot_run_ends_the_retry_that_the_start_did_not_read(
    stateful_cron, case, kind
):
    retries = "3" if case == "three retries" else "-1"
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB.replace("Retries: -1", f"Retries: {retries}")
    )
    job = cron.cron_jobs["r"]
    await _seed_pending(cron, "r", 1, _now_utc())
    cron._unread_jobs = {"r": job}
    state = cron._ladder_at(job, int(case == "a later attempt"))
    if case == "armed":
        state.armed_at = _now_utc()
    cron.retry_state["r"] = state
    if case != "ended":
        cron.running_jobs["r"].append(_process_run(job))
    await cron._read_unread_jobs()
    cron.running_jobs.clear()
    await _drain_state_writes(cron)
    assert (await _newest(cron, "retries/r"))["kind"] == kind


@pytest.mark.parametrize(
    "retries, look",
    [
        (-1, "still to come"),
        (-1, "whose record is lost"),
        (3, "still to come"),
    ],
)
async def test_the_end_of_a_boot_run_ends_the_unread_retry(
    monkeypatch, stateful_cron, retries, look
):
    # else a restart before the look brings a finished process back
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB.replace("Retries: -1", f"Retries: {retries}")
    )
    job = cron.cron_jobs["r"]
    await _seed_pending(cron, "r", 1, _now_utc())
    cron._unread_jobs = {"r": job}
    cron.retry_state["r"] = cron._ladder_at(job, 0)
    cron.running_jobs["r"].append(_process_run(job))
    if look == "whose record is lost":
        with monkeypatch.context() as patch:
            refuse = AsyncMock(side_effect=OSError("refused"))
            patch.setattr(cron.state_backend, "append_record", refuse)
            await cron._read_unread_jobs()
            await _drain_state_writes(cron)
    cron.running_jobs.clear()
    await cron.cancel_job_retries("r", settle="succeeded")
    await _drain_state_writes(cron)
    assert (await _newest(cron, "retries/r"))["reason"] == "succeeded"


async def test_a_job_that_starts_while_its_saved_retry_is_read(stateful_cron):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await _seed_pending(cron, "r", 1, _now_utc())

    async def covers(job):
        cron.running_jobs["r"].append(object())
        return True

    cron._reboot_marker_covers = covers
    await cron._rehydrate_retries()
    cron.running_jobs.clear()
    assert "r" not in cron.retry_state


async def test_a_retry_that_is_armed_while_the_saved_one_is_read(
    stateful_cron,
):
    # by a run that started and failed in that time
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await _seed_pending(cron, "r", 1, _now_utc())
    newer = JobRetryState(1, 2, 60)

    async def covers(job):
        cron.retry_state["r"] = newer
        return True

    cron._reboot_marker_covers = covers
    await cron._rehydrate_retries()
    assert cron.retry_state["r"] is newer


async def test_a_job_that_starts_while_its_open_record_is_read(stateful_cron):
    # a closed record would hide the new run from the next daemon
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await _seed_orphan_open(cron, "r", attempt=0)
    read = cron.state_backend.newest_record_with

    async def starts_meanwhile(*args):
        cron.running_jobs["r"].append(object())
        return await read(*args)

    cron.state_backend.newest_record_with = starts_meanwhile
    await cron._reconcile_inflight()
    cron.running_jobs.clear()
    await _drain_state_writes(cron)
    assert (await _newest(cron, "inflight/r"))["kind"] == "open"


@pytest.mark.parametrize("end", ["stop", "crash"])
@pytest.mark.parametrize(
    "when, old, new, starts",
    [
        ("before", "ls", "other", True),
        ("during", "ls", "other", True),
        ("during", "ls", "ls\n    enabled: false", False),
        ("before", "@reboot", "0 5 * * *", False),
        ("during", "@reboot", "0 5 * * *", False),
        ("before", "maximumRetries: -1", "maximumRetries: 0", False),
        ("during", "maximumRetries: -1", "maximumRetries: 0", False),
    ],
)
async def test_a_job_that_is_edited_before_or_during_the_later_read(
    stateful_cron, end, when, old, new, starts
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    job = cron.cron_jobs["r"]
    assert await cron._reboot_boot_gate(job)  # the marker
    if end == "stop":
        await _seed_pending(cron, "r", 1, _now_utc())
    else:
        await _seed_orphan_open(cron, "r", attempt=0)
    cron._unread_jobs = {"r": job}
    config = parse_config_string(_REBOOT_KEEPALIVE_JOB.replace(old, new), "")
    read = cron.state_backend.list_records

    async def edited_meanwhile(*args, **kwargs):
        cron.cron_jobs["r"] = config.jobs[0]
        return await read(*args, **kwargs)

    if when == "before":
        cron.cron_jobs["r"] = config.jobs[0]
    else:
        cron.state_backend.list_records = edited_meanwhile
    cron.maybe_launch_job = AsyncMock()
    await cron._read_unread_jobs()
    assert ("r" in cron.retry_state) == starts
    if starts:
        await cron.retry_state["r"].task
        cron.maybe_launch_job.assert_awaited_once_with(config.jobs[0])
    await _drain_state_writes(cron)
    assert (await _newest(cron, "retries/r"))["kind"] == "settled"


@pytest.mark.parametrize("end", ["stop", "crash"])
@pytest.mark.parametrize("away", ["disabled", "removed"])
async def test_a_process_whose_job_is_away_starts_when_it_is_back(
    stateful_cron, end, away
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    job = cron.cron_jobs["r"]
    assert await cron._reboot_boot_gate(job)  # the marker
    if end == "stop":
        await _seed_pending(cron, "r", 1, _now_utc())
    else:
        await _seed_orphan_open(cron, "r", attempt=0)
    cron._unread_jobs = {"r": job}
    if away == "removed":
        cron.cron_jobs.clear()
    else:
        yaml = _REBOOT_KEEPALIVE_JOB.replace("ls", "ls\n    enabled: false")
        cron.cron_jobs["r"] = parse_config_string(yaml, "").jobs[0]
    await cron._read_unread_jobs()
    assert not cron.retry_state
    cron.cron_jobs["r"] = job
    await cron._read_unread_jobs()
    cron.retry_state["r"].task.cancel()
    assert not cron._unread_jobs


async def test_the_later_read_ends_the_retry_of_a_disabled_job(stateful_cron):
    yaml = _REBOOT_KEEPALIVE_JOB.replace("Retries: -1", "Retries: 3")
    cron = await stateful_cron(yaml)
    await _seed_pending(cron, "r", 1, _now_utc())
    cron._unread_jobs = dict(cron.cron_jobs)
    yaml = yaml.replace("ls", "ls\n    enabled: false")
    cron.cron_jobs["r"] = parse_config_string(yaml, "").jobs[0]
    await cron._read_unread_jobs()
    await _drain_state_writes(cron)
    assert not cron._unread_jobs
    assert (await _newest(cron, "retries/r"))["kind"] == "settled"


async def test_a_reload_keeps_what_the_start_has_read(tmp_path):
    config = tmp_path / "c.yaml"
    config.write_text(_REBOOT_KEEPALIVE_JOB)
    cron = Cron(str(config))
    cron._restored_retries.add("r")
    cron._reconciled_runs["r"] = "2026-07-01T10:00:00+00:00"
    for name, kept in ("r", 1), ("other", 0):
        config.write_text(
            _REBOOT_KEEPALIVE_JOB.replace("name: r", f"name: {name}")
            + '  - name: z\n    command: ls\n    schedule: "@reboot"\n'
        )
        cron.update_config()
        assert "z" in cron.cron_jobs
        assert len(cron._restored_retries) == kept
        assert len(cron._reconciled_runs) == kept


async def test_a_job_that_is_removed_during_the_later_read(
    stateful_cron, caplog
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await _seed_pending(cron, "r", 1, _now_utc())
    cron._unread_jobs = dict(cron.cron_jobs)
    read = cron.state_backend.list_records

    async def removed_meanwhile(*args, **kwargs):
        cron.cron_jobs.clear()
        return await read(*args, **kwargs)

    cron.state_backend.list_records = removed_meanwhile
    await cron._read_unread_jobs()
    assert not cron.retry_state
    assert "failed" not in caplog.text


@pytest.mark.parametrize(
    "ran, recorded, changes, saved, wait",
    [
        (3600, {"attempt": 4}, {}, 5, 0),
        (0, {"attempt": 4}, {}, 5, 16),  # it can have ended the daemon
        (-3600, {"attempt": 4}, {}, 5, 16),  # the clock was set back
        (3600, {}, {}, 1, 0),  # a record of an older version
        (3600, {"attempt": None}, {}, None, 0),  # a start by hand
        (3600, {"attempt": 0}, {"schedule": "0 0 * * *"}, None, 0),
        # a one-time job can have succeeded after the crash
        (3600, {"attempt": 0}, {"maximumRetries": 3}, None, 0),
        # its record closes even if its process group still runs
        (3600, {"attempt": 0, "pid": 2**30}, {"maximumRetries": 3}, None, 0),
        # the crashed daemon can hold the slot for one more lease
        (3600, {"attempt": 0}, {"concurrencyScope": "cluster"}, 1, 30),
    ],
)
async def test_interrupted_boot_run_counts_as_failed(
    monkeypatch, stateful_cron, ran, recorded, changes, saved, wait
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    job = cron.cron_jobs["r"]
    for name, value in changes.items():
        if name in job.onFailure["retry"]:
            monkeypatch.setitem(job.onFailure["retry"], name, value)
        else:
            monkeypatch.setattr(job, name, value)
    monkeypatch.setattr(platform_mod, "process_group_exists", lambda _: True)
    started = _now_utc() - datetime.timedelta(seconds=ran)
    await _seed_orphan_open(
        cron, "r", started_at=started.isoformat(), **recorded
    )
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/r")
    assert (rec and rec["attempt"]) == saved
    if rec:
        due = datetime.datetime.fromisoformat(rec["notBefore"]) - _now_utc()
        assert wait - 5 < due.total_seconds() <= wait
    assert (await _newest(cron, "inflight/r"))["kind"] == "closed"


@pytest.mark.skipif(platform_mod.IS_WINDOWS, reason="POSIX process groups")
@pytest.mark.parametrize("recorded", [{"attempt": 0}, {}])  # {}: older version
async def test_interrupted_boot_run_that_left_a_process(
    stateful_cron, recorded
):
    # it can be a server that the command started
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    proc = subprocess.Popen(["sh", "-c", "sleep 60 &"], start_new_session=True)
    proc.wait()
    now = _now_utc().isoformat()
    await _seed_orphan_open(
        cron, "r", pid=proc.pid, started_at=now, **recorded
    )
    try:
        await cron._reconcile_inflight()
        # it holds the boot run without a marker, too, as after an edit
        assert not await cron._reboot_boot_gate(cron.cron_jobs["r"])
    finally:
        os.killpg(proc.pid, signal.SIGKILL)
    await _drain_state_writes(cron)
    assert (await _newest(cron, "inflight/r"))["kind"] == "open"
    assert await _newest(cron, "retries/r") is None
    # the first start after its end
    await _wait_until(
        lambda: not platform_mod.process_group_exists(proc.pid), tries=6000
    )
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    assert (await _newest(cron, "retries/r"))["attempt"] == 1


@pytest.mark.parametrize(
    "recorded, boot, rebooted",
    [
        ("boot-B", "boot-A", True),
        (None, "boot-A", True),  # without both IDs, the boot time counts
        ("boot-A", None, True),
        (None, None, True),
        ("boot-A", "boot-A", False),  # the clock was behind at the start
    ],
)
async def test_interrupted_boot_run_before_a_reboot_of_the_computer(
    monkeypatch, stateful_cron, recorded, boot, rebooted
):
    # its process group can only be a stranger's
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    now, pid = _now_utc(), 2**22 + 12345
    await _seed_orphan_open(
        cron, "r", pid=pid, started_at=now.isoformat(), bootId=recorded
    )
    booted = now.timestamp() + 3600
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: boot)
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: booted)
    monkeypatch.setattr(platform_mod, "process_group_exists", lambda _: True)
    await cron._reconcile_inflight()
    assert await cron._reboot_boot_gate(cron.cron_jobs["r"]) == rebooted
    await _drain_state_writes(cron)
    rec = await _newest(cron, "inflight/r")
    assert (rec["kind"] == "closed") == rebooted


@pytest.mark.parametrize(
    "topology, age, saved",
    [("single-node", 0, None), ("single-node", 60, 1), ("shared", 0, 1)],
)
async def test_interrupted_boot_run_that_is_on_record(
    stateful_cron, topology, age, saved
):
    # the newest run can be an earlier one, or a peer's on a shared store
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB, extra_state=f"  topology: {topology}\n"
    )
    now = _now_utc()
    ended = now - datetime.timedelta(seconds=age)
    cron.last_run["r"] = SimpleNamespace(started_at=ended, finished_at=ended)
    await _seed_orphan_open(cron, "r", attempt=0, started_at=now.isoformat())
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/r")
    assert (rec and rec["attempt"]) == saved


@pytest.mark.parametrize(
    "ladder, state, pid, attempt",
    [
        (SimpleNamespace(count=2), {}, 7, 2),
        (SimpleNamespace(count=2), {"cancelled": True}, 7, None),
        (SimpleNamespace(count=2), {"left_process": True}, 7, None),
        # the command failed, so what it left behind doesn't count
        (SimpleNamespace(count=2), {"left_process": False}, None, 2),
        (None, {}, 7, None),  # a start by hand
    ],
)
async def test_open_record_names_the_attempt_that_a_retry_follows(
    stateful_cron, ladder, state, pid, attempt
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    run = SimpleNamespace(
        retry_state=ladder, proc=SimpleNamespace(pid=7), **state
    )
    await cron._persist_inflight_open(cron.cron_jobs["r"], run)
    rec = await _newest(cron, "inflight/r")
    assert (rec["pid"], rec["attempt"]) == (pid, attempt)


@pytest.mark.parametrize("ended", [False, True])
async def test_open_record_that_the_store_refused_is_written_again(
    monkeypatch, stateful_cron, ended
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    append, refused = cron.state_backend.append_record, []

    async def append_record(stream, record, **kwargs):
        if stream == "inflight/r" and len(refused) < 2:
            refused.append(stream)
            raise PermissionError
        await append(stream, record, **kwargs)

    monkeypatch.setattr(cron.state_backend, "append_record", append_record)
    run = cron._inflight_named["r"] = _process_run(cron.cron_jobs["r"])
    await cron._persist_inflight_open(run.config, run)
    if ended:
        del cron._inflight_named["r"]
    for _ in range(3):
        cron._state_periodic()  # once a minute
        await _drain_state_writes(cron)
    rec = await _newest(cron, "inflight/r")
    if ended:
        assert rec is None
    else:
        assert (rec["pid"], rec["startedAt"]) == (
            7,
            run.started_at.isoformat(),
        )
    assert not cron._refused_inflight


@pytest.mark.parametrize(
    "end, store, kind",
    [
        ("finished", "slow", "closed"),
        ("canceled", "slow", "closed"),
        ("failed", "slow", "open"),  # its retry has a record of its own
        ("finished", "refuses once", "closed"),
        ("finished and started again", "refuses once", "open"),
    ],
)
async def test_the_record_of_the_end_of_a_process(
    monkeypatch, stateful_cron, end, store, kind
):
    # Without it, the next start would run the finished process again.
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await _seed_orphan_open(cron, "r", attempt=0)
    append, calls = cron.state_backend.append_record, []

    async def append_record(stream, record, **kwargs):
        if stream == "inflight/r":
            calls.append(stream)
            if store == "slow":
                await asyncio.sleep(0.1)
            elif len(calls) == 1:
                raise PermissionError
        await append(stream, record, **kwargs)

    monkeypatch.setattr(cron.state_backend, "append_record", append_record)
    run = _process_run(
        cron.cron_jobs["r"],
        failed=end in ("failed", "canceled"),
        cancelled=end == "canceled",
    )
    with monkeypatch.context() as patch:
        patch.setattr("cronstable.cron.STATE_OP_TIMEOUT", 0.01)
        cron._settle_inflight(run, True)
        await _drain_state_writes(cron)
    if end == "finished and started again":
        cron._inflight_named["r"] = run
    for _ in range(2):
        cron._state_periodic()
        await _drain_state_writes(cron)
    assert (await _newest(cron, "inflight/r"))["kind"] == kind
    assert len(calls) == (2 if store == "refuses once" else 1)


@pytest.mark.parametrize(
    "then, kinds",
    [
        ("waits", ["pending"]),
        ("can't start", ["pending"]),
        ("is saved again", ["pending"]),
        ("starts", []),
        ("ends", ["settled"]),
        ("ends too early", ["settled"]),
        ("ends without a store", []),
        ("waits on a shared store", ["pending"]),
        # Only a supervised process has records of its own for each host.
        ("waits as peers may do", []),
        ("ends while a peer may wait", []),
    ],
)
async def test_retry_record_that_the_store_refused(
    monkeypatch, stateful_cron, then, kinds
):
    # Without it, a stop before the retry leaves the process down, or the
    # next start runs a finished one again.
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    append, down = cron.state_backend.append_record, True

    async def append_record(stream, record, **kwargs):
        if down and stream == "retries/r":
            raise PermissionError
        await append(stream, record, **kwargs)

    monkeypatch.setattr(cron.state_backend, "append_record", append_record)
    job, due = cron.cron_jobs["r"], _now_utc() + datetime.timedelta(hours=1)
    cron.retry_state["r"] = cron._ladder_at(job, 3)
    cron._persist_retry_pending(job, 3, due)
    for _ in range(2):
        await _drain_state_writes(cron)
        cron._state_periodic()  # once a minute
    await _drain_state_writes(cron)
    if then == "can't start":
        cron._state_on_unavailable = "fail-closed"
        assert not await cron._retry_consume_ok("r", 3, quiet=True)
    elif then == "starts":
        assert await cron._retry_consume_ok("r", 3, quiet=True)
    elif then in ("ends too early", "ends while a peer may wait"):
        await cron.cancel_job_retries("r")
        await _drain_state_writes(cron)
    elif then == "ends without a store":
        with monkeypatch.context() as patch:
            patch.setattr(cron, "state_backend", None)
            await cron.cancel_job_retries("r")
    if "peer" in then or "shared" in then:
        monkeypatch.setattr(
            cron.state_backend, "supports_shared_locking", lambda: True
        )
    if "peer" in then:
        job.schedule = "0 0 1 1 *"
    down = False
    if then == "is saved again":
        due += datetime.timedelta(hours=1)
        cron._persist_retry_pending(job, 3, due)
    elif then == "ends":
        await cron.cancel_job_retries("r")
    for _ in range(2):
        cron._state_periodic()
        await _drain_state_writes(cron)
    records = await cron.state_backend.list_records("retries/r")
    assert [rec["kind"] for rec in records] == kinds
    if kinds == ["pending"]:
        assert records[0]["attempt"] == 3
        assert records[0]["notBefore"] == due.isoformat()
    assert not cron._refused_retries


@pytest.mark.parametrize("starts", [True, False])
async def test_retry_record_that_the_store_refuses_late(
    monkeypatch, stateful_cron, starts
):
    # A network share, for example, can hang for minutes first.
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    append, calls = cron.state_backend.append_record, []
    refuse = asyncio.Event()

    async def append_record(stream, record, **kwargs):
        if stream == "retries/r":
            calls.append(record["kind"])
            if len(calls) == 1:
                await refuse.wait()
                raise TimeoutError
        await append(stream, record, **kwargs)

    monkeypatch.setattr(cron.state_backend, "append_record", append_record)
    job = cron.cron_jobs["r"]
    cron.retry_state["r"] = cron._ladder_at(job, 3)
    cron._persist_retry_pending(job, 3, _now_utc())
    await _wait_until(lambda: calls)
    if starts:
        with monkeypatch.context() as patch:
            patch.setattr("cronstable.cron.STATE_OP_TIMEOUT", 0.01)
            assert await cron._retry_consume_ok("r", 3, quiet=True)
        cron.running_jobs["r"].append(_process_run(job))
    else:
        cron._persist_retry_pending(job, 4, _now_utc())
    refuse.set()
    for _ in range(2):
        await _drain_state_writes(cron)
        cron._state_periodic()
    await _drain_state_writes(cron)
    # Nothing goes on top of the newer record.
    assert calls == ["pending", "settled" if starts else "pending"]


@pytest.mark.parametrize("late", ["start", "end"])
async def test_record_that_lands_late_hides_no_newer_one(
    monkeypatch, stateful_cron, late
):
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    append, begun = cron.state_backend._append_sync, []
    lands = threading.Event()

    def append_sync(stream, *args):
        if stream == "inflight/r":
            begun.append(stream)
            if len(begun) == 1:
                assert lands.wait(30)
        return append(stream, *args)

    monkeypatch.setattr(cron.state_backend, "_append_sync", append_sync)
    run = _process_run(cron.cron_jobs["r"], failed=late == "end")
    with monkeypatch.context() as patch:
        patch.setattr("cronstable.cron.STATE_OP_TIMEOUT", 0.01)
        if late == "start":
            await cron._persist_inflight_open(run.config, run)
        else:
            await cron._persist_inflight_closed("r")
    await _wait_until(lambda: begun)
    if late == "start":
        cron._settle_inflight(run, True)
    else:
        cron._inflight_named["r"] = run
        cron._renew_inflight(run)
    try:
        await _drain_state_writes(cron)
        for _ in range(3):
            await cron._repeat_refused_records()
    finally:
        lands.set()
    # Each append that hangs keeps one of the store's few workers.
    assert len(begun) == 2
    await _wait_until(lambda: not cron.state_backend._busy)
    await cron._repeat_refused_records()
    rec = await _newest(cron, "inflight/r")
    assert rec["kind"] == ("closed" if late == "start" else "open")
    assert not cron._refused_inflight


@pytest.mark.parametrize("retries, seconds", [(-1, 60), (3, 10)])
async def test_time_limit_of_a_start_record(
    monkeypatch, stateful_cron, retries, seconds
):
    # A crash without the record leaves a supervised process down.
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB.replace("Retries: -1", f"Retries: {retries}")
    )
    run = _process_run(cron.cron_jobs["r"])
    wait_for = AsyncMock(side_effect=TimeoutError)
    with monkeypatch.context() as patch:
        patch.setattr(cron.state_backend, "append_record", Mock())
        patch.setattr(asyncio, "wait_for", wait_for)
        await cron._persist_inflight_open(run.config, run)
    assert wait_for.await_args.kwargs == {"timeout": seconds}
    assert "r" in cron._refused_inflight


async def test_refused_records_are_written_one_at_a_time(
    monkeypatch, stateful_cron
):
    # Running jobs need the store too, for example to keep a pool's slot.
    second = _REBOOT_KEEPALIVE_JOB.replace("name: r", "name: s")
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB + second.removeprefix("\njobs:\n")
    )
    writing, seen = set(), []

    async def append_record(stream, record, **kwargs):
        if stream.startswith("inflight/"):
            writing.add(stream)
            seen.append(sorted(writing))
            await asyncio.sleep(0.01)
            writing.remove(stream)

    monkeypatch.setattr(cron.state_backend, "append_record", append_record)
    for name, job in cron.cron_jobs.items():
        cron._inflight_named[name] = _process_run(job)
        cron._refused_inflight[name] = False
    for _ in range(2):
        cron._state_periodic()
        await asyncio.sleep(0)
    await _drain_state_writes(cron)
    assert seen == [["inflight/r"], ["inflight/s"]]


async def test_two_passes_write_the_refused_records(
    monkeypatch, stateful_cron
):
    # that of a stop can start beside that of the minute
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    append, second = cron.state_backend.append_record, asyncio.Event()

    async def append_record(stream, *args, **kwargs):
        if stream == "inflight/a":
            await second.wait()
        await append(stream, *args, **kwargs)
        second.set()

    monkeypatch.setattr(cron.state_backend, "append_record", append_record)
    cron._refused_inflight = {"a": True, "b": True}
    await asyncio.gather(*(cron._repeat_refused_records() for _ in "12"))
    for stream in "inflight/a", "inflight/b":
        assert (await _newest(cron, stream))["kind"] == "closed"


async def test_record_that_hangs_holds_up_no_other_refused_one(
    monkeypatch, stateful_cron
):
    second = _REBOOT_KEEPALIVE_JOB.replace("name: r", "name: s")
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB + second.removeprefix("\njobs:\n")
    )
    answer, written = asyncio.Event(), []

    async def append_record(stream, record, **kwargs):
        if stream == "inflight/r":
            await answer.wait()
        written.append(stream)

    monkeypatch.setattr(cron.state_backend, "append_record", append_record)
    cron._refused_inflight = {"r": True, "s": False}  # r has ended for good
    cron._inflight_named["s"] = _process_run(cron.cron_jobs["s"])
    try:
        with monkeypatch.context() as patch:
            patch.setattr("cronstable.cron.STATE_OP_TIMEOUT", 0.01)
            await asyncio.wait_for(cron._repeat_refused_records(), 10)
        assert written == ["inflight/s"]
    finally:
        answer.set()
    await _drain_state_writes(cron)
    assert written == ["inflight/s", "inflight/r"]


async def test_canceled_boot_run_gets_no_retry_after_a_crash(stateful_cron):
    # the crash can come while the process is still ending
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    attempts = []

    async def cancel():
        await _drain_state_writes(cron)
        attempts.append((await _newest(cron, "inflight/r"))["attempt"])

    run = SimpleNamespace(
        config=cron.cron_jobs["r"],
        started_at=_now_utc(),
        ended=False,
        retry_state=SimpleNamespace(count=2),
        cancel=cancel,
    )
    cron.running_jobs["r"].append(run)
    cron._inflight_named["r"] = run
    await cron.cancel_job_by_name("r")
    assert attempts == [None]


async def test_interrupted_boot_run_that_this_daemon_ran_again(stateful_cron):
    # it ran the job before the store came up
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    cron._sla_last_start["r"] = _now_utc()
    await _seed_orphan_open(cron, "r", attempt=0)
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    assert await _newest(cron, "retries/r") is None


async def test_run_that_started_without_the_store_gets_a_record(
    stateful_cron,
):
    # else an earlier daemon's record tells the next one to start a copy
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await _seed_orphan_open(cron, "r", attempt=0)
    cron.running_jobs["r"].append(
        SimpleNamespace(
            config=cron.cron_jobs["r"],
            started_at=_now_utc(),
            retry_state=SimpleNamespace(count=0),
            proc=SimpleNamespace(pid=7),
        )
    )
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    rec = await _newest(cron, "inflight/r")
    assert (rec["kind"], rec["pid"]) == ("open", 7)


@pytest.mark.parametrize(
    "recorded, armed",
    [
        ({"attempt": 1}, False),
        ({"attempt": None}, False),  # canceled, or no retry was waiting
        ({"attempt": None, "suppliedParams": True}, True),
        ({"suppliedParams": True}, True),  # older versions record no attempt
    ],
)
@pytest.mark.parametrize("retries", [-1, 3])
async def test_rearm_beside_a_surviving_process(
    monkeypatch, stateful_cron, retries, recorded, armed
):
    # it stands in for the retry, unless someone started it with values
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB.replace("Retries: -1", f"Retries: {retries}")
    )
    await _seed_pending(cron, "r", 1, _now_utc() + datetime.timedelta(hours=1))
    await _seed_orphan_open(
        cron,
        "r",
        pid=os.getppid(),
        started_at=_now_utc().isoformat(),
        **recorded,
    )
    assert await cron._reboot_boot_gate(cron.cron_jobs["r"])  # the marker
    await cron._reconcile_inflight()
    await cron._rehydrate_retries()
    await _drain_state_writes(cron)
    assert (await _newest(cron, "retries/r"))["kind"] == "pending"
    assert ("r" in cron.retry_state) == armed


@pytest.mark.parametrize("killed", [False, True])
async def test_rearm_beside_busy_peers(monkeypatch, stateful_cron, killed):
    # each host supervises its own copy, and this one starts again last
    monkeypatch.setattr("cronstable.state._PRUNE_EVERY_APPENDS", 1)
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB, extra_state="  topology: shared\n"
    )
    job, host = cron.cron_jobs["r"], cron._state_host
    run = SimpleNamespace(retry_state=SimpleNamespace(count=2))
    await cron.state_backend.append_record(
        "reboot/r",
        {"host": host, "bootId": "boot-A", "jobDigest": job_digest(job)},
    )
    if killed:
        long_ago = _now_utc() - datetime.timedelta(hours=1)
        await cron._persist_inflight_open(job, run, started_at=long_ago)
    else:
        await cron._persist_retry_pending(job, 3, _now_utc())
    for write in (
        lambda: cron._persist_inflight_open(job, run),
        lambda: cron._persist_inflight_closed("r"),
        lambda: cron._persist_retry_pending(job, 7, _now_utc()),
        lambda: cron._retry_consume_ok("r", 7, quiet=True),
    ):
        for i in range(40):
            cron._state_host = f"peer{i}"
            await write()
    await _seed_run_record(cron, "r", _now_utc(), "failure")
    cron._state_host, cron._proc_token = host, "next daemon"
    calls, cron.maybe_launch_job = _count_launcher()
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    state = cron.retry_state["r"]
    assert state.count == 3
    await state.task
    assert calls == ["r"]


@pytest.mark.parametrize("killed", [False, True])
async def test_rearm_beside_a_peer_that_fails_again_and_again(
    monkeypatch, stateful_cron, killed
):
    # its records don't push out the one that this host needs
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB, extra_state="  topology: shared\n"
    )
    job, host = cron.cron_jobs["r"], cron._state_host
    run = SimpleNamespace(retry_state=SimpleNamespace(count=2))
    await cron._reboot_boot_gate(job)
    if killed:
        await cron._persist_inflight_open(job, run)
    else:
        await cron._persist_retry_pending(job, 3, _now_utc())
    cron._state_host = "peer"
    for _ in range(PEER_STREAM_KEEP // 2 + 20):
        if killed:
            await cron._persist_inflight_open(job, run)
            await cron._persist_inflight_closed("r")
        else:
            await cron._persist_retry_pending(job, 7, _now_utc())
            await cron._retry_consume_ok("r", 7, quiet=True)
    real_list = cron.state_backend.list_records

    async def list_records(stream, *args, **kwargs):
        assert stream != "retries/r"  # too much to read on a slow store
        return await real_list(stream, *args, **kwargs)

    monkeypatch.setattr(cron.state_backend, "list_records", list_records)
    cron._state_host, cron._proc_token = host, "next daemon"
    cron.maybe_launch_job = _count_launcher()[1]
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert cron.retry_state["r"].count == 3


async def test_retry_of_an_interrupted_run_on_a_slow_store(
    monkeypatch, stateful_cron
):
    # it is on record before the pass that reads the retries
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    await cron._reboot_boot_gate(cron.cron_jobs["r"])
    await _seed_orphan_open(cron, "r", attempt=0)
    append = cron.state_backend.append_record

    async def slow(stream, *args, **kwargs):
        if stream == "retries/r":
            await asyncio.sleep(0.2)
        return await append(stream, *args, **kwargs)

    monkeypatch.setattr(cron.state_backend, "append_record", slow)
    cron.maybe_launch_job = _count_launcher()[1]
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "r" in cron.retry_state


async def test_rearm_of_a_scheduled_job_that_a_peer_has_settled(
    stateful_cron,
):
    # its retry can move between hosts, so the newest record of all counts
    cron = await stateful_cron(_RETRY_JOB, extra_state="  topology: shared\n")
    await cron._persist_retry_pending(cron.cron_jobs["j"], 1, _now_utc())
    cron._state_host, host = "peer", cron._state_host
    cron._persist_retry_settled("j", "succeeded", 1)
    await _drain_state_writes(cron)
    cron._state_host = host
    await cron._rehydrate_retries()
    assert "j" not in cron.retry_state


@pytest.mark.parametrize("ran_here", [False, True])
async def test_a_newer_run_beside_peers(stateful_cron, ran_here):
    # it can be a peer's, unless this daemon ran the job too
    cron = await stateful_cron(
        _REBOOT_KEEPALIVE_JOB, extra_state="  topology: shared\n"
    )
    job, armed = cron.cron_jobs["r"], _now_utc()
    cron._last_completed_at["r"] = armed + datetime.timedelta(seconds=1)
    if ran_here:
        cron._sla_last_start["r"] = armed
    rec = {
        "attempt": 1,
        "notBefore": armed.isoformat(),
        "jobDigest": job_digest(job),
    }
    retry = cron._validate_pending_retry("r", job, rec)
    assert (retry is None) == ran_here


async def test_rearm_superseded_by_newer_run(stateful_cron):
    # A run that finished AFTER the retry was armed proves the ladder was
    # resolved somehow (its settle write may have been dropped while the
    # store was down): settle, never re-run. Pins the double-run repro
    # where the state section is removed, the ladder resolves statelessly,
    # and the section is re-added later.
    cron = await stateful_cron(_RETRY_JOB)
    armed = _now_utc() - datetime.timedelta(seconds=120)
    job = cron.cron_jobs["j"]
    await cron.state_backend.append_record(
        "retries/j",
        {
            "kind": "pending",
            "attempt": 1,
            "notBefore": armed.isoformat(),
            "jobDigest": job_digest(job),
            "at": armed.isoformat(),
        },
    )
    finished = _now_utc() - datetime.timedelta(seconds=30)
    await cron.state_backend.append_record(
        "runs/j",
        {
            "outcome": "success",
            "exit_code": 0,
            "started_at": None,
            "finished_at": finished.isoformat(),
            "duration": None,
            "fail_reason": None,
        },
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()  # warms last_run, then re-arms
    assert "j" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["kind"] == "settled"
    assert rec["reason"] == "superseded-by-run"


# --- superseded-by-run vs. pause-held slots -------------------------------
#
# A pause-held slot appends a synthetic "skipped" ledger row stamped NOW so
# the catch-up watermark keeps advancing across the window. Nothing ran, so
# that row must never satisfy the retry ladder's superseded-by-run guards:
# not in memory, not across a restart, not on a peer's claim scan.


async def _seed_run_record(cron, name, finished, outcome, ran_at=True):
    """Append a hand-written ledger row the way a real run would land."""
    rec = {
        "outcome": outcome,
        "exit_code": 0 if outcome == "success" else 1,
        "started_at": None,
        "finished_at": finished.isoformat(),
        "duration": None,
        "fail_reason": None if outcome == "success" else "boom",
    }
    if ran_at:
        rec["ranAt"] = finished.isoformat()
    await cron.state_backend.append_record("runs/" + name, rec)


async def _seed_pending_armed_at(cron, name, attempt, not_before, at):
    """`_seed_pending` with an explicit arm instant (its ``at``)."""
    await cron.state_backend.append_record(
        "retries/" + name,
        {
            "kind": "pending",
            "attempt": attempt,
            "notBefore": not_before.isoformat(),
            "jobDigest": job_digest(cron.cron_jobs[name]),
            "at": at.isoformat(),
        },
    )


async def _hold_slots(cron, name, count):
    """Pause the job and drive `count` scheduled fires into the pause gate.

    Drains after every fire, not once at the end: a 50-slot burst leaves
    the tail append queued behind the whole batch, and on a slow CI disk
    its STATE_OP_TIMEOUT budget (which covers queue wait) can expire.
    That shed is counted, legitimate product behavior, but it breaks the
    exact-count preconditions the ladder tests assert (54 == 55 on the
    windows-3.11 row). Per-fire draining keeps each append's budget
    covering only its own IO.
    """
    await cron.pause_job_by_name(name, duration=7200)
    for _ in range(count):
        await cron.launch_scheduled_job(cron.cron_jobs[name])
        await _drain_state_writes(cron)


async def test_pause_skip_row_is_absent_from_the_run_watermark(stateful_cron):
    # The two watermarks part ways over a held slot: catch-up's keeps
    # advancing (finished_at), the supersede guards' does not (ranAt).
    cron = await stateful_cron(_RETRY_JOB)
    cron._record_run("j", _info())
    await _drain_state_writes(cron)
    ran = cron.last_run["j"].finished_at
    await _hold_slots(cron, "j", 3)
    assert cron.last_run["j"].outcome == "skipped"
    skipped_at = cron.last_run["j"].finished_at
    assert skipped_at > ran
    assert await cron.durable_last_run_at("j") == skipped_at.isoformat()
    completed = await cron.durable_last_completed_at("j")
    assert completed == ran.isoformat()
    assert cron._last_completed_at["j"] == ran


async def test_pause_skip_rows_do_not_settle_a_ladder_across_a_restart(
    stateful_cron
):
    # The restart half of the in-process promise that a paused job's pending
    # retry "waits and fires after the resume": the held slots stamped after
    # the arm must not read as the run that resolved the ladder.
    armed = _now_utc() - datetime.timedelta(seconds=900)
    not_before = _now_utc() + datetime.timedelta(seconds=600)
    first = await stateful_cron(_RETRY_JOB)
    await _seed_run_record(
        first, "j", armed - datetime.timedelta(seconds=5), "failure"
    )
    await _seed_pending_armed_at(first, "j", 1, not_before, armed)
    await _hold_slots(first, "j", 3)
    rows = await first.state_backend.list_records("runs/j")
    assert [r["outcome"] for r in rows[-3:]] == ["skipped"] * 3
    await _stop_state(first)

    second = await stateful_cron(_RETRY_JOB)  # the restart
    state = second.retry_state.get("j")
    assert state is not None and state.count == 1
    state.task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await state.task
    second.retry_state.pop("j", None)
    await _drain_state_writes(second)
    rec = await _newest(second, "retries/j")
    assert rec["kind"] == "pending"  # never settled by the pause


async def test_real_run_under_a_pause_still_settles_the_ladder(stateful_cron):
    # The other half: the guard must track the newest NON-skipped instant,
    # not merely ignore itself whenever the newest row is a skip. A real run
    # that landed after the arm and was then buried under held slots still
    # resolves the ladder, because no-run beats double-run.
    armed = _now_utc() - datetime.timedelta(seconds=900)
    ran = _now_utc() - datetime.timedelta(seconds=300)
    not_before = _now_utc() + datetime.timedelta(seconds=600)
    first = await stateful_cron(_RETRY_JOB)
    await _seed_pending_armed_at(first, "j", 1, not_before, armed)
    await _seed_run_record(first, "j", ran, "success")
    await _hold_slots(first, "j", 3)
    await _stop_state(first)

    second = await stateful_cron(_RETRY_JOB)
    assert "j" not in second.retry_state
    await _drain_state_writes(second)
    rec = await _newest(second, "retries/j")
    assert rec["kind"] == "settled"
    assert rec["reason"] == "superseded-by-run"


@pytest.mark.parametrize("held", [48, 49, 50, 55])
async def test_real_run_under_a_long_pause_still_settles_the_ladder(
    held, stateful_cron
):
    # The warmed ring is capped at RUN_HISTORY_LIMIT (50), so once a pause
    # holds that many slots the real run that resolved the ladder is flooded
    # out of the ring and _last_completed_at is never seeded from history.
    # The re-arm must then fall back to the flood-independent durable fold,
    # or a ladder a real run already superseded is re-armed and double-runs.
    # This is a REGRESSION from the memo switch: pre-memo the skip row's own
    # fresh finished_at settled this case by accident. AT and ACROSS the
    # boundary: 48/49 keep the run inside the ring (still correct today),
    # 50/55 push it out (broken without the durable seed).
    armed = _now_utc() - datetime.timedelta(seconds=900)
    ran = _now_utc() - datetime.timedelta(seconds=300)
    not_before = _now_utc() + datetime.timedelta(seconds=600)
    first = await stateful_cron(_RETRY_JOB)
    await _seed_pending_armed_at(first, "j", 1, not_before, armed)
    await _seed_run_record(first, "j", ran, "success")
    await _hold_slots(first, "j", held)
    # nothing was pruned (maxRunsPerJob defaults to 0/unlimited): the real
    # run is still in the ledger, just below the newest-50 window the
    # warm-up reads.
    rows = await first.state_backend.list_records("runs/j")
    assert sum(1 for r in rows if r["outcome"] == "skipped") == held
    assert sum(1 for r in rows if r["outcome"] == "success") == 1
    await _stop_state(first)

    second = await stateful_cron(_RETRY_JOB)  # the restart
    assert "j" not in second.retry_state  # settled, never re-armed
    await _drain_state_writes(second)
    rec = await _newest(second, "retries/j")
    assert rec["kind"] == "settled"
    assert rec["reason"] == "superseded-by-run"


@pytest.mark.parametrize("held", [49, 50, 55])
async def test_pre_ranat_run_under_a_long_pause_still_settles_the_ladder(
    held, stateful_cron
):
    # #7 residual: the resolving run was written BEFORE the ``ranAt`` field
    # existed (finished_at only), so derive_max("ranAt") sees nothing and the
    # pre-ranAt compatibility fold in durable_last_completed_at must find it.
    # That fold reads only the newest RUN_HISTORY_LIMIT (50) rows, so once the
    # pause holds >= 50 slots the real run falls outside that window and the
    # capped fold returns None, re-arming a resolved ladder into a double-run
    # unless the deeper pre-ranAt re-read fires. AT and ACROSS the boundary:
    # held=49 keeps the run inside the capped window (settles today), 50/55
    # push it out (needs the deep re-read). Reached through the LOCAL retry
    # rehydrate seeding _last_completed_at, not a peer claim scan.
    armed = _now_utc() - datetime.timedelta(seconds=900)
    ran = _now_utc() - datetime.timedelta(seconds=300)
    not_before = _now_utc() + datetime.timedelta(seconds=600)
    first = await stateful_cron(_RETRY_JOB)
    await _seed_pending_armed_at(first, "j", 1, not_before, armed)
    await _seed_run_record(first, "j", ran, "success", ran_at=False)
    await _hold_slots(first, "j", held)
    rows = await first.state_backend.list_records("runs/j")
    assert sum(1 for r in rows if r["outcome"] == "skipped") == held
    assert sum(1 for r in rows if r["outcome"] == "success") == 1
    # the resolving run carries no ``ranAt`` (the pre-upgrade shape).
    assert not any("ranAt" in r for r in rows)
    await _stop_state(first)

    second = await stateful_cron(_RETRY_JOB)  # the restart
    assert "j" not in second.retry_state  # settled, never re-armed
    await _drain_state_writes(second)
    rec = await _newest(second, "retries/j")
    assert rec["kind"] == "settled"
    assert rec["reason"] == "superseded-by-run"


async def test_claim_scan_ignores_a_peers_pause_skip_rows(stateful_cron):
    # The scan's in-memory half: every node rehydrates the SHARED ledger, so
    # the pausing owner's held slots become this node's last_run as well.
    cron = await stateful_cron(_RETRY_JOB)
    cron._state_host = "node-b"
    cron._record_run("j", _info())
    await _hold_slots(cron, "j", 3)
    assert cron.last_run["j"].outcome == "skipped"
    stale = _now_utc() - datetime.timedelta(seconds=120)
    foreign = {
        "kind": "pending",
        "attempt": 1,
        "notBefore": stale.isoformat(),
        "jobDigest": job_digest(cron.cron_jobs["j"]),
        "host": "node-a",
        "at": (_now_utc() - datetime.timedelta(seconds=900)).isoformat(),
    }
    assert cron._retry_record_claimable(
        "j", cron.cron_jobs["j"], foreign
    ) == (1, stale)


async def test_peer_claim_folds_pre_ranat_rows_but_not_skips(stateful_cron):
    # An upgraded ledger: rows written before ``ranAt`` existed still prove
    # the ladder resolved, while the skip rows appended over them do not.
    armed = _now_utc() - datetime.timedelta(seconds=900)
    ran = _now_utc() - datetime.timedelta(seconds=300)
    not_before = _now_utc() + datetime.timedelta(seconds=600)
    owner = await stateful_cron(_RETRY_JOB)
    await _seed_run_record(owner, "j", ran, "success", ran_at=False)
    await _hold_slots(owner, "j", 3)
    await _stop_state(owner)

    taker = await stateful_cron(_RETRY_JOB)
    taker._state_host = "node-b"
    taker._last_completed_at.pop("j", None)  # only the ledger may decide
    foreign = {
        "kind": "pending",
        "attempt": 1,
        "notBefore": not_before.isoformat(),
        "jobDigest": job_digest(taker.cron_jobs["j"]),
        "host": "node-a",
        "at": armed.isoformat(),
    }
    await taker.state_backend.append_record("retries/j", foreign)
    claimed = await taker._claim_retry_under_lease(
        "j", taker.cron_jobs["j"], foreign, 1, not_before
    )
    assert claimed is False
    await _drain_state_writes(taker)
    rec = await _newest(taker, "retries/j")
    assert rec["kind"] == "settled"
    assert rec["reason"] == "superseded-by-run"


async def test_peer_claim_ignores_pause_skip_rows_in_the_ledger(stateful_cron):
    # The cross-node half: the claim scan judges supersession off the shared
    # ledger, where the pausing owner's held slots are all a peer can see.
    armed = _now_utc() - datetime.timedelta(seconds=900)
    not_before = _now_utc() + datetime.timedelta(seconds=600)
    owner = await stateful_cron(_RETRY_JOB)
    owner._state_host = "node-a"
    await _seed_run_record(
        owner, "j", armed - datetime.timedelta(seconds=5), "failure"
    )
    await _hold_slots(owner, "j", 3)
    await _stop_state(owner)

    taker = await stateful_cron(_RETRY_JOB)
    taker._state_host = "node-b"
    foreign = {
        "kind": "pending",
        "attempt": 1,
        "notBefore": not_before.isoformat(),
        "jobDigest": job_digest(taker.cron_jobs["j"]),
        "host": "node-a",
        "at": armed.isoformat(),
    }
    await taker.state_backend.append_record("retries/j", foreign)
    claimed = await taker._claim_retry_under_lease(
        "j", taker.cron_jobs["j"], foreign, 1, not_before
    )
    assert claimed is True
    await _drain_state_writes(taker)
    rec = await _newest(taker, "retries/j")
    assert rec["kind"] == "pending"
    assert rec["host"] == "node-b"
    assert rec["claimedFrom"] == "node-a"


async def test_rearm_skips_other_hosts_pending(stateful_cron):
    # a pending record written by ANOTHER host (shared store) is that
    # host's live ladder: neither re-armed nor settled here.
    cron = await stateful_cron(_RETRY_JOB)
    await cron.state_backend.append_record(
        "retries/j",
        {
            "kind": "pending",
            "attempt": 1,
            "notBefore": _now_utc().isoformat(),
            "jobDigest": job_digest(cron.cron_jobs["j"]),
            "host": "some-other-node",
            "at": _now_utc().isoformat(),
        },
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "j" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["kind"] == "pending"  # untouched


async def test_rearm_settles_when_retries_disabled(stateful_cron):
    # maximumRetries edited to 0 since the ladder was armed: the stale
    # pending must settle now, not lurk until a later config revert.
    no_retry_yaml = (
        "jobs:\n  - name: j\n    command: ls\n    schedule: '0 0 * * *'\n"
    )
    cron = await stateful_cron(no_retry_yaml)
    await cron.state_backend.append_record(
        "retries/j",
        {
            "kind": "pending",
            "attempt": 1,
            "notBefore": _now_utc().isoformat(),
            "jobDigest": "digest-from-the-retrying-definition",
            "at": _now_utc().isoformat(),
        },
    )
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    assert "j" not in cron.retry_state
    await _drain_state_writes(cron)
    rec = await _newest(cron, "retries/j")
    assert rec["kind"] == "settled"
    assert rec["reason"] == "config-changed"


async def test_retry_consume_settles_before_launch(stateful_cron):
    # record-before-run: the settled("launched") record must land BEFORE
    # maybe_launch_job runs, so a crash right after the launch cannot
    # re-arm the attempt that already ran.
    cron = await stateful_cron(_RETRY_JOB)
    events = []
    backend = cron.state_backend
    real_append = backend.append_record

    async def spy_append(stream, data, *, prune_keep=None):
        if stream.startswith("retries/"):
            events.append("append:" + data.get("kind", "?"))
        return await real_append(stream, data, prune_keep=prune_keep)

    backend.append_record = spy_append  # type: ignore[method-assign]

    async def fake_launch(job, *, with_retries=True):
        events.append("launch")
        return True

    cron.maybe_launch_job = fake_launch  # type: ignore[method-assign]
    state = JobRetryState(1, 2, 60)
    state.next_delay()
    cron.retry_state["j"] = state
    await cron.schedule_retry_job("j", 0, 1)
    await _drain_state_writes(cron)
    assert "launch" in events
    launch_at = events.index("launch")
    assert "append:settled" in events[:launch_at]
    # and the pending append was ordered before the settle
    assert events.index("append:pending") < events.index("append:settled")


# --- durable retries: the pre-launch consume marker -----------------------


async def test_retry_consume_ok_stateless_is_free(tmp_path):
    cron = Cron(None, config_yaml=_RETRY_JOB)
    assert await cron._retry_consume_ok("j", 1, quiet=False)


async def test_retry_consume_policy_on_store_error(tmp_path):
    cron = await _stateful_cron(tmp_path, _RETRY_JOB)
    try:

        async def _boom(*_a, **_k):
            raise OSError("store down")

        cron.state_backend.append_record = _boom  # type: ignore[method-assign]
        # degrade (default): launch anyway, drop counted
        assert await cron._retry_consume_ok("j", 1, quiet=False)
        # fail-closed: defer like a closed gate
        cron._state_on_unavailable = "fail-closed"
        assert not await cron._retry_consume_ok("j", 1, quiet=False)
    finally:
        cron.state_backend = None


async def test_retry_consume_fail_closed_without_backend(tmp_path):
    cron = Cron(None, config_yaml=_RETRY_JOB)
    cron._state_configured = True
    cron._state_on_unavailable = "fail-closed"
    assert not await cron._retry_consume_ok("j", 1, quiet=False)
    cron._state_on_unavailable = "degrade"
    assert await cron._retry_consume_ok("j", 1, quiet=False)


async def test_retry_consume_survives_raised_store_error(
    monkeypatch, stateful_cron
):
    # regression (crash-safety): the cross-node consume's claim-lease calls
    # were guarded only against TimeoutError, but the filesystem backend
    # RAISES OSError on a sick shared mount (flock ENOLCK/EIO/ESTALE). The
    # escape killed the schedule_retry_job task -- silently dropping the
    # due retry -- and was later re-raised out of cancel_job_retries'
    # awaiter, crashing the whole scheduler. A raised store error must
    # follow onStoreUnavailable exactly like a timeout: degrade (the
    # default) proceeds unserialized rather than dying.
    cron = await stateful_cron(_RETRY_JOB)
    monkeypatch.setattr(
        cron, "_retry_cross_node_eligible", lambda job: True
    )

    async def _boom(*_a, **_k):
        raise OSError("no locks available")

    cron.state_backend.acquire_lease = _boom  # type: ignore[method-assign]
    cron.state_backend.read_lease = _boom  # type: ignore[method-assign]
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    state = JobRetryState(1, 2, 60)
    state.next_delay()
    cron.retry_state["j"] = state
    task = asyncio.create_task(cron.schedule_retry_job("j", 0.01, 1))
    state.task = task
    # on regression this re-raises the escaped OSError
    await asyncio.wait_for(task, timeout=20)
    assert task.exception() is None  # nothing stored for a later awaiter
    assert calls == ["j"]  # the retry fired instead of being dropped
    # the job's next fire cancels the ladder: must not re-raise either
    await cron.cancel_job_retries("j", settle="superseded")


async def test_retry_consume_fail_closed_defers_on_raised_store_error(
    monkeypatch, stateful_cron
):
    # fail-closed maps the raised store error to a deferral (the ladder
    # stays armed and re-checks), never to a launch without a claim -- and
    # never to an escape.
    cron = await stateful_cron(
        _RETRY_JOB,
        extra_state="  onStoreUnavailable: fail-closed\n",
    )
    monkeypatch.setattr(
        cron, "_retry_cross_node_eligible", lambda job: True
    )

    async def _boom(*_a, **_k):
        raise OSError("no locks available")

    cron.state_backend.acquire_lease = _boom  # type: ignore[method-assign]
    cron.state_backend.read_lease = _boom  # type: ignore[method-assign]
    decision = await cron._retry_consume_decision(
        cron.cron_jobs["j"], 1, quiet=False
    )
    assert decision == "defer"


async def test_cancel_job_retries_swallows_dead_task_error(
    caplog, stateful_cron
):
    # belt and suspenders for the same crash: cancel_job_retries runs on
    # the launch path (launch_scheduled_job), outside run()'s try/except,
    # so an exception stored in a dead retry task must be logged and
    # swallowed there -- never re-raised into the scheduler loop.
    cron = await stateful_cron(_RETRY_JOB)
    state = JobRetryState(1, 2, 60)
    state.next_delay()

    async def _dead():
        raise OSError("flock: no locks available")

    task = asyncio.create_task(_dead())
    await asyncio.wait({task})
    state.task = task
    cron.retry_state["j"] = state
    await cron.cancel_job_retries("j", settle="superseded")
    assert "j" not in cron.retry_state
    assert any("retry task died" in r.getMessage() for r in caplog.records)


# --- standalone @reboot dedupe --------------------------------------------


async def test_reboot_marker_dedupes_daemon_restart(
    monkeypatch, stateful_cron
):
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: None)

    cron = await stateful_cron(_REBOOT_JOB)
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    assert calls == ["r"]
    rec = await _newest(cron, "reboot/r")
    assert rec["bootId"] == "boot-A"
    assert rec["host"] == cron._state_host
    assert rec["jobDigest"] == job_digest(cron.cron_jobs["r"])

    # "daemon restart" within the same boot: a fresh Cron over the same
    # store skips the re-run
    cron2 = await stateful_cron(_REBOOT_JOB)
    calls2, fake2 = _count_launcher()
    cron2.maybe_launch_job = fake2  # type: ignore[method-assign]
    await cron2._spawn_reboot_jobs()
    assert calls2 == []
    await _stop_state(cron2)

    # a genuine reboot runs it again
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-B")
    cron3 = await stateful_cron(_REBOOT_JOB)
    calls3, fake3 = _count_launcher()
    cron3.maybe_launch_job = fake3  # type: ignore[method-assign]
    await cron3._spawn_reboot_jobs()
    assert calls3 == ["r"]


@pytest.mark.parametrize("spelling", ["@REBOOT", " @Reboot "])
async def test_reboot_marker_dedupes_a_job_in_another_spelling(
    monkeypatch, stateful_cron, spelling
):
    # the once-per-boot gate tells a reboot job by its parsed schedule, so
    # the nickname's letter case and spacing make no difference to it
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: None)
    yaml = _REBOOT_JOB.replace('"@reboot"', json.dumps(spelling))
    assert yaml != _REBOOT_JOB

    cron = await stateful_cron(yaml)
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    assert calls == ["r"]
    rec = await _newest(cron, "reboot/r")
    assert rec["bootId"] == "boot-A"
    assert rec["jobDigest"] == job_digest(cron.cron_jobs["r"])

    # a daemon restart within the same boot skips the run
    cron2 = await stateful_cron(yaml)
    calls2, fake2 = _count_launcher()
    cron2.maybe_launch_job = fake2  # type: ignore[method-assign]
    await cron2._spawn_reboot_jobs()
    assert calls2 == []


async def test_reboot_marker_follows_the_identity_of_a_respelled_nickname(
    monkeypatch, stateful_cron
):
    # The marker is keyed by the job digest, which reads the schedule as
    # written with its whitespace collapsed.  Spacing added around the
    # nickname is the same job, so the boot run stays done.  Another
    # letter case is a redefined job, like any edit to a fingerprinted
    # setting, and it runs again.
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: None)

    cron = await stateful_cron(_REBOOT_JOB)
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    assert calls == ["r"]
    await _stop_state(cron)

    spaced = await stateful_cron(_REBOOT_JOB.replace("@reboot", " @reboot "))
    assert spaced.cron_jobs["r"].schedule_unparsed == " @reboot "
    calls2, fake2 = _count_launcher()
    spaced.maybe_launch_job = fake2  # type: ignore[method-assign]
    await spaced._spawn_reboot_jobs()
    assert calls2 == []
    await _stop_state(spaced)

    recased = await stateful_cron(_REBOOT_JOB.replace("@reboot", "@REBOOT"))
    calls3, fake3 = _count_launcher()
    recased.maybe_launch_job = fake3  # type: ignore[method-assign]
    await recased._spawn_reboot_jobs()
    assert calls3 == ["r"]


async def test_reboot_redefined_job_runs_again(monkeypatch, stateful_cron):
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(_REBOOT_JOB)
    await cron.state_backend.append_record(
        "reboot/r",
        {
            "host": cron._state_host,
            "bootId": "boot-A",
            "bootTime": None,
            "jobDigest": "digest-of-an-older-definition",
            "at": _now_utc().isoformat(),
        },
    )
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    assert calls == ["r"]


async def test_reboot_marker_recorded_before_launch(tmp_path, monkeypatch):
    # at-most-once ordering, like the cluster mark_reboot_ran path: a crash
    # between record and spawn must err toward NOT re-running.
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await _stateful_cron(tmp_path, _REBOOT_JOB)
    try:
        events = []
        backend = cron.state_backend
        real_append = backend.append_record

        async def spy_append(stream, data, *, prune_keep=None):
            if stream.startswith("reboot/"):
                events.append("record")
            return await real_append(stream, data, prune_keep=prune_keep)

        backend.append_record = spy_append  # type: ignore[method-assign]

        async def fake_launch(job):
            events.append("launch")

        cron.launch_scheduled_job = fake_launch  # type: ignore[method-assign]
        await cron._spawn_reboot_jobs()
        assert events == ["record", "launch"]
    finally:
        cron.state_backend = None


async def test_reboot_gate_skips_when_previous_run_still_alive(
    monkeypatch, stateful_cron
):
    # the scenario this guards: a daemon killed without a drain leaves its
    # @reboot run alive, and the respawned daemon's marker cannot prove
    # this boot (no boot identity, as monkeypatched here). On the marker's
    # word alone the gate would launch a second copy beside the survivor.
    # The reconciliation's finding feeds the boot gate instead: a boot run
    # that is literally still running stays this boot's only copy,
    # whatever the marker says.
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: None)
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: None)
    cron = await stateful_cron(_REBOOT_JOB)
    await _seed_orphan_open(
        cron, "r", pid=os.getppid(), started_at=_now_utc().isoformat()
    )
    await cron._reconcile_inflight()
    pid, _started = cron._boot_survivors["r"]
    assert pid == os.getppid()
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    assert calls == []
    # the skip left the marker stream empty: once the survivor is gone,
    # the marker alone decides (erring at-least-once, the documented
    # degrade)
    assert await _newest(cron, "reboot/r") is None


async def test_reboot_gate_launches_when_the_survivor_died(
    monkeypatch, stateful_cron
):
    # liveness is re-checked at the gate: a survivor that exited between
    # reconciliation and the gate releases the gate, and the marker dedupe
    # decides exactly as it would on a clean start (marker absent here ->
    # the boot run happens, and the marker is written as usual).
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(_REBOOT_JOB)
    cron._boot_survivors["r"] = (2**22 + 12345, None)  # long gone
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    assert calls == ["r"]
    assert "r" not in cron._boot_survivors
    rec = await _newest(cron, "reboot/r")
    assert rec is not None
    assert rec["bootId"] == "boot-A"


async def test_reconcile_closes_record_whose_pid_was_recycled(stateful_cron):
    # a live pid alone is not a survivor: the process behind it must
    # predate the record. Here the record claims a run from years back
    # while the pid (this test process) started long after -- a recycled
    # pid, the cross-boot power-loss shape. The reconciliation closes the
    # record as a crash and records no survivor, so the marker dedupe
    # decides normally.
    cron = await stateful_cron(_REBOOT_JOB)
    await _seed_orphan_open(
        cron, "r", pid=os.getpid(), started_at="2020-01-01T00:00:00+00:00"
    )
    await cron._reconcile_inflight()
    assert cron._boot_survivors == {}
    await asyncio.gather(*list(cron._pending_state_writes))
    rec = await _newest(cron, cron._inflight_stream("r"))
    assert rec is not None
    assert rec["kind"] == "closed"


@pytest.mark.parametrize(
    "keep_order, started, boot, kind, saved",
    [
        # a restarted container hands out the same pids within seconds
        (True, 101, "boot-A", "closed", 1),
        (True, None, "boot-A", "closed", 1),  # to the daemon itself
        # after a change of the clock, this can still be the recorded run
        (True, 99, "boot-A", "closed", None),
        (False, 101, "boot-A", "closed", None),
        (True, -1, "boot-A", "open", None),
        # another process has the pid since a reboot
        (True, -1, "boot-B", "closed", 1),
        (True, -1, None, "open", None),  # the boot ID can't be read now
    ],
)
async def test_reconcile_a_record_whose_pid_is_in_use(
    monkeypatch, stateful_cron, keep_order, started, boot, kind, saved
):
    # the daemon starts 100 seconds after the recorded run
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    cron._process_start = _now_utc() + datetime.timedelta(seconds=100)
    now, pid = _now_utc(), os.getppid() if started else os.getpid()
    starts = {
        pid: now.timestamp() + (started or 0),
        os.getpid(): now.timestamp() + 100,
    }
    monkeypatch.setattr(platform_mod, "START_TIMES_KEEP_ORDER", keep_order)
    monkeypatch.setattr(platform_mod, "process_start_time", starts.get)
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: boot)
    await _seed_orphan_open(
        cron,
        "r",
        pid=pid,
        started_at=now.isoformat(),
        attempt=0,
        bootId="boot-A",
    )
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    assert ("r" in cron._boot_survivors) == (kind == "open")
    assert (await _newest(cron, "inflight/r"))["kind"] == kind
    rec = await _newest(cron, "retries/r")
    assert (rec and rec["attempt"]) == saved


async def test_reconcile_a_run_of_a_second_daemon_on_this_host(
    monkeypatch, stateful_cron
):
    # the later read can find a run that started after this daemon
    cron = await stateful_cron(_REBOOT_KEEPALIVE_JOB)
    now, pid = _now_utc(), os.getppid()
    starts = {pid: now.timestamp(), os.getpid(): now.timestamp() - 100}
    monkeypatch.setattr(platform_mod, "START_TIMES_KEEP_ORDER", True)
    monkeypatch.setattr(platform_mod, "process_start_time", starts.get)
    await _seed_orphan_open(
        cron, "r", pid=pid, started_at=now.isoformat(), attempt=0
    )
    await cron._reconcile_inflight()
    await _drain_state_writes(cron)
    assert "r" in cron._boot_survivors
    assert (await _newest(cron, "inflight/r"))["kind"] == "open"


@pytest.mark.parametrize("started", [12345.0, 0.0])  # 0.0: a process group
async def test_recycled_pid_at_the_gate_releases_the_survivor(
    monkeypatch, stateful_cron, started
):
    # identity, not bare existence, is re-checked at consult time: a
    # survivor whose pid now carries a different process start time (the
    # OS recycled it -- a pause can lift days later) releases the gate,
    # and the marker dedupe decides as on a clean start.
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await stateful_cron(_REBOOT_JOB)
    # a live pid recorded with a deliberately wrong start time = recycled
    monkeypatch.setattr(platform_mod, "process_group_exists", lambda _: True)
    cron._boot_survivors["r"] = (os.getpid(), started)
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    assert calls == ["r"]
    assert "r" not in cron._boot_survivors


async def test_paused_reboot_defers_its_boot_run_across_a_restart(
    monkeypatch, stateful_cron
):
    # a pause DEFERS an @reboot job's boot run, it does not forfeit it: the
    # once-per-boot marker stays unwritten while the job is paused, so the
    # run is still owed after a daemon restart inside the same OS boot, and
    # it fires exactly once when the pause lifts.
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: None)
    cron = await stateful_cron(_REBOOT_JOB)
    await cron.pause_job_by_name("r", duration=3600)
    await _drain_state_writes(cron)
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    assert calls == []
    # the boot token is NOT spent on a run that did not happen
    assert await _newest(cron, "reboot/r") is None
    assert "r" in cron._paused_reboot_jobs

    # daemon restart inside the same OS boot: still paused, still owed
    cron2 = await stateful_cron(_REBOOT_JOB)
    assert cron2._pause_active("r") is not None
    calls2, fake2 = _count_launcher()
    cron2.maybe_launch_job = fake2  # type: ignore[method-assign]
    await cron2._spawn_reboot_jobs()
    assert calls2 == []
    assert await _newest(cron2, "reboot/r") is None

    # the pause lifts -> the deferred boot run happens, once
    await cron2.resume_job_by_name("r")
    await _drain_state_writes(cron2)
    await cron2._process_paused_reboots()
    assert calls2 == ["r"]
    rec = await _newest(cron2, "reboot/r")
    assert rec["bootId"] == "boot-A"
    await cron2._process_paused_reboots()
    assert calls2 == ["r"]
    assert not cron2._paused_reboot_jobs
    await _stop_state(cron2)

    # ...and a later restart in the same OS boot does not repeat it
    cron3 = await stateful_cron(_REBOOT_JOB)
    calls3, fake3 = _count_launcher()
    cron3.maybe_launch_job = fake3  # type: ignore[method-assign]
    await cron3._spawn_reboot_jobs()
    assert calls3 == []


async def test_paused_reboot_in_the_record_then_run_window_still_runs(
    monkeypatch, stateful_cron
):
    # #8 residual (a REGRESSION-adjacent loss the defer fix did not close):
    # a pause that arrives DURING the record-then-run window -- after
    # _reboot_boot_gate has burnt this OS boot's marker, before the launcher's
    # pause gate -- must NOT forfeit the boot run. The once-per-boot token is
    # already spent and cannot be un-spent, so an @reboot job is exempt from
    # launch_scheduled_job's pause gate. Standalone path (via
    # _spawn_reboot_jobs); the cluster path shares the same launcher exemption.
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: None)
    cron = await stateful_cron(_REBOOT_JOB)
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]

    real_gate = cron._reboot_boot_gate

    async def gate_then_pause(job):
        # spend the token (write the marker) via the real gate, then a
        # concurrent pause task installs the pause mid-window -- exactly
        # what _pause_periodic / a web pause handler can do at any await
        # point between the gate and the launcher.
        allowed = await real_gate(job)
        await cron.pause_job_by_name(job.name, duration=3600)
        return allowed

    cron._reboot_boot_gate = gate_then_pause  # type: ignore[method-assign]
    await cron._spawn_reboot_jobs()
    await _drain_state_writes(cron)

    # the token WAS spent (the marker is present)...
    assert await _newest(cron, "reboot/r") is not None
    # ...so the boot run must actually happen, not be skipped
    assert calls == ["r"]
    # and no synthetic "skipped" row stands in for a lost run
    rows = await cron.state_backend.list_records("runs/r")
    assert [r for r in rows if r.get("outcome") == "skipped"] == []


async def test_launch_gate_still_skips_a_paused_non_reboot_job(stateful_cron):
    # The @reboot pause-gate exemption is NARROW: an ordinary scheduled job
    # that is paused still skips at the launcher and writes its synthetic
    # skip row, so the catch-up watermark keeps advancing. Guards the fix
    # against over-broadening the exemption.
    cron = await stateful_cron(_RETRY_JOB)
    calls, fake = _count_launcher()
    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron.pause_job_by_name("j", duration=3600)
    await _drain_state_writes(cron)
    await cron.launch_scheduled_job(cron.cron_jobs["j"])
    assert calls == []  # never launched
    assert cron.last_run["j"].outcome == "skipped"


async def test_reboot_store_error_policy(tmp_path, monkeypatch):
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    cron = await _stateful_cron(tmp_path, _REBOOT_JOB)
    try:

        async def _boom(*_a, **_k):
            raise OSError("store down")

        cron.state_backend.list_records = _boom  # type: ignore[method-assign]
        cron.state_backend.append_record = _boom  # type: ignore[method-assign]
        # degrade: run anyway (at-least-once, the stateless behaviour)
        assert await cron._reboot_boot_gate(cron.cron_jobs["r"])
        # fail-closed: prefer not running
        cron._state_on_unavailable = "fail-closed"
        assert not await cron._reboot_boot_gate(cron.cron_jobs["r"])
        # fail-closed with the store configured but not started
        cron.state_backend = None
        assert not await cron._reboot_boot_gate(cron.cron_jobs["r"])
    finally:
        cron.state_backend = None


def test_same_boot_time_tolerance(monkeypatch):
    cron = Cron(None, config_yaml=_REBOOT_JOB)
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: None)
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: 1000.0)
    assert cron._same_boot({"bootTime": 1030.0})
    assert not cron._same_boot({"bootTime": 2000.0})
    # cannot tell -> not provably the same boot -> the job runs
    monkeypatch.setattr(platform_mod, "os_boot_time", lambda: None)
    assert not cron._same_boot({"bootTime": 1000.0})
    monkeypatch.setattr(platform_mod, "os_boot_id", lambda: "boot-A")
    assert cron._same_boot({"bootId": "boot-A"})
    assert not cron._same_boot({"bootId": "boot-B"})


# --- durable Prometheus counters ------------------------------------------


def test_counter_snapshot_seed_roundtrip():
    src = PrometheusMetrics()
    src.job_run_recorded("j", "success", 2.0)
    src.job_run_recorded("j", "failure", None)
    src.job_retry_launched("j")
    src.job_run_recorded("gone", "success", 1.0)
    snap = src.counters_snapshot()

    dst = PrometheusMetrics()
    dst.job_run_recorded("j", "success", 1.0)  # pre-seed event survives
    assert dst.seed_counters(snap, keep={"j"}) == 1
    job = dst._jobs["j"]
    assert job.runs == {"success": 2, "failure": 1}
    assert job.retries == 1
    assert job.duration_count == 2  # 1 live + 1 seeded
    assert "gone" not in dst._jobs  # prune contract: only loaded jobs


def test_counter_seed_skips_mismatched_buckets():
    src = PrometheusMetrics()
    src.set_duration_buckets((1.0, 5.0))
    src.job_run_recorded("j", "success", 0.5)
    snap = src.counters_snapshot()

    dst = PrometheusMetrics()  # default buckets != (1.0, 5.0)
    assert dst.seed_counters(snap, keep={"j"}) == 1
    job = dst._jobs["j"]
    # outcome counters seeded; histogram left at zero (bucket-change rule)
    assert job.runs == {"success": 1}
    assert job.duration_count == 0
    assert all(c == 0 for c in job.bucket_counts)


def test_counter_seed_survives_garbage():
    dst = PrometheusMetrics()
    assert dst.seed_counters({"jobs": "nope"}, keep={"j"}) == 0
    snap = {
        "buckets": "wat",
        "jobs": {"j": {"runs": {"success": "many"}, "retries": True}},
    }
    assert dst.seed_counters(snap, keep={"j"}) == 1
    job = dst._jobs["j"]
    assert job.runs == {}
    assert job.retries == 0


async def test_counters_persist_and_rehydrate(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    cron._record_run("j", _info(second=1, outcome="success"))
    await _drain_state_writes(cron)
    await _stop_state(cron)

    cron2 = await stateful_cron(_RETRY_JOB)
    assert cron2._counters_seeded
    assert cron2.metrics._jobs["j"].runs.get("success") == 1
    # once per process: a second rehydration cannot double-count
    cron2._state_rehydrated = False
    await cron2._rehydrate_from_state()
    assert cron2.metrics._jobs["j"].runs.get("success") == 1


async def test_final_counter_snapshot_not_throttled(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    cron.metrics.job_run_recorded("j", "success", 1.0)
    # simulate the throttle window being closed
    cron._counter_snapshot_next = asyncio.get_running_loop().time() + 999
    await cron._persist_counter_snapshot(throttled=True)
    assert await _newest(cron, cron._counters_stream()) is None
    # the shutdown path writes unthrottled
    await cron._persist_counter_snapshot()
    rec = await _newest(cron, cron._counters_stream())
    assert rec is not None
    assert rec["jobs"]["j"]["runs"] == {"success": 1}


# --- SLA trends endpoint ---------------------------------------------------


class _FakeRequest:
    def __init__(self, name):
        self.match_info = {"name": name}
        self.headers = {}


async def test_trends_from_durable_ledger(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    cron.web_config = {}
    now = _now_utc()

    async def put(minutes_ago, outcome):
        finished = now - datetime.timedelta(minutes=minutes_ago)
        await cron.state_backend.append_record(
            "runs/j",
            {
                "outcome": outcome,
                "exit_code": 0,
                "started_at": (
                    finished - datetime.timedelta(seconds=10)
                ).isoformat(),
                "finished_at": finished.isoformat(),
                "duration": 10.0,
                "fail_reason": None,
            },
        )

    await put(30, "success")  # inside 1h
    await put(60 * 30, "failure")  # inside 7d/30d, outside 24h
    resp = await cron._web_job_trends(_FakeRequest("j"))
    body = json.loads(resp.body)
    assert body["source"] == "durable"
    assert body["windows"]["1h"]["total"] == 1
    assert body["windows"]["24h"]["total"] == 1
    assert body["windows"]["7d"]["total"] == 2
    assert body["windows"]["all"]["total"] == 2
    assert body["windows"]["7d"]["success_rate"] == 0.5


async def test_trends_last_duration_is_newest_by_finished_at(stateful_cron):
    # the trends endpoint's last_* fields read the newest run in the window
    # by finish time, not the last record in the stream.  Inverted
    # deterministically: the NEWER run is appended first, so the record last
    # in the ledger is the older one.
    cron = await stateful_cron(_RETRY_JOB)
    cron.web_config = {}
    now = _now_utc()

    async def put(minutes_ago, duration):
        finished = now - datetime.timedelta(minutes=minutes_ago)
        await cron.state_backend.append_record(
            "runs/j",
            {
                "outcome": "success",
                "exit_code": 0,
                # started_at is the knob, not "duration":
                # _job_run_info_from_dict never reads the record's duration
                # key, and JobRunInfo.duration is recomputed in
                # __post_init__ from finished_at - started_at.
                "started_at": (
                    finished - datetime.timedelta(seconds=duration)
                ).isoformat(),
                "finished_at": finished.isoformat(),
                "fail_reason": None,
            },
        )

    await put(30, 10.0)  # newer, appended FIRST
    await put(90, 99.0)  # older, appended SECOND
    resp = await cron._web_job_trends(_FakeRequest("j"))
    body = json.loads(resp.body)
    assert body["source"] == "durable"
    assert body["windows"]["all"]["last_duration"] == 10.0
    assert body["windows"]["24h"]["last_duration"] == 10.0
    # only the "last" selection moved: the window membership and the
    # aggregate over it are unchanged
    assert body["windows"]["24h"]["total"] == 2
    assert body["windows"]["all"]["avg_duration"] == pytest.approx(54.5)


async def test_trends_single_pass_matches_filter_per_window(
    monkeypatch, stateful_cron
):
    """The one-pass window bucketing equals the old filter-per-window math.

    Crafted history spanning every TREND_WINDOWS bucket, with a record
    sitting exactly ON each window edge (the inclusive `<= seconds` rule
    must keep it in that window) and one just past it, appended OUT of
    finished_at order (fire-and-forget persistence and shared-mount merges
    do not guarantee time order in the ledger).  The payload's windows must
    match a reference computed with the original per-window filter over the
    same rehydrated infos, field for field.  The last_* fields are no longer
    order-sensitive (they fold by finished_at); the sibling above covers
    that, and this one covers window membership and the aggregates.
    """
    from cronstable.cron import (
        TREND_WINDOWS,
        _job_run_info_from_dict,
        _run_stats,
    )

    cron = await stateful_cron(_RETRY_JOB)
    cron.web_config = {}
    now = _now_utc()
    # freeze the module seam so "exactly at the edge" stays exact when
    # the builder computes ages
    monkeypatch.setattr("cronstable.cron.get_now", lambda tz: now)

    async def put(seconds_ago, outcome, duration):
        finished = now - datetime.timedelta(seconds=seconds_ago)
        await cron.state_backend.append_record(
            "runs/j",
            {
                "outcome": outcome,
                "exit_code": 0 if outcome == "success" else 1,
                "started_at": (
                    finished - datetime.timedelta(seconds=duration)
                ).isoformat(),
                "finished_at": finished.isoformat(),
                "duration": duration,
                "fail_reason": None,
            },
        )

    # (seconds_ago, outcome): each window edge exactly, each edge just
    # missed, plus interior points; scrambled so append order differs
    # from time order. Distinct durations make last_duration/avg detect
    # any membership or ordering drift.
    history = [
        (86400, "success"),  # exactly the 24h edge
        (60, "success"),  # interior 1h
        (2592001, "failure"),  # just past 30d: "all" only
        (3600, "success"),  # exactly the 1h edge
        (604801, "failure"),  # just past 7d
        (3601, "failure"),  # just past 1h
        (2592000, "success"),  # exactly the 30d edge
        (86401, "failure"),  # just past 24h
        (604800, "success"),  # exactly the 7d edge
    ]
    for i, (seconds_ago, outcome) in enumerate(history):
        await put(seconds_ago, outcome, duration=float(i + 1))
    # a poison record is skipped by the parse, not counted anywhere
    await cron.state_backend.append_record(
        "runs/j", {"finished_at": "not-a-date"}
    )

    payload = await cron.job_trends_payload("j")
    assert payload is not None
    assert payload["source"] == "durable"

    # reference: the original filter-per-window semantics over the same
    # rehydrated, append-ordered infos
    recs = await cron.state_backend.list_records(
        "runs/j", limit=5000, newest_first=True
    )
    recs.reverse()
    infos = [
        info
        for info in (_job_run_info_from_dict(rec) for rec in recs)
        if info is not None
    ]
    expected = {
        label: _run_stats(
            [
                info
                for info in infos
                if (now - info.finished_at).total_seconds() <= seconds
            ]
        )
        for label, seconds in TREND_WINDOWS
    }
    expected["all"] = _run_stats(infos)
    assert payload["windows"] == expected
    # and the inclusive edges landed where the old code put them
    totals = {
        label: payload["windows"][label]["total"]
        for label in ("1h", "24h", "7d", "30d", "all")
    }
    assert totals == {"1h": 2, "24h": 4, "7d": 6, "30d": 8, "all": 9}


async def test_trends_cancellation_propagates(tmp_path):
    # cancellation is not a store failure: it must re-raise, never degrade
    # to the in-memory history
    cron = await _stateful_cron(tmp_path, _RETRY_JOB)
    try:

        async def _cancelled(*_a, **_k):
            raise asyncio.CancelledError

        cron.state_backend.list_records = _cancelled  # type: ignore[method-assign]
        with pytest.raises(asyncio.CancelledError):
            await cron.job_trends_payload("j")
    finally:
        cron.state_backend = None


async def test_trends_degrades_to_memory_and_404s(tmp_path):
    cron = await _stateful_cron(tmp_path, _RETRY_JOB)
    cron.web_config = {}
    try:

        async def _boom(*_a, **_k):
            raise OSError("store down")

        cron.state_backend.list_records = _boom  # type: ignore[method-assign]
        cron._record_run("j", _info(second=1, outcome="success"))
        resp = await cron._web_job_trends(_FakeRequest("j"))
        body = json.loads(resp.body)
        assert body["source"] == "memory"
        assert body["windows"]["all"]["total"] == 1
        with pytest.raises(web.HTTPNotFound):
            await cron._web_job_trends(_FakeRequest("nope"))
    finally:
        cron.state_backend = None


# --- onStoreUnavailable and the depends-on-past gate -----------------------


async def test_depends_on_past_fail_closed_on_store_error(tmp_path):
    cron = await _stateful_cron(
        tmp_path, _DEP_JOB, extra_state="  onStoreUnavailable: fail-closed\n"
    )
    try:
        assert cron._state_on_unavailable == "fail-closed"

        async def _boom(*_a, **_k):
            raise OSError("store down")

        cron.state_backend.list_records = _boom  # type: ignore[method-assign]
        assert not await cron._depends_on_past_ok(cron.cron_jobs["d"])
        # degrade decides from the (empty) memory instead: allow
        cron._state_on_unavailable = "degrade"
        assert await cron._depends_on_past_ok(cron.cron_jobs["d"])
    finally:
        cron.state_backend = None


async def test_depends_on_past_fail_closed_store_down(tmp_path):
    cron = Cron(None, config_yaml=_DEP_JOB)
    cron._state_configured = True
    cron._state_on_unavailable = "fail-closed"
    assert not await cron._depends_on_past_ok(cron.cron_jobs["d"])
    cron._state_on_unavailable = "degrade"
    assert await cron._depends_on_past_ok(cron.cron_jobs["d"])


# --- manifests, GC keep-set, dropped-write accounting ----------------------


async def test_state_periodic_writes_manifest(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    cron._state_periodic()
    await _drain_state_writes(cron)
    rec = await _newest(cron, cron._manifest_stream())
    assert rec is not None
    assert rec["jobs"] == ["j"]
    assert rec["host"] == cron._state_host
    assert rec["jobSetId"].startswith("v1:")
    # not due again immediately
    before = cron._manifest_next
    cron._state_periodic()
    assert cron._manifest_next == before


_PAUSE_GC_JOBS = """
jobs:
  - name: alive
    command: ls
    schedule: "0 0 * * *"
  - name: dead
    command: ls
    schedule: "0 0 * * *"
  - name: held
    command: ls
    schedule: "0 0 * * *"
"""


async def test_collect_state_garbage_reclaims_dead_pause_streams(
    tmp_path, monkeypatch
):
    # A job paused then resumed keeps a paused/<job> stream that the
    # per-minute refresh re-reads forever just to conclude "not paused". GC
    # reclaims the dead stream (grace-gated) while leaving a live pause alone,
    # so the steady-state refresh only reads streams with an active pause.
    import cronstable.state as state_mod

    cron = await _stateful_cron(tmp_path, _PAUSE_GC_JOBS)
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        # a resumed (dead) pause stream for a configured job, written long
        # enough ago that its newest record is older than the grace window.
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        await backend.append_record(
            "paused/dead",
            {
                "kind": "resumed",
                "by": "op",
                "channel": "cli",
                "at": (
                    _now_utc() - datetime.timedelta(seconds=7200)
                ).isoformat(),
                "host": "h",
            },
        )
        # a job paused on THIS node whose durable stream still tops out at an
        # OLD resume (the pause write not yet landed): the local-pause guard
        # must keep it even though the durable record reads as dead.
        await backend.append_record(
            "paused/held",
            {
                "kind": "resumed",
                "by": "op",
                "channel": "cli",
                "at": (
                    _now_utc() - datetime.timedelta(seconds=7200)
                ).isoformat(),
                "host": "h",
            },
        )
        monkeypatch.undo()
        cron._paused["held"] = PauseInfo(
            since=_now_utc(),
            until=_now_utc() + datetime.timedelta(hours=1),
            note="",
            by="op",
            channel="cli",
        )
        # a live pause on another configured job -> must be kept.
        await backend.append_record(
            "paused/alive",
            {
                "kind": "paused",
                "since": _now_utc().isoformat(),
                "until": (
                    _now_utc() + datetime.timedelta(hours=1)
                ).isoformat(),
                "note": "",
                "by": "op",
                "channel": "cli",
                "at": _now_utc().isoformat(),
                "host": "h",
            },
        )
        # this node's own manifest, old enough to satisfy the depth guard so
        # GC actually proceeds (see the sibling test above).
        await backend.append_record(
            cron._manifest_stream(),
            {
                "jobSetId": "v1:self",
                "host": cron._state_host,
                "jobs": [],
                "at": (
                    _now_utc() - datetime.timedelta(seconds=7200)
                ).isoformat(),
            },
        )
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        # the dead resumed stream is reclaimed; the live pause and the
        # locally-held job (stale durable record notwithstanding) survive.
        assert await backend.list_records("paused/dead") == []
        assert len(await backend.list_records("paused/alive")) == 1
        assert len(await backend.list_records("paused/held")) == 1
    finally:
        await _stop_state(cron)


async def test_collect_state_garbage_keeps_manifested_jobs(
    tmp_path, monkeypatch
):
    import cronstable.state as state_mod

    cron = await _stateful_cron(tmp_path, _RETRY_JOB)
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        # records whose stream must die (old + unreferenced) vs survive
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        await backend.append_record("runs/orphan", {"finished_at": "x"})
        await backend.append_record("runs/manifested", {"finished_at": "x"})
        await backend.append_record("runs/j", {"finished_at": "x"})
        monkeypatch.undo()
        # an OLD manifest satisfying the history-depth guard (the manifest
        # window must span the grace before anything may be deleted) ...
        # manifests are per-host streams under "manifests/<host>".
        await backend.append_record(
            "manifests/old-host",
            {
                "jobSetId": "v1:old",
                "host": "old-host",
                "jobs": [],
                "at": (
                    _now_utc() - datetime.timedelta(seconds=7200)
                ).isoformat(),
            },
        )
        # ... and a recent manifest from "another node" claiming 'manifested'
        await backend.append_record(
            "manifests/other-host",
            {
                "jobSetId": "v1:other",
                "host": "other-host",
                "jobs": ["manifested"],
                "at": _now_utc().isoformat(),
            },
        )
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        streams = {
            "runs/orphan": await backend.list_records("runs/orphan"),
            "runs/manifested": await backend.list_records("runs/manifested"),
            "runs/j": await backend.list_records("runs/j"),
        }
        assert streams["runs/orphan"] == []
        assert len(streams["runs/manifested"]) == 1  # manifest kept it
        assert len(streams["runs/j"]) == 1  # loaded config kept it
    finally:
        await _stop_state(cron)


async def test_manifest_per_host_streams_survive_large_fleet(
    tmp_path, monkeypatch
):
    # Regression test: every node used to write to ONE shared, count-pruned
    # manifest stream, so a large fleet's write volume pushed the retained
    # history's oldest record younger than gcGraceSeconds and automatic GC
    # deferred FOREVER (removed jobs' streams then grew without bound).
    # Per-host streams (manifests/<host>) mean one host's own retained span
    # never shrinks no matter how many OTHER hosts join the fleet.
    import cronstable.state as state_mod

    cron = await _stateful_cron(tmp_path, _RETRY_JOB)
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        await backend.append_record("runs/orphan", {"finished_at": "x"})
        monkeypatch.undo()
        # this node's own manifest satisfies the history-depth guard.
        await backend.append_record(
            cron._manifest_stream(),
            {
                "jobSetId": "v1:self",
                "host": cron._state_host,
                "jobs": [],
                "at": (
                    _now_utc() - datetime.timedelta(seconds=7200)
                ).isoformat(),
            },
        )
        # a "fleet" of 50 OTHER hosts, each writing its OWN fresh manifest --
        # exactly the write-volume scenario that starved the old shared
        # stream's retained history once the fleet grew past a few nodes.
        for i in range(50):
            await backend.append_record(
                "manifests/other-{}".format(i),
                {
                    "jobSetId": "v1:other",
                    "host": "other-{}".format(i),
                    "jobs": [],
                    "at": _now_utc().isoformat(),
                },
            )
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        # GC proceeded rather than deferring: the orphan stream is gone.
        assert await backend.list_records("runs/orphan") == []
    finally:
        await _stop_state(cron)


async def test_list_stream_names_finds_prefix_members_only(stateful_cron):
    cron = await stateful_cron(_RETRY_JOB)
    backend = cron.state_backend
    await backend.append_record("manifests/a", {"x": 1})
    await backend.append_record("manifests/b", {"x": 1})
    await backend.append_record("runs/unrelated", {"x": 1})
    names = await backend.list_stream_names("manifests/")
    assert set(names) == {"manifests/a", "manifests/b"}


async def test_dropped_writes_counted_and_rendered(tmp_path):
    cron = await _stateful_cron(tmp_path, _RETRY_JOB)
    try:

        async def _boom(*_a, **_k):
            raise OSError("store down")

        cron.state_backend.append_record = _boom  # type: ignore[method-assign]
        cron._record_run("j", _info(second=1, outcome="failure"))
        await _drain_state_writes(cron)
        assert cron.metrics._state_dropped.get("run-record") == 1
        text = cron.metrics.render(cron)
        assert (
            'cronstable_state_dropped_writes_total{kind="run-record"} 1'
            in text
        )
    finally:
        cron.state_backend = None


async def test_state_metric_families_rendered(stateful_cron):
    from tests.test_prometheus import sample_value

    cron = await stateful_cron(_RETRY_JOB)
    cron._record_run("j", _info(second=1, outcome="success"))
    await _drain_state_writes(cron)
    text = cron.metrics.render(cron)
    assert (
        sample_value(text, "cronstable_state_ops_total", op="append") >= 1
    )
    assert (
        sample_value(text, "cronstable_state_op_errors_total", op="append")
        == 0
    )
    assert (
        sample_value(
            text, "cronstable_state_op_seconds_total", op="append"
        )
        is not None
    )
    assert (
        sample_value(
            text,
            "cronstable_state_info",
            backend="filesystem",
            topology="single-node",
        )
        == 1
    )
    # scrape survives a stats() blow-up (degrade, never 500)
    cron.state_backend.stats = _raise_runtime  # type: ignore[method-assign]
    text = cron.metrics.render(cron)
    assert "cronstable_state_ops_total" not in text
    assert (
        sample_value(
            text,
            "cronstable_job_runs_total",
            **{"job_name": "j", "status": "success"},
        )
        == 1
    )


def _raise_runtime():
    raise RuntimeError("boom")


# --- durable runtime pause/resume (paused/<job> stream) --------------------

_PAUSE_JOB = """
jobs:
  - name: p
    command: ls
    schedule: "* * * * *"
"""

_PAUSE_CATCHUP_JOB = """
jobs:
  - name: p
    command: ls
    schedule: "* * * * *"
    onMissed: run-all
"""


async def test_pause_record_written_and_survives_restart(stateful_cron):
    cron = await stateful_cron(_PAUSE_JOB)
    await cron.pause_job_by_name(
        "p", duration=3600, note="maint", by="parker", channel="api"
    )
    await _drain_state_writes(cron)
    rec = await _newest(cron, "paused/p")
    assert rec is not None
    assert rec["kind"] == "paused"
    assert rec["note"] == "maint"
    assert rec["by"] == "parker"
    assert rec["channel"] == "api"
    assert rec["host"] == cron._state_host
    until = datetime.datetime.fromisoformat(rec["until"])
    since = datetime.datetime.fromisoformat(rec["since"])
    assert (until - since).total_seconds() == 3600
    await _stop_state(cron)

    # a fresh process over the same store: the pause is rehydrated and the
    # fire gate honours it end to end (skip row, no launch).
    cron2 = await stateful_cron(_PAUSE_JOB)
    live = cron2._pause_active("p")
    assert live is not None
    assert live.note == "maint"
    launched = []

    async def fake(job, *, with_retries=True):
        launched.append(job.name)
        return True

    cron2.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron2.launch_scheduled_job(cron2.cron_jobs["p"])
    assert launched == []
    assert cron2.last_run["p"].outcome == "skipped"
    assert cron2.last_run["p"].skip_reason == "paused"


async def test_resume_record_clears_pause_on_restart(stateful_cron):
    cron = await stateful_cron(_PAUSE_JOB)
    await cron.pause_job_by_name("p", duration=3600)
    await cron.resume_job_by_name("p", by="parker")
    await _drain_state_writes(cron)
    # the per-job write chain keeps newest-record-wins honest: the
    # resume lands ON TOP of the pause it revokes, never inverted.
    rec = await _newest(cron, "paused/p")
    assert rec is not None
    assert rec["kind"] == "resumed"
    assert rec["by"] == "parker"
    await _stop_state(cron)

    cron2 = await stateful_cron(_PAUSE_JOB)
    assert cron2._pause_active("p") is None


async def test_expired_durable_pause_not_rehydrated(stateful_cron):
    cron = await stateful_cron(_PAUSE_JOB)
    past = _now_utc() - datetime.timedelta(seconds=60)
    await cron.state_backend.append_record(
        "paused/p",
        {
            "kind": "paused",
            "since": (past - datetime.timedelta(seconds=60)).isoformat(),
            "until": past.isoformat(),
            "note": "",
            "by": "parker",
            "channel": "api",
            "at": past.isoformat(),
            "host": "elsewhere",
        },
    )
    await _stop_state(cron)

    cron2 = await stateful_cron(_PAUSE_JOB)
    # skip-expired at rehydrate: the window ended while nobody ran
    assert cron2._pause_active("p") is None
    assert "p" not in cron2._paused


async def test_pause_window_excuses_only_the_slots_inside_it(stateful_cron):
    # the daemon was DOWN across an (expired) pause window: slots inside
    # the window are never owed, slots after its end are owed as normal.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await cron.state_backend.append_record(
        "runs/p",
        {
            "outcome": "success",
            "exit_code": 0,
            "started_at": None,
            "finished_at": "2026-07-01T10:00:00+00:00",
            "duration": None,
            "fail_reason": None,
        },
    )
    now = datetime.datetime(2026, 7, 1, 10, 10, 30, tzinfo=_UTC)
    job = cron.cron_jobs["p"]
    # without a pause record: every slot since the watermark is owed
    count, _, _ = await cron._missed_occurrences(job, now)
    assert count == 10
    await cron.state_backend.append_record(
        "paused/p",
        {
            "kind": "paused",
            "since": "2026-07-01T10:00:30+00:00",
            "until": "2026-07-01T10:05:00+00:00",
            "note": "",
            "by": "parker",
            "channel": "api",
            "at": "2026-07-01T10:00:30+00:00",
            "host": "elsewhere",
        },
    )
    # 10:01..10:04 fall inside [since, until) and are excused; 10:05
    # lands exactly on `until`, where _pause_active already reports the
    # job as unpaused, so it is owed like 10:06..10:10.
    count, _, _ = await cron._missed_occurrences(job, now)
    assert count == 6


async def test_pause_window_leaves_the_pre_pause_backlog_owed(stateful_cron):
    # the pause began AFTER the daemon went down (a peer paused the job
    # while this node was off): the slots that came due before the operator
    # paused are genuine downtime and stay owed. A floor at `until` erased
    # all of them.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await cron.state_backend.append_record(
        "runs/p",
        {
            "outcome": "success",
            "exit_code": 0,
            "started_at": None,
            "finished_at": "2026-07-01T10:00:00+00:00",
            "duration": None,
            "fail_reason": None,
        },
    )
    await cron.state_backend.append_record(
        "paused/p",
        {
            "kind": "paused",
            "since": "2026-07-01T10:05:30+00:00",
            "until": "2026-07-01T10:08:00+00:00",
            "note": "",
            "by": "parker",
            "channel": "api",
            "at": "2026-07-01T10:05:30+00:00",
            "host": "elsewhere",
        },
    )
    now = datetime.datetime(2026, 7, 1, 10, 10, 30, tzinfo=_UTC)
    job = cron.cron_jobs["p"]
    # 10:01..10:05 predate the window, 10:06 and 10:07 are inside it,
    # 10:08..10:10 are at/after its end: 8 owed, 2 excused.
    count, _, _ = await cron._missed_occurrences(job, now)
    assert count == 8


async def test_pause_window_does_not_erase_an_open_checkpoint_backlog(
    stateful_cron
):
    # an open catch-up checkpoint deliberately hoists the window back to an
    # older watermark; the pause excusal must not clamp that hoist away.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await cron.state_backend.append_record(
        "runs/p",
        {
            "outcome": "success",
            "exit_code": 0,
            "started_at": None,
            "finished_at": "2026-07-01T10:07:00+00:00",
            "duration": None,
            "fail_reason": None,
        },
    )
    await cron._checkpoint_catchup(
        "p", "open", "2026-07-01T10:00:00+00:00"
    )
    await cron.state_backend.append_record(
        "paused/p",
        {
            "kind": "paused",
            "since": "2026-07-01T10:05:30+00:00",
            "until": "2026-07-01T10:08:00+00:00",
            "note": "",
            "by": "parker",
            "channel": "api",
            "at": "2026-07-01T10:05:30+00:00",
            "host": "elsewhere",
        },
    )
    now = datetime.datetime(2026, 7, 1, 10, 10, 30, tzinfo=_UTC)
    count, watermark, _ = await cron._missed_occurrences(
        cron.cron_jobs["p"], now
    )
    assert watermark == "2026-07-01T10:00:00+00:00"
    assert count == 8


async def test_catch_up_defers_a_paused_job_and_backfills_on_resume(
    stateful_cron
):
    # a pause taken after the downtime must not forfeit the backlog: the
    # evaluation stays unresolved while the pause is live, then replays
    # every owed pre-pause slot once it lifts.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await cron.state_backend.append_record(
        "runs/p",
        {
            "outcome": "success",
            "exit_code": 0,
            "started_at": None,
            "finished_at": "2026-07-01T10:00:00+00:00",
            "duration": None,
            "fail_reason": None,
        },
    )
    backfills = []

    async def _fake_backfill(job, count, offset, now):
        backfills.append((job.name, count))

    cron._run_catch_up = _fake_backfill  # type: ignore[method-assign]
    # the pause is taken now, i.e. long after the owed slots came due
    await cron.pause_job_by_name("p", duration=3600)
    await _drain_state_writes(cron)
    now = datetime.datetime(2026, 7, 1, 10, 10, 30, tzinfo=_UTC)

    await cron._catch_up(now)
    assert cron._caught_up is False  # deferred, not latched
    assert "p" not in cron._catchup_done
    assert backfills == []

    await cron.resume_job_by_name("p")
    await _drain_state_writes(cron)
    cron._catchup_next_retry = 0.0
    await cron._catch_up(now)
    await asyncio.sleep(0)  # let the backfill task run
    assert cron._caught_up is True
    assert backfills == [("p", 10)]


async def _seed_real_run(cron, when):
    # a real run carries `ranAt` (JobRunInfo.to_dict); a skip row never does.
    await cron.state_backend.append_record(
        "runs/p",
        {
            "outcome": "success",
            "exit_code": 0,
            "started_at": None,
            "finished_at": when,
            "duration": None,
            "fail_reason": None,
            "ranAt": when,
        },
    )


async def _seed_supplied_run(cron, when):
    # the row of a manual start that supplied run parameter values: the run
    # is outside the retry ladder, so its instant is under `suppliedRanAt`
    # and never under `ranAt` (JobRunInfo.to_dict).
    await cron.state_backend.append_record(
        "runs/p",
        {
            "outcome": "success",
            "exit_code": 0,
            "started_at": None,
            "finished_at": when,
            "duration": None,
            "fail_reason": None,
            "suppliedParams": True,
            "suppliedRanAt": when,
        },
    )


async def _seed_held_slot(cron, when):
    # the synthetic row launch_scheduled_job writes for a slot held by a live
    # pause: no `ranAt`, but a `finished_at` that advances durable_last_run_at.
    await cron.state_backend.append_record(
        "runs/p",
        {
            "outcome": "skipped",
            "exit_code": None,
            "started_at": None,
            "finished_at": when,
            "duration": None,
            "fail_reason": None,
            "skip_reason": "paused",
        },
    )


async def _seed_pause_window(cron, since, until):
    await cron.state_backend.append_record(
        "paused/p",
        {
            "kind": "paused",
            "since": since,
            "until": until,
            "note": "",
            "by": "parker",
            "channel": "api",
            "at": since,
            "host": "elsewhere",
        },
    )


def _make_pause_live(cron):
    # a live in-memory pause so _pause_active (wall-clock) routes the catch-up
    # evaluation into the deferral branch, independent of the FIXED durable
    # window the store carries for the excusal walk.
    real_now = _now_utc()
    cron._paused["p"] = PauseInfo(
        since=real_now,
        until=real_now + datetime.timedelta(hours=1),
        note="",
        by="parker",
        channel="api",
    )


@pytest.mark.parametrize("n_held", [0, 1, 10])
async def test_catch_up_pins_backlog_against_held_slot_rows(
    n_held, stateful_cron
):
    # #37 residual: while a job is paused every held slot writes a synthetic
    # "skipped" ledger row whose finished_at advances durable_last_run_at (the
    # watermark _missed_occurrences reads). Merely deferring the evaluation is
    # not enough: by the time the pause lifts the derived watermark has walked
    # past _catchup_reference and the pre-pause backlog reads as nothing owed,
    # forfeited forever. The deferral must PIN the pre-pause watermark (an open
    # checkpoint at the last real run, which is skip-blind) so the backlog
    # survives however many held rows land. AT (1) and ACROSS (10) the
    # one-held-row boundary the owed count must stay 9.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await _seed_real_run(cron, "2026-07-01T10:00:00+00:00")
    # since=10:10 == the reference below, so 10:01..10:09 predate the pause
    # (owed) and only 10:10 is inside the window (excused): 9 owed.
    await _seed_pause_window(
        cron, "2026-07-01T10:10:00+00:00", "2026-07-01T10:20:00+00:00"
    )
    _make_pause_live(cron)
    backfills = []

    async def _fake_backfill(job, count, offset, now):
        backfills.append((job.name, count))

    cron._run_catch_up = _fake_backfill  # type: ignore[method-assign]
    ref = datetime.datetime(2026, 7, 1, 10, 10, 0, tzinfo=_UTC)

    # first pass: paused, so defer AND pin the pre-pause watermark.
    await cron._catch_up(ref)
    assert cron._caught_up is False
    assert backfills == []
    assert (
        await cron._pending_catchup_watermark("p")
        == "2026-07-01T10:00:00+00:00"
    )

    # the held slots fire while paused, advancing durable_last_run_at.
    for i in range(n_held):
        await _seed_held_slot(
            cron,
            datetime.datetime(
                2026, 7, 1, 10, 11 + i, 0, tzinfo=_UTC
            ).isoformat(),
        )
    # the window expires: the durable record stays 'paused', only memory
    # clears (the reader-enforced auto-expiry _pause_active applies).
    del cron._paused["p"]

    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    await asyncio.sleep(0)  # let the backfill task run
    assert cron._caught_up is True
    assert backfills == [("p", 9)]


@pytest.mark.parametrize("n_held", [0, 1, 5])
async def test_catch_up_pins_partial_window_backlog_against_held_rows(
    n_held, stateful_cron
):
    # #9 residual boundary: the pause window does NOT cover _catchup_reference
    # (the operator paused mid-downtime), so only part of the backlog is
    # excused and the rest stays owed. A single held-slot skip row still
    # advances the derived watermark past the reference and forfeits the owed
    # part unless the pre-pause watermark is pinned. AT (1) and ACROSS (5) the
    # one-held-row boundary the owed count must stay 5.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await _seed_real_run(cron, "2026-07-01T10:00:00+00:00")
    # since=10:05:30 < reference 10:10:30: 10:01..10:05 predate the pause
    # (owed), 10:06..10:10 fall inside the window (excused): 5 owed.
    await _seed_pause_window(
        cron, "2026-07-01T10:05:30+00:00", "2026-07-01T10:20:00+00:00"
    )
    _make_pause_live(cron)
    backfills = []

    async def _fake_backfill(job, count, offset, now):
        backfills.append((job.name, count))

    cron._run_catch_up = _fake_backfill  # type: ignore[method-assign]
    ref = datetime.datetime(2026, 7, 1, 10, 10, 30, tzinfo=_UTC)

    await cron._catch_up(ref)
    assert cron._caught_up is False
    assert backfills == []
    assert (
        await cron._pending_catchup_watermark("p")
        == "2026-07-01T10:00:00+00:00"
    )

    for i in range(n_held):
        await _seed_held_slot(
            cron,
            datetime.datetime(
                2026, 7, 1, 10, 11 + i, 0, tzinfo=_UTC
            ).isoformat(),
        )
    del cron._paused["p"]

    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    await asyncio.sleep(0)
    assert cron._caught_up is True
    assert backfills == [("p", 5)]


async def test_catch_up_pins_backlog_at_a_run_with_supplied_values(
    stateful_cron,
):
    # The pre-pause pin opens at the last run of any kind. The ledger row of
    # a manual start that supplied run parameter values carries no `ranAt`,
    # which keeps it out of the retry ladder's superseded-by-run guards, and
    # catch-up still counts the run. The slots before it are covered, so the
    # pin opens at 10:03.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await _seed_real_run(cron, "2026-07-01T10:00:00+00:00")
    await _seed_supplied_run(cron, "2026-07-01T10:03:00+00:00")
    _make_pause_live(cron)
    await cron._catch_up(datetime.datetime(2026, 7, 1, 10, 10, 0, tzinfo=_UTC))
    assert cron._caught_up is False
    assert (
        await cron._pending_catchup_watermark("p")
        == "2026-07-01T10:03:00+00:00"
    )


@pytest.mark.parametrize("n_held", [0, 1, 5])
async def test_missed_occurrences_backstops_an_unpinned_pause_window(
    n_held, stateful_cron
):
    # #9 residual: a pause whose whole lifetime slipped between two startup
    # catch-up passes is never pinned by _evaluate_catch_up (its pause branch
    # only fires for a LIVE pause it reaches). With no pin, held-slot skip
    # rows advance durable_last_run_at past the pre-pause backlog and
    # _missed_occurrences forfeits it. The read-time backstop must fall back
    # to the skip-blind durable_last_completed_at when a durable pause window
    # exists and it is older. Here NO in-memory pause is ever set (never
    # _make_pause_live), so nothing pins the checkpoint; only the backstop can
    # save the backlog. AT (1) and ACROSS (5) the one-held-row boundary the
    # owed count must stay 11; n_held=0 is the control (no skip row advanced
    # the watermark, so nothing is forfeited either way).
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await _seed_real_run(cron, "2026-07-01T10:00:00+00:00")
    # window [10:05:30, 10:20): 10:01..10:05 predate it (owed),
    # 10:06..10:19 fall inside (excused), 10:20..10:25 follow it (owed).
    await _seed_pause_window(
        cron, "2026-07-01T10:05:30+00:00", "2026-07-01T10:20:00+00:00"
    )
    # the held slots fired while paused; the pause has since expired from
    # memory unpinned (the pin never ran because it was never live here).
    for i in range(n_held):
        await _seed_held_slot(
            cron,
            datetime.datetime(
                2026, 7, 1, 10, 6 + i, 0, tzinfo=_UTC
            ).isoformat(),
        )
    assert await cron._pending_catchup_watermark("p") is None
    ref = datetime.datetime(2026, 7, 1, 10, 25, 0, tzinfo=_UTC)
    count, watermark, _ = await cron._missed_occurrences(
        cron.cron_jobs["p"], ref
    )
    assert count == 11  # 5 pre-pause + 6 post-window: backlog preserved
    assert watermark == "2026-07-01T10:00:00+00:00"


async def test_missed_occurrences_backstop_counts_a_run_with_supplied_values(
    stateful_cron,
):
    # The backstop falls back to the last run of any kind. A manual start
    # that supplied run parameter values is a run like any other to catch-up
    # (only the retry ladder's guards leave it out), so the fallback
    # watermark is its instant, and catch-up owes none of the slots before
    # it.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await _seed_real_run(cron, "2026-07-01T10:00:00+00:00")
    await _seed_supplied_run(cron, "2026-07-01T10:03:00+00:00")
    # window [10:05:30, 10:20): 10:04 and 10:05 predate it (owed),
    # 10:06..10:19 fall inside (excused), 10:20..10:25 follow it (owed).
    await _seed_pause_window(
        cron, "2026-07-01T10:05:30+00:00", "2026-07-01T10:20:00+00:00"
    )
    for i in range(5):
        await _seed_held_slot(
            cron,
            datetime.datetime(
                2026, 7, 1, 10, 6 + i, 0, tzinfo=_UTC
            ).isoformat(),
        )
    ref = datetime.datetime(2026, 7, 1, 10, 25, 0, tzinfo=_UTC)
    count, watermark, _ = await cron._missed_occurrences(
        cron.cron_jobs["p"], ref
    )
    assert count == 8  # 2 pre-pause + 6 post-window
    assert watermark == "2026-07-01T10:03:00+00:00"


_HOURLY_CATCHUP_JOB = """
jobs:
  - name: p
    command: ls
    schedule: "0 * * * *"
    onMissed: run-all
"""

_DAILY_RUN_ONCE_JOB = """
jobs:
  - name: p
    command: ls
    schedule: "0 3 * * *"
    onMissed: run-once
"""


@pytest.mark.parametrize(
    "yaml, last_run, window, ref, later_runs, ref2",
    [
        pytest.param(
            _HOURLY_CATCHUP_JOB,
            "2026-07-01T09:00:00+00:00",
            ("2026-07-01T09:30:00+00:00", "2026-07-01T10:30:00+00:00"),
            datetime.datetime(2026, 7, 1, 9, 45, 0, tzinfo=_UTC),
            ["2026-07-01T%02d:00:00+00:00" % h for h in range(11, 24)]
            + ["2026-07-02T%02d:00:00+00:00" % h for h in range(6)],
            datetime.datetime(2026, 7, 2, 5, 10, 0, tzinfo=_UTC),
            id="hourly-run-all",
        ),
        pytest.param(
            _DAILY_RUN_ONCE_JOB,
            "2026-07-01T03:00:00+00:00",
            ("2026-07-01T10:00:00+00:00", "2026-07-01T12:00:00+00:00"),
            datetime.datetime(2026, 7, 1, 10, 30, 0, tzinfo=_UTC),
            ["2026-07-%02dT03:00:00+00:00" % d for d in range(2, 5)],
            datetime.datetime(2026, 7, 4, 15, 0, 0, tzinfo=_UTC),
            id="daily-run-once",
        ),
    ],
)
async def test_nothing_owed_after_a_pause_closes_the_pin_across_restarts(
    yaml, last_run, window, ref, later_runs, ref2, stateful_cron
):
    # A job paused at boot pins its pre-pause watermark under an open
    # checkpoint. When the pause lifts with nothing owed the evaluation must
    # CLOSE that pin: left newest in catchup/p, the next boot would hoist
    # the watermark back to it and count the ordinary runs since as missed
    # (one spurious run under run-once, one per slot under run-all).
    cron = await stateful_cron(yaml)
    await _seed_real_run(cron, last_run)
    await _seed_pause_window(cron, *window)
    _make_pause_live(cron)
    backfills = []

    async def _fake_backfill(job, count, offset, now):
        backfills.append((job.name, count))

    cron._run_catch_up = _fake_backfill  # type: ignore[method-assign]
    await cron._catch_up(ref)  # boot mid-pause: deferred and pinned
    assert cron._caught_up is False
    assert await cron._pending_catchup_watermark("p") == last_run

    del cron._paused["p"]  # the window expires
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    await asyncio.sleep(0)
    assert cron._caught_up is True
    assert backfills == []
    assert (await _newest(cron, "catchup/p"))["kind"] == "close"
    assert await cron._pending_catchup_watermark("p") is None

    # ordinary runs land, then a fresh process boots over the same store
    for when in later_runs:
        await _seed_real_run(cron, when)
    cron2 = await stateful_cron(yaml)
    cron2._run_catch_up = _fake_backfill  # type: ignore[method-assign]
    await cron2._catch_up(ref2)
    await asyncio.sleep(0)
    assert cron2._caught_up is True
    assert backfills == []


async def test_nothing_owed_boot_without_a_pin_appends_no_checkpoint(
    stateful_cron,
):
    # the close is guarded on an existing pin: a plain boot that owes nothing
    # leaves catchup/p empty rather than appending a record per boot.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await _seed_real_run(cron, "2026-07-01T10:00:00+00:00")
    backfills = []

    async def _fake_backfill(job, count, offset, now):
        backfills.append((job.name, count))

    cron._run_catch_up = _fake_backfill  # type: ignore[method-assign]
    ref = datetime.datetime(2026, 7, 1, 10, 0, 30, tzinfo=_UTC)
    await cron._catch_up(ref)
    assert cron._caught_up is True
    assert backfills == []
    assert await cron.state_backend.list_records("catchup/p") == []


async def _pinned_by_a_lifted_pause(stateful_cron):
    # boot paused with nothing owed pre-pause, so the evaluation pins the
    # pre-pause watermark; the pause then expires with the pin still open.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await _seed_real_run(cron, "2026-07-01T10:00:00+00:00")
    await _seed_pause_window(
        cron, "2026-07-01T10:00:30+00:00", "2026-07-01T10:20:00+00:00"
    )
    _make_pause_live(cron)
    backfills = []

    async def _fake_backfill(job, count, offset, now):
        backfills.append((job.name, count))

    cron._run_catch_up = _fake_backfill  # type: ignore[method-assign]
    ref = datetime.datetime(2026, 7, 1, 10, 0, 30, tzinfo=_UTC)
    await cron._catch_up(ref)
    assert (
        await cron._pending_catchup_watermark("p")
        == "2026-07-01T10:00:00+00:00"
    )
    del cron._paused["p"]
    return cron, ref, backfills


async def test_nothing_owed_defers_when_the_pin_cannot_be_read(stateful_cron):
    # a pin that cannot be read cannot be closed: the job stays pending
    # rather than latching with the pin left open, and the recheck closes it.
    cron, ref, backfills = await _pinned_by_a_lifted_pause(stateful_cron)
    real_read = cron._pending_catchup_watermark
    calls = {"n": 0, "fail_on": 1}  # the walk's read, which the close reuses

    async def _flaky_read(name):
        calls["n"] += 1
        if calls["n"] == calls["fail_on"]:
            _raise_runtime()
        return await real_read(name)

    cron._pending_catchup_watermark = _flaky_read  # type: ignore[method-assign]
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    assert cron._caught_up is False
    assert "p" not in cron._catchup_done
    assert (await _newest(cron, "catchup/p"))["kind"] == "open"

    calls["fail_on"] = 0  # the store recovers
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    await asyncio.sleep(0)
    assert cron._caught_up is True
    assert backfills == []
    assert (await _newest(cron, "catchup/p"))["kind"] == "close"


async def test_nothing_owed_defers_when_the_pin_close_is_dropped(
    stateful_cron,
):
    # a dropped close write leaves the pin open exactly like a failed read:
    # the job stays pending and the recheck retries the close.
    cron, ref, backfills = await _pinned_by_a_lifted_pause(stateful_cron)
    backend = cron.state_backend
    real_append = backend.append_record
    failing = {"catchup": True}

    async def _flaky_append(stream, *a, **k):
        if failing["catchup"] and stream.startswith("catchup/"):
            _raise_runtime()
        return await real_append(stream, *a, **k)

    backend.append_record = _flaky_append  # type: ignore[method-assign]
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    assert cron._caught_up is False
    assert "p" not in cron._catchup_done
    assert (await _newest(cron, "catchup/p"))["kind"] == "open"

    failing["catchup"] = False  # the store recovers
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    await asyncio.sleep(0)
    assert cron._caught_up is True
    assert backfills == []
    assert (await _newest(cron, "catchup/p"))["kind"] == "close"


async def test_nothing_owed_pin_close_reraises_cancelled(stateful_cron):
    # a cancellation inside the pin read is a shutdown and propagates;
    # the will-retry deferral is for store errors only.
    cron = await stateful_cron(_PAUSE_CATCHUP_JOB)
    await _seed_real_run(cron, "2026-07-01T10:00:00+00:00")
    real_read = cron._pending_catchup_watermark
    calls = {"n": 0}

    async def _cancelled_read(name):
        calls["n"] += 1
        if calls["n"] == 1:  # the walk's read, which the close reuses
            raise asyncio.CancelledError()
        return await real_read(name)

    cron._pending_catchup_watermark = _cancelled_read  # type: ignore[method-assign]
    ref = datetime.datetime(2026, 7, 1, 10, 0, 30, tzinfo=_UTC)
    with pytest.raises(asyncio.CancelledError):
        await cron._evaluate_catch_up(ref)


async def test_refresh_picks_up_foreign_pause_and_resume(stateful_cron):
    # cross-node propagation: a pause written by ANY host is honoured here
    # (host is audit info only, unlike retry records), and its revocation
    # propagates the same way.
    cron = await stateful_cron(_PAUSE_JOB)
    until = _now_utc() + datetime.timedelta(seconds=3600)
    await cron.state_backend.append_record(
        "paused/p",
        {
            "kind": "paused",
            "since": _now_utc().isoformat(),
            "until": until.isoformat(),
            "note": "peer",
            "by": "other-node",
            "channel": "api",
            "at": _now_utc().isoformat(),
            "host": "other-host",
        },
    )
    await cron._refresh_pauses_from_store()
    live = cron._pause_active("p")
    assert live is not None
    assert live.by == "other-node"
    await cron.state_backend.append_record(
        "paused/p",
        {
            "kind": "resumed",
            "by": "other-node",
            "channel": "api",
            "at": _now_utc().isoformat(),
            "host": "other-host",
        },
    )
    await cron._refresh_pauses_from_store()
    assert cron._pause_active("p") is None


async def test_refresh_keeps_last_known_state_on_store_error(
    tmp_path, caplog
):
    cron = await _stateful_cron(tmp_path, _PAUSE_JOB)
    try:
        await cron.pause_job_by_name("p", duration=3600)
        await _drain_state_writes(cron)

        async def _boom(*_a, **_k):
            raise OSError("store down")

        cron.state_backend.list_stream_names = _boom  # type: ignore[method-assign]
        await cron._refresh_pauses_from_store()
        # under BOTH degrade and fail-closed: keep last known state + warn
        assert cron._pause_active("p") is not None
        assert any(
            "cannot refresh pause state" in r.getMessage()
            for r in caplog.records
        )
    finally:
        cron.state_backend = None


def _peer_pause_record(until, *, by="other-node"):
    return {
        "kind": "paused",
        "since": _now_utc().isoformat(),
        "until": until.isoformat(),
        "note": "peer",
        "by": by,
        "channel": "api",
        "at": _now_utc().isoformat(),
        "host": "other-host",
    }


def _peer_resume_record(by="other-node"):
    return {
        "kind": "resumed",
        "by": by,
        "channel": "api",
        "at": _now_utc().isoformat(),
        "host": "other-host",
    }


def _gate_pause_read(cron, stream_name):
    """Hold the refresh inside its read of one paused/ stream.

    Returns (entered, release): await `entered` once the refresh is parked
    mid-read, mutate pause state, then set `release`. The snapshot is taken
    BEFORE the wait, so the refresh resumes holding a pre-mutation read,
    which is the window every TOCTOU test below needs.
    """
    real = cron.state_backend.list_records
    entered = asyncio.Event()
    release = asyncio.Event()

    async def gated(stream, **kw):
        recs = await real(stream, **kw)
        if stream == stream_name:
            entered.set()
            await release.wait()
        return recs

    cron.state_backend.list_records = gated  # type: ignore[method-assign]
    return entered, release


async def test_refresh_does_not_clobber_a_pause_taken_during_its_read(
    stateful_cron
):
    # the store's newest record says "not paused"; an operator pause lands
    # AND its durable write completes while the refresh is parked inside
    # that read. The acknowledged pause must survive.
    cron = await stateful_cron(_PAUSE_JOB)
    await cron.state_backend.append_record(
        "paused/p", _peer_resume_record()
    )
    entered, release = _gate_pause_read(cron, "paused/p")
    refresh = asyncio.create_task(cron._refresh_pauses_from_store())
    await entered.wait()
    await cron.pause_job_by_name("p", duration=3600, by="parker")
    # drain it: the write tail entry is deleted by its own done-callback,
    # so a liveness check would find no trace of the pause by now.
    await _drain_state_writes(cron)
    assert "p" not in cron._pause_write_tail
    release.set()
    await refresh
    live = cron._pause_active("p")
    assert live is not None
    assert live.by == "parker"


async def test_refresh_does_not_resurrect_a_pause_resumed_during_its_read(
    stateful_cron
):
    # the mirror case: the store still holds the live `paused` record the
    # operator has just revoked, and the refresh is parked inside that read.
    cron = await stateful_cron(_PAUSE_JOB)
    await cron.pause_job_by_name("p", duration=3600)
    await _drain_state_writes(cron)
    entered, release = _gate_pause_read(cron, "paused/p")
    refresh = asyncio.create_task(cron._refresh_pauses_from_store())
    await entered.wait()
    await cron.resume_job_by_name("p", by="parker")
    await _drain_state_writes(cron)
    assert "p" not in cron._pause_write_tail
    release.set()
    await refresh
    assert cron._pause_active("p") is None


_PAUSE_TWO_JOBS = """
jobs:
  - name: a-job
    command: ls
    schedule: "* * * * *"
  - name: z-job
    command: ls
    schedule: "* * * * *"
"""


async def test_unreadable_pause_stream_does_not_starve_later_jobs(
    tmp_path, caplog
):
    # streams are swept in the store's sorted order, so a stream that fails
    # every pass would starve every job after it forever (this sweep is also
    # the boot rehydrate). Only the failing job keeps its last known state.
    cron = await _stateful_cron(tmp_path, _PAUSE_TWO_JOBS)
    try:
        until = _now_utc() + datetime.timedelta(seconds=3600)
        for name in ("a-job", "z-job"):
            await cron.state_backend.append_record(
                "paused/" + name, _peer_pause_record(until)
            )
        real = cron.state_backend.list_records

        async def flaky(stream, **kw):
            if stream == "paused/a-job":
                raise OSError("stream directory unreadable")
            return await real(stream, **kw)

        cron.state_backend.list_records = flaky  # type: ignore[method-assign]
        await cron._refresh_pauses_from_store()
        assert cron._pause_active("z-job") is not None
        assert cron._pause_active("a-job") is None
        assert any(
            "cannot refresh pause state for a-job" in r.getMessage()
            for r in caplog.records
        )
    finally:
        cron.state_backend = None


async def test_backend_swap_cancels_the_in_flight_pause_refresh(tmp_path):
    # the refresh holds a local binding to the OLD backend across its awaits
    # (and a filesystem store keeps serving reads after stop()), so a pass
    # left running through a swap re-installs the dead store's pauses.
    store_a = tmp_path / "a"
    store_b = tmp_path / "b"
    cron = await _stateful_cron(store_a, _PAUSE_JOB)
    peer = await _stateful_cron(store_b, _PAUSE_JOB)
    try:
        await peer.state_backend.append_record(
            "paused/p", _peer_resume_record()
        )
    finally:
        await _stop_state(peer)
    cfg_b = _state_cfg("state:\n  path: {}\n".format(store_b))
    try:
        await cron.pause_job_by_name("p", duration=3600)
        await _drain_state_writes(cron)
        entered, release = _gate_pause_read(cron, "paused/p")
        cron._pause_periodic()
        stale = cron._pause_refresh_task
        assert stale is not None
        await entered.wait()

        await start_state(cron, cfg_b)
        cancelled = cron._pause_refresh_task is None
        # release before asserting: a pass left parked here would sit out
        # the whole store timeout on the way to teardown.
        release.set()
        await asyncio.gather(stale, return_exceptions=True)
        # the new store says resumed, and the abandoned pass must not undo it
        assert cron._pause_active("p") is None
        assert cancelled
    finally:
        await _stop_state(cron)


async def test_pause_taken_while_the_store_is_down_survives_its_return(
    tmp_path, caplog, stateful_cron
):
    # a configured-but-down store is transient. Dropping the record would
    # leave `resumed` newest in the stream, and the refresh that follows the
    # store's return would silently revoke the operator's pause.
    cron = await stateful_cron(_PAUSE_JOB)
    cfg = _state_cfg("state:\n  path: {}\n".format(tmp_path))
    await cron.pause_job_by_name("p", duration=3600)
    await cron.resume_job_by_name("p")
    await _drain_state_writes(cron)
    assert (await _newest(cron, "paused/p"))["kind"] == "resumed"

    # Stop the backend and job API to simulate removal of the state
    # configuration section.
    await cron._stop_job_api()
    await cron.state_backend.stop()
    cron.state_backend = None
    await cron.pause_job_by_name("p", duration=3600, by="parker")
    assert cron._pause_active("p") is not None
    assert any(
        "holds in memory only" in r.getMessage()
        and r.levelname == "WARNING"
        for r in caplog.records
    )

    await start_state(cron, cfg)
    await _drain_state_writes(cron)
    # the housekeeping pass that follows the store's return must find
    # the operator's pause on top of the stream, not the record it
    # superseded.
    await cron._refresh_pauses_from_store()
    assert cron._pause_active("p") is not None
    rec = await _newest(cron, "paused/p")
    assert rec["kind"] == "paused"
    assert rec["by"] == "parker"


async def test_resume_taken_while_the_store_is_down_survives_its_return(
    tmp_path, stateful_cron
):
    # the mirror case: the live `paused` record must not re-pause a job the
    # operator resumed during the outage.
    cron = await stateful_cron(_PAUSE_JOB)
    cfg = _state_cfg("state:\n  path: {}\n".format(tmp_path))
    await cron.pause_job_by_name("p", duration=3600)
    await _drain_state_writes(cron)

    # Stop the backend and job API to simulate removal of the state
    # configuration section.
    await cron._stop_job_api()
    await cron.state_backend.stop()
    cron.state_backend = None
    await cron.resume_job_by_name("p", by="parker")
    assert cron._pause_active("p") is None

    await start_state(cron, cfg)
    await _drain_state_writes(cron)
    await cron._refresh_pauses_from_store()
    assert cron._pause_active("p") is None
    rec = await _newest(cron, "paused/p")
    assert rec["kind"] == "resumed"
    assert rec["by"] == "parker"


async def test_stateless_pause_holds_in_memory_without_a_warning(caplog):
    # no `state` section: memory-only is the contract, so nothing is
    # buffered for replay and nothing is logged about a store that was
    # never configured.
    cron = Cron(None, config_yaml=_PAUSE_JOB)
    await cron.pause_job_by_name("p", duration=3600)
    assert cron._pause_active("p") is not None
    assert cron._pause_pending_writes == {}
    assert not [r for r in caplog.records if r.levelname == "WARNING"]


async def test_backend_swap_cancels_the_refresh_before_the_teardown_awaits(
    tmp_path,
):
    # cancelling the refresh at the END of the teardown block is too late:
    # backend.stop() and _stop_job_api() both yield (with one keep-alive
    # connection open the latter spans several loop turns), and a pass whose
    # store read resolves in that window runs its whole mutation loop against
    # the store being abandoned. Memory holds no pause here and only store A
    # does, so anything installed came from the dead store; store B has no
    # paused/p stream at all, so its rehydrate never visits the job and the
    # stale window would stick until its own `until` elapsed.
    store_a = tmp_path / "a"
    store_b = tmp_path / "b"
    cron = await _stateful_cron(store_a, _PAUSE_JOB)
    cfg_b = _state_cfg("state:\n  path: {}\n".format(store_b))
    try:
        until = _now_utc() + datetime.timedelta(seconds=3600)
        await cron.state_backend.append_record(
            "paused/p", _peer_pause_record(until)
        )
        entered, release = _gate_pause_read(cron, "paused/p")
        cron._pause_periodic()
        stale = cron._pause_refresh_task
        assert stale is not None
        await entered.wait()

        # stand in for the teardown's own awaits deterministically: release
        # the parked read as the first of them starts, and burn the loop
        # turns the real _stop_job_api would.
        seen = {}
        real_stop = cron.state_backend.stop

        async def yielding_stop():
            seen["task"] = cron._pause_refresh_task
            release.set()
            for _ in range(4):
                await asyncio.sleep(0)
            await real_stop()

        cron.state_backend.stop = yielding_stop  # type: ignore[method-assign]
        await start_state(cron, cfg_b)
        await asyncio.gather(stale, return_exceptions=True)
        assert "p" not in cron._paused
        assert cron._pause_active("p") is None
        # and the ordering that guarantees it
        assert seen["task"] is None
    finally:
        await _stop_state(cron)


async def test_pause_whose_durable_append_fails_is_not_reverted(stateful_cron):
    # the store is UP and the append fails anyway (ENOSPC, EACCES, a
    # transient NFS error). The record it meant to supersede is still newest
    # in the stream, so a dropped write lets the next refresh silently
    # revoke the operator's pause: the same class as the store-down case.
    cron = await stateful_cron(_PAUSE_JOB)
    await cron.pause_job_by_name("p", duration=3600)
    await cron.resume_job_by_name("p")
    await _drain_state_writes(cron)
    assert (await _newest(cron, "paused/p"))["kind"] == "resumed"

    real_append = cron.state_backend.append_record

    async def failing(stream, record, **kw):
        if stream == "paused/p":
            raise OSError("ENOSPC")
        return await real_append(stream, record, **kw)

    cron.state_backend.append_record = failing  # type: ignore[method-assign]
    await cron.pause_job_by_name("p", duration=3600, by="parker")
    await _drain_state_writes(cron)
    assert cron._pause_active("p") is not None
    # buffered for retry, not dropped
    assert cron._pause_pending_writes["p"]["kind"] == "paused"

    # a refresh before the retry lands must keep memory, not revert it
    # to the `resumed` record still on top of the stream.
    await cron._refresh_pauses_from_store()
    live = cron._pause_active("p")
    assert live is not None
    assert live.by == "parker"

    # and the housekeeping pass retries the write once the store heals
    cron.state_backend.append_record = real_append  # type: ignore[method-assign]
    cron._pause_periodic()
    await _drain_state_writes(cron)
    rec = await _newest(cron, "paused/p")
    assert rec["kind"] == "paused"
    assert rec["by"] == "parker"
    assert cron._pause_pending_writes == {}


async def test_a_held_pause_does_not_undo_a_later_resume(stateful_cron):
    # Another node resumes the job while this one has no store.
    cron = await stateful_cron(_PAUSE_JOB)
    backend, cron.state_backend = cron.state_backend, None
    await cron.pause_job_by_name("p", duration=3600)
    later = _now_utc() + datetime.timedelta(seconds=1)
    await backend.append_record(
        "paused/p", {**_peer_resume_record(), "at": later.isoformat()}
    )
    cron.state_backend = backend
    cron._pause_periodic()
    await _drain_state_writes(cron)
    assert (await _newest(cron, "paused/p"))["kind"] == "resumed"
    await cron._refresh_pauses_from_store()
    assert cron._pause_active("p") is None


async def test_buffered_pause_does_not_outlive_a_resume_taken_stateless(
    tmp_path, stateful_cron
):
    # a pause buffered during an outage, then the `state` section removed and
    # the job resumed memory-only: the superseded buffer must not be replayed
    # as fresh intent when the section comes back and re-pause the job.
    cron = await stateful_cron(_PAUSE_JOB)
    cfg = _state_cfg("state:\n  path: {}\n".format(tmp_path))
    await _drain_state_writes(cron)
    # Stop the backend and job API to simulate removal of the state
    # configuration section.
    await cron._stop_job_api()
    await cron.state_backend.stop()
    cron.state_backend = None  # the store goes down
    await cron.pause_job_by_name("p", duration=3600, by="parker")
    assert cron._pause_pending_writes["p"]["kind"] == "paused"

    await cron.start_stop_state(None)  # the `state` section is removed
    assert cron.state_backend is None
    await cron.resume_job_by_name("p", by="parker")
    assert cron._pause_active("p") is None
    assert "p" not in cron._pause_pending_writes

    await start_state(cron, cfg)  # Restore the state configuration.
    await _drain_state_writes(cron)
    await cron._refresh_pauses_from_store()
    assert cron._pause_active("p") is None


_PAUSE_JOB_RENAMED = """
jobs:
  - name: q
    command: ls
    schedule: "* * * * *"
"""


async def test_refresh_drops_a_job_a_reload_removed_during_its_read(tmp_path):
    # the membership test runs BEFORE the store read, and the generation guard
    # does not cover this: _apply_reload prunes _pause_gen with _paused, so the
    # sampled and current generations are both 0 and it passes. Installing the
    # read would leave a permanent stale _paused entry and resurrect the metric
    # series prune() just dropped.
    cfg_file = tmp_path / "c.yaml"
    cfg_file.write_text(_PAUSE_JOB)
    cron = Cron(str(cfg_file))
    cfg = _state_cfg("state:\n  path: {}\n".format(tmp_path / "store"))
    await start_state(cron, cfg)
    assert cron.state_backend is not None
    try:
        until = _now_utc() + datetime.timedelta(seconds=3600)
        await cron.state_backend.append_record(
            "paused/p", _peer_pause_record(until)
        )
        entered, release = _gate_pause_read(cron, "paused/p")
        refresh = asyncio.create_task(cron._refresh_pauses_from_store())
        await entered.wait()

        cfg_file.write_text(_PAUSE_JOB_RENAMED)
        cron.update_config()
        assert "p" not in cron.cron_jobs
        assert "p" not in cron.metrics._jobs

        release.set()
        await refresh
        assert "p" not in cron._paused
        assert cron._pause_active("p") is None
        assert "p" not in cron.metrics._jobs
    finally:
        await _stop_state(cron)


_SKIP_JOB = """
jobs:
  - name: s
    command: ls
    schedule: "* * * * *"
"""


async def _no_backfill_into(backfills):
    async def _fake_backfill(job, count, offset, now):
        backfills.append((job.name, count))

    return _fake_backfill


async def test_a_job_set_aside_closes_the_pin_it_carries(stateful_cron):
    # A job paused at boot pins its pre-pause watermark.  Its config then
    # changes so nothing will ever backfill it (onMissed: skip here): the
    # latch closes the pin.  Left open, the first boot after the change is
    # undone would hoist the watermark back to it and replay every
    # ordinary run since.
    cron, ref, backfills = await _pinned_by_a_lifted_pause(stateful_cron)
    cron.cron_jobs["p"].onMissed = "skip"
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    assert cron._caught_up is True
    assert backfills == []
    assert (await _newest(cron, "catchup/p"))["kind"] == "close"
    assert await cron._pending_catchup_watermark("p") is None
    # an ordinary run lands, the change is undone, a fresh process boots
    # twenty seconds after that run: nothing is owed, where the open pin
    # would have replayed the nine slots between it and the run
    await _seed_real_run(cron, "2026-07-01T10:30:00+00:00")
    cron2 = await stateful_cron(_PAUSE_CATCHUP_JOB)
    cron2._run_catch_up = await _no_backfill_into(backfills)  # type: ignore[method-assign]
    await cron2._catch_up(
        datetime.datetime(2026, 7, 1, 10, 30, 20, tzinfo=_UTC)
    )
    await asyncio.sleep(0)
    assert cron2._caught_up is True
    assert backfills == []


async def test_a_disabled_job_closes_the_pin_it_carries(stateful_cron):
    cron, ref, backfills = await _pinned_by_a_lifted_pause(stateful_cron)
    cron.cron_jobs["p"].enabled = False
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    assert cron._caught_up is True
    assert backfills == []
    assert (await _newest(cron, "catchup/p"))["kind"] == "close"


async def test_setting_aside_reads_the_pin_when_the_listing_is_untrusted(
    stateful_cron,
):
    # an incomplete stream listing answers for nobody: each job set aside
    # then reads its own stream, and the pin still closes
    cron, ref, backfills = await _pinned_by_a_lifted_pause(stateful_cron)
    backend = cron.state_backend

    async def _untrusted(prefix):
        return [], False

    backend.list_stream_names_audit = _untrusted  # type: ignore[method-assign]
    cron.cron_jobs["p"].onMissed = "skip"
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    assert cron._caught_up is True
    assert (await _newest(cron, "catchup/p"))["kind"] == "close"


async def test_setting_aside_defers_when_the_pin_cannot_be_read(
    stateful_cron,
):
    # a pin that cannot be read cannot be closed: the job stays pending
    # rather than latching with the pin left open, and the recheck closes it
    cron, ref, backfills = await _pinned_by_a_lifted_pause(stateful_cron)
    cron.cron_jobs["p"].onMissed = "skip"
    real_read = cron._pending_catchup_watermark
    failing = {"read": True}

    async def _flaky_read(name):
        if failing["read"]:
            _raise_runtime()
        return await real_read(name)

    cron._pending_catchup_watermark = _flaky_read  # type: ignore[method-assign]
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    assert cron._caught_up is False
    assert "p" not in cron._catchup_done
    assert (await _newest(cron, "catchup/p"))["kind"] == "open"
    failing["read"] = False  # the store recovers
    cron._catchup_next_retry = 0.0
    await cron._catch_up(ref)
    assert cron._caught_up is True
    assert (await _newest(cron, "catchup/p"))["kind"] == "close"


async def test_a_job_set_aside_without_a_pin_reads_nothing(stateful_cron):
    # the default fleet is onMissed: skip throughout; one listing answers
    # for every job, and a job with no checkpoint stream costs no read
    cron = await stateful_cron(_SKIP_JOB)
    backend = cron.state_backend
    real_list = backend.list_records
    streams = []

    async def _recording(stream, *args, **kwargs):
        streams.append(stream)
        return await real_list(stream, *args, **kwargs)

    backend.list_records = _recording  # type: ignore[method-assign]
    await cron._catch_up(datetime.datetime(2026, 7, 1, 10, 0, 30, tzinfo=_UTC))
    assert cron._caught_up is True
    assert not [s for s in streams if s.startswith("catchup/")]

import asyncio
import datetime
import errno
import gc
import io
import os
import re
import signal
import sys
import threading
import time
import warnings
from collections import OrderedDict, deque
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import pytest

import cronstable.cron
from cronstable import cron as cron_mod
from cronstable import platform
from cronstable.config import ConfigError, JobConfig, parse_config_string
from cronstable.cron import (
    Cron,
    JobRunInfo,
    ResumeCatchup,
    _job_run_info_from_dict,
)
from cronstable.job import JobOutputStream, JobRetryState, RunningJob
from cronstable.redact import REDACTED
from cronstable.state import (
    _PRUNE_EVERY_APPENDS,
    FilesystemStateBackend,
    _TokenBucket,
    make_state_backend,
)
from tests._commands import (
    cmd_hang,
    cmd_print,
    cmd_print_sleep_print,
    yaml_command,
)
from tests._configs import _DEP_JOB, _ONE_JOB, _TLS_CLUSTER_YAML
from tests._cron_helpers import (
    CONCURRENT_JOB,
    DT,
    JOB_THAT_SUCCEEDS,
    TWO_JOBS,
    UTC,
    _FakeMesh,
    _noop,
    _reboot_job,
    _reboot_mgr,
    _set_now,
    fixed_current_time,  # noqa: F401
)
from tests._helpers import (
    _UTC,
    _backend,
    _drain_state_writes,
    _newest,
    _seed_orphan_open,
    _state_cfg,
    _wait_until,
    start_state,
)
from tests.conftest import Req
from tests.test_state import (
    _NOW,
    _catchup_yaml,
    _count_launcher,
    _cron_with_watermark,
)


@pytest.fixture()
def tracing_running_job(monkeypatch):
    TracingRunningJob._TRACE = asyncio.Queue()
    monkeypatch.setattr(cronstable.cron, "RunningJob", TracingRunningJob)
    yield TracingRunningJob
    TracingRunningJob._TRACE = asyncio.Queue()


@pytest.fixture
async def run_cron():
    """Drive cron.run() as a background task with a guaranteed graceful
    stop (finding B1: the signal_shutdown try/finally idiom), the local
    twin of tests/test_cron_web.py's fixture.  Teardown signals shutdown
    and drains the task with the same 5s bound the try/finally sites used;
    a test that already stopped its own cron is unaffected (signal_shutdown
    is idempotent and the task already done).
    """
    running = []

    def start(cron):
        task = asyncio.create_task(cron.run())
        running.append((cron, task))
        return task

    yield start
    for cron, task in reversed(running):
        cron.signal_shutdown()
        await asyncio.wait_for(task, timeout=5)


class TracingRunningJob(RunningJob):
    _TRACE = asyncio.Queue()

    def __init__(self, config: JobConfig, retry_state, **kwargs) -> None:
        super().__init__(config, retry_state, **kwargs)
        self._TRACE.put_nowait((time.perf_counter(), "create", self))

    async def start(self) -> None:
        self._TRACE.put_nowait((time.perf_counter(), "start", self))
        await super().start()
        self._TRACE.put_nowait((time.perf_counter(), "started", self))

    async def wait(self) -> None:
        self._TRACE.put_nowait((time.perf_counter(), "wait", self))
        await super().wait()
        self._TRACE.put_nowait((time.perf_counter(), "waited", self))

    async def cancel(self) -> None:
        self._TRACE.put_nowait((time.perf_counter(), "cancel", self))
        await super().cancel()
        self._TRACE.put_nowait((time.perf_counter(), "cancelled", self))

    async def report_failure(self):
        self._TRACE.put_nowait((time.perf_counter(), "report_failure", self))
        await super().report_failure()

    async def report_permanent_failure(self):
        self._TRACE.put_nowait(
            (time.perf_counter(), "report_permanent_failure", self)
        )
        await super().report_permanent_failure()

    async def report_success(self):
        self._TRACE.put_nowait((time.perf_counter(), "report_success", self))
        await super().report_success()


JOB_THAT_FAILS = (
    "jobs:\n  - name: test\n"
    + yaml_command(cmd_print(out="foobar", code=2))
    + '\n    schedule: "@reboot"\n'
)


@pytest.mark.parametrize(
    "config_yaml, expected_events",
    [
        (
            JOB_THAT_SUCCEEDS,
            ["create", "start", "started", "wait", "waited", "report_success"],
        ),
        (
            # the reboot nickname in another letter case, with spaces
            # around it, starts the job the same way
            JOB_THAT_SUCCEEDS.replace('"@reboot"', '" @REBOOT "'),
            ["create", "start", "started", "wait", "waited", "report_success"],
        ),
        (
            JOB_THAT_FAILS,
            [
                "create",
                "start",
                "started",
                "wait",
                "waited",
                "report_failure",
                "report_permanent_failure",
            ],
        ),
    ],
)
async def test_simple(tracing_running_job, config_yaml, expected_events):
    cron = cronstable.cron.Cron(None, config_yaml=config_yaml)

    events = []

    async def wait_and_quit():
        the_job = None
        while True:
            ts, event, job = await tracing_running_job._TRACE.get()
            print(ts, event)
            if the_job is None:
                job = the_job
            else:
                assert job is the_job
            events.append(event)
            if event in {"report_success", "report_permanent_failure"}:
                break
        cron.signal_shutdown()

    await asyncio.gather(wait_and_quit(), cron.run())
    assert events == expected_events


RETRYING_JOB_THAT_FAILS = (
    "jobs:\n  - name: test\n"
    + yaml_command(cmd_print(out="foobar", code=2))
    + """
    schedule: "@reboot"
    onFailure:
      retry:
        maximumRetries: 2
        initialDelay: 0.1
        maximumDelay: 1
        backoffMultiplier: 2
"""
)


async def test_fail_retry(tracing_running_job):
    cron = cronstable.cron.Cron(None, config_yaml=RETRYING_JOB_THAT_FAILS)

    events = []

    async def wait_and_quit():
        known_jobs = {}
        while True:
            ts, event, job = await tracing_running_job._TRACE.get()
            try:
                jobnum = known_jobs[job]
            except KeyError:
                if known_jobs:
                    jobnum = max(known_jobs.values()) + 1
                else:
                    jobnum = 1
                known_jobs[job] = jobnum
            print(ts, event, jobnum)
            events.append((jobnum, event))
            if jobnum == 3 and event == "report_permanent_failure":
                break
        cron.signal_shutdown()

    await asyncio.gather(wait_and_quit(), cron.run())
    assert events == [
        # initial attempt
        (1, "create"),
        (1, "start"),
        (1, "started"),
        (1, "wait"),
        (1, "waited"),
        (1, "report_failure"),
        # first retry
        (2, "create"),
        (2, "start"),
        (2, "started"),
        (2, "wait"),
        (2, "waited"),
        (2, "report_failure"),
        # second retry
        (3, "create"),
        (3, "start"),
        (3, "started"),
        (3, "wait"),
        (3, "waited"),
        (3, "report_failure"),
        (3, "report_permanent_failure"),
    ]


JOB_THAT_HANGS = (
    "jobs:\n  - name: test\n"
    + yaml_command(cmd_hang("starting...", 10))
    + """
    schedule: "@reboot"
    captureStdout: true
    executionTimeout: 0.25
    killTimeout: 0.25
"""
)


@pytest.mark.parametrize("spawn_delay", [0, 0.3])
async def test_execution_timeout(tracing_running_job, monkeypatch, spawn_delay):
    cron = cronstable.cron.Cron(None, config_yaml=JOB_THAT_HANGS)
    spawn = asyncio.create_subprocess_exec
    start = tracing_running_job.start

    async def delayed_spawn(*args, **kwargs):
        await asyncio.sleep(spawn_delay)
        return await spawn(*args, **kwargs)

    async def start_with_output(self):
        await start(self)
        # Wait for the child's output before the scheduler enforces the
        # deadline. Interpreter startup can exceed the execution timeout.
        await _wait_until(lambda: bool(self.output.lines))

    monkeypatch.setattr(asyncio, "create_subprocess_exec", delayed_spawn)
    monkeypatch.setattr(tracing_running_job, "start", start_with_output)

    events = []
    completed_jobs = {}

    async def wait_and_quit():
        known_jobs = {}
        while True:
            ts, event, job = await tracing_running_job._TRACE.get()
            try:
                jobnum = known_jobs[job]
            except KeyError:
                if known_jobs:
                    jobnum = max(known_jobs.values()) + 1
                else:
                    jobnum = 1
                known_jobs[job] = jobnum
            print(ts, event, jobnum)
            events.append((jobnum, event))
            if jobnum == 1 and event == "report_permanent_failure":
                completed_jobs[jobnum] = job
                break
        cron.signal_shutdown()

    await asyncio.gather(wait_and_quit(), cron.run())
    assert events == [
        # initial attempt
        (1, "create"),
        (1, "start"),
        (1, "started"),
        (1, "wait"),
        (1, "cancel"),
        (1, "cancelled"),
        (1, "waited"),
        (1, "report_failure"),
        (1, "report_permanent_failure"),
    ]
    assert completed_jobs[1].retcode == -100
    assert completed_jobs[1].stdout == "starting...\n"
    # A killed process closes its output before its exit is complete.
    await completed_jobs[1].proc.wait()


@pytest.mark.parametrize("policy", ["Allow", "Forbid", "Replace"])
async def test_concurrency_policy(policy, caplog):
    # Launch the same long-running job twice and assert the second launch is
    # handled per the policy. Driven directly (no wall-clock dependence) so it
    # is deterministic.
    cron = cronstable.cron.Cron(
        None, config_yaml=CONCURRENT_JOB.format(policy=policy)
    )
    job = cron.cron_jobs["test"]
    try:
        await cron.maybe_launch_job(job)  # first instance
        first = cron.running_jobs["test"][0]
        assert first.proc.returncode is None
        await _wait_until(lambda: bool(first.output.lines))

        caplog.set_level("INFO", logger="cronstable")
        await cron.maybe_launch_job(job)  # second launch, subject to policy
        running = cron.running_jobs["test"]
        # the overlap is routine under Allow, a warning otherwise
        [overlap] = [
            r
            for r in caplog.records
            if r.getMessage()
            == "Job test: still running and concurrencyPolicy is " + policy
        ]
        assert overlap.levelname == (
            "INFO" if policy == "Allow" else "WARNING"
        )

        if policy == "Allow":
            assert len(running) == 2
            assert all(rj.proc.returncode is None for rj in running)
            assert first.replaced is False
        elif policy == "Forbid":
            # second launch skipped; the original instance is untouched
            assert running == [first]
            assert first.proc.returncode is None
            assert first.replaced is False
        else:  # Replace
            assert first.replaced is True
            # the first instance was actually terminated...
            assert first.proc.returncode is not None
            # ...and exactly one fresh instance is now running
            others = [rj for rj in running if rj is not first]
            assert len(others) == 1
            assert others[0].proc.returncode is None
    finally:
        for rj in list(cron.running_jobs.get("test", [])):
            if rj.proc is not None and rj.proc.returncode is None:
                # Wait for Python initialization before sending CTRL_BREAK.
                await _wait_until(lambda: bool(rj.output.lines))
                await rj.cancel()
            await rj.wait()


async def test_manual_start_that_forbid_holds_back_is_refused():
    # A manual start that Forbid keeps from launching answers 409 with the
    # reason, rather than claiming a start.
    from aiohttp import web

    cron = cronstable.cron.Cron(
        None, config_yaml=CONCURRENT_JOB.format(policy="Forbid")
    )
    cron.web_config = {}
    job = cron.cron_jobs["test"]
    reason = "job 'test' is still running and its concurrencyPolicy is Forbid"
    try:
        await cron.maybe_launch_job(job)
        first = cron.running_jobs["test"][0]
        await _wait_until(lambda: bool(first.output.lines))
        with pytest.raises(cron_mod.ApiActionError) as caught:
            await cron.start_job("test")
        assert (caught.value.status, caught.value.message) == (409, reason)
        with pytest.raises(web.HTTPConflict) as conflict:
            await cron._web_start_job(Req(match={"name": "test"}))
        assert reason in conflict.value.text
        assert cron.running_jobs["test"] == [first]
    finally:
        for rj in list(cron.running_jobs.get("test", [])):
            if rj.proc is not None and rj.proc.returncode is None:
                await _wait_until(lambda rj=rj: bool(rj.output.lines))
                await rj.cancel()
            await rj.wait()


async def test_concurrent_launches_cannot_double_start_a_forbid_job(
    monkeypatch,
):
    # regression: the Forbid/Replace gate reads running_jobs several awaits
    # BEFORE the launch appends to it (the cluster slot claim, the
    # subprocess spawn inside start()), so two concurrent entries (a
    # dashboard double-click, a manual start racing the scheduled fire)
    # both saw the gate open and double-launched a Forbid job. The per-job
    # launch lock serialises them: exactly one instance starts, the loser
    # takes the ordinary Forbid drop.
    cron = cronstable.cron.Cron(
        None, config_yaml=CONCURRENT_JOB.format(policy="Forbid")
    )
    job = cron.cron_jobs["test"]

    # widen the gate-to-append window deterministically: the first launch
    # parks inside start() (a slow spawn) until released.
    release = asyncio.Event()
    real_start = RunningJob.start

    async def slow_start(self):
        await release.wait()
        await real_start(self)

    monkeypatch.setattr(RunningJob, "start", slow_start)
    try:
        first = asyncio.ensure_future(cron.maybe_launch_job(job))
        second = asyncio.ensure_future(cron.maybe_launch_job(job))
        # let both tasks run up to their park/lock-wait before releasing,
        # so the second entry genuinely overlaps the first's spawn window.
        for _ in range(10):
            await asyncio.sleep(0)
        release.set()
        results = await asyncio.gather(first, second)

        assert sorted(results) == [False, True]
        assert len(cron.running_jobs["test"]) == 1
    finally:
        for rj in list(cron.running_jobs.get("test", [])):
            if rj.proc is not None and rj.proc.returncode is None:
                await _wait_until(lambda: bool(rj.output.lines))
                await rj.cancel()
            await rj.wait()


FAILED_SPAWN_REPLACE_JOB = (
    "jobs:\n  - name: test\n"
    + yaml_command(["cronstable-no-such-binary-xyz"])
    + """
    schedule: "@reboot"
    concurrencyPolicy: Replace
"""
)


async def test_replace_policy_survives_failed_spawn():
    # A spawn failure registers the instance with proc=None (start_failed)
    # until the reaper records it.  It has no process to replace, so the
    # next fire launches beside it and leaves it its outcome.  The launch
    # runs OUTSIDE run()'s try/except, so it must not raise either.
    cron = cronstable.cron.Cron(None, config_yaml=FAILED_SPAWN_REPLACE_JOB)
    job = cron.cron_jobs["test"]

    await cron.maybe_launch_job(job)
    first = cron.running_jobs["test"][0]
    assert first.proc is None
    assert first.start_failed is True
    assert first.ended and not first.stopped

    await cron.maybe_launch_job(job)
    assert first.replaced is False
    assert len(cron.running_jobs["test"]) == 2

    # the reaper records the never-spawned instance as the failure it is
    await first.wait()
    assert first.retcode == 127
    await cron._handle_finished_job(first)
    assert cron.last_run["test"].outcome == "failure"
    assert cron.last_run["test"].exit_code == 127


ENDED_REPLACE_JOB = (
    "jobs:\n  - name: test\n"
    + yaml_command(cmd_print(out="hi"))
    + """
    schedule: "@reboot"
    captureStdout: true
    concurrencyPolicy: Replace
"""
)


async def test_replace_policy_leaves_an_ended_instance_its_outcome(
    monkeypatch,
):
    # An instance that has ended stays in running_jobs until the reaper
    # records it. A launch in that window sends it no signal and leaves it
    # unmarked, so the reaper records the outcome it ended with.
    cron = cronstable.cron.Cron(None, config_yaml=ENDED_REPLACE_JOB)
    job = cron.cron_jobs["test"]
    await cron.maybe_launch_job(job)
    first = cron.running_jobs["test"][0]
    await asyncio.wait_for(first.wait(), 20)
    assert first.stopped and first.retcode == 0
    signalled = []

    async def recording(pid, *, force):
        signalled.append((pid, force))
        return True

    with monkeypatch.context() as patch:
        patch.setattr(platform, "kill_process_group", recording)
        await cron.maybe_launch_job(job)
    try:
        assert signalled == []
        assert first.replaced is False
        assert len(cron.running_jobs["test"]) == 2
    finally:
        for rj in cron.running_jobs["test"][1:]:
            await asyncio.wait_for(rj.wait(), 20)


def _two_step_job(policy, extra=""):
    """A job whose command prints ``ready`` and then sleeps.

    A test swaps ``command`` for a short one between two launches.
    """
    return (
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print_sleep_print("ready", 30, "done"))
        + """
    schedule: "@reboot"
    captureStdout: true
    killTimeout: 1
    concurrencyPolicy: %s
%s"""
        % (policy, extra)
    )


async def test_replace_policy_spares_an_instance_that_ends_mid_replacement(
    monkeypatch,
):
    # A Replace launch cancels the live instances one after another.  One
    # that ends by itself while an earlier one is being canceled keeps its
    # outcome.
    cron = cronstable.cron.Cron(None, config_yaml=_two_step_job("Allow"))
    job = cron.cron_jobs["test"]
    await cron.maybe_launch_job(job)
    (first,) = cron.running_jobs["test"]
    # Wait for Python initialization before sending CTRL_BREAK.
    await _wait_until(lambda: bool(first.output.lines))
    job.command = cmd_print(out="hi")
    await cron.maybe_launch_job(job)
    second = cron.running_jobs["test"][1]
    assert not first.ended and not second.ended
    # two live instances under Replace, as a reload from Allow leaves them
    job.concurrencyPolicy = "Replace"
    cancel = first.cancel

    async def cancel_once_the_second_has_ended():
        await asyncio.wait_for(second.wait(), 20)
        await cancel()

    monkeypatch.setattr(first, "cancel", cancel_once_the_second_has_ended)
    await cron.maybe_launch_job(job)
    third = cron.running_jobs["test"][2]
    try:
        assert first.replaced
        assert second.ended and not second.replaced
        await cron._handle_finished_job(second)
        await cron._drain_completions()
        assert [r.outcome for r in cron.run_history["test"]] == ["success"]
    finally:
        await asyncio.wait_for(third.wait(), 20)
        await asyncio.wait_for(first.wait(), 20)


async def test_replace_launch_goes_on_past_an_instance_it_may_not_signal(
    monkeypatch,
):
    # The system refuses a signal to a process that another user owns (a
    # command that sudo runs): neither the group nor the process itself
    # can be signaled.  The launch marks that instance replaced, ends it,
    # and starts the next one beside its process.
    cron = cronstable.cron.Cron(None, config_yaml=_two_step_job("Replace"))
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    await _wait_until(lambda: bool(first.output.lines))
    refused = []

    async def out_of_reach(pid, *, force):
        return False

    def refuse():
        refused.append(1)
        raise PermissionError(errno.EPERM, "Operation not permitted")

    try:
        with monkeypatch.context() as refusing:
            refusing.setattr(platform, "kill_process_group", out_of_reach)
            refusing.setattr(first.proc, "terminate", refuse)
            refusing.setattr(first.proc, "kill", refuse)
            await asyncio.wait_for(cron.launch_scheduled_job(job), 20)
        assert len(refused) == 2
        assert first.stopped and first.replaced
        assert first.proc.returncode is None
        assert len(cron.running_jobs["test"]) == 2
        second = cron.running_jobs["test"][1]
        assert second.proc is not None and not second.ended
    finally:
        if first.proc.returncode is None:
            first.proc.kill()
        await asyncio.wait_for(first.wait(), 20)
        for later in cron.running_jobs["test"][1:]:
            # Wait for Python initialization before sending CTRL_BREAK.
            await _wait_until(lambda later=later: bool(later.output.lines))
            await later.cancel()
            await asyncio.wait_for(later.wait(), 20)


def _ended_retry_job(policy):
    return (
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print(out="hi"))
        + """
    schedule: "@reboot"
    captureStdout: true
    concurrencyPolicy: %s
    onFailure:
      retry:
        maximumRetries: 2
        initialDelay: 60
        maximumDelay: 60
        backoffMultiplier: 1
"""
        % policy
    )


@pytest.mark.parametrize("policy", ["Allow", "Forbid", "Replace"])
async def test_launch_beside_an_ended_instance_keeps_its_retries(policy):
    # An instance that has ended stays in running_jobs until the reaper
    # records it.  The next scheduled launch starts beside it under any
    # concurrency policy, with a retry ladder of its own, and the ended
    # instance's success leaves that ladder alone.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job(policy))
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    first = cron.running_jobs["test"][0]
    await asyncio.wait_for(first.wait(), 20)
    assert first.ended and first.retcode == 0
    await cron.launch_scheduled_job(job)
    assert len(cron.running_jobs["test"]) == 2
    second = cron.running_jobs["test"][1]
    try:
        ladder = cron.retry_state["test"]
        assert second.retry_state is ladder
        assert first.retry_state is not ladder
        await cron._handle_finished_job(first)
        await cron._drain_completions()
        assert cron.last_run["test"].outcome == "success"
        assert cron.retry_state.get("test") is ladder
        assert not ladder.cancelled
    finally:
        await asyncio.wait_for(second.wait(), 20)
    # the second instance's own success ends its ladder
    await cron._handle_finished_job(second)
    await cron._drain_completions()
    assert "test" not in cron.retry_state
    assert ladder.cancelled


async def test_success_ends_a_pending_retry_of_another_run():
    # A success ends the job's retry sequence: a retry that another run's
    # failure armed is cancelled, whichever ladder the successful run
    # carried.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job("Allow"))
    armed = JobRetryState(60, 1, 60)
    armed.next_delay()
    cron.retry_state["test"] = armed
    reported = []

    async def report_success():
        reported.append(1)

    job = SimpleNamespace(
        config=cron.cron_jobs["test"],
        retry_state=None,
        report_success=report_success,
    )
    await cron.handle_job_success(job)
    assert "test" not in cron.retry_state
    assert armed.cancelled
    assert reported == [1]


def _cluster_slot(cron, monkeypatch, job):
    """Put ``job`` under a cluster concurrency slot that the test grants.

    Returns the holder: a claim succeeds while ``holder["free"]`` is true,
    and fails as it does while an instance on a peer holds the slot.
    """
    holder = {"free": True}

    async def claim(job, launch=None, refusals=None):
        return holder["free"]

    async def release(job):
        pass

    job.concurrencyScope = "cluster"
    monkeypatch.setattr(cron, "_claim_cluster_slot", claim)
    monkeypatch.setattr(cron, "_release_cluster_slot", release)
    return holder


async def _ended_run_and_a_dropped_fire(cron, monkeypatch, job):
    """Start a run, let it end, and fire the job again while a peer holds
    its cluster slot.

    Returns the slot's holder, the ended run that the reaper has yet to
    record, and the ladder that the dropped fire installed.
    """
    slot = _cluster_slot(cron, monkeypatch, job)
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    carried = cron.retry_state["test"]
    assert first.retry_state is carried and not carried.unclaimed
    await asyncio.wait_for(first.wait(), 20)
    slot["free"] = False
    await cron.launch_scheduled_job(job)
    assert cron.running_jobs["test"] == [first]
    dropped = cron.retry_state["test"]
    assert carried.cancelled
    assert dropped is not carried and dropped.unclaimed
    return slot, first, dropped


async def test_success_ends_the_ladder_of_a_dropped_fire(monkeypatch):
    # A scheduled fire that the cluster slot drops installs a ladder that
    # no launch carries.  The success of an instance that is still to be
    # recorded ends it, so a later start finds no ladder to take up.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job("Forbid"))
    job = cron.cron_jobs["test"]
    _, first, dropped = await _ended_run_and_a_dropped_fire(
        cron, monkeypatch, job
    )
    await cron._handle_finished_job(first)
    await cron._drain_completions()
    assert cron.last_run["test"].outcome == "success"
    assert "test" not in cron.retry_state
    assert dropped.cancelled


@pytest.mark.parametrize("policy", ["Forbid", "Replace"])
async def test_launch_takes_up_the_ladder_of_a_dropped_fire(
    monkeypatch, policy
):
    # A launch that follows a dropped fire carries the ladder that the
    # fire installed, so an earlier instance's success leaves it alone.
    # Under Replace that launch is the pursuit's, once the slot frees.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job(policy))
    job = cron.cron_jobs["test"]
    slot, first, dropped = await _ended_run_and_a_dropped_fire(
        cron, monkeypatch, job
    )
    slot["free"] = True
    assert await cron.maybe_launch_job(job)
    second = cron.running_jobs["test"][1]
    try:
        assert second.retry_state is dropped and not dropped.unclaimed
        await cron._handle_finished_job(first)
        await cron._drain_completions()
        assert cron.retry_state.get("test") is dropped
        assert not dropped.cancelled
    finally:
        await asyncio.wait_for(second.wait(), 20)


async def test_success_leaves_a_dropped_fires_ladder_to_a_replace_pursuit():
    # A fire that the cluster slot holds back under Replace is dropped
    # here, and a pursuit launches it once the holder yields.  The ladder
    # waits for that launch.  It ends with the next success once the
    # pursuit is over.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job("Replace"))
    ladder = JobRetryState(60, 1, 60)
    ladder.unclaimed = True
    cron.retry_state["test"] = ladder

    async def report_success():
        pass

    job = SimpleNamespace(
        config=cron.cron_jobs["test"],
        retry_state=None,
        report_success=report_success,
    )
    cron._slot_pursuits["test"] = asyncio.get_running_loop().create_future()
    await cron.handle_job_success(job)
    assert cron.retry_state.get("test") is ladder
    assert not ladder.cancelled
    del cron._slot_pursuits["test"]
    await cron.handle_job_success(job)
    assert "test" not in cron.retry_state
    assert ladder.cancelled


async def test_fire_behind_a_launch_leaves_the_ladder_to_that_launch():
    # A scheduled fire leaves the job's ladder alone until it holds the
    # launch lock.  A launch that holds the lock ahead of it takes the
    # ladder up, Forbid then drops the fire, and the ladder stays with the
    # run that carries it.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job("Forbid"))
    job = cron.cron_jobs["test"]
    ladder = JobRetryState(60, 1, 60)
    cron.retry_state["test"] = ladder
    async with cron._launch_locks["test"]:
        fire = asyncio.create_task(cron.launch_scheduled_job(job))
        # let the fire run up to its wait for the lock
        for _ in range(10):
            await asyncio.sleep(0)
        waiting = cron.retry_state.get("test")
        cancelled = ladder.cancelled
        launched = await cron._launch_job_locked(job, True)
    await asyncio.wait_for(fire, 20)
    (ahead,) = cron.running_jobs["test"]
    try:
        assert launched and waiting is ladder and not cancelled
        assert ahead.retry_state is ladder
        assert not ladder.cancelled and not ladder.unclaimed

        async def report_success():
            pass

        earlier = SimpleNamespace(
            config=job, retry_state=None, report_success=report_success
        )
        await cron.handle_job_success(earlier)
        assert cron.retry_state.get("test") is ladder
        assert not ladder.cancelled
    finally:
        await asyncio.wait_for(ahead.wait(), 20)


@pytest.mark.parametrize("policy", ["Forbid", "Allow"])
async def test_fire_behind_a_retry_attempt_waits_for_its_launch(
    monkeypatch, policy
):
    # A retry attempt holds the launch lock while its process starts, and
    # a scheduled fire arrives.  The fire waits for the lock and leaves the
    # ladder alone meanwhile, so the attempt registers its run with the
    # ladder.  Forbid then drops the fire.  Allow starts it beside the
    # attempt, where it ends the ladder and carries one of its own.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job(policy))
    job = cron.cron_jobs["test"]
    armed = JobRetryState(60, 1, 60)
    armed.next_delay()
    cron.retry_state["test"] = armed
    entered = asyncio.Event()
    release = asyncio.Event()
    real_start = RunningJob.start

    async def held_start(self):
        if not entered.is_set():
            entered.set()
            await release.wait()
        await real_start(self)

    monkeypatch.setattr(RunningJob, "start", held_start)
    armed.task = asyncio.create_task(cron.maybe_launch_job(job))
    await asyncio.wait_for(entered.wait(), 20)
    fire = asyncio.create_task(cron.launch_scheduled_job(job))
    # let the fire run up to its wait for the lock
    for _ in range(10):
        await asyncio.sleep(0)
    waiting = cron.retry_state.get("test")
    cancelled = armed.cancelled
    release.set()
    await asyncio.wait_for(fire, 20)
    try:
        assert waiting is armed and not cancelled
        assert await armed.task
        attempt = cron.running_jobs["test"][0]
        assert attempt.retry_state is armed
        if policy == "Forbid":
            assert cron.running_jobs["test"] == [attempt]
            assert cron.retry_state["test"] is armed
            assert not armed.cancelled
        else:
            beside = cron.running_jobs["test"][1]
            fresh = cron.retry_state["test"]
            assert armed.cancelled
            assert beside.retry_state is fresh and fresh.count == 0
    finally:
        for run in cron.running_jobs.get("test", ()):
            await asyncio.wait_for(run.wait(), 20)


async def test_launch_that_never_registers_hands_the_ladder_back(monkeypatch):
    # A launch takes up the ladder of a dropped fire and is interrupted
    # before its run registers.  No run carries the ladder, so it is
    # unclaimed again and the next success ends it.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job("Forbid"))
    job = cron.cron_jobs["test"]
    slot, first, dropped = await _ended_run_and_a_dropped_fire(
        cron, monkeypatch, job
    )
    slot["free"] = True

    async def interrupted(job, retry_state, **kwargs):
        assert retry_state is dropped and not dropped.unclaimed
        raise asyncio.CancelledError

    monkeypatch.setattr(cron, "_prepare_job_api_run", interrupted)
    with pytest.raises(asyncio.CancelledError):
        await cron.maybe_launch_job(job)
    assert cron.running_jobs["test"] == [first]
    assert cron.retry_state["test"] is dropped and dropped.unclaimed
    await cron._handle_finished_job(first)
    await cron._drain_completions()
    assert "test" not in cron.retry_state
    assert dropped.cancelled


async def test_permanent_failure_ends_the_ladder_of_a_dropped_fire():
    # A failed run with no retry to arm ends the ladder of a dropped fire,
    # as a success does.  The ladder waits while a Replace pursuit is
    # pending.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job("Replace"))
    ladder = JobRetryState(60, 1, 60)
    ladder.unclaimed = True
    cron.retry_state["test"] = ladder
    reported = []

    async def report_failure():
        reported.append("failure")

    async def report_permanent_failure():
        reported.append("permanent")

    job = SimpleNamespace(
        config=cron.cron_jobs["test"],
        retry_state=None,
        stdout=None,
        stderr=None,
        report_failure=report_failure,
        report_permanent_failure=report_permanent_failure,
    )
    cron._slot_pursuits["test"] = asyncio.get_running_loop().create_future()
    await cron.handle_job_failure(job)
    assert cron.retry_state.get("test") is ladder
    assert not ladder.cancelled
    del cron._slot_pursuits["test"]
    await cron.handle_job_failure(job)
    assert "test" not in cron.retry_state
    assert ladder.cancelled
    assert reported == ["failure", "permanent"] * 2


def _failing_retry_job(policy, extra=""):
    """A job with three retries whose command exits 1."""
    return (
        "%sjobs:\n  - name: test\n" % extra
        + yaml_command(cmd_print(out="hi", code=1))
        + """
    schedule: "* * * * *"
    captureStdout: true
    concurrencyPolicy: %s
    onFailure:
      retry:
        maximumRetries: 3
        initialDelay: 60
        maximumDelay: 60
        backoffMultiplier: 1
"""
        % policy
    )


async def test_fire_that_forbid_drops_leaves_the_run_in_flight_its_retries():
    # A run is still going at the job's next slot.  Forbid drops that
    # fire, and the run arms its first retry when it fails, as it does
    # with no fire beside it.
    cron = cronstable.cron.Cron(
        None, config_yaml=_failing_retry_job("Forbid")
    )
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    carried = cron.retry_state["test"]
    await cron.launch_scheduled_job(job)
    kept = cron.retry_state.get("test")
    await asyncio.wait_for(first.wait(), 20)
    assert cron.running_jobs["test"] == [first]
    assert first.retry_state is carried and kept is carried
    assert not carried.cancelled and not carried.unclaimed
    assert first.retcode == 1
    await cron._handle_finished_job(first)
    await cron._drain_completions()
    try:
        assert cron.retry_state.get("test") is carried
        assert carried.count == 1 and not carried.task.done()
        counters = cron.metrics.counters_snapshot()["jobs"]["test"]
        assert counters["permanent_failures"] == 0
    finally:
        await cron.cancel_job_retries("test")


async def test_fire_that_forbid_drops_leaves_an_armed_retry_pending():
    # A retry is pending and a manual start is running when the fire
    # arrives.  The dropped fire leaves the pending retry in place.
    cron = cronstable.cron.Cron(
        None, config_yaml=_failing_retry_job("Forbid")
    )
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    await asyncio.wait_for(first.wait(), 20)
    await cron._handle_finished_job(first)
    await cron._drain_completions()
    armed = cron.retry_state["test"]
    pending = armed.task
    assert armed.count == 1 and not pending.done()
    try:
        assert await cron.maybe_launch_job(job)
        (manual,) = cron.running_jobs["test"]
        await cron.launch_scheduled_job(job)
        assert cron.running_jobs["test"] == [manual]
        # a cancellation would land on the task's next step
        await asyncio.sleep(0)
        assert cron.retry_state["test"] is armed
        assert not armed.cancelled and armed.count == 1
        assert armed.task is pending and not pending.done()
    finally:
        await cron.cancel_job_retries("test")
        for running in cron.running_jobs.get("test", ()):
            await asyncio.wait_for(running.wait(), 20)


async def test_fire_that_launches_ends_a_pending_retry():
    # No instance is live at the job's next slot, so Forbid lets the fire
    # launch.  The launch ends the sequence that is under way, pending
    # retry included, and carries a fresh ladder.
    cron = cronstable.cron.Cron(
        None, config_yaml=_failing_retry_job("Forbid")
    )
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    await asyncio.wait_for(first.wait(), 20)
    await cron._handle_finished_job(first)
    await cron._drain_completions()
    armed = cron.retry_state["test"]
    pending = armed.task
    assert armed.count == 1 and not pending.done()
    await cron.launch_scheduled_job(job)
    (second,) = cron.running_jobs["test"]
    try:
        await asyncio.sleep(0)
        assert armed.cancelled and pending.cancelled()
        fresh = cron.retry_state["test"]
        assert second.retry_state is fresh and fresh.count == 0
    finally:
        await asyncio.wait_for(second.wait(), 20)


@pytest.mark.parametrize("policy", ["Allow", "Replace"])
async def test_fire_that_starts_beside_a_live_run_ends_its_sequence(policy):
    # Allow starts the fire beside the run in flight, and Replace starts
    # it in that run's place.  Under both, the fire ends the retry
    # sequence that the run carries and starts one of its own.
    cron = cronstable.cron.Cron(
        None, config_yaml=_cancellable_retry_job(policy)
    )
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    carried = cron.retry_state["test"]
    try:
        # Wait for Python initialization before sending CTRL_BREAK.
        await _wait_until(lambda: bool(first.output.lines))
        await cron.launch_scheduled_job(job)
        second = cron.running_jobs["test"][1]
        fresh = cron.retry_state["test"]
        assert first.retry_state is carried and carried.cancelled
        assert second.retry_state is fresh and fresh is not carried
        assert not fresh.cancelled and not fresh.unclaimed
        assert first.replaced is (policy == "Replace")
    finally:
        for run in cron.running_jobs["test"]:
            if not run.ended:
                await _wait_until(lambda run=run: bool(run.output.lines))
                await run.cancel()
            await asyncio.wait_for(run.wait(), 20)


@pytest.mark.parametrize("held", ["paused", "gated"])
async def test_fire_that_a_pause_or_a_gate_holds_leaves_the_ladder(held):
    # A paused job's fire and one that onlyIfLastSucceeded skips start no
    # launch.  The job's retry sequence stays as it is.
    cron = cronstable.cron.Cron(None, config_yaml=_failing_retry_job("Allow"))
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    await asyncio.wait_for(first.wait(), 20)
    await cron._handle_finished_job(first)
    await cron._drain_completions()
    armed = cron.retry_state["test"]
    pending = armed.task
    try:
        if held == "paused":
            await cron.pause_job_by_name("test", duration=3600)
        else:
            job.onlyIfLastSucceeded = True
        await cron.launch_scheduled_job(job)
        await asyncio.sleep(0)
        assert not cron.running_jobs.get("test")
        assert cron.retry_state["test"] is armed
        assert not armed.cancelled and not pending.done()
    finally:
        await cron.cancel_job_retries("test")


def _cancellable_retry_job(policy, extra=""):
    return (
        "%sjobs:\n  - name: test\n" % extra
        + yaml_command(cmd_print_sleep_print("ready", 30, "done"))
        + """
    schedule: "@reboot"
    captureStdout: true
    killTimeout: 1
    concurrencyPolicy: %s
    onFailure:
      retry:
        maximumRetries: 2
        initialDelay: 60
        maximumDelay: 60
        backoffMultiplier: 1
"""
        % policy
    )


async def _cancel_running(cron, run):
    """Cancel ``run`` through the API once its process is up."""
    # Wait for Python initialization before sending CTRL_BREAK.
    await _wait_until(lambda: bool(run.output.lines))
    assert await cron.cancel_job_by_name("test") == 1
    assert run.ended and run.cancelled
    await asyncio.wait_for(run.wait(), 20)


@pytest.mark.parametrize("policy", ["Allow", "Forbid", "Replace"])
async def test_cancelled_run_leaves_a_later_launch_its_retries(policy):
    # A cancelled instance stays in running_jobs until the reaper records
    # it.  The next scheduled launch starts beside it under any concurrency
    # policy, with a retry ladder of its own, and the cancelled record
    # leaves that ladder alone.
    cron = cronstable.cron.Cron(
        None, config_yaml=_cancellable_retry_job(policy)
    )
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    first = cron.running_jobs["test"][0]
    await _cancel_running(cron, first)
    await cron.launch_scheduled_job(job)
    assert len(cron.running_jobs["test"]) == 2
    second = cron.running_jobs["test"][1]
    try:
        ladder = cron.retry_state["test"]
        assert second.retry_state is ladder
        assert first.retry_state is not ladder
        await cron._handle_finished_job(first)
        assert cron.last_run["test"].outcome == "cancelled"
        assert cron.retry_state.get("test") is ladder
        assert not ladder.cancelled
    finally:
        await _cancel_running(cron, second)
    # cancelling the second instance ends the ladder that it carries
    await cron._handle_finished_job(second)
    assert "test" not in cron.retry_state
    assert ladder.cancelled


async def test_cancelled_record_leaves_a_starting_launch_its_retries(
    monkeypatch,
):
    # The cancelled record can land while the next scheduled launch is
    # starting its process, before that run registers.  The run registers
    # with its ladder intact.
    cron = cronstable.cron.Cron(
        None, config_yaml=_cancellable_retry_job("Forbid")
    )
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    first = cron.running_jobs["test"][0]
    await _cancel_running(cron, first)
    entered = asyncio.Event()
    release = asyncio.Event()
    real_start = RunningJob.start

    async def held_start(self):
        entered.set()
        await release.wait()
        await real_start(self)

    with monkeypatch.context() as patch:
        patch.setattr(RunningJob, "start", held_start)
        fire = asyncio.create_task(cron.launch_scheduled_job(job))
        await asyncio.wait_for(entered.wait(), 20)
        ladder = cron.retry_state["test"]
        assert cron.running_jobs["test"] == [first]
        await cron._handle_finished_job(first)
        release.set()
        await asyncio.wait_for(fire, 20)
    (second,) = cron.running_jobs["test"]
    try:
        assert second.retry_state is ladder
        assert cron.retry_state.get("test") is ladder
        assert not ladder.cancelled
    finally:
        await _cancel_running(cron, second)


@pytest.mark.parametrize("carried", [True, False])
async def test_cancelled_run_ends_a_retry_sequence_under_way(carried):
    # A cancellation ends a retry sequence that has scheduled a retry:
    # the one that the cancelled attempt carries, and one that another
    # run's failure armed.
    cron = cronstable.cron.Cron(
        None, config_yaml=_cancellable_retry_job("Allow")
    )
    await cron.launch_scheduled_job(cron.cron_jobs["test"])
    run = cron.running_jobs["test"][0]
    ladder = run.retry_state if carried else JobRetryState(60, 1, 60)
    ladder.next_delay()
    cron.retry_state["test"] = ladder
    await _cancel_running(cron, run)
    await cron._handle_finished_job(run)
    assert cron.last_run["test"].outcome == "cancelled"
    assert "test" not in cron.retry_state
    assert ladder.cancelled


@pytest.mark.parametrize("policy", ["Allow", "Forbid"])
async def test_cancelled_pooled_run_leaves_a_queued_fire_its_retries(
    dag_cron, monkeypatch, policy
):
    # A scheduled fire that waits in the pool queue behind a run keeps its
    # retries when that run is cancelled.
    cron = await dag_cron(
        _cancellable_retry_job(policy, "pools:\n  solo:\n    slots: 1\n")
        + "    pool: solo\n"
    )
    monkeypatch.setattr(cron._pools, "service", lambda: None)
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    await cron._pools.tick()
    (first,) = cron.running_jobs["test"]
    await cron.launch_scheduled_job(job)
    await cron._pools.tick()
    assert cron.running_jobs["test"] == [first]
    await _cancel_running(cron, first)
    await cron._handle_finished_job(first)
    assert cron.last_run["test"].outcome == "cancelled"
    await cron._pools.tick()
    (second,) = cron.running_jobs["test"]
    try:
        assert second.retry_state is not None
        assert not second.retry_state.cancelled
        assert cron.retry_state.get("test") is second.retry_state
    finally:
        await _cancel_running(cron, second)
        await cron._handle_finished_job(second)


@pytest.mark.parametrize("policy", ["Allow", "Forbid"])
async def test_pooled_fire_ends_a_ladder_that_an_admission_installs_beside_it(
    dag_cron, monkeypatch, policy
):
    # A pooled fire ends the job's retry sequence with writes to the pool.
    # While they are under way the scheduler can admit the fire before it,
    # with the ladder of that queue entry.  The fire ends that ladder too,
    # as it ends one that a run carried when the fire arrived, and its own
    # entry waits with a fresh one.
    cron = await dag_cron(
        _cancellable_retry_job(policy, "pools:\n  solo:\n    slots: 1\n")
        + "    pool: solo\n"
    )
    monkeypatch.setattr(cron._pools, "service", lambda: None)
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    assert not cron.running_jobs.get("test")
    settle = cron._pools.settle_retries
    ticks = []

    async def settle_after_an_admission(name, reason):
        if not ticks:
            ticks.append(1)
            await cron._pools.tick()
        await settle(name, reason)

    monkeypatch.setattr(
        cron._pools, "settle_retries", settle_after_an_admission
    )
    try:
        await cron.launch_scheduled_job(job)
        (first,) = cron.running_jobs["test"]
        beside = first.retry_state
        assert beside is not None and beside.cancelled
        fresh = cron.retry_state["test"]
        assert fresh is not beside
        assert fresh.count == 0 and not fresh.cancelled
        await _cancel_running(cron, first)
        await cron._handle_finished_job(first)
        assert cron.retry_state.get("test") is fresh
        await cron._pools.tick()
        (second,) = cron.running_jobs["test"]
        assert second.retry_state is not None
        assert not second.retry_state.cancelled
        assert cron.retry_state.get("test") is second.retry_state
    finally:
        for running in cron._live_instances("test"):
            await _cancel_running(cron, running)


async def test_launch_beside_an_ended_instance_opens_its_inflight_record(
    monkeypatch,
):
    # The daemon reconciles a crash from the job's newest open record.  A
    # launch beside a live instance leaves that instance's record in
    # place.  A launch beside instances that have ended and await the
    # reaper writes a record for its own run.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job("Allow"))
    job = cron.cron_jobs["test"]
    opened = []
    monkeypatch.setattr(cron, "state_backend", object())
    monkeypatch.setattr(
        cron, "_queue_inflight_write", lambda name, make: opened.append(name)
    )
    await cron.maybe_launch_job(job)
    await cron.maybe_launch_job(job)
    assert opened == ["test"]
    for running in cron.running_jobs["test"]:
        await asyncio.wait_for(running.wait(), 20)
        assert running.ended
    await cron.maybe_launch_job(job)
    try:
        assert len(cron.running_jobs["test"]) == 3
        assert opened == ["test", "test"]
    finally:
        await asyncio.wait_for(cron.running_jobs["test"][2].wait(), 20)


def _no_job_api(tmp_path):
    return _state_cfg(
        _state_yaml(tmp_path) + "\n  jobApi:\n    enabled: false\n"
    )


@pytest.mark.parametrize("policy", ["Allow", "Forbid"])
@pytest.mark.parametrize("recorded", ["named", "other", "both"])
async def test_inflight_record_names_a_run_that_is_still_to_be_recorded(
    tmp_path, monkeypatch, policy, recorded
):
    # Two runs overlap.  Under Allow the second starts beside the live
    # first, which the open record names.  Under Forbid the first has ended
    # and awaits the reaper, and the open record names the second.
    # Whichever run is recorded first, the newest record names the run
    # that is left, so a daemon that boots after a hard kill writes its
    # row for that run.  A closed record follows the last of them.
    config = _ended_retry_job(policy)
    cron = cronstable.cron.Cron(None, config_yaml=config)
    await start_state(cron, _no_job_api(tmp_path))
    job = cron.cron_jobs["test"]
    await cron.maybe_launch_job(job)
    (first,) = cron.running_jobs["test"]
    if policy == "Forbid":
        await asyncio.wait_for(first.wait(), 20)
    await cron.maybe_launch_job(job)
    second = cron.running_jobs["test"][1]
    named, other = (second, first) if policy == "Forbid" else (first, second)
    await _drain_state_writes(cron)
    stream = cron._inflight_stream("test")
    opened = await _newest(cron, stream)
    for run in (first, second):
        if not run.ended:
            await asyncio.wait_for(run.wait(), 20)
    assert (opened["kind"], opened["pid"]) == ("open", named.proc.pid)
    order = {"named": [named], "other": [other], "both": [named, other]}
    for run in order[recorded]:
        await cron._handle_finished_job(run)
    await cron._drain_completions()
    await _drain_state_writes(cron)
    newest = await _newest(cron, stream)
    # the daemon is killed here, and its jobs with it
    monkeypatch.setattr(platform, "pid_alive", lambda pid: False)
    booted = cronstable.cron.Cron(None, config_yaml=config)
    await start_state(booted, _no_job_api(tmp_path))
    await _drain_state_writes(booted)
    rows = await booted.state_backend.list_records(booted._run_stream("test"))
    if recorded == "both":
        assert newest["kind"] == "closed"
        assert [r["outcome"] for r in rows] == ["success", "success"]
        return
    left = other if recorded == "named" else named
    assert (newest["kind"], newest["pid"]) == ("open", left.proc.pid)
    if recorded == "named":
        assert newest["startedAt"] == left.started_at.isoformat()
    assert [r["outcome"] for r in rows] == ["success", "unknown"]
    assert rows[1]["finished_at"] == newest["startedAt"]
    assert "run started at " + newest["startedAt"] in rows[1]["fail_reason"]
    assert booted.last_run["test"].outcome == "unknown"
    closed = await _newest(booted, stream)
    assert (closed["kind"], closed["reason"]) == ("closed", "reconciled-crash")


async def test_inflight_record_moves_to_a_live_run_ahead_of_an_ended_one(
    tmp_path,
):
    # Three runs under Allow, and the open record names the first.  When
    # the named run is recorded, the next open record names a run that is
    # still live in preference to one that has ended.
    cron = cronstable.cron.Cron(None, config_yaml=_ended_retry_job("Allow"))
    await start_state(cron, _no_job_api(tmp_path))
    job = cron.cron_jobs["test"]
    for _ in range(3):
        await cron.maybe_launch_job(job)
    first, second, third = cron.running_jobs["test"]
    await asyncio.wait_for(second.wait(), 20)
    assert second.ended and not third.ended
    stream = cron._inflight_stream("test")
    seen = []
    for run in (first, third, second):
        if not run.ended:
            await asyncio.wait_for(run.wait(), 20)
        await cron._handle_finished_job(run)
        await _drain_state_writes(cron)
        newest = await _newest(cron, stream)
        seen.append((newest["kind"], newest.get("pid")))
    await cron._drain_completions()
    assert seen == [
        ("open", third.proc.pid),
        ("open", second.proc.pid),
        ("closed", None),
    ]


async def test_inflight_record_of_a_run_left_stays_open_while_it_runs(
    tmp_path, monkeypatch
):
    # The first of two runs under Allow is recorded while the second still
    # runs.  The open record that follows names the second, with the
    # instant that run started.  A daemon that boots while that process is
    # alive leaves the record open, and one that boots after the process
    # is gone writes its row for the second run.
    config = _two_step_job("Allow")
    cron = cronstable.cron.Cron(None, config_yaml=config)
    await start_state(cron, _no_job_api(tmp_path))
    job = cron.cron_jobs["test"]
    sleeps = job.command
    job.command = cmd_print(out="hi")
    await cron.maybe_launch_job(job)
    (first,) = cron.running_jobs["test"]
    job.command = sleeps
    await cron.maybe_launch_job(job)
    second = cron.running_jobs["test"][1]
    stream = cron._inflight_stream("test")
    try:
        await asyncio.wait_for(first.wait(), 20)
        await cron._handle_finished_job(first)
        await cron._drain_completions()
        await _drain_state_writes(cron)
        named = await _newest(cron, stream)
        assert (named["kind"], named["pid"]) == ("open", second.proc.pid)
        assert named["startedAt"] == second.started_at.isoformat()
        # the daemon is killed here, and the second run goes on
        started = platform.process_start_time
        monkeypatch.setattr(
            platform,
            "process_start_time",
            # the next daemon starts after the run
            lambda pid: time.time() if pid == os.getpid() else started(pid),
        )
        beside = cronstable.cron.Cron(None, config_yaml=config)
        await start_state(beside, _no_job_api(tmp_path))
        await _drain_state_writes(beside)
        assert await _newest(beside, stream) == named
        rows = await beside.state_backend.list_records(
            beside._run_stream("test")
        )
        assert [r["outcome"] for r in rows] == ["success"]
    finally:
        # Wait for Python initialization before sending CTRL_BREAK.
        await _wait_until(lambda: bool(second.output.lines))
        await second.cancel()
        await asyncio.wait_for(second.wait(), 20)
    after = cronstable.cron.Cron(None, config_yaml=config)
    await start_state(after, _no_job_api(tmp_path))
    await _drain_state_writes(after)
    rows = await after.state_backend.list_records(after._run_stream("test"))
    assert [r["outcome"] for r in rows] == ["success", "unknown"]
    assert "run started at " + named["startedAt"] in rows[1]["fail_reason"]


def _one_clock(monkeypatch):
    """Put the daemon and its runs on one wall clock that the test sets.

    Returns the holder: ``holder["now"]`` is the present instant.
    """
    holder = {"now": DT(2020, 1, 1)}
    _set_now(monkeypatch, holder)
    monkeypatch.setattr(
        "cronstable.job.datetime",
        SimpleNamespace(now=lambda tz=None: cron_mod.get_now(tz)),
    )
    return holder


async def test_run_recorded_late_keeps_the_instant_it_ended(monkeypatch):
    # The reaper records a killed run when its output drain ends, up to a
    # minute after the run ended, and a run that started in between can be
    # recorded first.  The row carries the instant the run ended, so the
    # newer run stays the job's last run and keeps its log ring.
    clock = _one_clock(monkeypatch)
    cron = cronstable.cron.Cron(None, config_yaml=_two_step_job("Forbid"))
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    # Wait for Python initialization before sending CTRL_BREAK.
    await _wait_until(lambda: bool(first.output.lines))
    clock["now"] = DT(2020, 1, 1, 0, 1)
    assert await cron.cancel_job_by_name("test") == 1
    clock["now"] = DT(2020, 1, 1, 0, 2)
    job.command = cmd_print(out="newer")
    await cron.launch_scheduled_job(job)
    second = cron.running_jobs["test"][1]
    await asyncio.wait_for(second.wait(), 20)
    await cron._handle_finished_job(second)
    clock["now"] = DT(2020, 1, 1, 0, 3)
    await asyncio.wait_for(first.wait(), 20)
    await cron._handle_finished_job(first)
    await cron._drain_completions()
    newer, late = cron.run_history["test"]
    assert (newer.outcome, late.outcome) == ("success", "cancelled")
    assert cron.last_run["test"] is newer
    assert list(newer.output.lines) == [("stdout", "newer\n")]
    assert not late.output.lines
    assert late.finished_at == DT(2020, 1, 1, 0, 1, tzinfo=UTC)
    assert late.duration == 60
    runs = cron.metrics.counters_snapshot()["jobs"]["test"]["runs"]
    assert (runs["success"], runs["cancelled"]) == (1, 1)


async def test_run_recorded_late_leaves_the_gate_to_the_newer_run(
    tmp_path, monkeypatch
):
    # onlyIfLastSucceeded judges the newest run by the instant it ended, in
    # memory and in the ledger.  A run that executionTimeout ended is
    # recorded as a failure after a newer success, and the gate stays open.
    clock = _one_clock(monkeypatch)
    cron = cronstable.cron.Cron(
        None,
        config_yaml=_two_step_job(
            "Replace",
            "    onlyIfLastSucceeded: true\n    executionTimeout: 60\n",
        ),
    )
    await start_state(
        cron,
        _state_cfg(
            _state_yaml(tmp_path) + "\n  jobApi:\n    enabled: false\n"
        ),
    )
    job = cron.cron_jobs["test"]
    await cron.launch_scheduled_job(job)
    (first,) = cron.running_jobs["test"]
    # Wait for Python initialization before sending CTRL_BREAK.
    await _wait_until(lambda: bool(first.output.lines))
    clock["now"] = DT(2020, 1, 1, 0, 1)
    first.execution_deadline = time.perf_counter()
    await asyncio.wait_for(first.wait(), 20)
    assert first.retcode == -100
    clock["now"] = DT(2020, 1, 1, 0, 2)
    job.command = cmd_print(out="newer")
    await cron.launch_scheduled_job(job)
    second = cron.running_jobs["test"][1]
    assert not first.replaced
    await asyncio.wait_for(second.wait(), 20)
    await cron._handle_finished_job(second)
    clock["now"] = DT(2020, 1, 1, 0, 3)
    await cron._handle_finished_job(first)
    await cron._drain_completions()
    await asyncio.gather(*list(cron._pending_state_writes))
    rows = cron.run_history["test"]
    assert [r.outcome for r in rows] == ["success", "failure"]
    assert cron.last_run["test"] is rows[0]
    assert await cron._depends_on_past_ok(job)
    recs = await cron.state_backend.list_records(cron._run_stream("test"))
    assert [(r["outcome"], r["finished_at"]) for r in recs] == [
        ("success", "2020-01-01T00:02:00+00:00"),
        ("failure", "2020-01-01T00:01:00+00:00"),
    ]
    assert all(r["ranAt"] == r["finished_at"] for r in recs)
    counters = cron.metrics.counters_snapshot()["jobs"]["test"]
    assert counters["runs"]["failure"] == 1
    assert counters["permanent_failures"] == 1
    # the ledger alone gives the same answer
    rows.clear()
    cron._last_real_outcome.clear()
    assert await cron._depends_on_past_ok(job)


_KEEP_TWO_JOB = (
    "jobs:\n  - name: j\n    command: 'true'\n    schedule: '* * * * *'\n"
    "    onlyIfLastSucceeded: true\n    archiveOutput: true\n"
)


def _keep_two(tmp_path):
    return _state_cfg(_state_yaml(tmp_path) + "\n  maxRunsPerJob: 2\n")


def _run_at(outcome, minute):
    """A row for a run that ended ``minute`` minutes into 2020."""
    dt = DT(2020, 1, 1, 0, minute, tzinfo=UTC)
    return JobRunInfo(
        outcome=outcome,
        exit_code=0 if outcome == "success" else -100,
        started_at=dt,
        finished_at=dt,
        fail_reason=None,
        output=JobOutputStream(),
    )


def _finished(recs):
    return [r["finished_at"][14:16] for r in recs]


@pytest.mark.parametrize("earlier", range(_PRUNE_EVERY_APPENDS))
async def test_run_recorded_late_leaves_the_prune_to_a_run_in_finish_order(
    tmp_path, monkeypatch, earlier
):
    # state.maxRunsPerJob: 2 keeps the two rows written last, and the
    # store prunes on one append in eight.  Two runs that executionTimeout
    # ended are recorded after the success that followed them.  Wherever
    # the cadence stands, the success stays in the ledger and in the
    # output archive, and the gate is open after a restart.
    clock = _one_clock(monkeypatch)
    clock["now"] = DT(2020, 1, 1, 1)
    cron = Cron(None, config_yaml=_KEEP_TWO_JOB)
    await start_state(cron, _keep_two(tmp_path))
    rows = [_run_at("success", minute) for minute in range(earlier)]
    rows += [
        _run_at("success", 30),
        _run_at("failure", 28),
        _run_at("failure", 29),
    ]
    for info in rows:
        cron._record_run("j", info)
    await _drain_state_writes(cron)
    backend = cron.state_backend
    assert "30" in _finished(await backend.list_records(cron._run_stream("j")))
    assert "30" in _finished(await backend.list_records(cron._log_stream("j")))
    booted = Cron(None, config_yaml=_KEEP_TWO_JOB)
    await start_state(booted, _keep_two(tmp_path))
    assert booted.last_run["j"].outcome == "success"
    assert await booted._depends_on_past_ok(booted.cron_jobs["j"])
    # the next run in finish order prunes down to the two rows written last
    for minute in range(31, 31 + _PRUNE_EVERY_APPENDS):
        cron._record_run("j", _run_at("success", minute))
    await _drain_state_writes(cron)
    recs = await backend.list_records(cron._run_stream("j"))
    assert len(recs) < 2 + _PRUNE_EVERY_APPENDS
    assert _finished(recs)[-1] == str(30 + _PRUNE_EVERY_APPENDS)


async def test_reconciled_row_out_of_finish_order_leaves_the_prune(
    tmp_path, monkeypatch
):
    # The row for an interrupted run carries the instant that run
    # started, which can precede the end of a run on record.  Its append
    # is the first of the boot, where the store prunes at once.
    clock = _one_clock(monkeypatch)
    clock["now"] = DT(2020, 1, 1, 1)
    cron = Cron(None, config_yaml=_KEEP_TWO_JOB)
    await start_state(cron, _keep_two(tmp_path))
    for info in (_run_at("success", 30), _run_at("failure", 28)):
        cron._record_run("j", info)
    await _drain_state_writes(cron)
    await _seed_orphan_open(cron, "j", started_at="2020-01-01T00:29:00+00:00")
    booted = Cron(None, config_yaml=_KEEP_TWO_JOB)
    await start_state(booted, _keep_two(tmp_path))
    await _drain_state_writes(booted)
    recs = await booted.state_backend.list_records(booted._run_stream("j"))
    assert [r["outcome"] for r in recs] == ["success", "failure", "unknown"]
    # the ledger alone opens the gate for the daemon after that one
    again = Cron(None, config_yaml=_KEEP_TWO_JOB)
    await start_state(again, _keep_two(tmp_path))
    assert await again._depends_on_past_ok(again.cron_jobs["j"])


async def test_row_older_than_a_last_run_from_the_future_still_prunes(
    tmp_path, monkeypatch
):
    # A wall clock that steps back leaves the job's last run ahead of the
    # present instant.  Every row is older than it until the clock passes
    # it, and the ledger keeps its bound meanwhile.
    clock = _one_clock(monkeypatch)
    clock["now"] = DT(2020, 1, 1, 1)
    cron = Cron(None, config_yaml=_KEEP_TWO_JOB)
    await start_state(cron, _keep_two(tmp_path))
    cron._record_run("j", _run_at("success", 59))
    clock["now"] = DT(2020, 1, 1, 0, 10)
    for minute in range(2 * _PRUNE_EVERY_APPENDS):
        cron._record_run("j", _run_at("success", minute % 10))
    await _drain_state_writes(cron)
    recs = await cron.state_backend.list_records(cron._run_stream("j"))
    assert len(recs) < 2 + _PRUNE_EVERY_APPENDS


async def test_run_cancelled_while_verifying_is_recorded_at_the_cancel(
    monkeypatch,
):
    # A run that is canceled while its check runs has ended: a second
    # cancel finds nothing to stop, and a Forbid fire starts.  Its wait()
    # returns once the check's output closes, and the row carries the
    # instant of the cancel.
    clock = _one_clock(monkeypatch)
    cron = cronstable.cron.Cron(
        None,
        config_yaml=(
            "jobs:\n  - name: test\n"
            + yaml_command(cmd_print())
            + "\n    verify:\n"
            + yaml_command(cmd_print_sleep_print("ready", 30, "done"), 6)
            + "\n      timeout: 60\n"
            + "    killTimeout: 1\n    concurrencyPolicy: Forbid\n"
            + '    schedule: "@reboot"\n'
        ),
    )
    job = cron.cron_jobs["test"]
    drained = asyncio.Event()
    drain = RunningJob._read_job_streams

    async def held_drain(self, **kwargs):
        if self._output_prefix:
            # the check: a process that it started holds its output
            await drained.wait()
        await drain(self, **kwargs)

    monkeypatch.setattr(RunningJob, "_read_job_streams", held_drain)
    await cron.launch_scheduled_job(job)
    (run,) = cron.running_jobs["test"]
    collected = asyncio.ensure_future(run.wait())
    try:
        # Wait for Python initialization before sending CTRL_BREAK.
        await _wait_until(lambda: bool(run.output.lines), tries=1000)
        clock["now"] = DT(2020, 1, 1, 0, 1)
        assert await cron.cancel_job_by_name("test") == 1
        assert run.ended and not collected.done()
        with pytest.raises(cron_mod.ApiActionError) as refused:
            await cron.cancel_job_by_name("test")
        assert refused.value.status == 409
        clock["now"] = DT(2020, 1, 1, 0, 2)
        # the fire needs no check of its own
        job.verify = None
        assert await cron.maybe_launch_job(job)
    finally:
        drained.set()
        for fired in cron.running_jobs["test"][1:]:
            await asyncio.wait_for(fired.wait(), 20)
        await asyncio.wait_for(collected, 20)
    await cron._handle_finished_job(run)
    (row,) = cron.run_history["test"]
    assert row.outcome == "cancelled"
    assert row.finished_at == DT(2020, 1, 1, 0, 1, tzinfo=UTC)


def test_finished_at_is_the_end_of_the_run_capped_at_now():
    # the clock of this module stands at 1999-12-31 12:00
    now = DT(1999, 12, 31, 12, 0, tzinfo=UTC)
    minute = datetime.timedelta(minutes=1)

    def finished_at(**attrs):
        return Cron._finished_at(SimpleNamespace(**attrs))

    assert finished_at(ended_at=now - minute) == now - minute
    # a wall clock stepped back since the run ended
    assert finished_at(ended_at=now + minute) == now
    # a run whose process never started, and a stand-in for a run
    assert finished_at(ended_at=None) == now
    assert finished_at() == now


async def test_handle_finished_job_skips_replaced(monkeypatch):
    # a job cancelled to make way for a replacement must not be reported as a
    # success or failure (and must not trigger retries).
    from types import SimpleNamespace

    cron = cronstable.cron.Cron(None)
    calls = []

    async def fake_failure(job):
        calls.append(("failure", job))

    async def fake_success(job):
        calls.append(("success", job))

    monkeypatch.setattr(cron, "handle_job_failure", fake_failure)
    monkeypatch.setattr(cron, "handle_job_success", fake_success)

    job = SimpleNamespace(
        config=SimpleNamespace(name="test", concurrencyScope="node"),
        replaced=True,
        cancelled=False,
        fail_reason="command exited with code -15",
        retcode=-15,
        stdout=None,
        stderr=None,
        started_at=None,
        output=JobOutputStream(),
    )
    cron.running_jobs["test"].append(job)
    await cron._handle_finished_job(job)

    assert calls == []  # replaced -> neither reported
    assert "test" not in cron.running_jobs  # still cleaned up
    assert "test" not in cron.last_run  # replaced runs aren't recorded
    assert "test" not in cron.run_history  # nor added to history


async def test_handle_finished_job_replaced_busts_memos(monkeypatch):
    # a replaced instance records no run row, but its removal still flips
    # the payload's running flag: the memo bust must fire before the
    # replaced early return, not be skipped with the run recording.
    from types import SimpleNamespace

    cron = cronstable.cron.Cron(None)
    busts = []
    monkeypatch.setattr(
        cron, "_bust_response_memos", lambda: busts.append(1)
    )

    job = SimpleNamespace(
        config=SimpleNamespace(name="test", concurrencyScope="node"),
        replaced=True,
        cancelled=False,
        fail_reason=None,
        retcode=None,
        stdout=None,
        stderr=None,
        started_at=None,
        output=JobOutputStream(),
    )
    cron.running_jobs["test"].append(job)
    await cron._handle_finished_job(job)

    assert busts  # the running flag flip renders on the next poll
    assert "test" not in cron.running_jobs


async def test_handle_finished_job_reports_normal_failure(monkeypatch):
    from types import SimpleNamespace

    cron = cronstable.cron.Cron(None)
    calls = []

    async def fake_failure(job):
        calls.append(("failure", job))

    async def fake_success(job):
        calls.append(("success", job))

    monkeypatch.setattr(cron, "handle_job_failure", fake_failure)
    monkeypatch.setattr(cron, "handle_job_success", fake_success)

    job = SimpleNamespace(
        config=SimpleNamespace(name="test", concurrencyScope="node"),
        replaced=False,
        cancelled=False,
        start_failed=False,
        fail_reason="command exited with code 2",
        retcode=2,
        stdout=None,
        stderr=None,
        started_at=None,
        output=JobOutputStream(),
    )
    cron.running_jobs["test"].append(job)
    await cron._handle_finished_job(job)
    # the report+retry-arm sequence runs as a spawned per-job task now
    await cron._drain_completions()

    assert calls == [("failure", job)]
    # the finished run is recorded for the web UI
    assert cron.last_run["test"].outcome == "failure"
    assert cron.last_run["test"].exit_code == 2
    # ...and appended to the bounded run history
    assert [r.outcome for r in cron.run_history["test"]] == ["failure"]


async def test_reaper_finishes_whole_batch_when_one_job_raises(
    monkeypatch, caplog
):
    # Regression: one job failing to finish must not take the rest of the
    # reaper's batch with it, nor strand the DAG-task completions that batch
    # has already buffered.
    #
    # Reachable in production: _handle_finished_job awaits
    # _job_api.finish_run, which touches the state backend (locks.release_all)
    # and can raise JobStateError("state backend is unavailable", 503). That
    # call used to be unguarded, with flush_completions after it inside the
    # same try, so a single raise (a) abandoned the jobs the batch had not
    # reached yet and (b) skipped the flush, leaving the completions buffered
    # by the jobs already handled RUNNING in their dag_run until some
    # unrelated later job reached the next flush; nothing else drains
    # _completion_buffer (_retry_completions only sees _pending_completions).
    # Batching is what turned a per-job failure into a cross-job one.
    import logging
    from types import SimpleNamespace

    from cronstable.jobstate import JobStateError

    cron = cronstable.cron.Cron(None)
    # shutdown already signalled, so the reaper returns as soon as the running
    # set drains: one batch is all this test needs.
    cron._stop_event.set()

    class FakeRunningJob:
        # only what the reaper touches: a wait() for an already-exited
        # process and a name for the log line. A class rather than a
        # SimpleNamespace because the reaper keys its wait-task map (and its
        # done set) by job, and SimpleNamespace is unhashable.
        def __init__(self, name):
            self.config = SimpleNamespace(name=name)

        async def wait(self):
            return None

    for name in ("t1", "t2", "t3"):
        cron.running_jobs[name] = [FakeRunningJob(name)]

    ref = ("dag", "run-key")
    handled = []

    async def fake_handle_finished_job(job):
        # mirrors the real handler's order: the instance leaves running_jobs
        # first, then finish_run (which is what 503s), then the completion is
        # buffered for the batch flush.
        cron.running_jobs.pop(job.config.name, None)
        handled.append(job.config.name)
        if len(handled) == 2:
            # the second job of the batch to be handled fails. done_jobs is a
            # set, so which job that is is not fixed; failing on the second
            # one guarantees both a completion already buffered (to strand)
            # and a job not yet reached (to abandon), whatever the order.
            raise JobStateError("state backend is unavailable", status=503)
        cron._dag._completion_buffer.setdefault(ref, []).append(
            {"taskkey": job.config.name}
        )

    recorded = []

    async def fake_flush_run_completions(run_ref, entries):
        recorded.extend((run_ref, entry["taskkey"]) for entry in entries)

    monkeypatch.setattr(cron, "_handle_finished_job", fake_handle_finished_job)
    monkeypatch.setattr(
        cron._dag, "_flush_run_completions", fake_flush_run_completions
    )

    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        try:
            # the fixed reaper awaits no timer: it drains the batch, flushes
            # and returns. Only a regression is still running here, parked in
            # the whole-loop handler's 1-second back-off.
            await asyncio.wait_for(reaper, timeout=0.5)
        except TimeoutError:
            reaper.cancel()
            await asyncio.gather(reaper, return_exceptions=True)

    # (a) the raise did not abandon the rest of the batch
    assert sorted(handled) == ["t1", "t2", "t3"]
    # (b) ...nor skip the flush: every completion buffered around it was
    # recorded (the raiser never got as far as buffering its own), leaving
    # the buffer drained rather than stranded.
    assert sorted(key for _, key in recorded) == sorted(
        name for name in handled if name != handled[1]
    )
    assert all(run_ref == ref for run_ref, _ in recorded)
    assert cron._dag._completion_buffer == {}
    # and it stayed a per-job event: the whole-loop handler (whose back-off
    # stalls the reaper for a second) never saw it.
    messages = [r.message for r in caplog.records]
    assert any("bug (6)" in m for m in messages)
    assert not any("bug (3)" in m for m in messages)


async def test_reaper_flushes_completions_even_when_the_batch_unwinds(
    monkeypatch,
):
    # The companion to the test above, pinning the OTHER half of the fix.
    # That one is satisfied by the per-job try/except alone: it swallows the
    # JobStateError before anything can escape the batch loop, so it would
    # still pass with the try/finally removed. This one uses CancelledError,
    # which the per-job guard deliberately re-raises, so the flush is reached
    # only because it sits in a finally. Without it, the completions the
    # batch had already buffered are lost on the way out.
    from types import SimpleNamespace

    cron = cronstable.cron.Cron(None)
    cron._stop_event.set()

    class FakeRunningJob:
        def __init__(self, name):
            self.config = SimpleNamespace(name=name)

        async def wait(self):
            return None

    for name in ("t1", "t2"):
        cron.running_jobs[name] = [FakeRunningJob(name)]

    ref = ("dag", "run-key")
    handled = []

    async def fake_handle_finished_job(job):
        cron.running_jobs.pop(job.config.name, None)
        handled.append(job.config.name)
        if len(handled) == 2:
            # escapes the per-job guard by design
            raise asyncio.CancelledError()
        cron._dag._completion_buffer.setdefault(ref, []).append(
            {"taskkey": job.config.name}
        )

    recorded = []

    async def fake_flush_run_completions(run_ref, entries):
        recorded.extend((run_ref, entry["taskkey"]) for entry in entries)

    monkeypatch.setattr(cron, "_handle_finished_job", fake_handle_finished_job)
    monkeypatch.setattr(
        cron._dag, "_flush_run_completions", fake_flush_run_completions
    )

    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    # the cancellation propagates out of the reaper, which is correct: what
    # matters is that the buffered completion was flushed on the way.
    await asyncio.gather(reaper, return_exceptions=True)

    assert recorded == [(ref, handled[0])]
    assert cron._dag._completion_buffer == {}


class _EventRunningJob:
    # what the reaper touches, over a process exit the test controls:
    # wait() returns once `exit` is set, and `filed` is set after the
    # reaper's done callback (registered first, so it runs first) has
    # filed the job for its next batch.
    def __init__(self, name):
        self.config = SimpleNamespace(name=name)
        self.exit = asyncio.Event()
        self.filed = asyncio.Event()
        self.waiting = asyncio.Event()
        self.wait_calls = 0

    async def wait(self):
        self.wait_calls += 1
        self.waiting.set()
        await self.exit.wait()
        asyncio.current_task().add_done_callback(lambda _t: self.filed.set())


@pytest.mark.parametrize("count", [100, 200])
async def test_reaper_registration_work_is_linear(monkeypatch, count):
    cron = Cron(None)
    visits = 0

    class CountedJobs(list):
        def __iter__(self):
            nonlocal visits
            for job in super().__iter__():
                visits += 1
                yield job

    jobs = [_EventRunningJob(str(i // 2)) for i in range(count)]
    for job in jobs:
        cron.running_jobs.setdefault(job.config.name, CountedJobs()).append(
            job
        )

    handled = asyncio.Queue()

    async def finish(job):
        cron._remove_running_instance(job)
        handled.put_nowait(job)

    monkeypatch.setattr(cron, "_handle_finished_job", finish)
    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    try:
        await asyncio.wait_for(jobs[-1].waiting.wait(), timeout=2)
        for job in jobs:
            job.exit.set()
            assert await asyncio.wait_for(handled.get(), timeout=2) is job
    finally:
        for job in jobs:
            job.exit.set()
        cron.signal_shutdown()
        await asyncio.wait_for(reaper, timeout=2)

    assert all(job.wait_calls == 1 for job in jobs)
    assert not cron.running_jobs
    assert visits <= count, (
        f"{count} staggered completions visited {visits} running instances; "
        "registration must scan the running set at most once"
    )


async def test_reaper_registers_launches_while_idle_and_busy(monkeypatch):
    cron = Cron(None)
    parked = asyncio.Event()
    original_wait = cron._jobs_running.wait

    async def wait_for_launch():
        parked.set()
        return await original_wait()

    monkeypatch.setattr(cron._jobs_running, "wait", wait_for_launch)
    handled = asyncio.Queue()

    async def finish(job):
        cron._remove_running_instance(job)
        handled.put_nowait(job)

    monkeypatch.setattr(cron, "_handle_finished_job", finish)
    jobs = [_EventRunningJob("same-name") for _ in range(2)]
    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    try:
        await asyncio.wait_for(parked.wait(), timeout=2)
        for job in jobs:
            cron._add_running_instance(job)
            await asyncio.wait_for(job.waiting.wait(), timeout=2)
        for job in jobs:
            job.exit.set()
            assert await asyncio.wait_for(handled.get(), timeout=2) is job
    finally:
        for job in jobs:
            job.exit.set()
        cron.signal_shutdown()
        await asyncio.wait_for(reaper, timeout=2)

    assert all(job.wait_calls == 1 for job in jobs)
    assert not cron.running_jobs
    assert not cron._reaper_pending


async def test_reaper_drains_launch_during_completion_handler(monkeypatch):
    cron = Cron(None)
    first, second = (
        _EventRunningJob("same-name"),
        _EventRunningJob("same-name"),
    )
    cron._add_running_instance(first)
    handled = asyncio.Queue()
    release = asyncio.Event()

    async def finish(job):
        cron._remove_running_instance(job)
        handled.put_nowait(job)
        if job is first:
            await release.wait()

    monkeypatch.setattr(cron, "_handle_finished_job", finish)
    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    try:
        first.exit.set()
        assert await asyncio.wait_for(handled.get(), timeout=2) is first
        cron._add_running_instance(second)
        second.exit.set()
        cron.signal_shutdown()
        release.set()
        assert await asyncio.wait_for(handled.get(), timeout=2) is second
    finally:
        first.exit.set()
        second.exit.set()
        release.set()
        cron.signal_shutdown()
        await asyncio.wait_for(reaper, timeout=2)

    assert first.wait_calls == second.wait_calls == 1
    assert not cron.running_jobs
    assert not cron._reaper_pending


async def test_reaper_releases_removed_pending_instance_and_parks(monkeypatch):
    import gc
    import weakref

    cron = Cron(None)
    job = _EventRunningJob("removed")
    ref = weakref.ref(job)
    cron._add_running_instance(job)
    cron._remove_running_instance(job, missing_ok=True)
    del job
    gc.collect()
    assert ref() is None

    idle_states = asyncio.Queue()
    original_wait = cron._jobs_running.wait

    async def wait_for_launch():
        idle_states.put_nowait(cron._jobs_running.is_set())
        await asyncio.sleep(0)
        return await original_wait()

    monkeypatch.setattr(cron._jobs_running, "wait", wait_for_launch)
    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    try:
        assert await asyncio.wait_for(idle_states.get(), timeout=2) is False
        assert not reaper.done()
    finally:
        cron.signal_shutdown()
        await asyncio.wait_for(reaper, timeout=2)


async def test_reaper_retries_handler_failure_before_instance_removal(
    monkeypatch, caplog
):
    cron = Cron(None)
    job = _EventRunningJob("retry-cleanup")
    job.exit.set()
    cron._add_running_instance(job)
    cron.signal_shutdown()
    attempts = 0

    async def finish(job):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("cleanup failed")
        cron._remove_running_instance(job)

    monkeypatch.setattr(cron, "_handle_finished_job", finish)
    await asyncio.wait_for(cron._wait_for_running_jobs(), timeout=2)
    assert attempts == 2
    assert not cron.running_jobs
    assert not cron._reaper_pending
    assert "bug (6)" in caplog.text


@pytest.mark.parametrize(
    "ending, bug",
    [("cancelled", "bug (9)"), ("raised", "bug (2)")],
    ids=["cancelled", "raised"],
)
async def test_reaper_finishes_a_job_whose_wait_task_failed(
    monkeypatch, caplog, ending, bug
):
    # A wait task that ends canceled, or with an error, still has its job
    # finished, and the reaper goes on to the next job.
    cron = Cron(None)

    class FailedWait(_EventRunningJob):
        async def wait(self):
            await super().wait()
            if ending == "cancelled":
                raise asyncio.CancelledError
            raise RuntimeError("wait failed")

    failed, later = FailedWait("failed"), _EventRunningJob("later")
    handled = asyncio.Queue()

    async def finish(job):
        cron._remove_running_instance(job)
        handled.put_nowait(job)

    monkeypatch.setattr(cron, "_handle_finished_job", finish)
    cron._add_running_instance(failed)
    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    try:
        failed.exit.set()
        assert await asyncio.wait_for(handled.get(), timeout=2) is failed
        cron._add_running_instance(later)
        later.exit.set()
        assert await asyncio.wait_for(handled.get(), timeout=2) is later
    finally:
        failed.exit.set()
        later.exit.set()
        cron.signal_shutdown()
        await asyncio.wait({reaper}, timeout=2)
    assert reaper.done() and not reaper.cancelled()
    assert not cron.running_jobs
    assert not cron._reaper_pending
    assert bug in caplog.text


async def test_reaper_parks_between_batches(monkeypatch):
    # The reaper clears `completed` at the start of every batch. Without
    # the clear, the standing completion wait resolves at once on every
    # pass and the reaper spins through empty batches (each ending in a
    # flush) for as long as any job is running.
    cron = cronstable.cron.Cron(None)
    cron._stop_event.set()
    first, second = _EventRunningJob("t1"), _EventRunningJob("t2")
    cron.running_jobs["t1"] = [first]
    cron.running_jobs["t2"] = [second]
    flushes = 0

    async def fake_handle_finished_job(job):
        cron.running_jobs.pop(job.config.name, None)

    async def counting_flush():
        nonlocal flushes
        flushes += 1

    monkeypatch.setattr(cron, "_handle_finished_job", fake_handle_finished_job)
    monkeypatch.setattr(cron._dag, "flush_completions", counting_flush)

    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    first.exit.set()
    await first.filed.wait()
    # t2 stays running for a while after t1's batch: a parked reaper runs
    # no batch in that window.
    await asyncio.sleep(0.05)
    second.exit.set()
    await asyncio.wait_for(reaper, timeout=2)
    # one batch per completion; a spinning reaper flushes thousands of times
    assert flushes <= 3


async def test_reaper_handles_a_completion_filed_mid_batch_without_parking(
    monkeypatch,
):
    # A job that finishes while an earlier job's handler is awaited is
    # filed for the next batch, and the reaper runs that batch without
    # re-entering asyncio.wait (the `if not finished` gate).
    cron = cronstable.cron.Cron(None)
    cron._stop_event.set()
    first, second = _EventRunningJob("t1"), _EventRunningJob("t2")
    cron.running_jobs["t1"] = [first]
    cron.running_jobs["t2"] = [second]
    handled = []
    release = asyncio.Event()

    async def fake_handle_finished_job(job):
        cron.running_jobs.pop(job.config.name, None)
        handled.append(job.config.name)
        if job.config.name == "t1":
            await release.wait()

    async def fake_flush():
        return None

    real_wait = asyncio.wait
    entries = 0

    async def counting_wait(fs, **kwargs):
        nonlocal entries
        entries += 1
        return await real_wait(fs, **kwargs)

    monkeypatch.setattr(cron, "_handle_finished_job", fake_handle_finished_job)
    monkeypatch.setattr(cron._dag, "flush_completions", fake_flush)
    monkeypatch.setattr(cronstable.cron.asyncio, "wait", counting_wait)

    reaper = asyncio.create_task(cron._wait_for_running_jobs())
    first.exit.set()
    await first.filed.wait()
    await _wait_until(lambda: handled == ["t1"])
    # t1's handler is parked: t2 finishes and is filed for the next batch
    second.exit.set()
    await second.filed.wait()
    release.set()
    await asyncio.wait_for(reaper, timeout=2)
    assert handled == ["t1", "t2"]
    assert entries == 1


def test_simple_config_file(tracing_running_job):
    config_arg = str(Path(__file__).parent / "testconfig.yaml")
    cronstable.cron.Cron(config_arg)


RETRYING_JOB_THAT_FAILS2 = (
    "jobs:\n  - name: test\n"
    + yaml_command(cmd_print(out="foobar", code=2))
    + """
    schedule: "@reboot"
    onFailure:
      retry:
        maximumRetries: 1
        initialDelay: 0.4
        maximumDelay: 1
        backoffMultiplier: 1
"""
)


async def test_concurrency_and_backoff(monkeypatch, tracing_running_job):  # noqa: C901
    # This test runs against the REAL wall clock (get_now maps perf_counter
    # 1:1 onto simulated time from START_TIME), spawning two real subprocesses:
    # the @reboot job fails, then its single retry fires initialDelay (0.4s)
    # later. numjobs must reach 2 before the wait_and_quit loop stops at
    # STOP_TIME. Keep this window WIDE (2s): the retry's launch is anchored to
    # when the FIRST job's subprocess finishes failing, and Windows/CI process
    # spawn latency is both large and variable (100-300ms). A tight window
    # (the retry delay nearly filling it) leaves only tens of ms of slack, so a
    # slow spawn pushes the retry's launch past STOP_TIME and the second job is
    # never counted -- a load-sensitive flake seen on the windows-latest CI
    # runners (assert 1 == 2). Do not shrink it back.
    START_TIME = datetime.datetime(
        year=1999,
        month=12,
        day=31,
        hour=12,
        minute=0,
        second=59,
        microsecond=750000,
    )
    STOP_TIME = datetime.datetime(
        year=1999,
        month=12,
        day=31,
        hour=12,
        minute=1,
        second=1,
        microsecond=750000,
    )

    t0 = time.perf_counter()

    def get_now(timezone):
        now = START_TIME + datetime.timedelta(
            seconds=(time.perf_counter() - t0)
        )
        if timezone is not None:
            if now.tzinfo is None:
                now = now.replace(tzinfo=timezone)
            else:
                now = now.astimezone(timezone)
        return now

    def get_reltime(ts):
        return START_TIME + datetime.timedelta(seconds=(ts - t0))

    monkeypatch.setattr("cronstable.cron.get_now", get_now)

    cron = cronstable.cron.Cron(None, config_yaml=RETRYING_JOB_THAT_FAILS2)

    events = []
    numjobs = 0

    async def wait_and_quit():
        nonlocal numjobs
        known_jobs = {}
        pending_jobs = set()
        running_jobs = set()
        while get_now(None) < STOP_TIME:
            try:
                ts, event, job = await asyncio.wait_for(
                    tracing_running_job._TRACE.get(), 0.1
                )
            except TimeoutError:
                continue
            try:
                jobnum = known_jobs[job]
            except KeyError:
                if known_jobs:
                    jobnum = max(known_jobs.values()) + 1
                else:
                    jobnum = 1
                known_jobs[job] = jobnum
                pending_jobs.add(jobnum)
                running_jobs.add(jobnum)
                numjobs += 1
            print(get_reltime(ts), event, jobnum)
            events.append((jobnum, event))
            if event in {"report_success", "report_permanent_failure"}:
                pending_jobs.discard(jobnum)
            if event in {
                "report_success",
                "report_permanent_failure",
                "cancelled",
            }:
                running_jobs.discard(jobnum)
        cron.signal_shutdown()

    await asyncio.gather(wait_and_quit(), cron.run())
    import pprint

    pprint.pprint(events)
    assert numjobs == 2


@pytest.mark.parametrize(
    "value_in, out",
    [
        (10, "in 10 seconds"),
        (305.0, "in 5 minutes"),
        (5000.0, "in 83 minutes"),
        (50000.0, "in 13 hours"),
        (500000.0, "in 5 days"),
    ],
)
def test_naturaltime(value_in, out):
    got_out = cronstable.cron.naturaltime(value_in)
    assert got_out == out


async def test_schedule_retry_job_disappeared():
    # a job removed from config while a retry is pending must not raise
    # UnboundLocalError; the retry is simply skipped.
    cron = cronstable.cron.Cron(None)
    await cron.schedule_retry_job("nonexistent", 0.0, 0)
    assert "nonexistent" not in cron.retry_state


async def test_schedule_retry_job_abandoned_when_no_longer_owner():
    # H1 regression: a retry can outlive the leadership it started under (a
    # partition / quorum loss moved ownership while it slept). It must re-check
    # the gate and abandon rather than relaunch -- relaunching here while the
    # new owner also runs it on its next tick is the split-brain double-run
    # the abstraction exists to prevent. Abandonment requires ANOTHER node to
    # be positively identified as the owner (a quorate, conflict-free view);
    # a transient denial defers instead (see the blip test below).
    import types

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True
    cron.cluster_manager = types.SimpleNamespace(
        distribution="single-leader",
        is_leader=lambda: False,  # leadership moved away...
        is_quorate=lambda: True,  # ...under a trustworthy quorate view
        is_available_leader=lambda: False,  # another node positively owns it
        has_conflict=lambda: False,
        view_settled=lambda: True,  # a converged view, not the settle hold
    )
    job = types.SimpleNamespace(
        name="j", clusterPolicy="Leader", pool=None, concurrencyPolicy="Allow"
    )
    cron.cron_jobs["j"] = job
    state = JobRetryState(0.1, 2, 1)
    cron.retry_state["j"] = state  # a pending retry
    await cron.schedule_retry_job("j", 0.0, 0)
    # abandoned (not relaunched) and the stale retry state cleared
    assert "j" not in cron.retry_state
    assert "j" not in cron.running_jobs
    # ...and the escaped-state relaunch path is closed (see the test below)
    assert state.cancelled is True


async def test_schedule_retry_job_survives_transient_gate_blip(monkeypatch):
    # A retry waking during a TRANSIENT fail-closed condition (lost quorum, a
    # nodeName/size/policy conflict, a backend read error) must NOT abandon
    # the chain: this node may still be the rightful owner, and for the
    # wiki's keep-alive pattern (@reboot + maximumRetries: -1 + Leader) there
    # is no next scheduled firing -- reboot_ran was recorded before the first
    # launch, so an abandonment during a one-interval blip would mean no node
    # ever restarts the process. The retry defers and re-checks the gate,
    # relaunching once the blip clears.
    import types

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True
    quorate = False  # a one-interval quorum blip

    cron.cluster_manager = types.SimpleNamespace(
        distribution="single-leader",
        is_leader=lambda: quorate,  # this node leads again once quorum returns
        is_quorate=lambda: quorate,
        is_available_leader=lambda: True,  # nobody else positively owns it
        has_conflict=lambda: False,
        view_settled=lambda: True,
    )
    launched = []
    monkeypatch.setattr(
        cron,
        "maybe_launch_job",
        lambda job: launched.append(job.name) or _noop(),
    )
    job = types.SimpleNamespace(
        name="j", clusterPolicy="Leader", pool=None, concurrencyPolicy="Allow"
    )
    cron.cron_jobs["j"] = job
    state = JobRetryState(0.01, 1, 0.01)
    cron.retry_state["j"] = state
    task = asyncio.create_task(cron.schedule_retry_job("j", 0.01, 1))
    await asyncio.sleep(0.1)  # the retry wakes mid-blip and defers
    assert launched == []  # not relaunched while the gate is closed...
    assert "j" in cron.retry_state  # ...but the chain survives the blip
    assert state.cancelled is False
    quorate = True  # blip over: this node is the owner again
    await asyncio.wait_for(task, timeout=5)
    assert launched == ["j"]  # the kept retry relaunched the job


async def test_schedule_retry_job_defers_during_unsettled_view(
    monkeypatch, caplog
):
    # Reviewer regression on the abandon/defer split: a QUORATE but not yet
    # SETTLED view (a freshly rebuilt gossip manager whose current-build
    # agreeing peers have not all re-attested its new instance_id; quorum only
    # needs a majority, the settle hold waits for every such peer) holds
    # is_available_leader() False even on the rightful owner. That hold is a
    # transient fail-closed denial, not a positive ownership move: abandoning
    # there would end an @reboot keep-alive (maximumRetries: -1) chain
    # cluster-wide, since reboot_ran was recorded before the first launch.
    # The retry must defer and relaunch once the view settles.
    import types

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True
    settled = False  # the ~2-interval re-attestation window

    cron.cluster_manager = types.SimpleNamespace(
        distribution="single-leader",
        is_leader=lambda: False,
        is_quorate=lambda: True,  # quorate the whole time
        is_available_leader=lambda: settled,  # held closed while unsettled
        has_conflict=lambda: False,
        view_settled=lambda: settled,
    )
    # while unsettled, the gate denial must read as transient, never a move
    job = types.SimpleNamespace(
        name="j",
        clusterPolicy="PreferLeader",
        pool=None,
        concurrencyPolicy="Allow",
    )
    assert cron._cluster_owner_moved(job) is False
    launched = []
    monkeypatch.setattr(
        cron,
        "maybe_launch_job",
        lambda job: launched.append(job.name) or _noop(),
    )
    monkeypatch.setattr(cronstable.cron, "RETRY_GATE_RECHECK_FLOOR", 0.01)
    cron.cron_jobs["j"] = job
    state = JobRetryState(0.01, 1, 0.01)
    cron.retry_state["j"] = state
    import logging

    with caplog.at_level(logging.DEBUG, logger="cronstable"):
        task = asyncio.create_task(cron.schedule_retry_job("j", 0.01, 1))
        await asyncio.sleep(0.1)  # the retry wakes mid-hold and defers
        assert launched == []  # not relaunched while the gates are held...
        assert "j" in cron.retry_state  # ...but the chain was NOT abandoned
        assert state.cancelled is False
        settled = True  # peers re-attested: the hold lifts, this node owns it
        await asyncio.wait_for(task, timeout=5)
    assert launched == ["j"]  # the kept retry relaunched the job
    # log cadence: the deferral is announced once at INFO; the re-checks that
    # follow (about one per second at the recheck floor) repeat only at DEBUG,
    # so a long gate-closed outage cannot spam the log.
    deferred = [r for r in caplog.records if "deferred" in r.message]
    assert len(deferred) > 1  # the loop really re-checked several times
    assert [r.levelno for r in deferred].count(logging.INFO) == 1
    assert all(r.levelno in (logging.INFO, logging.DEBUG) for r in deferred)
    # (a settled view where the gate STAYS False is the genuine move case,
    # covered by test_schedule_retry_job_abandoned_when_no_longer_owner)


async def test_retry_abandonment_cancels_state_and_records(caplog):
    # The ownership-move abandonment must (a) set state.cancelled BEFORE
    # dropping the state: a RunningJob launched while the retry sat pending
    # (a manual API start, a concurrencyPolicy Allow overlap) captured this
    # same JobRetryState, and its own later failure would otherwise re-arm a
    # retry on the untracked state -- which cancel_job_retries can never find
    # or cancel, so the orphan would relaunch the job after a later success;
    # and (b) end the sequence loudly: a WARNING naming the actual cause plus
    # a run-history record, not one INFO line.
    import logging
    import types

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True
    cron.cluster_manager = types.SimpleNamespace(
        distribution="single-leader",
        is_leader=lambda: False,
        is_quorate=lambda: True,
        is_available_leader=lambda: False,  # another node positively owns it
        has_conflict=lambda: False,
        view_settled=lambda: True,
    )
    job = types.SimpleNamespace(
        name="j", clusterPolicy="Leader", pool=None, concurrencyPolicy="Allow"
    )
    cron.cron_jobs["j"] = job
    state = JobRetryState(0.1, 2, 1)
    cron.retry_state["j"] = state
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron.schedule_retry_job("j", 0.0, 1)
    assert "j" not in cron.retry_state
    assert state.cancelled is True  # kills the rogue-relaunch path
    warnings = [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING and "abandoned" in r.message
    ]
    assert len(warnings) == 1
    assert "moved ownership" in warnings[0].message
    # the sequence's end is visible in the run history / dashboard
    assert cron.last_run["j"].outcome == "cancelled"
    assert "ownership moved" in cron.last_run["j"].fail_reason
    assert [r.outcome for r in cron.run_history["j"]] == ["cancelled"]

    # rogue-relaunch closure: a concurrent RunningJob that captured this same
    # state must now end its own failing run permanently instead of re-arming
    # a retry on the untracked state.
    reported = []

    async def _report_failure():
        reported.append("failure")

    async def _report_permanent_failure():
        reported.append("permanent_failure")

    running = types.SimpleNamespace(
        config=types.SimpleNamespace(
            name="j",
            onFailure={
                "retry": {
                    "maximumRetries": -1,
                    "initialDelay": 0.1,
                    "maximumDelay": 1,
                    "backoffMultiplier": 2,
                }
            },
        ),
        stdout=None,
        stderr=None,
        retry_state=state,
        report_failure=_report_failure,
        report_permanent_failure=_report_permanent_failure,
    )
    await cron.handle_job_failure(running)
    assert reported == ["failure", "permanent_failure"]
    assert "j" not in cron.retry_state  # no orphan retry was re-armed


def test_cluster_allows_fails_closed_on_backend_error():
    # crash-safety: a backend read that raises must not escape _cluster_allows
    # (spawn_jobs runs outside the run loop's try/except, so it would kill the
    # scheduler); the gate fails closed instead.
    import types

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    def boom():
        raise RuntimeError("backend bug")

    cron.cluster_manager = types.SimpleNamespace(
        distribution="single-leader",
        is_leader=boom,
        is_available_leader=boom,
        has_conflict=lambda: False,
    )
    leader = types.SimpleNamespace(clusterPolicy="Leader", name="j")
    prefer = types.SimpleNamespace(clusterPolicy="PreferLeader", name="j")
    assert cron._cluster_allows(leader) is False
    assert cron._cluster_allows(prefer) is False
    # EveryNode never touches the backend, so it still runs
    every = types.SimpleNamespace(clusterPolicy="EveryNode", name="j")
    assert cron._cluster_allows(every) is True


async def test_run_survives_config_error(tmp_path, monkeypatch, run_cron):
    # If the reparse raises (e.g. the config became invalid on reload), run()
    # must log it and keep running the previously-loaded jobs, not crash with
    # UnboundLocalError when the housekeeping block later inspects `config`.
    # The reparse now runs off the event loop (reload_config ->
    # run_in_executor(parse_config)), so make parse_config itself fail after a
    # clean load at construction.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(TWO_JOBS)
    cron = cronstable.cron.Cron(str(cfg))
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    monkeypatch.setattr("cronstable.cron.next_sleep_interval", lambda *a: 0.01)

    def boom(*args, **kwargs):
        raise ConfigError("boom")

    # reload_config now skips the reparse when the file is unchanged on disk,
    # so touch it (a real "config edited to something invalid on reload"
    # scenario bumps mtime) to defeat the skip; the failed parse never records
    # a new fingerprint, so every subsequent tick still sees the change and
    # retries.
    cfg.write_text(TWO_JOBS + "\n# edited\n")
    monkeypatch.setattr("cronstable.cron.parse_config_with_sources", boom)

    task = run_cron(cron)
    # the reparse fails on every housekeeping tick, but the daemon must
    # stay up (no UnboundLocalError, no escape) and keep the jobs it had.
    await asyncio.sleep(0.1)
    assert not task.done()
    assert set(cron.cron_jobs) == {"alpha", "beta"}  # unchanged
    # the failed reload flips the standard "config broken on disk" signal
    # (cronstable_config_last_reload_successful) even though the parse ran
    # off the loop, in a worker thread.
    assert cron.metrics._last_reload_ok is False


async def test_run_survives_a_pooled_fire_whose_pool_is_unreadable(
    tmp_path, monkeypatch, caplog, run_cron
):
    # Nothing in run() catches an error of a scheduled fire, so a pool
    # document that cannot be read costs only that fire.
    from cronstable.pools import NAMESPACE

    cfg = tmp_path / "c.yaml"
    cfg.write_text(
        "state:\n  path: {}\n  jobApi:\n    enabled: false\n"
        "pools:\n  database:\n    slots: 2\n    maxQueued: 4\n"
        "jobs:\n  - name: one\n".format(tmp_path / "state")
        + yaml_command(cmd_print())
        + '\n    schedule: "@reboot"\n    pool: database\n'
    )
    # a first daemon writes the pool's document, for there to be one to
    # damage
    first = cronstable.cron.Cron(str(cfg))
    await first.start_stop_state((await first.reload_config()).state_config)
    try:
        await first._pools.snapshot()
        _lock, path = first.state_backend._doc_paths(NAMESPACE, "database")
    finally:
        await first._pools.close()
        await first.start_stop_state(None)
    Path(path).write_bytes(b"{not json")

    monkeypatch.setattr("cronstable.cron.next_sleep_interval", lambda *a: 0.01)
    cron = cronstable.cron.Cron(str(cfg))
    with caplog.at_level("WARNING", logger="cronstable"):
        task = run_cron(cron)
        await _wait_until(
            lambda: task.done()
            or "Job one could not enter pool database" in caplog.text,
            tries=3000,
        )
    assert not task.done()
    assert "Job one could not enter pool database" in caplog.text
    assert not cron.running_jobs


async def test_config_guard_runs_before_every_parse(
    tmp_path, monkeypatch, run_cron
):
    # The Windows service host uses this hook to check configuration
    # ownership before parsing, so it never reads a rejected location.
    # Rejection has the same effect as invalid configuration: construction
    # fails, and a reload keeps the current jobs.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(TWO_JOBS)
    refused = []
    asked = []

    def guard(config_arg):
        asked.append(config_arg)
        if refused:
            raise ConfigError(refused[0])

    parsed = []
    real_parse = cronstable.cron.parse_config_with_sources

    def recording_parse(arg):
        parsed.append(arg)
        return real_parse(arg)

    monkeypatch.setattr(
        "cronstable.cron.parse_config_with_sources", recording_parse
    )
    refused.append("another account can write it")
    with pytest.raises(ConfigError, match="another account"):
        Cron(str(cfg), config_guard=guard)
    assert parsed == []
    refused.clear()
    cron = Cron(str(cfg), config_guard=guard)
    assert asked == [str(cfg), str(cfg)]
    assert set(cron.cron_jobs) == {"alpha", "beta"}

    monkeypatch.setattr("cronstable.cron.next_sleep_interval", lambda *a: 0.01)
    refused.append("another account can write it")
    cfg.write_text("jobs: []\n")
    parsed.clear()
    task = run_cron(cron)
    await asyncio.sleep(0.1)
    assert not task.done()
    assert len(asked) > 2
    assert parsed == []
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert cron.metrics._last_reload_ok is False


async def test_run_survives_a_config_file_that_is_not_utf8(
    tmp_path, monkeypatch, run_cron, caplog
):
    # A redirect in Windows PowerShell 5.1 writes UTF-16.  The reload fails
    # as it does for any invalid file, and the error names the file.
    import logging

    confdir = tmp_path / "conf"
    confdir.mkdir()
    cfg = confdir / "jobs.yaml"
    cfg.write_text(TWO_JOBS)
    cron = cronstable.cron.Cron(str(confdir))
    assert cron.metrics._last_reload_ok is True
    monkeypatch.setattr("cronstable.cron.next_sleep_interval", lambda *a: 0.01)
    cfg.write_bytes("jobs: []\n".encode("utf-16"))
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        task = run_cron(cron)
        await _wait_until(lambda: cron.metrics._last_reload_ok is False)
    assert not task.done()
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert "Error in configuration file(s)" in caplog.text
    assert "Could not load config file {!r}".format(str(cfg)) in caplog.text
    assert "please report this as a bug" not in caplog.text


def test_parse_frees_the_yaml_parse_tree(tmp_path):
    # strictyaml's parse tree is cyclic garbage, so refcounting never frees
    # it, and an idle daemon may not reach the full collection that does.
    def yaml_objects():
        return sum(
            1
            for obj in gc.get_objects()
            if str(type(obj).__module__).startswith("strictyaml")
        )

    def jobs(tag):
        return "jobs:\n" + "".join(
            "  - name: job-{0}\n    command: echo {1} {0}\n"
            '    schedule: "{0} 3 * * *"\n'.format(i, tag)
            for i in range(20)
        )

    cfg = tmp_path / "c.yaml"
    cfg.write_text(jobs("first"))
    cronstable.cron._parse_guarded(str(cfg), None)  # builds the schema once
    gc.collect()
    baseline = yaml_objects()
    cfg.write_text(jobs("second"))  # new bytes, so the file is parsed again
    gc.disable()  # only the parse's own collect may free the tree
    try:
        config, _sources = cronstable.cron._parse_guarded(str(cfg), None)
        assert len(config.jobs) == 20
        assert yaml_objects() <= baseline
    finally:
        gc.enable()


def test_cluster_allows_per_policy():
    import types

    cron = cronstable.cron.Cron(None)

    def job(policy):
        return types.SimpleNamespace(clusterPolicy=policy)

    # election not configured: every policy runs here (today's behavior)
    for p in ("Leader", "PreferLeader", "EveryNode"):
        assert cron._cluster_allows(job(p)) is True

    cron._elect_leader_configured = True

    # no manager running (e.g. failed to start): EveryNode jobs are immune and
    # still run; Leader fails CLOSED so we don't risk every replica firing; but
    # PreferLeader is never-skip -- a node with no manager is the "store
    # unreachable" case its contract already accepts a double-run for, so it
    # must still run rather than drop to at-most-zero fleet-wide (F14).
    cron.cluster_manager = None
    assert cron._cluster_allows(job("EveryNode")) is True
    assert cron._cluster_allows(job("Leader")) is False
    assert cron._cluster_allows(job("PreferLeader")) is True

    class _Mgr:
        distribution = "single-leader"

        def __init__(self, leader, avail):
            self._leader, self._avail = leader, avail

        def is_leader(self):
            return self._leader

        def is_available_leader(self):
            return self._avail

        def has_conflict(self):
            return False

    # available leader but not quorum leader (e.g. a minority partition):
    # Leader skips, PreferLeader runs, EveryNode runs.
    cron.cluster_manager = _Mgr(leader=False, avail=True)
    assert cron._cluster_allows(job("Leader")) is False
    assert cron._cluster_allows(job("PreferLeader")) is True
    assert cron._cluster_allows(job("EveryNode")) is True

    # the quorum leader: everything runs here
    cron.cluster_manager = _Mgr(leader=True, avail=True)
    assert cron._cluster_allows(job("Leader")) is True
    assert cron._cluster_allows(job("PreferLeader")) is True


def test_cluster_allows_spread_distribution():
    import types

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    def job(policy, name="j"):
        return types.SimpleNamespace(clusterPolicy=policy, name=name)

    # spread mode consults per-job ownership instead of one leader:
    # is_job_owner is keyed on job name, is_available_job_owner ignores quorum.
    class _SpreadMgr:
        distribution = "spread"

        def is_job_owner(self, name):
            return name == "mine"

        def is_available_job_owner(self, name):
            return name == "mine-avail"

        def has_conflict(self):
            return False

    cron.cluster_manager = _SpreadMgr()
    # Leader: runs only on the per-job owner
    assert cron._cluster_allows(job("Leader", "mine")) is True
    assert cron._cluster_allows(job("Leader", "other")) is False
    # PreferLeader: runs on the reachable owner (no quorum gate)
    assert cron._cluster_allows(job("PreferLeader", "mine-avail")) is True
    assert cron._cluster_allows(job("PreferLeader", "other")) is False
    # EveryNode: always runs, regardless of distribution
    assert cron._cluster_allows(job("EveryNode", "other")) is True


def test_cluster_role_logged_on_transition(caplog):
    import logging

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    class _Mgr:
        distribution = "single-leader"

        def __init__(self, leader, quorate=None):
            self._leader = leader
            # in single-leader mode the leader is by definition quorate; a
            # follower may be quorate without leading (default to leader state)
            self._quorate = leader if quorate is None else quorate

        def is_leader(self):
            return self._leader

        def is_quorate(self):
            return self._quorate

        def conflict_names(self):
            return []

        def conflicting_sizes(self):
            return []

        def conflicting_policies(self):
            return []

    cron.cluster_manager = _Mgr(True)
    with caplog.at_level(logging.INFO, logger="cronstable"):
        cron._log_cluster_role()
        cron._log_cluster_role()  # unchanged: no second log
        cron.cluster_manager = _Mgr(False)
        cron._log_cluster_role()
    msgs = [r.message for r in caplog.records if "leadership" in r.message]
    assert msgs == [
        "cluster: this node acquired scheduled-job leadership",
        "cluster: this node lost scheduled-job leadership",
    ]


def test_cluster_quorum_logged_on_follower_single_leader(caplog):
    # C1 regression: a follower (never leader) that loses quorum must still log
    # it -- in single-leader mode only the ex-leader's is_leader() flips, so
    # without this a whole cluster dropping below quorum leaves followers
    # silent.
    import logging

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    class _Follower:
        distribution = "single-leader"

        def __init__(self, quorate):
            self._quorate = quorate

        def is_leader(self):
            return False  # this node never leads (a higher-priority node does)

        def is_quorate(self):
            return self._quorate

        def conflict_names(self):
            return []

        def conflicting_sizes(self):
            return []

        def conflicting_policies(self):
            return []

    cron.cluster_manager = _Follower(True)
    with caplog.at_level(logging.INFO, logger="cronstable"):
        cron._log_cluster_role()  # joins quorum as a follower
        cron.cluster_manager = _Follower(False)
        cron._log_cluster_role()  # loses quorum -> must log here
    msgs = [r.message for r in caplog.records if "quorum" in r.message]
    assert msgs == [
        "cluster: this node joined quorum",
        "cluster: this node left quorum; no majority reachable, so Leader "
        "jobs cannot run until one is",
    ]
    # and a follower never logs a leadership line (it never led)
    assert not [r for r in caplog.records if "leadership" in r.message]


def test_cluster_role_logged_spread_quorum(caplog):
    import logging

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    class _SpreadMgr:
        distribution = "spread"

        def __init__(self, quorate):
            self._quorate = quorate

        def is_quorate(self):
            return self._quorate

        def conflict_names(self):
            return []

        def conflicting_sizes(self):
            return []

        def conflicting_policies(self):
            return []

    cron.cluster_manager = _SpreadMgr(True)
    with caplog.at_level(logging.INFO, logger="cronstable"):
        cron._log_cluster_role()
        cron._log_cluster_role()  # unchanged: no second log
        cron.cluster_manager = _SpreadMgr(False)
        cron._log_cluster_role()
    msgs = [r.message for r in caplog.records if "quorum" in r.message]
    assert msgs == [
        "cluster: this node joined quorum; per-job ownership active",
        "cluster: this node left quorum; per-job ownership suspended",
    ]


# ---------------------------------------------------------------------------
# duplicate-nodeName conflict gate + @reboot deferral
# ---------------------------------------------------------------------------


def test_cluster_allows_leader_stands_down_on_conflict():
    import types

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    def job(policy, name="j"):
        return types.SimpleNamespace(clusterPolicy=policy, name=name)

    class _Mgr:
        distribution = "single-leader"

        def __init__(self, conflict):
            self._conflict = conflict

        def has_conflict(self):
            return self._conflict

        def is_leader(self):
            return True

        def is_available_leader(self):
            return True

    # a duplicate nodeName fails Leader closed; PreferLeader still runs (its
    # contract already tolerates double-runs), EveryNode is unaffected.
    cron.cluster_manager = _Mgr(conflict=True)
    assert cron._cluster_allows(job("Leader")) is False
    assert cron._cluster_allows(job("PreferLeader")) is True
    assert cron._cluster_allows(job("EveryNode")) is True
    # once it clears, Leader runs again
    cron.cluster_manager = _Mgr(conflict=False)
    assert cron._cluster_allows(job("Leader")) is True


def test_cluster_allows_spread_leader_stands_down_on_conflict():
    import types

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    def job(policy, name="j"):
        return types.SimpleNamespace(clusterPolicy=policy, name=name)

    class _SpreadMgr:
        distribution = "spread"

        def __init__(self, conflict):
            self._conflict = conflict

        def has_conflict(self):
            return self._conflict

        def is_job_owner(self, name):
            return True

        def is_available_job_owner(self, name):
            return True

    cron.cluster_manager = _SpreadMgr(conflict=True)
    assert cron._cluster_allows(job("Leader")) is False
    assert cron._cluster_allows(job("PreferLeader")) is True  # ungated
    cron.cluster_manager = _SpreadMgr(conflict=False)
    assert cron._cluster_allows(job("Leader")) is True


def test_cluster_conflict_logged_on_transition(caplog):
    import logging

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    class _Mgr:
        distribution = "single-leader"

        def __init__(self, conflict):
            self._conflict = conflict

        def conflict_names(self):
            return ["dup"] if self._conflict else []

        def conflicting_sizes(self):
            return []

        def conflicting_policies(self):
            return []

        def is_leader(self):
            return False

        def is_quorate(self):
            return True

    cron.cluster_manager = _Mgr(True)
    with caplog.at_level(logging.INFO, logger="cronstable"):
        cron._log_cluster_role()
        cron._log_cluster_role()  # unchanged: no second log
        cron.cluster_manager = _Mgr(False)
        cron._log_cluster_role()
    msgs = [r.message for r in caplog.records]
    assert sum("duplicate nodeName detected" in m for m in msgs) == 1
    assert sum("conflict resolved" in m for m in msgs) == 1


def test_cluster_size_conflict_logged_on_transition(caplog):
    import logging

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    class _Mgr:
        distribution = "single-leader"

        def __init__(self, conflict):
            self._conflict = conflict

        def conflict_names(self):
            return []

        def conflicting_sizes(self):
            return [5] if self._conflict else []

        def conflicting_policies(self):
            return []

        def cluster_size(self):
            return 3

        def is_leader(self):
            return False

        def is_quorate(self):
            return True

    cron.cluster_manager = _Mgr(True)
    with caplog.at_level(logging.INFO, logger="cronstable"):
        cron._log_cluster_role()
        cron._log_cluster_role()  # unchanged: no second log
        cron.cluster_manager = _Mgr(False)
        cron._log_cluster_role()
    msgs = [r.message for r in caplog.records]
    detected = "reachable peers declare 5 but we declare 3"
    assert sum(detected in m for m in msgs) == 1
    assert sum("cluster-size disagreement resolved" in m for m in msgs) == 1


def test_cluster_policy_conflict_logged_on_transition(caplog):
    # a coordination-policy divergence (a peer running a different distribution
    # / electLeader) stands Leader jobs down cluster-wide; it must leave a
    # breadcrumb just like a duplicate-name or size conflict, once per change.
    import logging

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    class _Mgr:
        distribution = "single-leader"

        def __init__(self, conflict):
            self._conflict = conflict

        def conflict_names(self):
            return []

        def conflicting_sizes(self):
            return []

        def conflicting_policies(self):
            return (
                ["distribution 'spread' != 'single-leader'"]
                if self._conflict
                else []
            )

        def is_leader(self):
            return False

        def is_quorate(self):
            return True

    cron.cluster_manager = _Mgr(True)
    with caplog.at_level(logging.INFO, logger="cronstable"):
        cron._log_cluster_role()
        cron._log_cluster_role()  # unchanged: no second log
        cron.cluster_manager = _Mgr(False)
        cron._log_cluster_role()
    msgs = [r.message for r in caplog.records]
    assert sum("coordination-policy divergence --" in m for m in msgs) == 1
    assert (
        sum("coordination-policy divergence resolved" in m for m in msgs) == 1
    )
    assert any("distribution 'spread' != 'single-leader'" in m for m in msgs)


def test_is_deferrable_reboot():
    import types

    from cronstable.cronexpr import CronTab

    cron = cronstable.cron.Cron(None)

    def job(policy, sched):
        return types.SimpleNamespace(clusterPolicy=policy, schedule=sched)

    # not deferrable until election is configured
    assert cron._is_deferrable_reboot(job("Leader", "@reboot")) is False
    cron._elect_leader_configured = True
    assert cron._is_deferrable_reboot(job("Leader", "@reboot")) is True
    assert cron._is_deferrable_reboot(job("PreferLeader", "@reboot")) is True
    # EveryNode @reboot is meant to run on every node at boot -> not deferred
    assert cron._is_deferrable_reboot(job("EveryNode", "@reboot")) is False
    # a real cron schedule (not @reboot) is never a deferrable reboot
    assert (
        cron._is_deferrable_reboot(job("Leader", CronTab("* * * * *")))
        is False
    )


@pytest.fixture
def reboot_cron(monkeypatch):
    """The deferred-@reboot prologue shared by the test_deferred_reboot_*
    family (finding B8): a Cron with leader election configured and its
    launch seam captured into a list.

    ``make()`` returns ``(cron, launched)``.  ``election=False`` models the
    election-removed-on-reload branch; ``launch="maybe_launch_job"``
    captures the manual-start seam the web-trigger tests drive instead;
    ``record="job"`` appends the launched JobConfig itself where a test
    must tell a stale snapshot from the current config; ``web=True`` also
    enables the web surface for direct handler calls (finding B6).
    """

    def make(
        *,
        election=True,
        launch="launch_scheduled_job",
        record="name",
        web=False,
    ):
        cron = cronstable.cron.Cron(None)
        cron._elect_leader_configured = election
        if web:
            cron.web_config = {}
        launched = []

        async def capture(job, **kwargs):
            launched.append(job.name if record == "name" else job)
            # maybe_launch_job answers whether it launched
            return True if launch == "maybe_launch_job" else None

        monkeypatch.setattr(cron, launch, capture)
        return cron, launched

    return make


def _pend_reboot(cron, job=None, *, present=True):
    """Register a deferred @reboot one-shot under the name "boot" (the B8
    prologue's tail): held pending, and present in cron_jobs unless the
    test models a name absent from the currently-loaded config."""
    if job is None:
        job = _reboot_job()
    if present:
        cron.cron_jobs["boot"] = job
    cron._pending_reboot_jobs["boot"] = job
    return job


# The single-pass rows of the deferred-@reboot gate (finding B8): build the
# pending one-shot, run one _process_pending_reboots pass, then check what
# launched, whether the pending entry survived, and (where the case pins
# it) whether the once-per-boot token was recorded on the manager.
# mgr=None is the no-manager state (election configured but the backend
# never started, or election removed on reload).  Multi-step siblings
# (pause deferral, record-before-launch ordering, ownership handoff, name
# reuse, transient absence) remain their own tests below.
@pytest.mark.parametrize(
    "election, job_kwargs, mgr_kwargs, expect_launched, expect_pending,"
    " expect_ran",
    [
        # the owner runs it and retires it; running it records + advertises
        # the run, so peers won't re-run it
        pytest.param(
            True,
            {},
            {"leader": "node-a"},
            ["boot"],
            False,
            True,
            id="runs_on_owner",
        ),
        # A deferred @reboot Leader/PreferLeader job DISABLED via a reload
        # while it sat pending must be retired without running, even on the
        # elected owner -- the same way job_should_run and the manual web
        # trigger refuse a disabled job. Otherwise an operator-disabled
        # init/migration one-shot still runs once cluster-wide on
        # convergence.
        pytest.param(
            True,
            {"enabled": False},
            {"leader": "node-a"},
            [],
            False,
            None,
            id="disabled_on_owner_is_not_run",
        ),
        # The never-skip mgr-is-None PreferLeader branch must also refuse a
        # job disabled on reload (it otherwise runs every such one-shot
        # here).
        pytest.param(
            True,
            {"policy": "PreferLeader", "enabled": False},
            None,
            [],
            False,
            None,
            id="disabled_no_manager_preferleader",
        ),
        # The election-removed branch (no longer gated) must also refuse a
        # disabled job rather than running it once on the way out.
        pytest.param(
            False,
            {"enabled": False},
            None,
            [],
            False,
            None,
            id="disabled_after_election_removed",
        ),
        # the gossip-ack: once the cluster reports the job already ran, a
        # node retires it WITHOUT running -- even if this node is now the
        # elected owner. This is what stops a re-run when leadership lands
        # on a node that still held the one-shot pending.
        pytest.param(
            True,
            {},
            {"leader": "node-a", "ran": ("boot",)},
            [],
            False,
            None,
            id="retired_on_ack_without_rerun",
        ),
        # #8: a non-owner must NOT drop the one-shot just because some other
        # node currently looks like the owner -- that node may itself be
        # unable to run it (reachable from us but not quorate from its own
        # view), and dropping would lose the boot job forever; we keep
        # waiting instead.
        pytest.param(
            True,
            {},
            {"leader": "node-b"},
            [],
            True,
            None,
            id="kept_when_other_owns",
        ),
        # #9: a PreferLeader @reboot must run even with no quorum (its
        # contract is to never skip while a node is up). The gate
        # (_cluster_allows) uses the quorum-free is_available_leader(),
        # true on an isolated/minority node.
        pytest.param(
            True,
            {"policy": "PreferLeader"},
            {"leader": None, "available": "node-a"},
            ["boot"],
            False,
            None,
            id="preferleader_runs_without_quorum",
        ),
        # H1 regression: election configured but the backend never started
        # (store unreachable / bad creds -> cluster_manager is None). A
        # deferred PreferLeader @reboot must STILL run here -- its contract
        # is never-skip, exactly the store-unreachable case it exists to
        # survive. Previously the mgr-is-None branch returned early for ALL
        # jobs, dropping it forever.
        pytest.param(
            True,
            {"policy": "PreferLeader"},
            None,
            ["boot"],
            False,
            None,
            id="preferleader_runs_when_no_manager",
        ),
        # H1 (cont.): a Leader @reboot in the SAME no-manager state must
        # NOT run -- it stays fail-closed and pending, re-evaluated once a
        # manager comes up. Asymmetric with PreferLeader above, mirroring
        # _cluster_allows.
        pytest.param(
            True,
            {"policy": "Leader"},
            None,
            [],
            True,
            None,
            id="leader_pending_no_manager",
        ),
        # the quorum-free availability owner can still be another node (a
        # lower name we mutually agree with); that node runs it, so we keep
        # waiting.
        pytest.param(
            True,
            {"policy": "PreferLeader"},
            {"leader": None, "available": "node-b"},
            [],
            True,
            None,
            id="preferleader_waits_for_available_owner",
        ),
        # no quorum yet: keep waiting
        pytest.param(
            True,
            {},
            {"leader": None},
            [],
            True,
            None,
            id="waits_without_quorum",
        ),
        # owner is undecided during a conflict even though leader_name() is
        # us: keep waiting
        pytest.param(
            True,
            {},
            {"leader": "node-a", "conflict": True},
            [],
            True,
            None,
            id="waits_on_conflict",
        ),
        # election removed on a reload: nothing gates these anymore -> run
        # here (and the pending set fully drains)
        pytest.param(
            False,
            {},
            None,
            ["boot"],
            False,
            None,
            id="runs_when_election_disabled",
        ),
    ],
)
async def test_deferred_reboot_gate(
    reboot_cron,
    election,
    job_kwargs,
    mgr_kwargs,
    expect_launched,
    expect_pending,
    expect_ran,
):
    cron, launched = reboot_cron(election=election)
    _pend_reboot(cron, _reboot_job(**job_kwargs))
    mgr = _reboot_mgr(**mgr_kwargs) if mgr_kwargs is not None else None
    cron.cluster_manager = mgr
    await cron._process_pending_reboots()
    assert launched == expect_launched
    assert ("boot" in cron._pending_reboot_jobs) is expect_pending
    if expect_ran is not None:
        assert mgr.reboot_ran("boot") is expect_ran


async def test_deferred_reboot_paused_owner_keeps_it_pending(reboot_cron):
    # A pause defers a deferred @reboot one-shot's boot run instead of
    # forfeiting it: the cluster's once-per-boot token must not be spent on
    # a run the launcher's pause gate would only skip.
    cron, launched = reboot_cron()
    _pend_reboot(cron)
    cron._paused["boot"] = cronstable.cron.PauseInfo(
        since=datetime.datetime.now(UTC),
        until=datetime.datetime.now(UTC) + datetime.timedelta(hours=1),
        note="",
        by="op",
        channel="api",
    )
    mgr = _reboot_mgr(leader="node-a")  # we are the owner
    cron.cluster_manager = mgr
    await cron._process_pending_reboots()
    assert launched == []
    assert "boot" in cron._pending_reboot_jobs  # still owed
    assert mgr.reboot_ran("boot") is False  # token not burnt
    # the pause lifts -> the boot run happens, exactly once
    cron._paused.pop("boot")
    await cron._process_pending_reboots()
    assert launched == ["boot"]
    assert "boot" not in cron._pending_reboot_jobs
    assert mgr.reboot_ran("boot") is True


async def test_deferred_reboot_records_before_launch(reboot_cron, monkeypatch):
    # At-most-once crash safety: the deferred-@reboot owner MUST record
    # intent-to-run (mark_reboot_ran, which eagerly gossips/persists) BEFORE
    # spawning the job. A crash in a launch->record window would leave no
    # peer/store aware it ran, so a failover owner would re-run a Leader
    # one-shot (a double-run). Pin the RELATIVE ORDER, not just the end state,
    # so swapping the two production lines (launch then record) fails here.
    # This test interleaves TWO seams into one events list, so it re-patches
    # the launch seam over the fixture's list-append.
    cron, _ = reboot_cron()
    events = []
    monkeypatch.setattr(
        cron,
        "launch_scheduled_job",
        lambda job: events.append("launch") or _noop(),
    )
    mgr = _reboot_mgr(leader="node-a")  # we are the owner
    orig_mark = mgr.mark_reboot_ran

    async def _recording_mark(name):
        events.append("record")
        await orig_mark(name)

    mgr.mark_reboot_ran = _recording_mark
    _pend_reboot(cron)
    cron.cluster_manager = mgr
    await cron._process_pending_reboots()
    assert events == ["record", "launch"]


async def test_deferred_reboot_leader_runs_when_identity_differs(reboot_cron):
    # H3 regression: a lease backend reports leader_name() as the holder's
    # display *identity* (e.g. cluster.kubernetes.identity), which may
    # legitimately differ from node_name. The deferred-@reboot gate must
    # self-recognise the holder via the is_leader() boolean, NOT by comparing
    # that identity string to node_name -- otherwise a one-shot Leader @reboot
    # job never runs on ANY node (the holder's identity != its node_name, and
    # every follower's leader_name() is that identity too).
    cron, launched = reboot_cron()

    class _LeaseMgr:
        node_name = "pod-a"
        distribution = "single-leader"

        def has_conflict(self):
            return False

        def is_leader(self):
            return True  # this node holds the lease

        def leader_name(self):
            return "my-app"  # display identity, != node_name -- the trap

        def reboot_ran(self, name):
            return False

        async def mark_reboot_ran(self, name):
            pass

    _pend_reboot(cron)
    cron.cluster_manager = _LeaseMgr()
    await cron._process_pending_reboots()
    assert launched == ["boot"]
    assert "boot" not in cron._pending_reboot_jobs


async def test_deferred_reboot_leader_runs_after_owner_lands_here(reboot_cron):
    # #8 (continued from the kept_when_other_owns row): because we kept
    # waiting instead of dropping, the one-shot still runs when leadership
    # later lands on this node -- so a deferred boot job is never silently
    # lost.
    cron, launched = reboot_cron()
    _pend_reboot(cron)
    cron.cluster_manager = _reboot_mgr(leader="node-b")  # not us yet
    await cron._process_pending_reboots()
    assert launched == [] and "boot" in cron._pending_reboot_jobs
    cron.cluster_manager = _reboot_mgr(leader="node-a")  # now we are leader
    await cron._process_pending_reboots()
    assert launched == ["boot"] and "boot" not in cron._pending_reboot_jobs


async def test_deferred_reboot_kept_when_absent_election_disabled(reboot_cron):
    # #4 (election-disabled path): the same never-lose rule holds when election
    # was turned off on a reload -- a momentarily-absent name is kept pending,
    # not popped, and runs the current job once the name returns.
    cron, launched = reboot_cron(election=False, record="job")
    stale = _pend_reboot(cron, present=False)  # absent right now
    await cron._process_pending_reboots()
    assert launched == []
    assert "boot" in cron._pending_reboot_jobs  # kept, not lost
    # name returns -> runs the CURRENT job (not the stale snapshot)
    current = _reboot_job()
    cron.cron_jobs["boot"] = current
    await cron._process_pending_reboots()
    assert launched == [current]
    assert launched[0] is not stale
    assert not cron._pending_reboot_jobs


async def test_deferred_reboot_election_disabled_skips_non_reboot_reuse(
    reboot_cron,
):
    # #4 (election-off path): if a deferred name was reused for a non-@reboot
    # job by the time election is turned off, the stale one-shot is retired
    # WITHOUT running here -- the reused job schedules itself normally. Only a
    # name still mapping to an @reboot job runs on the election-off drain path,
    # mirroring the gated path's _is_deferrable_reboot retirement.
    import types

    cron, launched = reboot_cron(election=False)
    _pend_reboot(cron, present=False)  # stale @reboot one-shot
    # the name now maps to a normally-scheduled job (reused)
    cron.cron_jobs["boot"] = types.SimpleNamespace(
        name="boot", clusterPolicy="Leader", schedule="0 * * * *"
    )
    await cron._process_pending_reboots()
    assert launched == []  # the reused non-@reboot job is not run here
    assert "boot" not in cron._pending_reboot_jobs  # stale entry retired


async def test_deferred_reboot_kept_on_transient_absence(reboot_cron):
    # #4: @reboot only defers at startup, so if a name momentarily vanishes
    # from cron_jobs mid-reload (templating glitch, transient remove-then-
    # re-add) before the cluster converges, it must NOT be dropped -- dropping
    # would lose the one-shot forever and break the never-lose property. It
    # stays pending while absent and runs once the name returns and we own it.
    cron, launched = reboot_cron()
    # the name is transiently absent from cron_jobs (cron.cron_jobs is empty)
    job = _pend_reboot(cron, present=False)
    cron.cluster_manager = _reboot_mgr(leader="node-a")  # we would own it
    await cron._process_pending_reboots()
    assert launched == []  # did not run while absent...
    assert "boot" in cron._pending_reboot_jobs  # ...and was NOT dropped
    # the name comes back on a later reload; now it runs (we are the owner)
    cron.cron_jobs["boot"] = job
    await cron._process_pending_reboots()
    assert launched == ["boot"]
    assert "boot" not in cron._pending_reboot_jobs


async def test_deferred_reboot_absent_job_never_runs(reboot_cron):
    # a deliberately-removed @reboot job that never returns must never run,
    # even though we keep it pending: the launch is gated on presence.
    cron, launched = reboot_cron()
    _pend_reboot(cron, present=False)  # pending, but absent from config
    cron.cluster_manager = _reboot_mgr(leader="node-a")  # we would own it
    for _ in range(3):
        await cron._process_pending_reboots()
    assert launched == []  # removed-and-gone -> never runs


async def test_deferred_reboot_runs_current_config_on_name_reuse(reboot_cron):
    # #4 name-reuse edge: if a name is removed and later re-added for a
    # DIFFERENT @reboot job, the owner runs the CURRENT cron_jobs[name], never
    # the stale JobConfig captured at boot.
    cron, launched = reboot_cron(record="job")
    stale = _reboot_job()  # captured at startup, then the name was reused
    fresh = _reboot_job()  # a different object with the same name
    _pend_reboot(cron, stale, present=False)
    cron.cron_jobs["boot"] = fresh
    cron.cluster_manager = _reboot_mgr(leader="node-a")  # we are the owner
    await cron._process_pending_reboots()
    assert launched == [fresh]  # the live config, not the stale captured one
    assert launched[0] is not stale
    assert "boot" not in cron._pending_reboot_jobs


async def test_deferred_reboot_retired_when_name_reused_non_deferrable(
    reboot_cron,
):
    # #4 name-reuse edge: if a name is reused for a job that is no longer a
    # deferrable @reboot (e.g. EveryNode, or a real schedule), the stale
    # pending entry is retired WITHOUT running through the owner path -- the
    # new job is left to its own scheduling.
    import types

    cron, launched = reboot_cron()
    _pend_reboot(cron, present=False)  # stale @reboot Leader
    # the name now belongs to an EveryNode @reboot job (not deferrable)
    cron.cron_jobs["boot"] = types.SimpleNamespace(
        name="boot", clusterPolicy="EveryNode", schedule="@reboot"
    )
    cron.cluster_manager = _reboot_mgr(leader="node-a")  # we would own it
    await cron._process_pending_reboots()
    assert launched == []  # the owner path did not run the reused name
    assert "boot" not in cron._pending_reboot_jobs  # stale entry retired


async def test_spawn_jobs_defers_reboot_leader_at_startup(reboot_cron):
    config = parse_config_string(
        "jobs:\n  - name: boot\n    command: echo hi\n"
        '    schedule: "@reboot"\n    clusterPolicy: Leader\n',
        "",
    )
    cron, launched = reboot_cron()
    cron.cron_jobs = OrderedDict((j.name, j) for j in config.jobs)

    class _Mgr:
        node_name = "node-a"
        distribution = "single-leader"

        def conflict_names(self):
            return []

        def conflicting_sizes(self):
            return []

        def conflicting_policies(self):
            return []

        def is_leader(self):
            return False

        def is_quorate(self):
            return False  # no quorum at the startup instant

        def has_conflict(self):
            return False

        def leader_name(self):
            return None  # no quorum at the startup instant

        def reboot_ran(self, name):
            return False

    cron.cluster_manager = _Mgr()
    await cron.spawn_jobs(startup=True)
    assert launched == []  # deferred, not run at boot
    assert "boot" in cron._pending_reboot_jobs


async def test_web_start_deferred_reboot_retires_pending_and_marks_ran(
    reboot_cron,
):
    # The Run button (POST /jobs/{name}/start) used to launch a job still
    # pending as a deferred @reboot one-shot WITHOUT retiring the pending
    # entry or recording the run, so once the cluster converged
    # _process_pending_reboots saw reboot_ran(name) False and ran the
    # one-shot a second time -- possibly on another node, since the manual
    # run was never gossiped/persisted. A manual start IS the boot run: it
    # must retire the entry and mark it ran on the manager.
    cron, launched = reboot_cron(launch="maybe_launch_job", web=True)
    _pend_reboot(cron)
    # not converged yet (no quorum): exactly the window in which the
    # dashboard shows the job as pending and an operator clicks Run.
    mgr = _reboot_mgr(leader=None)
    cron.cluster_manager = mgr

    resp = await cron._web_start_job(Req(match={"name": "boot"}))
    assert resp.status == 200
    assert launched == ["boot"]  # the manual run happened
    assert "boot" not in cron._pending_reboot_jobs  # retired locally...
    assert mgr.reboot_ran("boot") is True  # ...and recorded cluster-wide
    # convergence later must not re-run the one-shot: nothing is pending here
    # and a peer still holding it pending stands down on the recorded run.
    await cron._process_pending_reboots()
    assert launched == ["boot"]


async def test_web_start_deferred_reboot_without_manager(reboot_cron):
    # the same manual start with no manager running (backend failed to start)
    # must still retire the pending entry -- the local re-run protection --
    # and launch, without tripping on the absent manager.
    cron, launched = reboot_cron(launch="maybe_launch_job", web=True)
    cron.cluster_manager = None
    _pend_reboot(cron)

    resp = await cron._web_start_job(Req(match={"name": "boot"}))
    assert resp.status == 200
    import json as _json_mod

    # the MCP cron_run_job ack shape (was an empty 200)
    assert _json_mod.loads(resp.text) == {"started": "boot"}
    assert launched == ["boot"]
    assert "boot" not in cron._pending_reboot_jobs


async def test_web_start_deferred_reboot_concurrent_requests(reboot_cron):
    # Two concurrent POST /jobs/{name}/start for the SAME pending @reboot
    # name, while mark_reboot_ran yields (the gossip push awaits peers).
    # Neither request 500s, the entry retires exactly once, and BOTH manual
    # starts launch, as two manual starts of any other job would.
    cron, launched = reboot_cron(launch="maybe_launch_job", web=True)
    _pend_reboot(cron)
    mgr = _reboot_mgr(leader=None)
    orig_mark = mgr.mark_reboot_ran

    async def _slow_mark(name):
        # model the real gossip push: the record awaits peers, yielding to
        # the event loop while the pending entry is still present
        await asyncio.sleep(0.01)
        await orig_mark(name)

    mgr.mark_reboot_ran = _slow_mark
    cron.cluster_manager = mgr

    req = Req(match={"name": "boot"})
    r1, r2 = await asyncio.gather(
        cron._web_start_job(req), cron._web_start_job(req)
    )
    assert (r1.status, r2.status) == (200, 200)  # the loser must not 500
    assert launched == ["boot", "boot"]  # both operator actions ran the job
    assert "boot" not in cron._pending_reboot_jobs  # retired exactly once
    assert mgr.reboot_ran("boot") is True  # ...and recorded cluster-wide


@pytest.mark.parametrize(
    "election, policy, with_mgr",
    [
        pytest.param(True, "Leader", True, id="elected_owner"),
        pytest.param(False, "Leader", False, id="election_removed"),
        pytest.param(True, "PreferLeader", False, id="no_manager"),
    ],
)
async def test_deferred_reboot_pass_skips_an_entry_a_manual_start_retired(
    reboot_cron, monkeypatch, election, policy, with_mgr
):
    # A manual start of pending "b" lands while the pass awaits "a"'s
    # launch. The pass must skip "b": a KeyError here would end run(), and
    # a scheduled launch would run the one-shot a second time.
    cron, manual = reboot_cron(election=election, launch="maybe_launch_job")
    for name in ("a", "b"):
        job = _reboot_job(name, policy=policy)
        cron.cron_jobs[name] = job
        cron._pending_reboot_jobs[name] = job
    mgr = _reboot_mgr(leader="node-a") if with_mgr else None
    cron.cluster_manager = mgr
    scheduled = []

    async def launch_scheduled(job):
        scheduled.append(job.name)
        if job.name == "a":
            await cron.start_job("b")

    monkeypatch.setattr(cron, "launch_scheduled_job", launch_scheduled)
    await cron._process_pending_reboots()
    assert scheduled == ["a"]
    assert manual == ["b"]
    assert not cron._pending_reboot_jobs
    if mgr is not None:
        assert mgr.reboot_ran("a") and mgr.reboot_ran("b")


@pytest.mark.parametrize(
    "election, policy, teardown",
    [
        pytest.param(False, "Leader", False, id="election_removed"),
        pytest.param(False, "PreferLeader", False, id="election_removed_pl"),
        pytest.param(True, "PreferLeader", True, id="manager_torn_down"),
    ],
)
async def test_deferred_reboot_pass_during_a_manual_start_push(
    reboot_cron, monkeypatch, election, policy, teardown
):
    # A pass lands while a manual start of pending "boot" awaits the push
    # in mark_reboot_ran (real backends record locally, then await peers or
    # the store). The manual start holds the entry, so the pass must not
    # launch the one-shot a second time.
    cron, manual = reboot_cron(election=election, launch="maybe_launch_job")
    _pend_reboot(cron, _reboot_job(policy=policy))
    mgr = _reboot_mgr(leader="node-a")
    record = mgr.mark_reboot_ran
    parked, release = asyncio.Event(), asyncio.Event()

    async def _parked_mark(name):
        await record(name)
        parked.set()
        await release.wait()

    mgr.mark_reboot_ran = _parked_mark
    cron.cluster_manager = mgr
    scheduled = []
    monkeypatch.setattr(
        cron,
        "launch_scheduled_job",
        lambda job: scheduled.append(job.name) or _noop(),
    )
    start = asyncio.create_task(cron.start_job("boot"))
    await parked.wait()
    if teardown:
        cron.cluster_manager = None  # a reload stopped the manager mid-push
    await cron._process_pending_reboots()
    release.set()
    await start
    assert scheduled == []
    assert manual == ["boot"]
    assert not cron._pending_reboot_jobs
    assert mgr.reboot_ran("boot")


async def test_cluster_start_survives_bad_cert_files(caplog):
    # #6: a missing/unreadable cert file is an operational misconfiguration --
    # start_stop_cluster must log it and keep running (no manager), NOT let the
    # exception escape to the run loop's generic "please report this as a bug"
    # handler. ClusterManager is constructed inside the try for exactly this.
    import logging

    config = parse_config_string(_TLS_CLUSTER_YAML, "")
    cron = cronstable.cron.Cron(None)
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cron.start_stop_cluster(config.cluster_config)  # must not raise
    assert cron.cluster_manager is None
    # election intent is tracked regardless, so the Leader gate fails closed
    assert cron._elect_leader_configured is True
    assert any("failed to start" in r.message for r in caplog.records)


async def test_cluster_restarts_on_in_place_cert_rotation(caplog):
    # an in-place cert rotation leaves the config bytes identical, so the
    # restart-on-config-change check alone never fires; the manager must also
    # restart on the TLS-file-change signal -- but only once the new material
    # is actually loadable (#6), so a half-written cert mid-rotation cannot
    # wedge it. Loadable case: the rotation restart proceeds and the old
    # manager is stopped.
    import logging

    cfg = parse_config_string(_TLS_CLUSTER_YAML, "").cluster_config

    class _FakeMgr:
        def __init__(self, config):
            self.config = config
            self.stopped = False

        def tls_files_changed(self):
            return True

        def tls_files_loadable(self):
            return True  # new material loads cleanly -> proceed with restart

        async def stop(self):
            self.stopped = True

    cron = cronstable.cron.Cron(None)
    fake = _FakeMgr(cfg)
    cron.cluster_manager = fake
    # same config object -> the config-change branch is skipped; only the
    # TLS-change signal can trigger the restart.
    with caplog.at_level(logging.INFO, logger="cronstable"):
        await cron.start_stop_cluster(cfg)
    assert fake.stopped is True
    assert any(
        "TLS certificate files changed" in r.message for r in caplog.records
    )
    # reconstruction uses the (here deliberately bad) cert paths and fails
    # closed, so no new manager replaces the stopped one.
    assert cron.cluster_manager is None


async def test_cluster_cert_rotation_keeps_manager_when_unloadable(caplog):
    # #6: a half-written / briefly-absent cert observed mid-rotation must NOT
    # tear the manager down. The rotation signal fires (tls_files_changed) but
    # the new material is not yet loadable, so the running manager is kept
    # (still serving the valid old cert) and we retry next reload -- Leader /
    # PreferLeader stay up the whole time instead of failing closed for ~1
    # reload while the rebuild fails on the same bad files.
    import logging

    cfg = parse_config_string(_TLS_CLUSTER_YAML, "").cluster_config

    class _FakeMgr:
        def __init__(self, config):
            self.config = config
            self.stopped = False

        def tls_files_changed(self):
            return True

        def tls_files_loadable(self):
            return False  # half-written rotation: cannot load yet

        def set_node_stats_provider(self, provider, share=True):
            # the kept-manager path re-reconciles the share flag every reload
            self.node_stats_share = share

        async def stop(self):
            self.stopped = True

    cron = cronstable.cron.Cron(None)
    fake = _FakeMgr(cfg)
    cron.cluster_manager = fake
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron.start_stop_cluster(cfg)
    # the old manager is kept and was never stopped or replaced
    assert fake.stopped is False
    assert cron.cluster_manager is fake
    assert any("not yet loadable" in r.message for r in caplog.records)


def _config_change_yamls():
    # a DIFFERENT peer set -> cluster_config != mgr.config -> config change
    yaml_b = _TLS_CLUSTER_YAML.replace("host: c:8443", "host: d:8443")
    return (
        parse_config_string(_TLS_CLUSTER_YAML, "").cluster_config,
        parse_config_string(yaml_b, "").cluster_config,
    )


class _ConfigChangeFakeMgr:
    def __init__(self, config):
        self.config = config
        self.stopped = False

    def tls_files_changed(self):
        return False  # config changed; the TLS-rotation path is moot here

    def tls_files_loadable(self):  # pragma: no cover - not reached
        return False

    def set_node_stats_provider(self, provider, share=True):
        # the kept-manager path re-reconciles the share flag every reload
        self.node_stats_share = share

    async def stop(self):
        self.stopped = True


async def test_cluster_config_change_keeps_manager_when_new_tls_unloadable(
    caplog,
):
    import logging

    # RELOAD-TLS-COMBINED: a genuine config change (different peer set) that
    # coincides with an in-flight cert rotation (new TLS material not yet
    # loadable) must NOT tear the old manager down and then fail to rebuild --
    # which would wedge Leader/PreferLeader closed for up to a reload. The
    # pre-teardown dry-run keeps the running manager (still serving the valid
    # old cert) and retries next reload. The certs here are absent (the
    # mid-rotation case), so gossip_tls_loadable(cfg_b) is False.
    cfg_a, cfg_b = _config_change_yamls()
    cron = cronstable.cron.Cron(None)
    fake = _ConfigChangeFakeMgr(cfg_a)
    cron.cluster_manager = fake
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron.start_stop_cluster(cfg_b)
    assert fake.stopped is False  # kept, not torn down
    assert cron.cluster_manager is fake
    assert any("not yet loadable" in r.message for r in caplog.records)


async def test_cluster_config_change_tears_down_when_new_tls_loadable(
    monkeypatch,
):
    # the dry-run gate is specific to UNLOADABLE new TLS: when the new config's
    # TLS loads cleanly, a config change still tears the old manager down (the
    # operator changed config; the old manager no longer applies), and
    # reconstruction then fails closed on the (here deliberately absent) certs.
    cfg_a, cfg_b = _config_change_yamls()
    monkeypatch.setattr(
        "cronstable.cluster.gossip_tls_loadable", lambda cfg: True
    )
    cron = cronstable.cron.Cron(None)
    fake = _ConfigChangeFakeMgr(cfg_a)
    cron.cluster_manager = fake
    await cron.start_stop_cluster(cfg_b)
    assert fake.stopped is True  # config change tears down
    assert cron.cluster_manager is None  # reconstruction fails closed


def _observability_toggle_yamls():
    yaml_on = (
        _TLS_CLUSTER_YAML + "  observability:\n    shareNodeStats: true\n"
    )
    return (
        parse_config_string(_TLS_CLUSTER_YAML, "").cluster_config,
        parse_config_string(yaml_on, "").cluster_config,
    )


async def test_cluster_observability_only_change_keeps_manager_reconciles():
    # An observability-only edit (shareNodeStats toggled; the election
    # section untouched) must NOT restart the election manager -- on a lease
    # backend that would drop the leadership lease and pause Leader jobs
    # fleet-wide for an election-inert change. Instead the kept manager's
    # LATCHED share flag is re-reconciled to the new config every reload, so
    # the toggle actually reaches the running gossip mesh.
    cfg_off, cfg_on = _observability_toggle_yamls()
    cron = cronstable.cron.Cron(None)
    fake = _ConfigChangeFakeMgr(cfg_off)
    cron.cluster_manager = fake
    # toggle ON: manager kept, share flag reconciled to True
    await cron.start_stop_cluster(cfg_on)
    assert fake.stopped is False
    assert cron.cluster_manager is fake
    assert fake.node_stats_share is True
    # toggle back OFF: still kept, flag reconciled to False
    await cron.start_stop_cluster(cfg_off)
    assert fake.stopped is False
    assert cron.cluster_manager is fake
    assert fake.node_stats_share is False
    # (a genuine election-relevant change still restarting is covered by
    # test_cluster_config_change_tears_down_when_new_tls_loadable)


# ---------------------------------------------------------------------------
# Daemon lifecycle: config hot-reload, graceful shutdown drain, real signal.
#
# These drive the actual run() loop end-to-end. Reload through run() (vs the
# existing tests all use config_arg=None, so the job set never changes) and
# the retry-drain-on-shutdown path were untested; a regression in either breaks
# headline daemon behavior silently.
# ---------------------------------------------------------------------------


# schedules fire at midnight; the suite's clock is fixed at noon, so these jobs
# never actually spawn -- the test exercises reload, not execution.
_RELOAD_V1 = """
jobs:
  - name: alpha
    command: echo alpha
    schedule: "0 0 * * *"
  - name: beta
    command: echo beta
    schedule: "0 0 * * *"
"""

_RELOAD_V2 = """
jobs:
  - name: alpha
    command: echo alpha
    schedule: "0 0 * * *"
  - name: gamma
    command: echo gamma
    schedule: "0 0 * * *"
"""


async def test_run_reloads_changed_config(tmp_path, monkeypatch, run_cron):
    # tiny sleep so the reload loop iterates quickly instead of waiting out the
    # real ~60s to the next minute boundary.
    # accept the subminute flag arg the loop now passes to next_sleep_interval
    monkeypatch.setattr("cronstable.cron.next_sleep_interval", lambda *a: 0.02)
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)

    cron = cronstable.cron.Cron(str(cfg))
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    id1 = cron.job_set_id()

    task = run_cron(cron)
    # let the loop load v1 at least once, then change the file on disk
    await _wait_until(lambda: cron._logged_job_set_id is not None)
    cfg.write_text(_RELOAD_V2)
    # the running daemon must pick up the new job set on its own
    await _wait_until(lambda: set(cron.cron_jobs) == {"alpha", "gamma"})
    # stop here (not in teardown) so the post-shutdown state is what's pinned
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=5)

    assert set(cron.cron_jobs) == {"alpha", "gamma"}
    assert cron.job_set_id() != id1


async def test_signal_reload_wakes_the_loop_and_forces_reparse(
    tmp_path, monkeypatch, run_cron
):
    # SIGHUP's two promises, end to end. (1) Immediate: with the loop
    # parked on a long sleep, signal_reload must reload now rather than at
    # the next housekeeping minute -- the sleep parks on the reload event
    # as well as the stop event. (2) Forced: the reparse happens even when
    # the change escapes the stat fingerprint (a fromFile credential
    # rewritten in place) -- proven by freezing the signature, so only a
    # forced reload can pick up the on-disk edit.
    monkeypatch.setattr(
        "cronstable.cron.next_sleep_interval", lambda *a: 60.0
    )
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    frozen = cron._config_sig
    monkeypatch.setattr(cron, "_config_signature", lambda files: frozen)
    task = run_cron(cron)
    await _wait_until(lambda: cron._logged_job_set_id is not None)
    cfg.write_text(_RELOAD_V2)
    cron.signal_reload()
    await _wait_until(lambda: set(cron.cron_jobs) == {"alpha", "gamma"})
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=5)


_RELOAD_SUB_V1 = """
jobs:
  - name: alpha
    command: echo alpha
    schedule: "5 0 0 * * * *"
"""

_RELOAD_SUB_V2 = """
jobs:
  - name: alpha
    command: echo alpha
    schedule: "5 0 0 * * * *"
  - name: gamma
    command: echo gamma
    schedule: "5 0 0 * * * *"
"""


async def test_signal_reload_is_immediate_in_subminute_mode(
    tmp_path, monkeypatch, run_cron
):
    # The minute-forge half of signal_reload, pinned in the one mode it is
    # load-bearing: with a seconds-bearing schedule the run loop only
    # housekeeps when the minute turns, so with the clock frozen
    # mid-minute an immediate SIGHUP reload happens ONLY because
    # signal_reload clears _last_housekeeping_minute.
    frozen_now = datetime.datetime(2026, 8, 16, 12, 0, 30, tzinfo=datetime.UTC)
    monkeypatch.setattr("cronstable.cron.get_now", lambda tz: frozen_now)
    monkeypatch.setattr(
        "cronstable.cron.next_sleep_interval", lambda *a: 60.0
    )
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_SUB_V1)
    cron = cronstable.cron.Cron(str(cfg))
    assert cron._wakes_subminute()
    frozen = cron._config_sig
    monkeypatch.setattr(cron, "_config_signature", lambda files: frozen)
    task = run_cron(cron)
    await _wait_until(lambda: cron._logged_job_set_id is not None)
    cfg.write_text(_RELOAD_SUB_V2)
    cron.signal_reload()
    await _wait_until(lambda: set(cron.cron_jobs) == {"alpha", "gamma"})
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=5)


# Each version has its own size, so the stat fingerprint tells them apart
# whatever the filesystem's mtime granularity is.
_RELOAD_V3 = (
    _RELOAD_V2
    + """  - name: delta
    command: echo delta
    schedule: "0 0 * * *"
"""
)


def _count_parses(monkeypatch, after_first=None):
    """Record each config parse; ``after_first`` runs once the first one
    has read its files, as an edit that lands while it runs would."""
    parses = []
    real_parse = cronstable.cron.parse_config_with_sources

    def counting(arg):
        parsed = real_parse(arg)
        parses.append(arg)
        if after_first is not None and len(parses) == 1:
            after_first()
        return parsed

    monkeypatch.setattr("cronstable.cron.parse_config_with_sources", counting)
    return parses


async def test_reload_parses_again_after_an_edit_during_a_parse(
    tmp_path, monkeypatch
):
    # reload_config records the fingerprint it took before the parse.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    cfg.write_text(_RELOAD_V2)
    parses = _count_parses(monkeypatch, lambda: cfg.write_text(_RELOAD_V3))

    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "gamma"}
    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "gamma", "delta"}
    assert len(parses) == 2

    # the unchanged file is skipped again
    await cron.reload_config()
    assert len(parses) == 2


async def test_reload_parses_again_after_the_source_set_changes(
    tmp_path, monkeypatch
):
    # No fingerprint taken before the parse covers a source the parse
    # added, so the fingerprint stays void for one more pass.
    def who():
        job = cron.cron_jobs["alpha"]
        return {e["key"]: e["value"] for e in job.environment}

    env = tmp_path / "vars.env"
    env.write_text("WHO=old\n")
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    cfg.write_text("defaults:\n  env_file: {}\n".format(env) + _RELOAD_V1)
    parses = _count_parses(monkeypatch, lambda: env.write_text("WHO=new\n"))

    await cron.reload_config()
    assert who() == {"WHO": "old"}
    assert cron._config_sig is None
    await cron.reload_config()
    assert who() == {"WHO": "new"}
    assert len(parses) == 2

    await cron.reload_config()
    assert len(parses) == 2


async def test_boot_parse_is_repeated_after_an_edit_during_it(
    tmp_path, monkeypatch
):
    # No fingerprint predates the boot parse, so the one taken after it is
    # kept only while the files still hold the bytes that were parsed.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    parses = _count_parses(monkeypatch, lambda: cfg.write_text(_RELOAD_V2))
    cron = cronstable.cron.Cron(str(cfg))
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert cron._config_sig is None

    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "gamma"}
    assert len(parses) == 2
    await cron.reload_config()
    assert len(parses) == 2


async def test_boot_parse_of_an_unchanged_config_is_not_repeated(
    tmp_path, monkeypatch
):
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    parses = _count_parses(monkeypatch)
    cron = cronstable.cron.Cron(str(cfg))
    assert cron._config_sig is not None

    await cron.reload_config()
    assert len(parses) == 1


_RELOAD_ADDED = """
jobs:
  - name: delta
    command: echo delta
    schedule: "0 0 * * *"
"""


async def test_boot_parse_is_repeated_after_a_file_joins_the_directory(
    tmp_path, monkeypatch
):
    # The fingerprint taken after the boot parse covers a file that joined
    # the directory during it, and no parsed file holds that file's bytes.
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(_RELOAD_V1)
    parses = _count_parses(
        monkeypatch, lambda: (confdir / "b.yaml").write_text(_RELOAD_ADDED)
    )
    cron = cronstable.cron.Cron(str(confdir))
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert cron._config_sig is None

    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "beta", "delta"}
    assert len(parses) == 2

    # that parse added a source, which costs one more parse
    await cron.reload_config()
    await cron.reload_config()
    assert len(parses) == 3


async def test_boot_parse_of_an_unchanged_directory_is_not_repeated(
    tmp_path, monkeypatch
):
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(_RELOAD_V1)
    parses = _count_parses(
        monkeypatch, lambda: (confdir / "README").write_text("notes\n")
    )
    cron = cronstable.cron.Cron(str(confdir))
    assert cron._config_sig is not None

    await cron.reload_config()
    assert len(parses) == 1


async def test_reload_parses_again_after_a_file_joins_the_directory_unseen(
    tmp_path, monkeypatch
):
    # A file that joins the directory within one step of the directory's
    # mtime leaves the fingerprint taken before the parse as it was.
    confdir = tmp_path / "conf"
    confdir.mkdir()
    cfg = confdir / "a.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(confdir))
    cfg.write_text(_RELOAD_V2)
    before = os.stat(str(confdir))

    def join_unseen():
        (confdir / "b.yaml").write_text(_RELOAD_ADDED)
        os.utime(str(confdir), ns=(before.st_atime_ns, before.st_mtime_ns))

    parses = _count_parses(monkeypatch, join_unseen)
    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "gamma"}
    assert os.stat(str(confdir)).st_mtime_ns == before.st_mtime_ns
    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "gamma", "delta"}
    assert len(parses) == 2

    # that parse added a source, which costs one more parse
    await cron.reload_config()
    await cron.reload_config()
    assert len(parses) == 3


@pytest.mark.parametrize(
    "files, off_loop",
    [(2, False), (cronstable.cron._CONFIG_SIGNATURE_OFFLOAD_MIN, True)],
    ids=["small", "large"],
)
async def test_reload_lists_a_large_config_directory_off_the_loop(
    tmp_path, monkeypatch, files, off_loop
):
    # The listing comparison shares the executor rule of the fingerprint.
    confdir = tmp_path / "conf"
    confdir.mkdir()
    cfg = confdir / "a.yaml"
    cfg.write_text(_RELOAD_V1)
    for index in range(1, files):
        (confdir / "more{}.yaml".format(index)).write_text(
            "jobs:\n  - name: more{}\n    command: echo more\n"
            '    schedule: "0 0 * * *"\n'.format(index)
        )
    cron = cronstable.cron.Cron(str(confdir))
    assert len(cron._config_sources) == files
    cfg.write_text(_RELOAD_V2)
    listings = []
    real_listing = cronstable.cron.parsed_listing_unchanged

    def recording(sources):
        listings.append(threading.get_ident() != loop_thread)
        return real_listing(sources)

    loop_thread = threading.get_ident()
    monkeypatch.setattr(
        "cronstable.cron.parsed_listing_unchanged", recording
    )
    await cron.reload_config()
    assert "gamma" in cron.cron_jobs
    assert listings == [off_loop]
    assert cron._config_sig is not None


async def test_boot_keeps_a_config_read_from_a_pipe():
    # A pipe gives its bytes once, so the boot comparison leaves it out.
    read_end, write_end = os.pipe()
    try:
        path = "/dev/fd/{}".format(read_end)
        try:
            # FreeBSD without fdescfs has nodes for 0, 1 and 2 alone.
            if not os.path.exists(path):
                pytest.skip("needs /dev/fd/N for an open descriptor")
            os.write(write_end, _RELOAD_V1.encode())
        finally:
            os.close(write_end)
        cron = cronstable.cron.Cron(path)
        assert set(cron.cron_jobs) == {"alpha", "beta"}
        await cron.reload_config()
        assert set(cron.cron_jobs) == {"alpha", "beta"}
    finally:
        os.close(read_end)


@pytest.mark.skipif(not os.path.isdir("/dev/fd"), reason="needs /dev/fd")
async def test_boot_keeps_a_config_read_from_a_descriptor_path(
    tmp_path, monkeypatch
):
    # On macOS and BSD, opening /dev/fd/N shares the offset of descriptor
    # N, so a second read of a regular file returns nothing.  The stand-in
    # gives every platform that behavior.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    fd = os.open(str(cfg), os.O_RDONLY)
    path = "/dev/fd/{}".format(fd)

    def shared_offset_open(file, *args, **kwargs):
        if file == path:
            return os.fdopen(os.dup(fd), *args, **kwargs)
        return open(file, *args, **kwargs)

    monkeypatch.setattr(
        cronstable.config, "open", shared_offset_open, raising=False
    )
    try:
        cron = cronstable.cron.Cron(path)
        assert set(cron.cron_jobs) == {"alpha", "beta"}
        await cron.reload_config()
        assert set(cron.cron_jobs) == {"alpha", "beta"}
    finally:
        os.close(fd)


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
def test_boot_returns_when_an_env_file_is_a_fifo(tmp_path):
    # A FIFO that is written once has no writer for a second open, and
    # that open blocks.
    fifo = tmp_path / "secrets.env"
    os.mkfifo(str(fifo))
    cfg = tmp_path / "c.yaml"
    cfg.write_text("defaults:\n  env_file: {}\n".format(fifo) + _RELOAD_V1)
    writer = threading.Thread(
        target=lambda: fifo.write_text("WHO=x\n"), daemon=True
    )
    writer.start()
    booted = []
    boot = threading.Thread(
        target=lambda: booted.append(cronstable.cron.Cron(str(cfg))),
        daemon=True,
    )
    boot.start()
    boot.join(10)
    stuck = boot.is_alive()
    if stuck:
        # release the open that waits for a writer
        os.close(os.open(str(fifo), os.O_WRONLY | os.O_NONBLOCK))
        boot.join(5)
    writer.join(5)
    assert not stuck
    assert set(booted[0].cron_jobs) == {"alpha", "beta"}


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
def test_config_signature_holds_no_mtime_for_a_fifo(tmp_path):
    # Reading a FIFO moves its mtime, so the fingerprint leaves it out.
    fifo = tmp_path / "secrets.env"
    os.mkfifo(str(fifo))
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    st = os.stat(str(cfg))
    assert cron._config_signature(frozenset([str(fifo), str(cfg)])) == (
        (str(cfg), st.st_mtime_ns, st.st_size),
        (str(fifo), 0, 0),
    )


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
async def test_reload_of_a_fed_fifo_env_file_is_not_repeated(
    tmp_path, monkeypatch
):
    # A feeder serves every open of the FIFO.  Each of its writes moves
    # the FIFO's mtime, during the parse that reads it.
    fifo = tmp_path / "secrets.env"
    os.mkfifo(str(fifo))
    cfg = tmp_path / "c.yaml"
    body = "defaults:\n  env_file: {}\n".format(fifo) + _RELOAD_V1
    cfg.write_text(body)
    stop = threading.Event()

    def feed():
        while not stop.is_set():
            with open(str(fifo), "w") as stream:  # waits for a reader
                stream.write("WHO=x\n")
            # the next open waits until the reader has closed its end
            while not stop.is_set():
                try:
                    os.close(os.open(str(fifo), os.O_WRONLY | os.O_NONBLOCK))
                except OSError:
                    break
                time.sleep(0.001)

    feeder = threading.Thread(target=feed, daemon=True)
    feeder.start()
    try:
        cron = cronstable.cron.Cron(str(cfg))
        parses = _count_parses(monkeypatch)
        cfg.write_text(body + "# an edit the fingerprint sees\n")
        await cron.reload_config()
        assert len(parses) == 1
        await cron.reload_config()
        await cron.reload_config()
        assert len(parses) == 1
    finally:
        stop.set()
        # a reader releases a feeder that waits in open()
        reader = os.open(str(fifo), os.O_RDONLY | os.O_NONBLOCK)
        feeder.join(5)
        os.close(reader)


# A pipe, a FIFO or standard input gives a configuration once.  The tests
# below reload a daemon whose configuration came from one.


@pytest.fixture
def piped():
    """Serve text once, from the ``/dev/fd/N`` path of a pipe's read end."""
    read_ends = []

    def serve(text):
        read_end, write_end = os.pipe()
        read_ends.append(read_end)
        try:
            os.write(write_end, text.encode())
        finally:
            os.close(write_end)
        path = "/dev/fd/{}".format(read_end)
        # FreeBSD without fdescfs has nodes for 0, 1 and 2 alone.
        if not os.path.exists(path):
            pytest.skip("needs /dev/fd/N for an open descriptor")
        return path

    yield serve
    for read_end in read_ends:
        os.close(read_end)


_RELOAD_SECTIONS = (
    "cluster:\n"
    "  backend: etcd\n"
    "  nodeName: node-a\n"
    "  etcd:\n"
    "    endpoints:\n"
    "      - https://127.0.0.1:2379\n"
    "    password:\n"
    "      fromFile: {}\n"
    "web:\n"
    "  listen:\n"
    "    - http://127.0.0.1:8080\n"
    "state:\n"
    "  path: {}\n"
)


def _kept_warnings(caplog, phrase):
    """The warnings of a reload that kept the loaded configuration."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelname == "WARNING"
        and phrase in record.getMessage()
        and "keeping the loaded configuration" in record.getMessage()
    ]


def _feed(fifo, text):
    """Write ``text`` to ``fifo`` from a thread, as soon as a reader opens
    it."""
    writer = threading.Thread(
        target=lambda: fifo.write_text(text), daemon=True
    )
    writer.start()
    return writer


async def _reload_or_release(cron, fifo):
    """reload_config, with a writer that releases a read stuck on ``fifo``.

    Returns whether the reload came back before that writer.
    """
    reload = asyncio.ensure_future(cron.reload_config())
    done, _ = await asyncio.wait({reload}, timeout=10)
    if not done:
        os.close(os.open(str(fifo), os.O_WRONLY | os.O_NONBLOCK))
    try:
        await asyncio.wait_for(reload, timeout=10)
    except ConfigError:
        pass
    return bool(done)


async def test_check_keeps_a_piped_config_when_another_source_changes(
    tmp_path, monkeypatch, piped, caplog
):
    # The pipe is drained, so a second read of it returns no bytes, which
    # parse to a configuration that has no jobs and no sections.
    secret = tmp_path / "etcd.pw"
    secret.write_text("old-password\n")
    path = piped(
        _RELOAD_SECTIONS.format(secret, tmp_path / "state") + _RELOAD_V1
    )
    cron = cronstable.cron.Cron(path)
    loaded = cron._last_config
    assert cron.metrics._last_reload_ok is True
    parses = _count_parses(monkeypatch)

    secret.write_text("a-new-and-longer-password\n")
    with caplog.at_level("WARNING", logger="cronstable"):
        assert await cron.reload_config() is loaded
    assert parses == []
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert loaded.cluster_config["etcd"]["resolved_password"] == (
        "old-password"
    )
    assert loaded.web_config is not None
    assert loaded.state_config is not None
    assert cron.metrics._last_reload_ok is False
    kept = _kept_warnings(caplog, "only a reload request reads it")
    assert len(kept) == 1
    assert path in kept[0]

    # one change is reported once
    caplog.clear()
    assert await cron.reload_config() is loaded
    assert not caplog.records
    assert cron.metrics._last_reload_ok is False


async def test_reload_request_keeps_a_piped_config_that_is_drained(
    monkeypatch, piped, caplog
):
    path = piped(_RELOAD_V1)
    cron = cronstable.cron.Cron(path)
    loaded = cron._last_config
    parses = _count_parses(monkeypatch)

    cron.signal_reload()
    with caplog.at_level("WARNING", logger="cronstable"):
        assert await cron.reload_config() is loaded
    assert len(parses) == 1
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert cron.metrics._last_reload_ok is False
    kept = _kept_warnings(caplog, "read no configuration from")
    assert len(kept) == 1
    assert path in kept[0]

    # the request is spent
    caplog.clear()
    assert await cron.reload_config() is loaded
    assert len(parses) == 1
    assert not caplog.records


async def test_only_a_reload_request_reads_an_entry_that_waits_for_a_writer(
    tmp_path, monkeypatch, caplog
):
    # The stand-in gives every platform an entry that reads as a FIFO
    # does.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    loaded = cron._last_config
    monkeypatch.setattr("cronstable.cron.entry_read_waits", lambda arg: True)
    parses = _count_parses(monkeypatch)

    cfg.write_text(_RELOAD_V2)
    with caplog.at_level("WARNING", logger="cronstable"):
        assert await cron.reload_config() is loaded
        assert await cron.reload_config() is loaded
    assert parses == []
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert cron.metrics._last_reload_ok is False
    kept = _kept_warnings(caplog, "only a reload request reads it")
    assert len(kept) == 1
    assert str(cfg) in kept[0]

    cron.signal_reload()
    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "gamma"}
    assert cron.metrics._last_reload_ok is True
    # the request is spent
    await cron.reload_config()
    assert len(parses) == 1


async def test_check_fails_on_an_entry_that_is_gone(tmp_path, caplog):
    # The check reads an entry that it cannot examine, and the reload fails
    # as it does for any file that cannot be read.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    cfg.unlink()
    with caplog.at_level("WARNING", logger="cronstable"):
        with pytest.raises(ConfigError):
            await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert cron.metrics._last_reload_ok is False
    assert not _kept_warnings(caplog, "only a reload request reads it")


async def test_reload_request_during_a_read_of_a_waiting_entry_gets_its_own(
    tmp_path, monkeypatch
):
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    monkeypatch.setattr("cronstable.cron.entry_read_waits", lambda arg: True)
    loop = asyncio.get_running_loop()

    def request_reload():
        # called on the parse's worker thread; the request runs on the loop
        asked = threading.Event()

        def ask():
            cron.signal_reload()
            asked.set()

        loop.call_soon_threadsafe(ask)
        assert asked.wait(10)

    parses = _count_parses(monkeypatch, request_reload)
    cron.signal_reload()
    await cron.reload_config()
    assert cron._config_sig is None
    await cron.reload_config()
    assert len(parses) == 2

    # both requests are spent
    await cron.reload_config()
    assert len(parses) == 2


async def test_reload_request_keeps_a_config_read_from_stdin_at_eof(
    monkeypatch, caplog
):
    # The stand-in gives every platform a standard input that delivers a
    # configuration and then reads as empty.
    unread = [_RELOAD_V1.encode()]

    def stdin_open(file, *args, **kwargs):
        if file == "/dev/stdin":
            return io.BytesIO(unread.pop() if unread else b"")
        return open(file, *args, **kwargs)

    monkeypatch.setattr(cronstable.config, "open", stdin_open, raising=False)
    cron = cronstable.cron.Cron("/dev/stdin")
    loaded = cron._last_config
    assert set(cron.cron_jobs) == {"alpha", "beta"}

    cron.signal_reload()
    with caplog.at_level("WARNING", logger="cronstable"):
        assert await cron.reload_config() is loaded
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert cron.metrics._last_reload_ok is False
    kept = _kept_warnings(caplog, "read no configuration from /dev/stdin")
    assert len(kept) == 1


async def test_reload_request_during_a_read_of_a_drained_entry_gets_its_own(
    monkeypatch, caplog
):
    # Standard input is the stand-in of the test above.  A request made
    # while the empty read runs gets a read of its own.
    unread = [_RELOAD_V1.encode()]

    def stdin_open(file, *args, **kwargs):
        if file == "/dev/stdin":
            return io.BytesIO(unread.pop() if unread else b"")
        return open(file, *args, **kwargs)

    monkeypatch.setattr(cronstable.config, "open", stdin_open, raising=False)
    cron = cronstable.cron.Cron("/dev/stdin")
    loaded = cron._last_config
    loop = asyncio.get_running_loop()

    def request_reload():
        # called on the parse's worker thread; the request runs on the loop
        asked = threading.Event()

        def ask():
            cron.signal_reload()
            asked.set()

        loop.call_soon_threadsafe(ask)
        assert asked.wait(10)

    parses = _count_parses(monkeypatch, request_reload)
    cron.signal_reload()
    with caplog.at_level("WARNING", logger="cronstable"):
        assert await cron.reload_config() is loaded
        assert await cron.reload_config() is loaded
        assert len(parses) == 2
        # both requests are spent
        assert await cron.reload_config() is loaded
    assert len(parses) == 2
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert len(_kept_warnings(caplog, "read no configuration from")) == 2


@pytest.mark.skipif(not os.path.isdir("/dev/fd"), reason="needs /dev/fd")
async def test_check_keeps_a_config_whose_descriptor_path_reads_as_empty(
    tmp_path, monkeypatch, caplog
):
    # The file is edited, and its descriptor's shared offset is at the end
    # (see test_boot_keeps_a_config_read_from_a_descriptor_path).
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    fd = os.open(str(cfg), os.O_RDONLY)
    path = "/dev/fd/{}".format(fd)

    def shared_offset_open(file, *args, **kwargs):
        if file == path:
            return os.fdopen(os.dup(fd), *args, **kwargs)
        return open(file, *args, **kwargs)

    monkeypatch.setattr(
        cronstable.config, "open", shared_offset_open, raising=False
    )
    try:
        # the check takes the file's size and mtime through this path
        if not os.path.exists(path):
            pytest.skip("needs /dev/fd/N for an open descriptor")
        cron = cronstable.cron.Cron(path)
        loaded = cron._last_config
        parses = _count_parses(monkeypatch)
        cfg.write_text(_RELOAD_V2)
        os.lseek(fd, 0, os.SEEK_END)
        with caplog.at_level("WARNING", logger="cronstable"):
            assert await cron.reload_config() is loaded
        assert len(parses) == 1
        assert set(cron.cron_jobs) == {"alpha", "beta"}
        assert cron.metrics._last_reload_ok is False
        kept = _kept_warnings(caplog, "read no configuration from")
        assert len(kept) == 1

        # one change is reported once
        assert await cron.reload_config() is loaded
        assert len(parses) == 1
    finally:
        os.close(fd)


async def test_reload_keeps_a_config_whose_descriptor_path_reads_a_tail(
    tmp_path, monkeypatch, caplog
):
    # The stand-in gives every platform a descriptor path that shares the
    # descriptor's offset.  A second read returns the section appended to
    # the file, which alone is a configuration that has no jobs.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    fd = os.open(str(cfg), os.O_RDONLY)
    path = "/dev/fd/{}".format(fd)

    def shared_offset_open(file, *args, **kwargs):
        if file == path:
            return os.fdopen(os.dup(fd), *args, **kwargs)
        return open(file, *args, **kwargs)

    monkeypatch.setattr(
        cronstable.config, "open", shared_offset_open, raising=False
    )
    try:
        cron = cronstable.cron.Cron(path)
        loaded = cron._last_config
        with open(str(cfg), "a") as stream:
            stream.write("web:\n  listen:\n    - http://127.0.0.1:8080\n")
        cron.signal_reload()
        with caplog.at_level("WARNING", logger="cronstable"):
            assert await cron.reload_config() is loaded
        assert set(cron.cron_jobs) == {"alpha", "beta"}
        assert cron.metrics._last_reload_ok is False
        kept = _kept_warnings(caplog, "read no configuration from")
        assert len(kept) == 1
        assert path in kept[0]
    finally:
        os.close(fd)


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="needs a /dev/fd/N that opens the file at its start",
)
async def test_check_reads_an_edited_file_through_its_descriptor_path(
    tmp_path,
):
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    fd = os.open(str(cfg), os.O_RDONLY)
    try:
        cron = cronstable.cron.Cron("/dev/fd/{}".format(fd))
        cfg.write_text(_RELOAD_V2)
        await cron.reload_config()
        assert set(cron.cron_jobs) == {"alpha", "gamma"}
        assert cron.metrics._last_reload_ok is True
    finally:
        os.close(fd)


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
async def test_check_does_not_read_a_fifo_config_that_has_no_writer(
    tmp_path, monkeypatch, caplog
):
    # Opening the FIFO waits for a writer, and the scheduler waits for the
    # reload.
    env = tmp_path / "vars.env"
    env.write_text("WHO=old\n")
    fifo = tmp_path / "conf.fifo"
    os.mkfifo(str(fifo))
    writer = _feed(
        fifo, "defaults:\n  env_file: {}\n".format(env) + _RELOAD_V1
    )
    cron = cronstable.cron.Cron(str(fifo))
    writer.join(5)
    loaded = cron._last_config
    parses = _count_parses(monkeypatch)

    env.write_text("WHO=a-new-and-longer-value\n")
    with caplog.at_level("WARNING", logger="cronstable"):
        assert await _reload_or_release(cron, fifo)
    assert parses == []
    assert cron._last_config is loaded
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert cron.metrics._last_reload_ok is False
    kept = _kept_warnings(caplog, "only a reload request reads it")
    assert len(kept) == 1
    assert str(fifo) in kept[0]


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
async def test_reload_request_reads_a_fifo_config_that_is_fed_again(
    tmp_path, monkeypatch, caplog
):
    env = tmp_path / "vars.env"
    env.write_text("WHO=x\n")
    fifo = tmp_path / "conf.fifo"
    os.mkfifo(str(fifo))
    writer = _feed(fifo, _RELOAD_V1)
    cron = cronstable.cron.Cron(str(fifo))
    writer.join(5)
    assert set(cron.cron_jobs) == {"alpha", "beta"}

    # the configuration that is fed names a source the first one lacks
    writer = _feed(
        fifo, "defaults:\n  env_file: {}\n".format(env) + _RELOAD_V2
    )
    cron.signal_reload()
    with caplog.at_level("WARNING", logger="cronstable"):
        assert await _reload_or_release(cron, fifo)
        writer.join(5)
        assert set(cron.cron_jobs) == {"alpha", "gamma"}
        assert str(env) in cron._config_sources
        assert cron.metrics._last_reload_ok is True

        # the request is spent, and no source changed since
        parses = _count_parses(monkeypatch)
        assert await _reload_or_release(cron, fifo)
    assert parses == []
    assert set(cron.cron_jobs) == {"alpha", "gamma"}
    assert cron.metrics._last_reload_ok is True
    assert not caplog.records


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
async def test_fifo_config_fed_an_invalid_file_is_read_once(
    tmp_path, monkeypatch
):
    # A reload that fails is tried again at the next check, which would
    # wait for a writer here.
    fifo = tmp_path / "conf.fifo"
    os.mkfifo(str(fifo))
    writer = _feed(fifo, _RELOAD_V1)
    cron = cronstable.cron.Cron(str(fifo))
    writer.join(5)

    writer = _feed(fifo, "jobs:\n  - name: alpha\n    bogus: 1\n")
    cron.signal_reload()
    with pytest.raises(ConfigError):
        await asyncio.wait_for(cron.reload_config(), timeout=10)
    writer.join(5)
    assert cron.metrics._last_reload_ok is False

    parses = _count_parses(monkeypatch)
    assert await _reload_or_release(cron, fifo)
    assert parses == []
    assert set(cron.cron_jobs) == {"alpha", "beta"}


async def test_run_keeps_a_piped_config_when_another_source_changes(
    tmp_path, monkeypatch, piped, run_cron, caplog
):
    monkeypatch.setattr("cronstable.cron.next_sleep_interval", lambda *a: 0.02)
    env = tmp_path / "vars.env"
    env.write_text("WHO=old\n")
    path = piped("defaults:\n  env_file: {}\n".format(env) + _RELOAD_V1)
    cron = cronstable.cron.Cron(path)
    with caplog.at_level("WARNING", logger="cronstable"):
        task = run_cron(cron)
        await _wait_until(lambda: cron._logged_job_set_id is not None)
        env.write_text("WHO=a-new-and-longer-value\n")
        await _wait_until(lambda: cron.metrics._last_reload_ok is False)
        # a few more passes of the loop
        await asyncio.sleep(0.2)
    assert not task.done()
    assert set(cron.cron_jobs) == {"alpha", "beta"}
    assert len(_kept_warnings(caplog, "only a reload request reads it")) == 1


async def test_reload_parses_again_after_an_early_edit_is_put_back(
    tmp_path, monkeypatch
):
    # The edit lands after the fingerprint and before the read.  The file
    # is then put back with its size and mtime, so it matches the
    # fingerprint taken before the parse.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    before = os.stat(str(cfg))
    real_parse = cronstable.cron.parse_config_with_sources

    def edit_then_parse(arg):
        cfg.write_text(_RELOAD_V2)
        return real_parse(arg)

    monkeypatch.setattr(
        "cronstable.cron.parse_config_with_sources", edit_then_parse
    )
    cron.signal_reload()
    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "gamma"}

    monkeypatch.setattr(
        "cronstable.cron.parse_config_with_sources", real_parse
    )
    cfg.write_text(_RELOAD_V1)
    os.utime(str(cfg), ns=(before.st_atime_ns, before.st_mtime_ns))
    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "beta"}


async def test_reload_request_during_a_parse_gets_its_own_parse(
    tmp_path, monkeypatch
):
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(cfg))
    cfg.write_text(_RELOAD_V2)
    loop = asyncio.get_running_loop()

    def request_reload():
        # called on the parse's worker thread; the request runs on the loop
        asked = threading.Event()

        def ask():
            cron.signal_reload()
            asked.set()

        loop.call_soon_threadsafe(ask)
        assert asked.wait(10)

    parses = _count_parses(monkeypatch, request_reload)
    await cron.reload_config()
    assert set(cron.cron_jobs) == {"alpha", "gamma"}
    assert cron._config_sig is None
    await cron.reload_config()
    assert len(parses) == 2

    # the request is spent
    await cron.reload_config()
    assert len(parses) == 2


async def test_forced_reload_reads_a_secret_file_rewritten_in_place(tmp_path):
    # The rewrite keeps the secret file's size and mtime, so the stat
    # fingerprint does not move.  A forced reload reaches the parser, which
    # checks the cached file against the secret's bytes.
    secret = tmp_path / "etcd.pw"
    secret.write_text("old-password\n")
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "cluster.yaml").write_text(
        "cluster:\n"
        "  backend: etcd\n"
        "  nodeName: node-a\n"
        "  etcd:\n"
        "    endpoints:\n"
        "      - https://127.0.0.1:2379\n"
        "    password:\n"
        "      fromFile: {}\n".format(secret)
    )
    (confdir / "jobs.yaml").write_text(_RELOAD_V1)
    cron = cronstable.cron.Cron(str(confdir))

    def password():
        return cron._last_config.cluster_config["etcd"]["resolved_password"]

    assert password() == "old-password"
    before = os.stat(str(secret))
    secret.write_text("new-password\n")
    os.utime(str(secret), ns=(before.st_atime_ns, before.st_mtime_ns))
    await cron.reload_config()
    assert password() == "old-password"
    cron.signal_reload()
    await cron.reload_config()
    assert password() == "new-password"


_RETRY_DRAIN_JOB = (
    "jobs:\n  - name: test\n"
    + yaml_command(cmd_print(out="x", code=2))
    + """
    schedule: "@reboot"
    onFailure:
      retry:
        maximumRetries: 5
        initialDelay: 30
        maximumDelay: 30
        backoffMultiplier: 1
"""
)


@pytest.mark.parametrize("durable", [False, True])
async def test_run_drains_pending_retry_on_shutdown(
    tmp_path, run_cron, durable
):
    # the @reboot job fails at once and schedules a retry with a long delay,
    # so a pending (sleeping) retry task sits in retry_state when we shut down.
    config = tmp_path / "cronstable.yaml"
    config.write_text(
        "state:\n  path: {}\n".format(tmp_path) * durable + _RETRY_DRAIN_JOB
    )
    cron = cronstable.cron.Cron(str(config))

    task = run_cron(cron)
    await _wait_until(
        lambda: any(
            state.next_retry_at is not None
            for state in cron.retry_state.values()
        )
    )
    retry_task = cron.retry_state["test"].task
    assert not retry_task.done()
    # stop here (not in teardown): the shutdown drain is what's under test
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=5)

    # graceful shutdown must cancel and drain the pending retry, not orphan a
    # task. Only the next daemon can go on with the ladder, from the store.
    assert ("test" in cron.retry_state) == durable
    assert retry_task.cancelled()


_POOLED = "    pool: p\npools:\n  p:\n    slots: 1\n"


def _run_until(release, code=0):
    """A script that exits with ``code`` once the file ``release`` exists."""
    return (
        "import os, time\nfor _ in range(200):\n"
        "    os.path.exists({!r}) and exit({})\n    time.sleep(0.05)"
    ).format(str(release), code)


async def _end_the_late_run(cron, tmp_path):
    """Let the run of :func:`_owe_a_run` end once the stop has begun."""
    await _wait_until(lambda: not cron._catchup_running)
    (tmp_path / "end").touch()


async def _owe_a_run(tmp_path, code=0, extra="", missed="run-once"):
    """A daemon that owes the job ``j`` a run, which exits with ``code``
    once the file ``end`` exists, and the job's store."""
    script = _run_until(tmp_path / "end", code)
    config = tmp_path / "cronstable.yaml"
    config.write_text(
        "state:\n  path: {}\njobs:\n  - name: j\n".format(tmp_path)
        + yaml_command([sys.executable, "-c", script])
        + "\n    schedule: '0 0 * * *'\n    onMissed: {}\n".format(missed)
        + extra
    )
    backend = _backend(tmp_path)
    await backend.start()
    await backend.append_record(
        "runs/j",
        {"outcome": "success", "finished_at": "1999-12-01T10:00:00+00:00"},
    )
    return cronstable.cron.Cron(str(config)), backend


@pytest.mark.parametrize(
    "code, extra, missed, newest",
    [
        (0, "", "run-once", "close"),
        (1, "", "run-once", "open"),
        (0, _POOLED, "run-once", "close"),
        (1, _POOLED, "run-once", "close"),  # its entry has finished
        # the first of a hundred runs
        (0, "", "run-all", "open"),
        (0, _POOLED, "run-all", "open"),
    ],
)
async def test_stop_during_a_catch_up_run(
    tmp_path, run_cron, code, extra, missed, newest
):
    # the next daemon resumes an open backfill
    cron, backend = await _owe_a_run(tmp_path, code, extra, missed)
    task = run_cron(cron)
    await _wait_until(lambda: cron.running_jobs.get("j"))
    cron.signal_shutdown()
    await _end_the_late_run(cron, tmp_path)
    await asyncio.wait_for(task, timeout=10)
    records = await backend.list_records("catchup/j", newest_first=True)
    await backend.stop()
    assert records[0]["kind"] == newest


@pytest.mark.parametrize(
    "code, policy, extra, newest",
    [
        (0, "Allow", "", "close"),
        (1, "Allow", "", "open"),
        (1, "Replace", "", "close"),
        (0, "Allow", _POOLED.replace("1", "2"), "close"),
    ],
)
async def test_stop_goes_by_the_catch_up_run_alone(
    tmp_path, run_cron, code, policy, extra, newest
):
    cron, backend = await _owe_a_run(tmp_path, code, extra)
    task = run_cron(cron)
    await _wait_until(lambda: cron.running_jobs.get("j"))
    # another run beside it ends later, with the opposite outcome
    job, later = cron.cron_jobs["j"], tmp_path / "later"
    job.command = [sys.executable, "-c", _run_until(later, 1 - code)]
    job.concurrencyPolicy = policy
    assert await cron.maybe_launch_job(job)
    if policy == "Allow":  # a pooled run waits in the queue first
        await _wait_until(lambda: len(cron.running_jobs["j"]) == 2)
    (tmp_path / "end").touch()
    await _wait_until(lambda: len(cron.running_jobs["j"]) == 1)
    await _wait_until(lambda: cron._catchup_closing)
    cron.signal_shutdown()
    later.touch()
    await asyncio.wait_for(task, timeout=10)
    records = await backend.list_records("catchup/j", newest_first=True)
    await backend.stop()
    assert records[0]["kind"] == newest


async def test_stop_during_a_catch_up_run_that_is_refused(
    tmp_path, monkeypatch, run_cron
):
    cron, backend = await _owe_a_run(tmp_path)

    async def another_node_holds_the_slot(job, **kwargs):
        cron.signal_shutdown()
        return False

    monkeypatch.setattr(cron, "maybe_launch_job", another_node_holds_the_slot)
    await asyncio.wait_for(run_cron(cron), timeout=10)
    records = await backend.list_records("catchup/j", newest_first=True)
    await backend.stop()
    assert records[0]["kind"] == "open"


@pytest.mark.parametrize(
    "suspended, elected, replaced, newest",
    [
        (False, False, False, "open"),
        (True, False, False, "open"),
        (False, True, False, "close"),  # the next leader makes it
        (False, False, True, "close"),  # another daemon makes it
    ],
)
async def test_stop_during_the_last_catch_up_run_skips_no_slot(
    tmp_path, run_cron, suspended, elected, replaced, newest
):
    # a slot falls due before the run ends, and the next daemon makes it
    cron, backend = await _owe_a_run(tmp_path)
    task = run_cron(cron)
    await _wait_until(lambda: cron.running_jobs.get("j"))
    cron.signal_shutdown()
    cron._elect_leader_configured = elected
    if replaced:
        record = {"kind": "close", "watermark": "1999-12-31T10:00:00+00:00"}
        await backend.append_record("catchup/j", record)
    slot = cron_mod.get_now(_UTC)
    if suspended:
        gap = ResumeCatchup(slot - datetime.timedelta(seconds=1), slot, slot)
        cron._resume_catchup["j"] = deque([gap])
    else:
        cron._next_fire["j"] = slot
    await _end_the_late_run(cron, tmp_path)
    await asyncio.wait_for(task, timeout=10)
    records = await backend.list_records("catchup/j", newest_first=True)
    await backend.stop()
    assert records[0]["kind"] == newest
    after = datetime.datetime.fromisoformat(records[0]["watermark"])
    recent = slot - datetime.timedelta(seconds=2) < after < slot
    assert recent is (newest == "open")


@pytest.mark.parametrize(
    "step, made", [("claim", False), ("prepare", False), ("start", True)]
)
async def test_stop_during_the_launch_of_a_catch_up_run(
    tmp_path, monkeypatch, run_cron, step, made
):
    # the next daemon claims the slot for a run that this one doesn't make
    cron, backend = await _owe_a_run(
        tmp_path,
        extra="    concurrencyPolicy: Forbid\n    concurrencyScope: cluster\n",
    )
    (tmp_path / "end").touch()
    launching = threading.Event()
    real = FilesystemStateBackend._acquire_sync

    def slow_answer(self, name, *args):
        lease = real(self, name, *args)
        if name == "slots/j" and step == "claim":
            launch = cron._catchup_running["j"]
            launching.set()
            for _ in range(500):
                if launch.cancelling():
                    break
                time.sleep(0.01)
        return lease

    async def slow_prepare(*args, **kwargs):
        if step == "prepare":
            launching.set()
            try:
                await asyncio.sleep(60)
            finally:
                await asyncio.sleep(1.3)  # a plain cancel gets one second
        return None, {}

    async def slow_start(job, start=RunningJob.start):
        launching.set()
        await asyncio.sleep(0.1)
        await start(job)

    monkeypatch.setattr(FilesystemStateBackend, "_acquire_sync", slow_answer)
    monkeypatch.setattr(cron, "_prepare_job_api_run", slow_prepare)
    monkeypatch.setattr(RunningJob, "start", slow_start)
    task = run_cron(cron)
    await _wait_until(launching.is_set)
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=5)
    assert not cron._pending_state_writes  # the exit waits for the release
    lease = await backend.read_lease("slots/j")
    runs = await backend.list_records("runs/j")
    await backend.stop()
    assert lease is None
    assert len(runs) == 1 + made


def _lasting_job(release):
    """The job ``k``, which runs until the file ``release`` exists."""
    return "  - name: k\n    schedule: '@reboot'\n{}\n".format(
        yaml_command([sys.executable, "-c", _run_until(release)])
    )


async def test_stop_lifts_the_rate_limit(tmp_path, run_cron):
    release = tmp_path / "release"
    extra = "    pool: p\n" + _lasting_job(release) + _POOLED.replace("1", "2")
    cron, backend = await _owe_a_run(tmp_path, extra=extra)
    task = run_cron(cron)
    await _wait_until(lambda: len(cron.running_jobs) == 2)
    # a job's command can wait in a backend that an edit replaced
    older = _backend(tmp_path)
    await older.start()
    cron._state_backends.add(older)
    for store in older, cron.state_backend:
        store._rate_limit = _TokenBucket(0.001)
        store._rate_limit._tokens = 0.0
    waiting = asyncio.create_task(older.list_records("runs/j"))
    await asyncio.sleep(0)  # until it waits for the limit
    cron.signal_shutdown()
    await _end_the_late_run(cron, tmp_path)
    # the run that ends gives its slot back while the other one goes on
    await _wait_until(lambda: len(cron._pools.held) == 1)
    assert "k" in cron.running_jobs
    release.touch()
    await asyncio.wait_for(task, timeout=5)
    await asyncio.wait_for(waiting, timeout=5)
    records = await backend.list_records("catchup/j", newest_first=True)
    await backend.stop()
    assert records[0]["kind"] == "close"


async def test_stop_records_the_end_that_the_store_refused(
    tmp_path, run_cron
):
    # Without it, the next start would run a finished process again.
    cron, backend = await _owe_a_run(tmp_path, missed="skip")
    task = run_cron(cron)
    await _wait_until(lambda: cron.state_backend is not None)
    close = cron._pools.close

    async def refused_during_the_stop():
        cron._refused_inflight["j"] = True
        await close()

    cron._pools.close = refused_during_the_stop
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=5)
    (record,) = await backend.list_records("inflight/j")
    await backend.stop()
    assert record["kind"] == "closed"


async def test_stop_records_a_refused_start_at_once(tmp_path, run_cron):
    # The stop of a container kills a daemon that waits for a process.
    release = tmp_path / "release"
    cron, backend = await _owe_a_run(
        tmp_path, extra=_lasting_job(release), missed="skip"
    )
    task = run_cron(cron)
    await _wait_until(lambda: "k" in cron.running_jobs)
    await _wait_until(lambda: not cron._pending_state_writes)
    records = await backend.list_records("inflight/k")
    cron._refused_inflight["k"] = False
    cron.signal_shutdown()
    async with asyncio.timeout(5):
        while await backend.list_records("inflight/k") == records:
            await asyncio.sleep(0.05)
    assert "k" in cron.running_jobs
    release.touch()
    await asyncio.wait_for(task, timeout=5)
    await backend.stop()


async def test_stop_records_a_refused_retry(tmp_path, monkeypatch, run_cron):
    config = tmp_path / "cronstable.yaml"
    config.write_text(f"state:\n  path: {tmp_path}\n" + _RETRY_DRAIN_JOB)
    append, down = FilesystemStateBackend.append_record, True

    async def append_record(self, stream, *args, **kwargs):
        if down and stream == "retries/test":
            raise PermissionError
        return await append(self, stream, *args, **kwargs)

    monkeypatch.setattr(FilesystemStateBackend, "append_record", append_record)
    cron = cronstable.cron.Cron(str(config))
    task = run_cron(cron)
    await _wait_until(lambda: cron._refused_retries)
    down = False
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=5)
    backend = _backend(tmp_path)
    await backend.start()
    (record,) = await backend.list_records("retries/test")
    await backend.stop()
    assert record["kind"] == "pending"


@pytest.mark.parametrize("stored", [True, False])
async def test_stop_during_a_failure_report_keeps_the_retry(
    tmp_path, monkeypatch, run_cron, stored
):
    reports = []

    async def report_failure(job):
        reports.append("failure")
        cron.signal_shutdown()
        await asyncio.sleep(0.2)  # the stop goes on

    async def report_permanent_failure(job):
        reports.append("permanent failure")

    monkeypatch.setattr(RunningJob, "report_failure", report_failure)
    monkeypatch.setattr(
        RunningJob, "report_permanent_failure", report_permanent_failure
    )
    config = tmp_path / "cronstable.yaml"
    # a store in a file never comes up
    config.write_text(
        "state:\n  path: {}\n".format(tmp_path if stored else config)
        + _RETRY_DRAIN_JOB
    )
    cron = cronstable.cron.Cron(str(config))
    await asyncio.wait_for(run_cron(cron), timeout=5)
    if not stored:
        assert reports == ["failure", "permanent failure"]
        return
    assert reports == ["failure"]
    backend = _backend(tmp_path)
    await backend.start()
    (record,) = await backend.list_records("retries/test")
    await backend.stop()
    assert record["kind"] == "pending"


@pytest.mark.parametrize(
    "kind, stored",
    [
        ("job", False),
        ("workflow", True),
        ("retry", False),
        ("retry", True),
        ("takeover", True),
    ],
)
async def test_shutdown_drains_a_job_still_starting(
    tmp_path, monkeypatch, run_cron, kind, stored
):
    workflow, attempts = kind == "workflow", 1 + (kind == "retry")
    config_yaml = JOB_THAT_SUCCEEDS + "    captureStdout: true\n"
    if kind == "retry":
        config_yaml = "state:\n  path: {}\n".format(tmp_path) * stored + (
            "jobs:\n  - name: test\n    captureStdout: true\n"
            + yaml_command(cmd_print(out="foobar", code=1))
            + "\n    schedule: '@reboot'\n    onFailure:\n      retry:\n"
            "        maximumRetries: 9\n        initialDelay: 0.01\n"
            "        maximumDelay: 60\n        backoffMultiplier: 9000\n"
        )
    if workflow:
        config_yaml = (
            "state:\n  path: {}\ndags:\n  - name: d\n    tasks:\n"
            "      - id: a\n        captureStdout: true\n".format(tmp_path)
            + yaml_command(cmd_print(out="foobar"), indent=8)
            + "\n      - id: left-to-the-next-daemon\n        command: x\n"
        )
    if kind == "takeover":
        config_yaml = (
            "state:\n  path: {}\n  slotTtlSeconds: 5\n".format(tmp_path)
            + config_yaml
            + "    concurrencyPolicy: Replace\n    concurrencyScope: cluster\n"
        )
        other_node = _backend(tmp_path)
        await other_node.start()
        lease = await other_node.acquire_lease("slots/test", "other#1", 60)
    config = tmp_path / "cronstable.yaml"
    config.write_text(config_yaml)
    cron = Cron(str(config))
    starting = asyncio.Event()
    release = asyncio.Event()
    launched = []
    real_start = RunningJob.start

    async def paused_start(job):
        if len(launched) == attempts - 1:
            starting.set()
            await release.wait()
        await real_start(job)
        launched.append(job)

    monkeypatch.setattr(RunningJob, "start", paused_start)
    task = run_cron(cron)
    trigger = None
    try:
        if workflow:
            await _wait_until(lambda: cron.state_backend is not None)
            trigger = asyncio.create_task(cron._dag.trigger("d"))
        if kind == "takeover":
            await _wait_until(lambda: cron._slot_pursuits)
            await other_node.release_lease(lease)
        await asyncio.wait_for(starting.wait(), timeout=5)
        cron.signal_shutdown()
        await asyncio.wait_for(cron._wait_for_running_jobs_task, timeout=5)
        if workflow:  # it could still start its next task before that
            await _wait_until(lambda: cron._dag._finishing)
        release.set()
        await asyncio.wait_for(task, timeout=5)

        assert len(launched) == attempts
        assert not cron.running_jobs
        assert launched[-1].retcode == attempts - 1
        assert launched[-1].stdout.strip() == "foobar"
        assert launched[-1].proc._transport.is_closing()
        if kind == "retry" and stored:
            backend = _backend(tmp_path)
            await backend.start()
            newest, *_ = await backend.list_records(
                "retries/test", newest_first=True
            )
            run, *_ = await backend.list_records(
                "runs/test", newest_first=True
            )
            await backend.stop()
            assert (newest["kind"], newest["attempt"]) == ("pending", 2)
            assert newest["ranAt"] == run["finished_at"]
    finally:
        release.set()
        await asyncio.wait_for(task, timeout=5)
        if trigger is not None:
            await trigger
        for job in launched:
            await job.wait()


async def test_a_canceled_launch_starts_no_process(monkeypatch):
    cron = Cron(None, config_yaml=JOB_THAT_SUCCEEDS)
    started = []

    async def start(job):
        started.append(job)

    async def launch():
        # wait_for of Python 3.11 can swallow a cancel like this
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await cron.maybe_launch_job(cron.cron_jobs["test"])

    monkeypatch.setattr(RunningJob, "start", start)
    task = asyncio.create_task(launch())
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not started and not cron.running_jobs


async def test_stop_lets_a_canceled_notification_end(monkeypatch, run_cron):
    cron = Cron(None, config_yaml=JOB_THAT_SUCCEEDS)
    wait = cron_mod._wait_up_to
    ended = []

    async def report():
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(0.01)  # it closes its connection first
            ended.append(True)

    monkeypatch.setattr(
        cron_mod,
        "_wait_up_to",
        lambda seconds, tasks: wait(seconds / 10, tasks),
    )
    task = run_cron(cron)
    await asyncio.sleep(0)
    cron._notify_tasks.add(asyncio.create_task(report()))
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=5)
    assert ended


async def test_shutdown_starts_no_pooled_job_while_a_report_is_sent(
    tmp_path, monkeypatch, run_cron
):
    preparing = asyncio.Event()
    failed = []

    async def slow_prepare(*args, **kwargs):
        preparing.set()
        await asyncio.sleep(0.05)
        return None, {}

    async def fail_once(pool, action, **kwargs):
        if action.__name__ == "finish" and not failed:
            failed.append(pool)
            raise OSError
        return await change(pool, action, **kwargs)

    config = tmp_path / "cronstable.yaml"
    config.write_text(
        "state:\n  path: {}\npools:\n  p:\n    slots: 1\n".format(tmp_path)
        + JOB_THAT_SUCCEEDS
        + "    pool: p\n"
    )
    cron = Cron(str(config))
    change = cron._pools._change
    monkeypatch.setattr(cron._pools, "_change", fail_once)
    monkeypatch.setattr(cron, "_prepare_job_api_run", slow_prepare)
    task = run_cron(cron)
    await asyncio.wait_for(preparing.wait(), timeout=5)
    report = asyncio.create_task(asyncio.sleep(0.5))
    cron._notify_tasks.add(report)
    report.add_done_callback(cron._notify_tasks.discard)
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=10)
    # nothing would watch it, and the next daemon would run it again
    assert not cron.running_jobs
    # its entry went back to the queue, although the first write failed
    assert failed and not cron._pools.held


@pytest.mark.parametrize(
    "started, refusals, hangs",
    [
        (False, 0, False),
        (True, 0, False),
        (None, 0, False),
        (True, 2, False),
        (True, 2, True),
    ],
)
async def test_shutdown_sends_the_notification_of_a_failed_run(
    tmp_path, monkeypatch, run_cron, started, refusals, hangs
):
    sent = []
    real_start = RunningJob.start
    real_mutate = FilesystemStateBackend._mutate_document_sync

    def refuse(self, namespace, key, transform):
        # the store fails to record the end of the pool entry and of the task
        def checked(current):
            nonlocal refusals
            new, result = transform(current)
            if refusals and re.search("'(finished|failed)'", str(new)):
                refusals -= 1
                raise OSError
            return new, result

        return real_mutate(self, namespace, key, checked)

    async def stop_meanwhile(job):
        if started:
            await real_start(job)
        cron.signal_shutdown()
        if started is None:
            raise RuntimeError  # a second pass ends the run
        if not started:
            await real_start(job)

    async def slow_report(ctx, report_config):
        try:
            await asyncio.sleep(60 if hangs else 0.05)
        except asyncio.CancelledError:
            await asyncio.sleep(0.01)  # it closes its connection first
            sent.append("canceled")
            raise
        sent.append(ctx.event)

    monkeypatch.setattr(FilesystemStateBackend, "_mutate_document_sync", refuse)
    monkeypatch.setattr(cron_mod, "report_event", slow_report)
    monkeypatch.setattr(RunningJob, "start", stop_meanwhile)
    fail = [sys.executable, "-c", "exit(1)"]
    config = tmp_path / "cronstable.yaml"
    config.write_text(
        "state:\n  path: {}\nnotify:\n  report:\n    shell:\n"
        "      command: x\npools:\n  p:\n    slots: 1\n"
        "dags:\n  - name: d\n    tasks:\n"
        "      - id: a\n        pool: p\n".format(tmp_path)
        + yaml_command(fail, indent=8)
    )
    cron = Cron(str(config))
    task = run_cron(cron)
    await _wait_until(lambda: cron.state_backend is not None)
    await cron._dag.trigger("d")
    await asyncio.wait_for(task, timeout=30)
    assert sent == ["canceled" if hangs else "dag_failure"] and not refusals
    assert not cron._pools.held


_GATED_CLUSTER_BAD_WEB_TOKEN = """
jobs:
  - name: gated
    command: echo hi
    schedule: "0 0 * * *"
    clusterPolicy: Leader
web:
  listen:
    - http://127.0.0.1:0
  authToken:
    fromEnvVar: CRONSTABLE_TEST_MISSING_TOKEN
cluster:
  listen: "127.0.0.1:18443"
  tls:
    ca: /nonexistent/ca.pem
    cert: /nonexistent/cert.pem
    key: /nonexistent/key.pem
  peers:
    - host: b:8443
    - host: c:8443
  electLeader: true
"""


async def test_web_config_error_does_not_disengage_cluster_gate(
    tmp_path, monkeypatch, caplog, run_cron
):
    # start_stop_web_app and start_stop_cluster used to share one try/except
    # ConfigError, web first: a web misconfiguration raising ConfigError (an
    # authToken resolving empty -- a deploy forgetting the env var) skipped
    # start_stop_cluster on EVERY iteration, left _elect_leader_configured
    # False, and ran every Leader job ungated on every node -- the gate
    # failed OPEN on an unrelated web error. The cluster gate must engage
    # (fail CLOSED) regardless of the web app's fate, and the daemon must
    # keep running with the web API down.
    import logging

    monkeypatch.delenv("CRONSTABLE_TEST_MISSING_TOKEN", raising=False)
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_GATED_CLUSTER_BAD_WEB_TOKEN)
    cron = cronstable.cron.Cron(str(cfg))

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        task = run_cron(cron)
        await _wait_until(lambda: cron._elect_leader_configured)
        assert not task.done()  # the daemon keeps running
        # stop inside the caplog window, exactly as the try/finally did
        cron.signal_shutdown()
        await asyncio.wait_for(task, timeout=5)

    assert cron.web_runner is None  # the web API stayed down (fail closed)
    assert any("web.authToken" in r.message for r in caplog.records)
    # the manager itself failed to start (bad certs) but the gate still
    # engaged, so the Leader job fails CLOSED instead of running everywhere
    assert cron.cluster_manager is None
    assert cron._cluster_allows(cron.cron_jobs["gated"]) is False


async def test_shutdown_stops_cluster_manager_before_job_drain():
    # Shutdown cancels retries and releases leadership before waiting for
    # running jobs, so a slow local job does not delay failover.
    cron = cronstable.cron.Cron(
        None,
        config_yaml=CONCURRENT_JOB.format(policy="Allow")
        + "    killTimeout: 1\n",
    )
    events = []

    class _Mgr:
        async def stop(self):
            running = cron.running_jobs.get("test") or []
            alive = any(
                rj.proc is not None and rj.proc.returncode is None
                for rj in running
            )
            events.append(("cluster-stopped", alive))
            # leadership released; now let the drain finish by terminating
            # the still-running job (marked cancelled so the reaper records
            # a deliberate cancellation, not a failure).
            for rj in running:
                rj.cancelled = True
                await rj.cancel()

    cron.cluster_manager = _Mgr()
    await cron.maybe_launch_job(cron.cron_jobs["test"])
    running_job = cron.running_jobs["test"][0]
    try:
        await _wait_until(lambda: bool(running_job.output.lines))
        assert running_job.proc.returncode is None
        # Enter shutdown with a running job and an installed manager.
        cron.signal_shutdown()
        await asyncio.wait_for(cron.run(), timeout=10)
    finally:
        # The sleep command has no children; reap it even if ordering fails.
        proc = running_job.proc
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()
        if cron._wait_for_running_jobs_task is not None:
            await asyncio.gather(
                cron._wait_for_running_jobs_task, return_exceptions=True
            )
    # the manager was stopped while the job was still draining...
    assert events == [("cluster-stopped", True)]
    assert cron.cluster_manager is None
    assert not cron.running_jobs  # ...and the drain then completed


async def test_shutdown_cancels_a_webhook_name_lookup(
    monkeypatch, caplog, run_cron
):
    # asyncio logs an error for a task that is still pending at the exit.
    lookups = []

    async def getaddrinfo(*args, **kwargs):
        lookups.append(asyncio.current_task())
        await asyncio.Event().wait()

    monkeypatch.setattr(
        asyncio.get_running_loop(), "getaddrinfo", getaddrinfo
    )
    # with aiodns installed, the default resolver doesn't ask the loop
    monkeypatch.setattr(
        "aiohttp.connector.DefaultResolver", aiohttp.ThreadedResolver
    )
    cron = Cron(
        None,
        config_yaml="jobs:\n  - name: j\n    schedule: '@reboot'\n"
        + yaml_command([sys.executable, "-c", "exit(1)"], indent=4)
        + "\n    onFailure:\n      report:\n        webhook:\n"
        "          url:\n            value: http://hooks.test/hook\n"
        "          timeout: 0.01\n",
    )
    task = run_cron(cron)
    await _wait_until(lambda: "webhook reporter of job j" in caplog.text)
    cron.signal_shutdown()
    await asyncio.wait_for(task, timeout=10)
    (lookup,) = lookups
    assert lookup.cancelled()


@pytest.mark.skipif(
    platform.IS_WINDOWS, reason="POSIX signal delivery (SIGTERM)"
)
def test_sigterm_triggers_graceful_shutdown():
    # End-to-end of the systemd/`docker stop` path: a real SIGTERM, routed
    # through the installed handler, must drive run() to a clean return. Uses a
    # dedicated loop (like the platform handler roundtrip test) so the handler
    # owns the signal and it does not reach the default disposition.
    loop = asyncio.new_event_loop()
    try:
        cron = cronstable.cron.Cron(
            None
        )  # no jobs: run() idles until signalled
        remove = platform.install_shutdown_handlers(loop, cron.signal_shutdown)
        try:
            loop.call_later(0.05, lambda: os.kill(os.getpid(), signal.SIGTERM))
            loop.run_until_complete(asyncio.wait_for(cron.run(), timeout=5))
            assert cron._stop_event.is_set()
        finally:
            remove()
    finally:
        loop.close()


@pytest.mark.skipif(
    not platform.IS_WINDOWS,
    reason="Windows console-signal delivery (SIGINT fallback + heartbeat)",
)
def test_sigint_triggers_graceful_shutdown_on_windows():
    # End-to-end of the documented Windows Ctrl-C path, the sibling of the
    # SIGTERM test above: a real SIGINT through the signal.signal fallback
    # (whose heartbeat is what makes it observable while the Proactor loop
    # is parked in IOCP) must drive run() to a clean return. Before this
    # test existed the Windows handlers were installed but never fired.
    loop = asyncio.new_event_loop()
    try:
        # no jobs: run() idles until signalled
        cron = cronstable.cron.Cron(None)
        remove = platform.install_shutdown_handlers(loop, cron.signal_shutdown)
        try:
            loop.call_later(0.05, lambda: signal.raise_signal(signal.SIGINT))
            loop.run_until_complete(asyncio.wait_for(cron.run(), timeout=10))
            assert cron._stop_event.is_set()
        finally:
            remove()
    finally:
        loop.close()


class _ShutdownReq:
    """The slice of aiohttp's Request _web_shutdown reads: the token the
    auth middleware filed (or nothing, when no auth is configured)."""

    def __init__(self, token=None):
        self._store = {}
        if token is not None:
            self._store[cronstable.cron.WEB_TOKEN_REQUEST_KEY] = token

    def get(self, key, default=None):
        return self._store.get(key, default)


async def test_web_shutdown_refused_without_authentication():
    # POST /shutdown is fail-closed: with no auth middleware there is no
    # matched token, and an unauthenticated listener must not hand every
    # process that can reach it a stop switch for the scheduler.
    import json

    from aiohttp import web

    cron = cronstable.cron.Cron(None)
    cron.web_config = {}
    with pytest.raises(web.HTTPForbidden) as exc:
        await cron._web_shutdown(_ShutdownReq())
    # the refusal carries the API's one JSON error envelope, remedy named
    assert exc.value.content_type == "application/json"
    assert "web.authToken" in json.loads(exc.value.text)["error"]
    assert not cron._stop_event.is_set()


async def test_web_shutdown_with_a_token_signals_the_drain():
    # an authenticated caller gets the same graceful drain Ctrl-C/SIGTERM
    # trigger; this is the stop path for service wrappers and supervisors
    # (and the only graceful stop a console-less Windows daemon has).
    import json

    cron = cronstable.cron.Cron(None)
    cron.web_config = {}
    token = cronstable.cron._WebToken(
        b"t", frozenset({"view", "control"}), "supervisor"
    )
    resp = await cron._web_shutdown(_ShutdownReq(token=token))
    assert resp.status == 200
    assert json.loads(resp.body) == {"shuttingDown": True}
    assert cron._stop_event.is_set()


async def test_fleet_job_summaries_snapshot():
    # the compact per-job snapshot gossiped to peers for the fleet view:
    # lean fixed-shape entries only -- notably no fail_reason (arbitrary
    # operator text) and no command line, which stay on this node's own API.
    cron = cronstable.cron.Cron(None, config_yaml=TWO_JOBS)
    out = JobOutputStream()
    out.close()
    cron.last_run["alpha"] = cronstable.cron.JobRunInfo(
        outcome="failure",
        exit_code=3,
        started_at=DT(1999, 12, 31, 11, 59, 58, tzinfo=UTC),
        finished_at=DT(1999, 12, 31, 12, 0, 0, tzinfo=UTC),
        fail_reason="boom",
        output=out,
    )
    summaries = cron.fleet_job_summaries()
    assert set(summaries) == {"alpha", "beta"}
    alpha = summaries["alpha"]
    assert alpha["running"] is False
    assert alpha["enabled"] is True
    assert isinstance(alpha["scheduled_in"], float)
    assert alpha["last"] == {
        "outcome": "failure",
        "finished_at": "1999-12-31T12:00:00+00:00",
        "duration": 2.0,
        "exit_code": 3,
    }
    assert "fail_reason" not in alpha["last"]
    # beta is disabled (and an @reboot one-shot): no next fire, no last run
    beta = summaries["beta"]
    assert beta == {
        "running": False,
        "enabled": False,
        "scheduled_in": None,
        "last": None,
    }
    # a running instance flips the flag and suppresses the next-fire estimate
    cron.running_jobs["alpha"] = ["sentinel"]
    alpha = cron.fleet_job_summaries()["alpha"]
    assert alpha["running"] is True
    assert alpha["scheduled_in"] is None


# ==========================================================================
# The cron.py start/stop lifecycle and
# durable-state garbage-collection paths.  Targets start_stop_web_app,
# start_stop_cluster, start_stop_observability, start_stop_state, the job-API
# seams (_start_job_api / _stop_job_api), _persist_manifest, _live_pause_keep,
# and the three GC helpers (_collect_state_garbage / _gc_dag_state /
# _sweep_orphan_artifact_blobs).  Most of these are degrade-and-survive
# branches reached by driving a lifecycle transition or by monkeypatching a
# backend method to raise, then asserting the observable side effect.
# ==========================================================================

class _LifecycleFakeSite:
    """A web site whose start() never binds a real socket (isolation)."""

    def __init__(self, url):
        self.url = url

    async def start(self):
        return None


def _lifecycle_state_config(tmp_path):
    return _state_cfg("state:\n  path: " + str(tmp_path))


@pytest.fixture
async def state_cron(tmp_path):
    """A Cron on the shared one-job YAML with a started filesystem state
    layer, stopped on teardown (finding B1: the former
    _lifecycle_start_state/_lifecycle_stop_state try/finally idiom, 21
    sites).  The guard keeps the teardown a no-op for a test that already
    tore its own state layer down."""
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _lifecycle_state_config(tmp_path))
    assert cron.state_backend is not None
    yield cron
    if cron.state_backend is not None:
        await cron.state_backend.stop()
        cron.state_backend = None


@pytest.fixture
async def start_web_app():
    """Start a cron's web app with teardown guaranteed (finding B1), the
    local twin of tests/test_cron_web.py's fixture.  Every consumer here
    fakes web_site_from_url, so no real socket exists and no Proactor
    close grace is needed on teardown."""
    crons = []

    async def start(cron, config, *mcp):
        crons.append(cron)
        await cron.start_stop_web_app(config, *mcp)

    yield start
    for cron in reversed(crons):
        await cron.start_stop_web_app(None)


# The GC-anchor seeder these tests share, _seed_gc_anchor, lives in the
# merged hardening section below (the former _lifecycle_seed_anchor_frozen
# collapsed onto it: same two manifests, and only recent manifests count
# for the scope-coverage guard, so decorating the stale one was inert).


# --- start_stop_web_app ----------------------------------------------------


async def test_lifecycle_web_app_wildcard_acao_and_socket_mode(
    monkeypatch, caplog, start_web_app
):
    # A wildcard Access-Control-Allow-Origin header disables the cross-site
    # Origin gate (loudly), and socketMode drives the post-listen apply hook.
    # web_site_from_url is faked so no real socket is bound.
    import logging

    monkeypatch.setattr(
        cronstable.cron,
        "web_site_from_url",
        lambda runner, url, ssl_context=None, **_: _LifecycleFakeSite(url),
    )
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await start_web_app(
            cron,
            {
                "listen": ["http://127.0.0.1:1"],
                "headers": {"Access-Control-Allow-Origin": "*"},
                "socketMode": "0660",
            },
        )
    assert cron.web_runner is not None
    assert any(
        "Access-Control-Allow-Origin" in r.message
        for r in caplog.records
    )
    # clearing the config stops the server (teardown re-clear is a no-op)
    await cron.start_stop_web_app(None)
    assert cron.web_runner is None


async def test_lifecycle_web_app_specific_acao_folded_into_allowlist(
    monkeypatch, start_web_app
):
    # A specific (non-wildcard) ACAO response header is folded into the
    # cross-site allow-list so a deliberate cross-origin dashboard survives.
    monkeypatch.setattr(
        cronstable.cron,
        "web_site_from_url",
        lambda runner, url, ssl_context=None, **_: _LifecycleFakeSite(url),
    )
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    await start_web_app(
        cron,
        {
            "listen": ["http://127.0.0.1:1"],
            "headers": {
                "Access-Control-Allow-Origin": "https://dash.example"
            },
        },
    )
    assert cron.web_runner is not None


async def test_lifecycle_web_app_mounts_mcp_endpoint(
    monkeypatch, start_web_app
):
    # An enabled MCP config wires the POST/GET/OPTIONS /mcp routes and builds
    # the handler against the current config.
    from cronstable.config import _build_mcp_config

    monkeypatch.setattr(
        cronstable.cron,
        "web_site_from_url",
        lambda runner, url, ssl_context=None, **_: _LifecycleFakeSite(url),
    )
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    mcp_config = _build_mcp_config({"enabled": True})
    await start_web_app(
        cron, {"listen": ["http://127.0.0.1:1"]}, mcp_config
    )
    assert cron.web_runner is not None
    assert cron._mcp is not None


# --- start_stop_cluster ----------------------------------------------------


async def test_lifecycle_cluster_build_installs_providers_and_warns(
    monkeypatch, caplog
):
    # A fresh cluster build installs both fleet providers and starts the
    # manager, and an even cluster size emits a (once-per-(re)start) advisory.
    import logging

    from cronstable.config import parse_config_string

    # a third peer makes the cluster size even (this node + 3), which is
    # what drives the advisory below
    yaml = _TLS_CLUSTER_YAML.replace(
        "    - host: c:8443\n",
        "    - host: c:8443\n    - host: d:8443\n",
    )
    cfg = parse_config_string(yaml, "").cluster_config
    made = []
    monkeypatch.setattr(
        cronstable.cron,
        "make_backend",
        lambda c, jsid: made.append(_FakeMesh(c)) or made[-1],
    )
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron.start_stop_cluster(cfg)
    assert cron.cluster_manager is made[0]
    assert made[0].started is True
    assert made[0].job_summaries_provider == cron.fleet_job_summaries
    assert made[0].node_stats_provider == cron.node_resource_snapshot
    assert cron._elect_leader_configured is True
    assert any("even cluster size" in r.message for r in caplog.records)


async def test_lifecycle_cluster_reload_logs_leader_and_quorum_loss(caplog):
    # Removing the cluster section stops the running manager; if this node
    # held leadership/quorum, the ex-leader logs the transition here (before
    # the flags reset) rather than going silent about why it stopped.
    import logging

    class _Mgr:
        def __init__(self):
            self.config = {"backend": "gossip"}
            self.stopped = False

        async def stop(self):
            self.stopped = True

    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    mgr = _Mgr()
    cron.cluster_manager = mgr
    cron._was_leader = True
    cron._was_quorate = True
    with caplog.at_level(logging.INFO, logger="cronstable"):
        await cron.start_stop_cluster(None)
    assert mgr.stopped is True
    assert cron.cluster_manager is None
    assert cron._was_leader is False and cron._was_quorate is False
    assert any(
        "lost scheduled-job leadership" in r.message for r in caplog.records
    )
    assert any("left quorum" in r.message for r in caplog.records)


# --- start_stop_observability ----------------------------------------------


async def test_lifecycle_observability_keeps_mesh_when_new_tls_unloadable(
    monkeypatch, caplog
):
    # A TLS-file rotation signals a rebuild, but make-before-break is
    # infeasible for gossip: while the new material is not yet loadable the
    # running overlay is kept (serving the valid old cert) and the share flag
    # is still re-reconciled on it.
    import logging

    monkeypatch.setattr(
        "cronstable.cluster.gossip_tls_loadable", lambda cfg: False
    )
    mesh_cfg = {"backend": "gossip", "marker": 7}

    class _Mesh:
        def __init__(self, config):
            self.config = config
            self.stopped = False
            self.share = None

        def tls_files_changed(self):
            return True

        def set_node_stats_provider(self, provider, share=True):
            self.share = share

        async def stop(self):
            self.stopped = True

    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    mesh = _Mesh(mesh_cfg)
    cron.observability_mesh = mesh
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron.start_stop_observability(
            {"observabilityMesh": mesh_cfg, "shareNodeStats": True}
        )
    assert cron.observability_mesh is mesh
    assert mesh.stopped is False
    assert mesh.share is True
    assert any("not yet loadable" in r.message for r in caplog.records)


async def test_lifecycle_observability_start_failure_swallowed(
    monkeypatch, caplog
):
    # A misconfigured overlay whose start() raises must be logged and
    # swallowed: durability/observability being broken never stops jobs.
    import logging

    class _FailMesh:
        def __init__(self, config):
            self.config = config

        def set_job_summaries_provider(self, p):
            pass

        def set_node_stats_provider(self, p, share=True):
            pass

        async def start(self):
            raise OSError("overlay bind failed")

    monkeypatch.setattr(
        cronstable.cron, "make_backend", lambda c, jsid: _FailMesh(c)
    )
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cron.start_stop_observability(
            {
                "observabilityMesh": {"backend": "gossip"},
                "shareNodeStats": False,
            }
        )
    assert cron.observability_mesh is None
    assert any("failed to start" in r.message for r in caplog.records)


# --- start_stop_state teardown ---------------------------------------------


async def test_lifecycle_state_teardown_cancels_slot_and_retry_tasks(
    state_cron,
):
    # Removing the state section tears the backend down and cancels every
    # per-store background task (slot renewers, Replace pursuits, the
    # cross-node retry-claim scan): they belong to the old store generation.
    cron = state_cron

    async def _idle():
        await asyncio.sleep(3600)

    renewer = asyncio.ensure_future(_idle())
    pursuit = asyncio.ensure_future(_idle())
    claim = asyncio.ensure_future(_idle())
    cron._slot_renewers["j"] = renewer
    cron._slot_pursuits["j"] = pursuit
    # the launch that the pursuit holds goes with it: a later pursuit of
    # the job must not make it
    cron._slot_pursuit_launch["j"] = {"with_retries": True, "params": None}
    cron._retry_claim_task = claim
    await asyncio.sleep(0)  # let the tasks reach their await points

    await cron.start_stop_state(None)

    assert cron.state_backend is None
    assert cron._slot_renewers == {}
    assert cron._slot_pursuits == {}
    assert cron._slot_pursuit_launch == {}
    assert cron._retry_claim_task is None
    await asyncio.sleep(0)
    assert renewer.cancelled()
    assert pursuit.cancelled()
    assert claim.cancelled()


# --- _start_job_api / _stop_job_api ----------------------------------------


async def test_lifecycle_start_job_api_swallows_start_failure(
    monkeypatch, tmp_path, caplog
):
    # The loopback job-state API is best-effort: a start failure is logged and
    # swallowed (jobs run without the endpoint), leaving _job_api unset.
    import logging

    import cronstable.jobapi

    class _FailApi:
        def __init__(self, *a, **k):
            pass

        async def start(self):
            raise OSError("loopback bind failed")

        async def stop(self):
            return None

    monkeypatch.setattr(cronstable.jobapi, "JobStateAPI", _FailApi)
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cron._start_job_api(_lifecycle_state_config(tmp_path))
    assert cron._job_api is None
    assert any("job API failed to start" in r.message for r in caplog.records)
    # launches go on without it
    [job] = cron.cron_jobs.values()
    launch = cron._prepare_job_api_run(job, None)
    assert await asyncio.wait_for(launch, 5) == (None, {})


async def test_lifecycle_stop_job_api_noop_when_absent():
    # No API running: stop is a clean no-op.
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    assert cron._job_api is None
    await cron._stop_job_api()
    assert cron._job_api is None


async def test_lifecycle_stop_job_api_warns_on_unclean_stop(caplog):
    # A stop that raises is logged as an unclean shutdown, and the handle is
    # cleared regardless so the generation cannot leak.
    import logging

    class _Api:
        async def stop(self):
            raise OSError("did not close")

    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    cron._job_api = _Api()
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._stop_job_api()
    assert cron._job_api is None
    assert any("did not stop cleanly" in r.message for r in caplog.records)


# --- _persist_manifest -----------------------------------------------------


async def test_lifecycle_persist_manifest_noop_without_backend():
    # No backend: the manifest write is a no-op.
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    assert cron.state_backend is None
    await cron._persist_manifest()


async def test_lifecycle_persist_manifest_swallows_append_error(
    state_cron, caplog
):
    # A failed manifest append is counted as a dropped write and logged, not
    # raised (it runs as a fire-and-forget background task).
    import logging

    cron = state_cron

    async def _boom(*a, **k):
        raise OSError("append failed")

    cron.state_backend.append_record = _boom
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._persist_manifest()
    assert any(
        "failed to record the job manifest" in r.message
        for r in caplog.records
    )


# --- _live_pause_keep ------------------------------------------------------


async def test_lifecycle_live_pause_keep_keeps_all_on_enumerate_error(
    state_cron, caplog
):
    # If the pause-stream listing cannot be enumerated, every kept job is kept
    # unconditionally: GC never eats a live pause on doubt.
    import logging

    cron = state_cron

    async def _boom(*a, **k):
        raise OSError("cannot list")

    cron.state_backend.list_stream_names = _boom
    now = cronstable.cron.get_now(datetime.UTC)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        keep = await cron._live_pause_keep(
            cron.state_backend, {"j"}, now
        )
    assert keep == {"j"}
    assert any(
        "not reclaiming dead pause streams" in r.message
        for r in caplog.records
    )


async def test_lifecycle_live_pause_keep_skips_removed_and_unreadable_streams(
    state_cron, caplog
):
    # A pause stream for a job not in the keep set is skipped (its name was
    # already collected), and a kept job's unreadable pause stream is kept on
    # doubt rather than dropped.
    import logging

    cron = state_cron
    backend = cron.state_backend
    await backend.append_record(
        cronstable.cron.PAUSE_STREAM_PREFIX + "removed",
        {"until": "2099-01-01T00:00:00+00:00"},
    )
    await backend.append_record(
        cronstable.cron.PAUSE_STREAM_PREFIX + "keeper",
        {"until": "2099-01-01T00:00:00+00:00"},
    )

    async def _boom(*a, **k):
        raise OSError("cannot read")

    backend.list_records = _boom
    now = cronstable.cron.get_now(datetime.UTC)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        keep = await cron._live_pause_keep(backend, {"keeper"}, now)
    assert "keeper" in keep
    assert any(
        "keeping the pause stream of keeper" in r.message
        for r in caplog.records
    )


# --- _collect_state_garbage ------------------------------------------------


async def test_lifecycle_collect_garbage_noop_without_grace():
    # gcGraceSeconds unset (0) or no backend: the whole pass is a no-op.
    cron = cronstable.cron.Cron(None, config_yaml=_ONE_JOB)
    cron._state_gc_grace = 0.0
    await cron._collect_state_garbage()


async def test_lifecycle_collect_garbage_degrades_on_enumerate_error(
    state_cron, caplog
):
    # Cannot enumerate the manifest streams: collect nothing this pass.
    import logging

    cron = state_cron
    cron._state_gc_grace = 3600.0

    async def _boom(*a, **k):
        raise OSError("cannot enumerate")

    cron.state_backend.list_stream_names = _boom
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._collect_state_garbage()
    assert any(
        "cannot enumerate the manifest streams" in r.message
        for r in caplog.records
    )


async def test_lifecycle_collect_garbage_caps_manifest_hosts(
    state_cron, monkeypatch, caplog
):
    # More manifest host streams than the cap: warn and read only the first
    # cap-many this pass (a churning fleet with never-reused host identities).
    import logging

    cron = state_cron
    await _seed_gc_anchor(cron)
    monkeypatch.setattr(cronstable.cron, "MANIFEST_HOSTS_CAP", 1)
    cron._state_gc_grace = 3600.0
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._collect_state_garbage()
    assert any(
        "reading only the first" in r.message for r in caplog.records
    )


async def test_lifecycle_collect_garbage_degrades_on_manifest_read_error(
    state_cron, caplog
):
    # The streams enumerate but a record read fails: collect nothing.
    import logging

    cron = state_cron
    await _seed_gc_anchor(cron)
    cron._state_gc_grace = 3600.0

    async def _boom(*a, **k):
        raise OSError("cannot read")

    cron.state_backend.list_records = _boom
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._collect_state_garbage()
    assert any(
        "cannot read the manifest streams" in r.message
        for r in caplog.records
    )


async def test_lifecycle_collect_garbage_degrades_on_collect_failure(
    state_cron, caplog
):
    # The pass reaches the backend collect step (history spans grace, scopes
    # advertised) and that step raises: degrade to "collected nothing".
    import logging

    cron = state_cron
    await _seed_gc_anchor(cron)
    cron._state_gc_grace = 3600.0

    async def _boom(*a, **k):
        raise OSError("collect failed")

    cron.state_backend.collect_garbage = _boom
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._collect_state_garbage()
    assert any(
        "garbage collection failed" in r.message for r in caplog.records
    )


# --- _gc_dag_state ---------------------------------------------------------


async def test_lifecycle_gc_dag_state_degrades_on_namespace_error(
    state_cron, caplog
):
    # Cannot enumerate the dag-run namespaces: leave artifact streams wholly
    # unmanaged this pass (the keep map is untouched).
    import logging

    cron = state_cron
    backend = cron.state_backend

    async def _boom(*a, **k):
        raise OSError("cannot enumerate namespaces")

    backend.list_document_namespaces = _boom
    keep = {}
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._gc_dag_state(backend, keep, set(), set(), 3600.0)
    assert "artifacts/" not in keep
    assert any(
        "cannot enumerate the dag-run namespaces" in r.message
        for r in caplog.records
    )


async def test_lifecycle_gc_dag_state_defers_when_namespace_incomplete(
    state_cron, caplog
):
    # A dag-run namespace exists whose name cannot be recovered: its runs'
    # XCom scopes cannot be protected, so artifacts stay unmanaged this pass.
    import logging

    cron = state_cron
    backend = cron.state_backend

    async def _incomplete(*a, **k):
        return ([], False)

    backend.list_document_namespaces = _incomplete
    keep = {}
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._gc_dag_state(backend, keep, set(), set(), 3600.0)
    assert "artifacts/" not in keep
    assert any("cannot be recovered" in r.message for r in caplog.records)


async def test_lifecycle_gc_dag_state_degrades_on_document_read_error(
    state_cron, caplog
):
    # The namespaces enumerate but a run document read fails: unmanaged.
    import logging

    from cronstable.dag import DAG_RUN_NS_PREFIX

    cron = state_cron
    backend = cron.state_backend

    async def _ns(*a, **k):
        return ([DAG_RUN_NS_PREFIX + "d"], True)

    async def _boom(*a, **k):
        raise OSError("cannot read documents")

    backend.list_document_namespaces = _ns
    backend.list_documents = _boom
    keep = {}
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        # live_dags carries "d" so gc_removed_dags is not invoked and the
        # test targets only the document-read degrade branch.
        await cron._gc_dag_state(backend, keep, set(), {"d"}, 3600.0)
    assert "artifacts/" not in keep
    assert any(
        "cannot read the dag-run documents" in r.message
        for r in caplog.records
    )


# --- _sweep_orphan_artifact_blobs ------------------------------------------


async def test_lifecycle_sweep_blobs_degrades_on_audit_error(
    state_cron, caplog
):
    # Cannot enumerate the artifact streams: skip the sweep this pass.
    import logging

    cron = state_cron
    backend = cron.state_backend

    async def _boom(*a, **k):
        raise OSError("cannot audit")

    backend.list_stream_names_audit = _boom
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._sweep_orphan_artifact_blobs(backend, 3600.0)
    assert any(
        "cannot enumerate" in r.message and "artifact streams" in r.message
        for r in caplog.records
    )


async def test_lifecycle_sweep_blobs_degrades_on_sweep_error(
    state_cron, caplog
):
    # The reference set builds but the blob sweep itself raises: skip, biased
    # to keep, so a live payload is never deleted on doubt.
    import logging

    cron = state_cron
    backend = cron.state_backend

    async def _boom(*a, **k):
        raise OSError("cannot sweep")

    backend.sweep_orphan_blobs = _boom
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._sweep_orphan_artifact_blobs(backend, 3600.0)
    assert any(
        "skipping the orphan-blob sweep" in r.message
        and "cannot be ruled" in r.message
        for r in caplog.records
    )


# --- cancellation must propagate (never swallowed as a degrade) ------------
#
# Every GC/state degrade block re-raises asyncio.CancelledError ahead of its
# broad "log and survive" except, so a shutdown cancel is honoured rather than
# mistaken for a store error.  These drive that re-raise on each block.


async def _lifecycle_cancel(*a, **k):
    raise asyncio.CancelledError()


async def test_lifecycle_live_pause_keep_propagates_enumerate_cancel(
    state_cron,
):
    cron = state_cron
    cron.state_backend.list_stream_names = _lifecycle_cancel
    now = cronstable.cron.get_now(datetime.UTC)
    with pytest.raises(asyncio.CancelledError):
        await cron._live_pause_keep(cron.state_backend, {"j"}, now)


async def test_lifecycle_live_pause_keep_propagates_read_cancel(state_cron):
    cron = state_cron
    backend = cron.state_backend
    await backend.append_record(
        cronstable.cron.PAUSE_STREAM_PREFIX + "keeper",
        {"until": "2099-01-01T00:00:00+00:00"},
    )
    backend.list_records = _lifecycle_cancel
    now = cronstable.cron.get_now(datetime.UTC)
    with pytest.raises(asyncio.CancelledError):
        await cron._live_pause_keep(backend, {"keeper"}, now)


async def test_lifecycle_collect_garbage_propagates_enumerate_cancel(
    state_cron,
):
    cron = state_cron
    cron._state_gc_grace = 3600.0
    cron.state_backend.list_stream_names = _lifecycle_cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._collect_state_garbage()


async def test_lifecycle_collect_garbage_propagates_read_cancel(state_cron):
    cron = state_cron
    await _seed_gc_anchor(cron)
    cron._state_gc_grace = 3600.0
    cron.state_backend.list_records = _lifecycle_cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._collect_state_garbage()


async def test_lifecycle_gc_dag_state_propagates_namespace_cancel(state_cron):
    cron = state_cron
    cron.state_backend.list_document_namespaces = _lifecycle_cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._gc_dag_state(
            cron.state_backend, {}, set(), set(), 3600.0
        )


async def test_lifecycle_gc_dag_state_propagates_document_cancel(state_cron):
    from cronstable.dag import DAG_RUN_NS_PREFIX

    cron = state_cron
    backend = cron.state_backend

    async def _ns(*a, **k):
        return ([DAG_RUN_NS_PREFIX + "d"], True)

    backend.list_document_namespaces = _ns
    backend.list_documents = _lifecycle_cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._gc_dag_state(backend, {}, set(), {"d"}, 3600.0)


async def test_lifecycle_sweep_blobs_propagates_audit_cancel(state_cron):
    cron = state_cron
    cron.state_backend.list_stream_names_audit = _lifecycle_cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._sweep_orphan_artifact_blobs(
            cron.state_backend, 3600.0
        )


async def test_lifecycle_sweep_blobs_propagates_sweep_cancel(state_cron):
    cron = state_cron
    cron.state_backend.sweep_orphan_blobs = _lifecycle_cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._sweep_orphan_artifact_blobs(
            cron.state_backend, 3600.0
        )


async def test_lifecycle_collect_garbage_propagates_collect_cancel(state_cron):
    # Reach the backend collect step (history spans grace, scopes advertised)
    # and cancel there: the re-raise must win over the broad degrade except.
    cron = state_cron
    await _seed_gc_anchor(cron)
    cron._state_gc_grace = 3600.0
    cron.state_backend.collect_garbage = _lifecycle_cancel
    with pytest.raises(asyncio.CancelledError):
        await cron._collect_state_garbage()


# ========================================================================
# Hardened durable-state plumbing in cron.py
# (formerly tests/test_cron_state_hardening.py; merged per finding B18,
# rationale below kept verbatim from that module's docstring.  Its local
# _ONE_JOB/_DEP_JOB copies collapsed onto tests/_configs, and
# _seed_gc_anchor now dates its manifests via get_now so it works under
# the autouse frozen clock; the GC sections above share it.)
# ========================================================================
# Regression tests for the hardened durable-state plumbing in cron.py.
#
# Each test pins a bug confirmed by the adversarial review of the
# scheduler-side state integration (:mod:`cronstable.cron`); if one of those
# fixes regresses, the matching test here must fail.  Covered:
#
# * store errors and hung reads must degrade the stateful features, never
#   crash or stall the scheduling paths that call them;
# * foreign/naive ledger records must not poison schedule arithmetic;
# * the depends-on-past gate's freshness rules (memory vs ledger);
# * the catch-up latch (retry vs forfeit) and checkpointed resume;
# * backfill serialization under ``concurrencyPolicy: Forbid`` and the
#   live retry-ladder capture;
# * output-archival edge cases and rehydration races.


_FORBID_JOB = (
    "jobs:\n"
    "  - name: j\n"
    "    command: 'true'\n"
    "    schedule: '* * * * *'\n"
    "    concurrencyPolicy: Forbid\n"
    "    onMissed: run-all\n"
)


def _state_yaml(path):
    return "state:\n  path: " + str(path)


async def _dep_cron(tmp_path):
    cron = Cron(None, config_yaml=_DEP_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    return cron


def _mem_run(outcome, minute):
    """A finished-run entry as _record_run would put it in memory."""
    dt = datetime.datetime(2026, 7, 1, 10, minute, 0, tzinfo=_UTC)
    return JobRunInfo(
        outcome=outcome,
        exit_code=0 if outcome == "success" else 1,
        started_at=dt,
        finished_at=dt,
        fail_reason=None,
        output=JobOutputStream(),
    )


async def _put_ledger(cron, outcome, iso, name="j"):
    await cron.state_backend.append_record(
        cron._run_stream(name),
        {
            "outcome": outcome,
            "exit_code": 0,
            "started_at": None,
            "finished_at": iso,
            "duration": None,
            "fail_reason": None,
        },
    )


async def _raise_oserror(*args, **kwargs):
    raise OSError("state store went away")


async def _seed_gc_anchor(cron, covered=True):
    """Manifests letting a GC pass with grace 3600 prove absence.

    One manifest older than the grace (history-depth guard) plus one recent
    one; ``covered`` controls whether the recent manifest advertises its
    scopes/dags (all-new-fleet) or predates them (mid-rolling-upgrade).

    Timestamps ride ``get_now`` (which _collect_state_garbage judges
    manifest ages against), so the anchor also holds under this module's
    autouse frozen clock; on a real clock it is the wall time it always was.
    """
    now = cron_mod.get_now(datetime.UTC)
    backend = cron.state_backend
    await backend.append_record(
        "manifests/old-host",
        {
            "jobSetId": "v1:old",
            "host": "old-host",
            "jobs": [],
            "at": (now - datetime.timedelta(seconds=7200)).isoformat(),
        },
    )
    recent = {
        "jobSetId": "v1:other",
        "host": "other-host",
        "jobs": [],
        "at": now.isoformat(),
    }
    if covered:
        recent["scopes"] = []
        recent["dags"] = []
    await backend.append_record("manifests/other-host", recent)


# --- scheduler-crash containment on store errors --------------------------


async def test_depends_on_past_fails_open_on_store_error(tmp_path):
    # The CRITICAL from the review: an OSError out of the ledger read
    # used to escape _depends_on_past_ok, and the launch path runs
    # outside run()'s try/except -- a flaky mount took the scheduler
    # down.  It must degrade to the in-memory view (empty here, so
    # allow) instead of raising.
    cron = await _dep_cron(tmp_path)
    cron.state_backend.list_records = _raise_oserror  # type: ignore[method-assign]
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True


async def test_catch_up_defers_on_store_error(tmp_path):
    # A store error during the catch-up pass used to either crash the
    # pass or latch _caught_up, silently forfeiting the owed backfill.
    # It must defer: no exception, no latch (so a later pass retries),
    # nothing scheduled, and the job left unresolved.
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all"
    )
    cron.state_backend.list_records = _raise_oserror  # type: ignore[method-assign]
    await cron._catch_up(_NOW)  # must not raise
    assert cron._caught_up is False
    assert cron._catchup_tasks == set()
    assert "j" not in cron._catchup_done


async def test_catch_up_survives_hung_store_read(tmp_path, monkeypatch):
    # A hung mount (dead NFS server) is worse than an error: without a
    # bound on the read, _catch_up would block the scheduler loop
    # indefinitely.  The watermark read is capped by STATE_OP_TIMEOUT
    # and the timeout defers the evaluation like any store error.
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all"
    )

    async def hang(stream, field):
        await asyncio.sleep(999)

    cron.state_backend.derive_max = hang  # type: ignore[method-assign]
    monkeypatch.setattr(cron_mod, "STATE_OP_TIMEOUT", 0.2)
    # generous outer bound: on regression (no per-read timeout) this
    # fails the test instead of hanging the suite for the full sleep.
    await asyncio.wait_for(cron._catch_up(_NOW), timeout=20)
    assert cron._caught_up is False
    assert cron._catchup_tasks == set()


# --- naive-watermark poison record -----------------------------------------


async def test_missed_occurrences_pins_naive_watermark(tmp_path):
    # A foreign/hand-written record with a NAIVE finished_at used to
    # raise TypeError out of the schedule arithmetic on every boot -- a
    # crash loop until the record was deleted by hand.  The parser pins
    # it to UTC, so the count comes out as for the aware equivalent.
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00", onmissed="run-all"
    )
    count, _, _ = await cron._missed_occurrences(cron.cron_jobs["j"], _NOW)
    assert count == 10  # slots 10:01..10:10, as with an aware watermark


# --- depends-on-past gate ---------------------------------------------------


async def test_depends_on_past_blocks_while_still_running(tmp_path):
    # An unfinished previous instance has not "succeeded", and letting
    # the answer depend on whether it happens to finish before the gate
    # is read would make the gate a race: a running instance must close
    # it outright, even over a ledger that says success.
    cron = await _dep_cron(tmp_path)
    await _put_ledger(cron, "success", "2026-07-01T10:00:00+00:00")
    cron.running_jobs["j"].append(object())  # a live RunningJob stand-in
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False


async def test_depends_on_past_memory_beats_stale_ledger(tmp_path):
    # The durable write behind _record_run is fire-and-forget, so the
    # ledger can be a beat stale: a failure already recorded in memory
    # but not yet flushed must still close the gate, or the job re-runs
    # right behind its own failure.  Appended straight to run_history
    # (the in-memory effect of _record_run) so the ledger STAYS stale.
    cron = await _dep_cron(tmp_path)
    await _put_ledger(cron, "success", "2026-07-01T10:00:00+00:00")
    cron.run_history["j"].append(_mem_run("failure", 5))
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False


async def test_depends_on_past_newer_ledger_beats_memory(tmp_path):
    # The other direction: on a shared mount another node's NEWER
    # success must re-open the gate over this node's older in-memory
    # failure, or the job stays blocked on every node but the one that
    # saw the success.
    cron = await _dep_cron(tmp_path)
    cron.run_history["j"].append(_mem_run("failure", 0))
    await _put_ledger(cron, "success", "2026-07-01T10:05:00+00:00")
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True


async def test_depends_on_past_skips_non_run_outcomes(tmp_path):
    # cancelled entries are not verdicts on the job: both sources must
    # skip them when finding the last real run, or a newest "cancelled"
    # record would mask the decisive success/failure beneath it.
    cron = await _dep_cron(tmp_path)
    cron.run_history["j"].append(_mem_run("failure", 0))
    cron.run_history["j"].append(_mem_run("cancelled", 10))
    await _put_ledger(cron, "success", "2026-07-01T10:05:00+00:00")
    await _put_ledger(cron, "cancelled", "2026-07-01T10:12:00+00:00")
    # last REAL run is the ledger's 10:05 success (memory's real run is
    # the older 10:00 failure); the two cancelled entries are noise.
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True


async def test_depends_on_past_survives_a_pause_flooding_the_ring():
    # A pause writes one synthetic "skipped" row per held slot, and
    # run_history is a bounded ring: a pause longer than the ring evicts the
    # failure that closed the gate. Without the eviction-proof memo the gate
    # would find no real outcome, fall through to "nothing to depend on", and
    # run the job against exactly the unrepaired state onlyIfLastSucceeded
    # exists to protect. No backend here, so the ring is the only source.
    cron = Cron(None, config_yaml=_DEP_JOB)
    cron._record_run("j", _mem_run("failure", 0))
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False

    paused_at = datetime.datetime(2026, 7, 1, 11, 0, 0, tzinfo=_UTC)
    for _ in range(cron_mod.RUN_HISTORY_LIMIT + 5):
        cron._record_run(
            "j",
            JobRunInfo(
                outcome="skipped",
                exit_code=None,
                started_at=None,
                finished_at=paused_at,
                fail_reason=None,
                output=JobOutputStream(),
                skip_reason="paused",
            ),
        )
    assert not [
        info
        for info in cron.run_history["j"]
        if info.outcome in ("success", "failure")
    ]
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False

    # and a genuine success after the pause still reopens the gate
    cron._record_run("j", _mem_run("success", 30))
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True


async def test_depends_on_past_widens_past_non_run_probe_page(tmp_path):
    # More than a probe page of cancelled records sits at the head of the
    # ledger, above the decisive failure. The gate probes a small page first;
    # a probe-only read would see only cancels and wrongly ALLOW. It must widen
    # to the full window, find the buried failure, and block.
    cron = await _dep_cron(tmp_path)
    await _put_ledger(cron, "failure", "2026-07-01T10:00:00+00:00")
    for i in range(cron_mod.DEPENDS_GATE_PROBE + 3):
        await _put_ledger(
            cron, "cancelled", "2026-07-01T10:{:02d}:00+00:00".format(10 + i)
        )
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False


async def test_depends_on_past_probe_page_suffices_without_widening(tmp_path):
    # Common case: the newest ledger record is a real outcome, so the gate
    # reads a single probe page and never widens to the full 50-record window.
    cron = await _dep_cron(tmp_path)
    await _put_ledger(cron, "success", "2026-07-01T10:00:00+00:00")
    await _put_ledger(cron, "failure", "2026-07-01T10:05:00+00:00")
    calls = []
    real = cron.state_backend.list_records

    async def counting(stream, **kw):
        calls.append(kw.get("limit"))
        return await real(stream, **kw)

    cron.state_backend.list_records = counting  # type: ignore[method-assign]
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False
    assert calls == [cron_mod.DEPENDS_GATE_PROBE]  # one read, no widening


# --- catch-up latch fixes ---------------------------------------------------


async def test_catch_up_retries_when_backend_not_started(tmp_path, caplog):
    # `state` IS configured but the backend failed to start (bad mount
    # at boot; start_stop_state retries it every housekeeping pass).
    # Latching here forfeited the backfill forever, and warning "needs
    # a state backend" was wrong -- one is configured.
    cron = Cron(None, config_yaml=_catchup_yaml(onmissed="run-all"))
    cron._state_configured = True
    assert cron.state_backend is None
    await cron._catch_up(_NOW)
    assert cron._caught_up is False  # stays pending, retried later
    assert cron._catchup_next_retry > 0.0  # a recheck was scheduled
    assert not any("needs a" in r.getMessage() for r in caplog.records)


async def test_catch_up_warns_and_latches_without_state_config(caplog):
    # No `state` section at all: there is no watermark and never will
    # be, so catch-up warns and latches.  This is the only correct
    # latch-on-unresolved case; retrying would just warn forever.
    cron = Cron(None, config_yaml=_catchup_yaml(onmissed="run-all"))
    await cron._catch_up(_NOW)
    assert cron._caught_up is True
    assert any(
        "needs a" in r.getMessage() and "state" in r.getMessage()
        for r in caplog.records
    )


async def test_catch_up_retries_transient_cluster_denial(tmp_path):
    # A fail-closed cluster denial with NO positive owner elsewhere
    # (still electing at boot, lost quorum) is transient: latching, or
    # marking the job done, would mean nobody ever backfills it.  The
    # job must stay unresolved and be re-evaluated.
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    cron._cluster_allows = lambda job: False  # type: ignore[method-assign]
    cron._cluster_owner_moved = lambda job: False  # type: ignore[method-assign]
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    await cron._catch_up(_NOW)
    assert calls == []
    assert cron._caught_up is False
    assert "j" not in cron._catchup_done
    # ownership resolves to this node: the retry pass must schedule the
    # backfill (force the recheck gate open; the 30s interval itself is
    # not under test).
    cron._cluster_allows = lambda job: True  # type: ignore[method-assign]
    cron._catchup_next_retry = 0.0
    await cron._catch_up(_NOW)
    await asyncio.gather(*list(cron._catchup_tasks))
    assert calls == ["j"]
    assert cron._caught_up is True


async def test_catch_up_resolves_when_owner_is_elsewhere(tmp_path):
    # A POSITIVE observation that another node owns the job is final:
    # that owner reads the same ledger and does the backfill itself, so
    # this node resolves the job without launching -- and with every
    # job resolved the whole evaluation may latch.
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    cron._cluster_allows = lambda job: False  # type: ignore[method-assign]
    cron._cluster_owner_moved = lambda job: True  # type: ignore[method-assign]
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    await cron._catch_up(_NOW)
    assert calls == []
    assert cron._caught_up is True


# --- catch-up checkpoint (intent) resume ------------------------------------


async def test_open_checkpoint_anchors_watermark_until_closed(tmp_path):
    # A backfill records an "open" intent before launching.  Ordinary
    # runs finishing afterwards advance the run ledger's derived
    # watermark past the still-missing slots, so without the checkpoint
    # a restart mid-backfill would silently forfeit the owed runs.
    t0 = "2026-07-01T10:00:00+00:00"
    cron = await _cron_with_watermark(tmp_path, t0, onmissed="run-all")
    await cron.state_backend.append_record(
        cron._catchup_stream("j"),
        {"kind": "open", "watermark": t0, "at": _NOW.isoformat()},
    )
    # an ordinary run lands, advancing the ledger past the missed slots
    await _put_ledger(cron, "success", "2026-07-01T10:10:00+00:00")
    job = cron.cron_jobs["j"]
    count, watermark, _ = await cron._missed_occurrences(job, _NOW)
    assert watermark == t0  # anchored at the open intent, not the ledger
    assert count == 10
    # once the cycle closes, the (newer) run-ledger watermark rules
    # again and nothing is owed.
    await cron.state_backend.append_record(
        cron._catchup_stream("j"),
        {"kind": "close", "watermark": t0, "at": _NOW.isoformat()},
    )
    count, watermark, _ = await cron._missed_occurrences(job, _NOW)
    assert count == 0
    assert watermark == "2026-07-01T10:10:00+00:00"


# --- backfill serialization + Forbid ----------------------------------------


async def test_run_catch_up_serializes_forbid_backfill(tmp_path):
    # run-all under concurrencyPolicy: Forbid used to fire its launches
    # back to back: the first instance was still running, so Forbid
    # swallowed the other N-1 and the "replayed" runs never happened.
    # The backfill must drain the previous instance before each launch.
    cron = Cron(None, config_yaml=_FORBID_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    await _put_ledger(cron, "success", "2026-07-01T10:00:00+00:00")
    now = datetime.datetime(2026, 7, 1, 10, 3, 30, tzinfo=_UTC)  # 3 owed
    launched = []
    swallowed = []

    async def fake_launch(job, *, with_retries=True):
        # mirror the real Forbid gate: a still-running instance swallows
        # the launch, which is exactly the regression this guards.
        if cron.running_jobs.get(job.name):
            swallowed.append(job.name)
            return False
        launched.append(job.name)
        marker = object()
        cron.running_jobs[job.name].append(marker)
        # the "run" lasts a few event-loop ticks, then finishes; purely
        # event-based, no duration is ever asserted.
        asyncio.get_running_loop().call_later(
            0.05, lambda: cron.running_jobs[job.name].remove(marker)
        )
        return True

    cron.maybe_launch_job = fake_launch  # type: ignore[method-assign]
    await cron._run_catch_up(cron.cron_jobs["j"], 3, 0.0, now)
    assert launched == ["j", "j", "j"]
    assert swallowed == []
    assert not cron._catchup_closing  # a stop has nothing left to close


@pytest.mark.parametrize("policy", ["Forbid", "Allow", "Replace"])
@pytest.mark.parametrize("missed, made", [("run-all", 1), ("run-once", 0)])
@pytest.mark.parametrize(
    "launch",
    [
        lambda cron: cron._launch_locks["j"],
        lambda cron: cron._retry_launch_locks["j"],
        lambda cron: cron._keep_cut_retry(cron.cron_jobs["j"], 1),
    ],
    ids=["run", "run with values", "retry"],
)
async def test_backfill_waits_for_a_launch_under_way(
    tmp_path, monkeypatch, launch, missed, made, policy
):
    # Forbid would refuse one of the two, Allow would start both, and under
    # Replace, one could end the other
    cron = Cron(None, config_yaml=_FORBID_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    await _put_ledger(cron, "success", "2026-07-01T10:00:00+00:00")
    job, launched = cron.cron_jobs["j"], []
    monkeypatch.setattr(job, "onMissed", missed)
    monkeypatch.setattr(job, "concurrencyPolicy", policy)

    async def fake_launch(job, *, with_retries=True):
        launched.append(job.name)

    cron.maybe_launch_job = fake_launch  # type: ignore[method-assign]
    now = datetime.datetime(2026, 7, 1, 10, 1, 30, tzinfo=_UTC)
    async with launch(cron):
        backfill = asyncio.create_task(cron._run_catch_up(job, 1, 0.0, now))
        await asyncio.sleep(0.1)
        assert not launched
        cron._sla_last_start["j"] = (
            cron._process_start + datetime.timedelta(seconds=1)
        )
    await backfill
    assert len(launched) == made


# --- backfill must not capture the live retry ladder ------------------------


async def test_backfill_does_not_capture_live_retry_ladder(monkeypatch):
    # A backfill launching while a scheduled fire's retry ladder is
    # armed used to hand that live JobRetryState to its RunningJob: the
    # backfill's failures then burned the scheduled run's retry budget
    # toward a premature onPermanentFailure.  with_retries=False must
    # launch bare; the default path still carries the armed state.
    cron = Cron(None, config_yaml=_ONE_JOB)
    job = cron.cron_jobs["j"]
    armed = JobRetryState(1.0, 2.0, 10.0)
    cron.retry_state["j"] = armed
    captured = []

    class FakeRunningJob:
        def __init__(self, config, retry_state, **kwargs):
            captured.append(retry_state)
            self.config = config
            self.started_at = None

        async def start(self):
            return None

    monkeypatch.setattr(cron_mod, "RunningJob", FakeRunningJob)
    assert await cron.maybe_launch_job(job, with_retries=False) is True
    assert captured == [None]
    cron.running_jobs.clear()  # a fresh, idle launch for the default
    assert await cron.maybe_launch_job(job) is True
    assert captured[1] is armed


# --- archival ---------------------------------------------------------------


def _archive_yaml(save_limit=None, redact=True):
    lines = [
        "jobs:",
        "  - name: j",
        "    command: 'true'",
        "    schedule: '* * * * *'",
        "    archiveOutput: true",
        "    redactArchivedSecrets: " + ("true" if redact else "false"),
    ]
    if save_limit is not None:
        lines.append("    saveLimit: " + str(save_limit))
    return "\n".join(lines) + "\n"


async def _archive_cron(tmp_path, **kw):
    cron = Cron(None, config_yaml=_archive_yaml(**kw))
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    return cron


def _output_run(pairs, limit=None):
    out = JobOutputStream() if limit is None else JobOutputStream(limit)
    for stream_name, line in pairs:
        out.publish(stream_name, line)
    dt = datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=_UTC)
    return JobRunInfo(
        outcome="success",
        exit_code=0,
        started_at=dt,
        finished_at=dt,
        fail_reason=None,
        output=out,
    )


async def test_archive_save_limit_zero_writes_nothing(tmp_path):
    # saveLimit: 0 is the operator's explicit "retain no output"; the
    # archive must honour it rather than persist the live-tail ring the
    # web UI keeps anyway.
    cron = await _archive_cron(tmp_path, save_limit=0)
    info = _output_run([("stdout", "must never be stored")])
    await cron._archive_output(
        cron.cron_jobs["j"], info, list(info.output.lines)
    )
    logs = await cron.state_backend.list_records(cron._log_stream("j"))
    assert logs == []


async def test_archive_accounts_dropped_lines(tmp_path):
    # lines evicted from the ring before archiving must be accounted
    # for in dropped_lines, not silently lost -- otherwise the archived
    # tail presents itself as the whole output.
    cron = await _archive_cron(tmp_path)
    pairs = [("stdout", "line-%d" % i) for i in range(1, 9)]
    info = _output_run(pairs, limit=5)
    await cron._archive_output(
        cron.cron_jobs["j"], info, list(info.output.lines)
    )
    (rec,) = await cron.state_backend.list_records(cron._log_stream("j"))
    assert rec["dropped_lines"] == 3
    stored = [ln["line"] for ln in rec["lines"]]
    assert stored == ["line-4", "line-5", "line-6", "line-7", "line-8"]


async def test_archive_redacts_multiline_pem_body(tmp_path):
    # the base64 body lines ARE the key material; per-line patterns
    # cannot recognise them in isolation, so the whole block (header,
    # body, footer) must come out redacted.
    cron = await _archive_cron(tmp_path)
    info = _output_run(
        [
            ("stdout", "-----BEGIN RSA PRIVATE KEY-----"),
            ("stdout", "MIIEpAIBAAKCAQEA7v0Kq1QYb3x2"),
            ("stdout", "u5m3o9CqkQxJ0Zb2n8T4w6YcAaBb"),
            ("stdout", "-----END RSA PRIVATE KEY-----"),
        ]
    )
    await cron._archive_output(
        cron.cron_jobs["j"], info, list(info.output.lines)
    )
    (rec,) = await cron.state_backend.list_records(cron._log_stream("j"))
    assert [ln["line"] for ln in rec["lines"]] == [REDACTED] * 4


async def test_archive_verbatim_when_redaction_off(tmp_path):
    # redactArchivedSecrets: false is an explicit opt-out: the archive
    # must be exactly what the job printed.
    cron = await _archive_cron(tmp_path, redact=False)
    info = _output_run([("stdout", "password=hunter2")])
    await cron._archive_output(
        cron.cron_jobs["j"], info, list(info.output.lines)
    )
    (rec,) = await cron.state_backend.list_records(cron._log_stream("j"))
    assert rec["redacted"] is False
    assert rec["lines"][0]["line"] == "password=hunter2"


# --- rehydration ------------------------------------------------------------


def test_rehydrate_corrupt_outcome_is_unknown():
    # a record missing (or corrupting) `outcome` must NOT rehydrate as
    # a fabricated "success": that skewed the dashboard stats and could
    # wrongly open the depends-on-past gate.
    info = _job_run_info_from_dict(
        {"finished_at": "2026-07-01T10:00:00+00:00"}
    )
    assert info is not None
    assert info.outcome == "unknown"


def test_rehydrate_mixed_naive_aware_duration():
    # a naive started_at next to an aware finished_at used to make the
    # .duration property raise TypeError on every dashboard request;
    # both timestamps are pinned aware now.
    info = _job_run_info_from_dict(
        {
            "finished_at": "2026-07-01T10:00:00+00:00",
            "started_at": "2026-07-01T09:59:00",
        }
    )
    assert info is not None
    assert info.duration == 60.0


async def test_rehydration_does_not_regress_fresh_run(tmp_path):
    # the ledger read awaits (and so yields): a run can finish in that
    # window.  Appending the snapshot's OLD records behind the fresh
    # run would regress last_run and scramble the history's order, so
    # rehydration must re-check after the await and stand down.
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    cron._state_rehydrated = False  # force a fresh warm-up below
    fresh = _mem_run("failure", 9)
    old_rec = {
        "outcome": "success",
        "exit_code": 0,
        "started_at": None,
        "finished_at": "2026-07-01T00:00:00+00:00",
        "duration": None,
        "fail_reason": None,
    }

    async def racing_list(stream, *, limit=None, newest_first=False):
        # rehydration also reads the counters/retries streams these days;
        # only the run-history read carries this test's race.
        if not stream.startswith("runs/"):
            return []
        for _ in range(3):
            await asyncio.sleep(0)  # the read is "in flight"
        # a run finishes while the read is in flight: _record_run's
        # in-memory effect lands before the snapshot returns.
        cron.last_run["j"] = fresh
        cron.run_history["j"].append(fresh)
        return [old_rec]

    cron.state_backend.list_records = racing_list  # type: ignore[method-assign]
    await cron._rehydrate_from_state()
    assert cron.last_run["j"] is fresh  # not regressed to the old record
    assert list(cron.run_history["j"]) == [fresh]


async def test_state_path_change_rewarms_from_new_store(tmp_path):
    # switching the state path tears the old backend down; without
    # resetting _state_rehydrated, the replacement store never warmed
    # the dashboard history -- the old store's (here: empty) view was
    # served forever.
    path_a = tmp_path / "a"
    path_b = tmp_path / "b"
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(path_a)))
    assert cron._state_rehydrated is True
    assert not cron.run_history.get("j")  # store A is empty
    # seed store B out of band, as a previous deployment would have
    seed = make_state_backend(_state_cfg(_state_yaml(path_b)), lambda: "s")
    await seed.start()
    await seed.append_record(
        "runs/j",
        {"outcome": "success", "finished_at": "2026-06-30T00:00:00+00:00"},
    )
    await start_state(cron, _state_cfg(_state_yaml(path_b)))
    assert cron._state_rehydrated is True  # re-latched by the new warm-up
    assert len(cron.run_history["j"]) == 1
    assert (
        cron.last_run["j"].finished_at.isoformat()
        == "2026-06-30T00:00:00+00:00"
    )


async def test_state_swap_resets_the_reboot_gate_health_latch(tmp_path):
    # a store-op timeout latches _reboot_gate_sick so the rest of that boot
    # pass stops probing the hung store; the latch is a per-store health
    # verdict (like _slot_fidelity, reset in the same teardown) and must not
    # survive into a replacement store brought up by a state-section reload,
    # or @reboot dedupe stays degraded for the life of the process.
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path / "a")))
    cron._reboot_gate_sick = True  # as a hung store's timeout would latch
    await start_state(cron, _state_cfg(_state_yaml(tmp_path / "b")))
    assert cron._reboot_gate_sick is False


_REPLACE_DEP_JOB = (
    "jobs:\n"
    "  - name: j\n"
    "    command: 'true'\n"
    "    schedule: '* * * * *'\n"
    "    onlyIfLastSucceeded: true\n"
    "    concurrencyPolicy: Replace\n"
)


async def test_depends_on_past_replace_policy_skips_running_block(tmp_path):
    # Replace's contract is that a new fire supersedes the running instance
    # (maybe_launch_job cancels it), so the gate's still-running block must
    # not apply: otherwise one hung run freezes a gated Replace job forever
    # (the fire never reaches the policy that would reap it).  The gate then
    # judges the last FINISHED outcome, exactly as before the hardening.
    cron = Cron(None, config_yaml=_REPLACE_DEP_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    await _put_ledger(cron, "success", "2026-07-01T10:00:00+00:00")
    cron.running_jobs["j"].append(object())  # a hung RunningJob stand-in
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True
    # ...while a last-finished FAILURE still closes the gate for Replace.
    await _put_ledger(cron, "failure", "2026-07-01T10:05:00+00:00")
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False


@pytest.mark.parametrize(
    "began, first",
    [(None, 0), (0, 5), (5, 0)],  # the clock can be set back in between
)
async def test_deferred_catch_up_ends_where_the_live_schedule_began(
    tmp_path, began, first
):
    # The backend can come up minutes after boot (start_stop_state retries).
    # In between, the live scheduler fired jobs statelessly, so a deferred
    # evaluation must count missed slots against the instant where the live
    # schedule began: counting up to the (later) recovery instant would
    # replay runs that actually ran.
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all"
    )
    backend = cron.state_backend
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    # 10 slots missed as of _NOW (10:10:30)
    if began is not None:
        cron._ensure_seeded(_NOW + datetime.timedelta(minutes=began))
    # first attempt: backend "not started yet" -> deferred
    cron.state_backend = None
    await cron._catch_up(_NOW + datetime.timedelta(minutes=first))
    assert cron._caught_up is False and calls == []
    # backend recovers; the retry arrives minutes later.
    cron.state_backend = backend
    cron._catchup_next_retry = 0.0
    later = _NOW + datetime.timedelta(minutes=10)
    await cron._catch_up(later)
    await asyncio.gather(*list(cron._catchup_tasks))
    # still the 10 pre-boot slots -- not 15.
    assert len(calls) == 10


async def test_backfill_revalidates_between_launches(tmp_path):
    # A serialized run-all backfill spans count x run-duration: a reload
    # disabling/removing the job mid-backfill must stop the remaining
    # launches (the old code revalidated only once, after the jitter).
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all"
    )
    calls = []

    async def fake(job, *, with_retries=True):
        calls.append(job.name)
        if len(calls) == 2:
            del cron.cron_jobs["j"]  # a reload removes the job
        return True

    cron.maybe_launch_job = fake  # type: ignore[method-assign]
    await cron._run_catch_up(cron.cron_jobs["j"], 5, 0.0, _NOW)
    assert calls == ["j", "j"]  # the remaining 3 launches were dropped


async def test_backfill_idle_wait_is_bounded_for_allow_policy(
    tmp_path, monkeypatch
):
    # An Allow job whose scheduled instances always overlap keeps
    # running_jobs non-empty forever; the idle wait between backfill
    # launches is pacing there, not correctness, so it must give up and
    # launch rather than starve the backfill and hold the checkpoint open.
    monkeypatch.setattr(
        "cronstable.cron.CATCHUP_IDLE_WAIT_LIMIT", 0.0
    )  # give up immediately: no wall-clock waiting in the test
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    cron.running_jobs["j"].append(object())  # ever-running scheduled instance
    await cron._run_catch_up(cron.cron_jobs["j"], 1, 0.0, _NOW)
    assert calls == ["j"]


# --- cluster slot: stale release vs fresh same-fence re-claim ----------------


_FORBID_CLUSTER_JOB = (
    "jobs:\n"
    "  - name: j\n"
    "    command: 'true'\n"
    "    schedule: '* * * * *'\n"
    "    concurrencyPolicy: Forbid\n"
    "    concurrencyScope: cluster\n"
)


async def _cluster_cron(tmp_path):
    cron = Cron(None, config_yaml=_FORBID_CLUSTER_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    return cron


async def _stop_cluster_cron(cron):
    for task in list(cron._slot_renewers.values()):
        task.cancel()
    cron._slot_renewers.clear()
    cron._slot_leases.clear()
    cron._slot_refs.clear()
    await asyncio.gather(*list(cron._pending_state_writes))
    if cron.state_backend is not None:
        await cron.state_backend.stop()
        cron.state_backend = None


async def test_stale_slot_release_stands_down_for_fresh_reclaim(tmp_path):
    # regression (slot-protocol): _release_cluster_slot pops the lease under
    # the per-job mutex but writes the on-disk release fire-and-forget, and
    # a same-holder re-acquire KEEPS the fence -- so a stale release landing
    # after a fresh re-claim still matched on disk and revoked the new
    # claim's lease, letting a peer's Forbid claim double-run. The release
    # must re-check under the mutex and stand down for a live claim.
    cron = await _cluster_cron(tmp_path)
    try:
        backend = cron.state_backend
        holder = cron._slot_holder()
        stale = await backend.acquire_lease("slots/j", holder, cron._slot_ttl)
        fresh = await backend.acquire_lease("slots/j", holder, cron._slot_ttl)
        assert stale is not None and fresh is not None
        assert fresh.fence == stale.fence  # the kept-fence re-acquire
        cron._slot_leases["j"] = fresh
        cron._slot_refs["j"] = 1
        await cron._release_slot_lease("j", stale)
        assert await backend.read_lease("slots/j") is not None
        # ...while with no live claim the release still frees the slot
        cron._slot_leases.pop("j", None)
        cron._slot_refs.pop("j", None)
        await cron._release_slot_lease("j", fresh)
        assert await backend.read_lease("slots/j") is None
    finally:
        await _stop_cluster_cron(cron)


async def test_gc_reclaims_removed_scope_artifacts_and_orphan_blobs(
    tmp_path, monkeypatch
):
    # regression (GC review): artifact streams were absent from the daemon
    # GC's keep map ("unrecognised: kept forever") and the fully-implemented
    # blob sweep had no production caller, so a removed job's artifacts --
    # and every orphaned payload blob -- leaked without bound.  One pass
    # must age out a removed scope's stream and sweep its blob, while a
    # config job's scope, the shared scope, a referenced blob, and a
    # just-written (not-yet-recorded) blob all survive.
    import cronstable.state as state_mod
    from cronstable import jobstate

    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        try:
            gone = await jobstate.artifact_put(
                backend, "gone", "a", b"gone-payload"
            )
            kept = await jobstate.artifact_put(
                backend, "j", "k", b"job-payload"
            )
            shared = await jobstate.artifact_put(
                backend, "global", "g", b"shared-payload"
            )
        finally:
            monkeypatch.undo()
        for rec in (gone, kept, shared):
            path = backend._blob_path(rec["sha256"])
            os.utime(path, (old_epoch, old_epoch))
        # unreferenced but young: the put-then-record window's blob.
        young = await backend.put_blob(b"just-put-no-record-yet")
        await _seed_gc_anchor(cron)
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        assert await backend.list_records("artifacts/gone") == []
        assert await backend.get_blob(gone["sha256"]) is None
        assert len(await backend.list_records("artifacts/j")) == 1
        assert await backend.get_blob(kept["sha256"]) == b"job-payload"
        assert len(await backend.list_records("artifacts/global")) == 1
        assert await backend.get_blob(shared["sha256"]) == b"shared-payload"
        assert await backend.get_blob(young) is not None
    finally:
        await cron.state_backend.stop()
        cron.state_backend = None


async def test_gc_blob_sweep_skipped_when_artifact_stream_hidden(
    tmp_path, monkeypatch
):
    # the fail-safe: a legacy length-truncated stream directory without its
    # name sidecar is skipped by enumeration, so its records -- and the blob
    # references inside them -- are invisible.  The sweep must then not run
    # at all this pass (the hidden stream's blob would otherwise read as an
    # orphan and a LIVE payload would be deleted).
    import cronstable.state as state_mod
    from cronstable import jobstate

    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        hidden_scope = "S" * 200
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        try:
            hidden = await jobstate.artifact_put(
                backend, hidden_scope, "a", b"hidden-payload"
            )
        finally:
            monkeypatch.undo()
        os.utime(
            backend._blob_path(hidden["sha256"]), (old_epoch, old_epoch)
        )
        stream_dir = backend._stream_dir("artifacts/" + hidden_scope)
        os.unlink(os.path.join(stream_dir, state_mod._STREAM_NAME_SIDECAR))
        await _seed_gc_anchor(cron)
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        # the unclassifiable stream is kept (existing collect_garbage rule)
        # AND its blob survived, proving the sweep stood down.
        recs = await backend.list_records("artifacts/" + hidden_scope)
        assert len(recs) == 1
        assert await backend.get_blob(hidden["sha256"]) == b"hidden-payload"
    finally:
        await cron.state_backend.stop()
        cron.state_backend = None


async def test_gc_leaves_artifacts_unmanaged_without_scope_manifests(
    tmp_path, monkeypatch
):
    # rolling-upgrade safety: while any recent manifest predates scope/dag
    # advertising, its node's shared artifact scopes are unknowable, so
    # artifact streams must stay wholly unmanaged (kept) -- even an aged,
    # unreferenced scope -- while ordinary job streams still collect.
    import cronstable.state as state_mod
    from cronstable import jobstate

    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        try:
            gone = await jobstate.artifact_put(
                backend, "gone", "a", b"gone-payload"
            )
            await backend.append_record("runs/orphan", {"finished_at": "x"})
        finally:
            monkeypatch.undo()
        os.utime(backend._blob_path(gone["sha256"]), (old_epoch, old_epoch))
        await _seed_gc_anchor(cron, covered=False)
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        assert await backend.list_records("runs/orphan") == []
        assert len(await backend.list_records("artifacts/gone")) == 1
        # its record survived, so its blob is referenced and kept too.
        assert await backend.get_blob(gone["sha256"]) == b"gone-payload"
    finally:
        await cron.state_backend.stop()
        cron.state_backend = None


async def test_gc_keeps_catchup_dag_streams_without_dag_manifests(
    tmp_path, monkeypatch
):
    # rolling-upgrade safety, the dag catch-up twin of the artifact test
    # above: while any recent manifest predates dag advertising, live_dags
    # is a partial view, so a peer's rarely-written catchup-dag/ checkpoint
    # stream must stay unmanaged (kept) while ordinary job streams still
    # collect; deleting it live would re-run the work it exists to fence.
    import cronstable.state as state_mod

    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        try:
            await backend.append_record(
                "catchup-dag/peerdag", {"watermark": "x"}
            )
            await backend.append_record("runs/orphan", {"finished_at": "x"})
        finally:
            monkeypatch.undo()
        await _seed_gc_anchor(cron, covered=False)
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        # the orphan run stream collected, proving the pass really ran...
        assert await backend.list_records("runs/orphan") == []
        # ...while the aged peer checkpoint survived the partial view.
        assert len(await backend.list_records("catchup-dag/peerdag")) == 1
    finally:
        await cron.state_backend.stop()
        cron.state_backend = None


async def test_gc_collects_removed_dag_catchup_streams_when_covered(
    tmp_path, monkeypatch
):
    # the guard must not overcorrect into never managing the prefix: once
    # every recent manifest advertises its dags, an aged checkpoint stream
    # for a dag no config or manifest knows ages out exactly as a removed
    # job's catchup/<job> stream does.
    import cronstable.state as state_mod

    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        try:
            await backend.append_record(
                "catchup-dag/peerdag", {"watermark": "x"}
            )
        finally:
            monkeypatch.undo()
        await _seed_gc_anchor(cron, covered=True)
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        assert await backend.list_records("catchup-dag/peerdag") == []
    finally:
        await cron.state_backend.stop()
        cron.state_backend = None


async def test_gc_pass_reclaims_only_ephemeral_leases(tmp_path, monkeypatch):
    # the daemon pass wires the ephemeral-lease prefix through to the
    # backend: a dead-past-grace dagadvance/ per-run lease is reclaimed
    # while a slots/ lease of the same age survives -- its fence can live
    # on in durable Replace-cancel records (cron._request_replace /
    # _slot_renewer), so no grace window ever makes a slot fence reset
    # safe.
    import cronstable.state as state_mod

    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    try:
        backend = cron.state_backend
        old_epoch = state_mod._now() - 7200.0
        monkeypatch.setattr(state_mod, "_now", lambda: old_epoch)
        try:
            assert await backend.acquire_lease(
                "dagadvance/d/r1", "A", ttl=10.0
            )
            assert await backend.acquire_lease("slots/j", "A", ttl=10.0)
        finally:
            monkeypatch.undo()
        dag_lock, dag_lease = backend._lease_paths("dagadvance/d/r1")
        slot_lock, slot_lease = backend._lease_paths("slots/j")
        for path in (dag_lease, slot_lease):
            os.utime(path, (old_epoch, old_epoch))
        await _seed_gc_anchor(cron)
        cron._state_gc_grace = 3600.0
        await cron._collect_state_garbage()
        assert not os.path.exists(dag_lease)
        assert not os.path.exists(dag_lock)
        assert os.path.exists(slot_lease)  # the fence line's only home
        assert os.path.exists(slot_lock)
    finally:
        await cron.state_backend.stop()
        cron.state_backend = None


async def test_slot_release_write_yields_to_racing_reclaim(tmp_path):
    # the same hazard through the production path: the finish-path release
    # schedules its write fire-and-forget, the job's next fire re-claims
    # immediately (same holder, fence kept), and only then does the
    # scheduled write run. The slot must still be held on disk afterwards,
    # under the original fence -- the new run's claim survived.
    cron = await _cluster_cron(tmp_path)
    try:
        job = cron.cron_jobs["j"]
        backend = cron.state_backend
        assert await cron._claim_cluster_slot(job) is True
        first = cron._slot_leases["j"]
        await cron._release_cluster_slot(job)  # schedules the stale write
        assert await cron._claim_cluster_slot(job) is True  # fresh re-claim
        await asyncio.gather(*list(cron._pending_state_writes))
        observed = await backend.read_lease("slots/j")
        assert observed is not None
        assert observed.holder == cron._slot_holder()
        assert observed.fence == first.fence
    finally:
        await _stop_cluster_cron(cron)


async def test_track_state_write_sheds_when_pending_set_full(monkeypatch):
    # A wedged store must not let the tracked fire-and-forget write set grow
    # without bound (-> OOM). Past MAX_PENDING_STATE_WRITES a new best-effort
    # write is SHED: its coroutine is closed and the drop counted, and a
    # placeholder task is returned so callers that chain on the result keep
    # working. Every state write is best-effort, so shedding is safe.
    cron = Cron(None, config_yaml=_ONE_JOB)
    monkeypatch.setattr(cron_mod, "MAX_PENDING_STATE_WRITES", 2)

    async def _block():
        await asyncio.sleep(3600)

    fillers = [asyncio.ensure_future(_block()) for _ in range(2)]
    cron._pending_state_writes = set(fillers)
    before = cron.metrics._state_dropped.get("overflow", 0)

    ran = False

    async def _would_write():
        nonlocal ran
        ran = True

    task = cron._track_state_write(_would_write())
    await task  # the shed placeholder completes immediately
    assert cron.metrics._state_dropped.get("overflow", 0) == before + 1
    assert ran is False  # the real write coroutine was closed, never run

    # under the cap the write is tracked and actually runs.
    for f in fillers:
        f.cancel()
    cron._pending_state_writes = set()
    real_task = cron._track_state_write(_would_write())
    await real_task
    assert ran is True


async def test_back_to_back_runs_land_in_the_ledger_in_order(tmp_path):
    # Two completions of one job close enough to overlap (a
    # concurrencyPolicy: Allow pair, a retry firing straight after its
    # parent's failure, a catch-up burst) each issue a fire-and-forget
    # append. The filename that orders runs/<job> is minted INSIDE the
    # append, on whichever pooled worker thread runs it, so unchained the
    # pair can land filename-INVERTED and leave the OLDER run newest in the
    # stream -- which is what rehydration reads back as last_run and what an
    # at-the-bound prune evicts by. (Unchained this reproduced ~47% of the
    # time against the real backend on an idle box; the delay below makes
    # the overtake deterministic instead of leaving the guard to chance.)
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    try:
        backend = cron.state_backend
        real_append = backend.append_record
        run_stream = cron._run_stream("j")
        seen = []

        async def slow_first_append(stream, data, **kwargs):
            # hold the FIRST run-record append open long enough that an
            # unordered second one would mint its filename first. Models a
            # store whose latency varies between two adjacent writes.
            if stream == run_stream:
                seen.append(data.get("outcome"))
                if len(seen) == 1:
                    await asyncio.sleep(0.2)
            return await real_append(stream, data, **kwargs)

        backend.append_record = slow_first_append

        first = _mem_run("failure", 1)
        second = _mem_run("success", 2)
        cron._record_run("j", first)
        cron._record_run("j", second)
        await asyncio.gather(*list(cron._pending_state_writes))

        recs = await backend.list_records(run_stream)
        assert [r["outcome"] for r in recs] == ["failure", "success"], (
            "the ledger must keep completion order even when the earlier "
            "run's write is the slower one; got %r"
            % ([r["outcome"] for r in recs],)
        )
        # the consequence that matters: the newest record by stream position
        # is the run that actually finished last.
        assert recs[-1]["finished_at"] == second.finished_at.isoformat()
    finally:
        await cron.start_stop_state(None)


async def test_run_writes_chain_per_job_not_across_jobs(tmp_path):
    # The chain is per job, so one job's slow ledger write cannot delay
    # another's (the whole point of keeping these writes off the scheduling
    # path). Pin that the tail is keyed by name.
    cron = Cron(
        None,
        config_yaml=(
            "jobs:\n"
            "  - name: j\n    command: 'true'\n    schedule: '* * * * *'\n"
            "  - name: k\n    command: 'true'\n    schedule: '* * * * *'\n"
        ),
    )
    await start_state(cron, _state_cfg(_state_yaml(tmp_path)))
    try:
        cron._record_run("j", _mem_run("success", 1))
        cron._record_run("k", _mem_run("success", 1))
        assert set(cron._run_write_tail) == {"j", "k"}
        assert cron._run_write_tail["j"] is not cron._run_write_tail["k"]
        await asyncio.gather(*list(cron._pending_state_writes))
        # each tail deregisters itself once its own write completes
        assert cron._run_write_tail == {}
    finally:
        await cron.start_stop_state(None)


async def test_a_shed_chained_write_leaves_no_unawaited_coroutine(monkeypatch):
    # The chained-tail helper builds its body INSIDE the ordered wrapper, so
    # that shedding closes the only coroutine that was ever created. Built at
    # the call site instead, the shed closes the wrapper and the inner
    # coroutine is left neither awaited nor closed: a RuntimeWarning per shed
    # write, and an outright error under -W error, at exactly the moment the
    # store is already in trouble.
    cron = Cron(None, config_yaml=_ONE_JOB)
    monkeypatch.setattr(cron_mod, "MAX_PENDING_STATE_WRITES", 0)
    appended = []
    monkeypatch.setattr(
        Cron,
        "_append_retry_record",
        lambda self, name, record: appended.append(name),
    )
    persisted = []
    monkeypatch.setattr(
        Cron,
        "_persist_run_record",
        lambda self, name, info, lines=None: persisted.append(name),
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        # every chained-write entry point, through its real caller
        await cron._queue_retry_write("alpha", {"kind": "armed"})
        await cron._queue_pause_write("alpha", {"kind": "paused"})
        await cron._queue_run_write(
            "alpha", lambda: cron._persist_run_record("alpha", None, None)
        )
        gc.collect()
    assert appended == []  # shed, as the cap demands
    assert persisted == []
    assert [w for w in caught if "never awaited" in str(w.message)] == []

"""Cross-scheduler regressions for durable pool admission and completion."""

import asyncio
import datetime
import functools
import sys
import time
from unittest.mock import AsyncMock, Mock

import pytest

from cronstable.config import parse_config_string
from cronstable.job import JobRetryState
from cronstable.pools import (
    NAMESPACE,
    PoolError,
    PoolScheduler,
    RetrySettlement,
)
from tests._helpers import (
    _drain_pending,
    _newest,
    _reap_running,
    _seed_orphan_open,
    _settle_dag_cron,
)
from tests.test_pools import CONFIG, make

SENSOR = (
    CONFIG
    + """
dags:
  - name: flow
    tasks:
      - id: task
        type: sensor
        pokeTimeoutSeconds: 10
        command: ignored
        pool: database
        poolSlots: 2
"""
)


def _allow_retries(job, maximum=3):
    # Without onFailure overrides, the job shares config.DEFAULT_CONFIG's
    # mapping. Copy it before making changes so later tests retain the
    # original defaults.
    job.onFailure = {
        **job.onFailure,
        "retry": {**job.onFailure["retry"], "maximumRetries": maximum},
    }


async def wait_queued(cron):
    async def wait():
        while (await cron._pools.snapshot())[0]["queued"] == 0:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(wait(), 5)


async def test_teardown_waits_for_completion_before_closing_pools(
    dag_cron, monkeypatch
):
    cron = await make(dag_cron, monkeypatch)
    await _drain_pending(cron)
    release = asyncio.Event()
    service = Mock()
    monkeypatch.setattr(cron._pools, "service", service)

    async def completion():
        await release.wait()
        # Successful job completion settles retries and wakes the pool.
        await cron.cancel_job_retries("one")

    cron._spawn_completion(completion())
    settling = asyncio.create_task(_settle_dag_cron(cron))
    try:
        await asyncio.sleep(0)
        assert not settling.done(), "completion can restart a closed pool"
        service.assert_not_called()
    finally:
        release.set()
        await settling
        await cron._drain_completions()
    service.assert_called_once()
    assert not cron._completion_tasks


async def test_close_survives_a_lost_waiter_cancellation(monkeypatch):
    scheduler = PoolScheduler(Mock(pool_config={"database": {}}))
    tick = AsyncMock()
    monkeypatch.setattr(scheduler, "tick", tick)
    waiting = asyncio.Event()
    swallowed = asyncio.Event()
    wait_for = asyncio.wait_for

    async def racing_wait_for(awaitable, timeout):
        waiting.set()
        try:
            return await wait_for(awaitable, timeout)
        except asyncio.CancelledError:
            # Before Python 3.12, wait_for can lose cancellation when its
            # inner waiter completes at the same time (CPython issue #86296).
            if swallowed.is_set():
                raise
            swallowed.set()

    monkeypatch.setattr(asyncio, "wait_for", racing_wait_for)
    scheduler.service()
    worker, heartbeat = scheduler._task, scheduler._heartbeat
    await waiting.wait()
    closing = asyncio.create_task(scheduler.close())
    try:
        done, _ = await asyncio.wait({closing}, timeout=1)
        assert swallowed.is_set()
        assert closing in done, "pool shutdown depended on cancellation alone"
        await closing
        tick.assert_awaited_once()
        assert worker.done() and heartbeat.done()
        assert scheduler._task is scheduler._heartbeat is None
    finally:
        for task in (closing, worker, heartbeat):
            task.cancel()
        await asyncio.gather(
            closing, worker, heartbeat, return_exceptions=True
        )


async def test_full_queue_does_not_interrupt_due_slots(dag_cron, monkeypatch):
    cron = await make(
        dag_cron, monkeypatch, CONFIG.replace('"@reboot"', '"* * * * *"')
    )
    for _ in range(4):
        await cron.maybe_launch_job(cron.cron_jobs["one"])
    now = datetime.datetime.now(datetime.UTC).replace(second=0, microsecond=0)
    for name in cron.cron_jobs:
        cron._set_next_fire(name, now)
    await cron._service_slots(False)
    assert all(cron._next_fire[name] > now for name in cron.cron_jobs)
    assert (await cron._pools.snapshot())[0]["queued"] == 4


@pytest.mark.parametrize(
    "error",
    [PoolError("draining"), OSError("offline"), TimeoutError()],
)
async def test_scheduled_admission_failure_is_contained(
    dag_cron, monkeypatch, error
):
    cron = await make(dag_cron, monkeypatch)
    job = cron.cron_jobs["one"]
    _allow_retries(job)
    monkeypatch.setattr(
        cron._pools, "enqueue_job", AsyncMock(side_effect=error)
    )
    await cron.launch_scheduled_job(job)
    assert not cron.running_jobs
    # Only a supervised process asks the pool again.
    assert cron.retry_state["one"].task is None


async def test_catchup_waits_for_each_receipt_before_closing(
    dag_cron, monkeypatch
):
    cron = await make(
        dag_cron, monkeypatch, CONFIG.replace('"@reboot"', '"* * * * *"')
    )
    job = cron.cron_jobs["one"]
    job.onMissed = "run-all"
    job.concurrencyPolicy = "Allow"
    now = datetime.datetime.now(datetime.UTC)
    watermark = (now - datetime.timedelta(minutes=3)).isoformat()
    monkeypatch.setattr(
        cron,
        "_missed_occurrences",
        AsyncMock(return_value=(3, watermark, False)),
    )
    checkpoint = AsyncMock()
    monkeypatch.setattr(cron, "_checkpoint_catchup", checkpoint)
    task = asyncio.create_task(cron._run_catch_up(job, 3, 0, now))
    try:
        for _ in range(3):
            await wait_queued(cron)
            checkpoint.assert_not_awaited()
            assert (await cron._pools.snapshot())[0]["queued"] == 1
            await cron._pools.tick()
            assert len(cron.running_jobs["one"]) == 1
            assert cron.running_jobs["one"][0].retry_state is None
            await _reap_running(cron)
        await asyncio.wait_for(task, 5)
        checkpoint.assert_awaited_once_with(job.name, "close", watermark)
        assert not cron.running_jobs
        assert (await cron._pools.snapshot())[0]["queued"] == 0
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize(
    "changes, run_all, run_once",
    [
        ({}, 2, 0),
        # another daemon's run doesn't make up for a later slot
        ({"state": "running", "leaseUntil": 1e10, "expiresAt": 2e10}, 2, 1),
        # after a crash, it expires in the queue
        ({"state": "running", "leaseUntil": 1e10}, 3, 1),
        # this daemon's claim, which it may not know of yet
        ({"state": "running", "leaseUntil": 1e10, "owner": ":x"}, 2, 0),
        ({"state": "finished"}, 2, 1),
        ({"state": "expired"}, 3, 1),
        ({"digest": "of an older definition"}, 3, 1),
        ({"payload": {"targetHost": "a peer"}}, 3, 1),
        # retries, which keep no slot over a restart
        ({"payload": {"scheduledAt": None, "retry": {"count": 1}}}, 3, 0),
        (
            {
                "payload": {
                    "scheduledAt": None,
                    "retry": {"count": 1},
                    "retryCancelled": True,
                }
            },
            3,
            1,
        ),
        # a late run, which its key finds
        ({"payload": {"withRetries": False}}, 3, 1),
    ],
)
async def test_catchup_leaves_out_the_runs_of_the_pool(
    dag_cron, monkeypatch, changes, run_all, run_once
):
    cron = await make(
        dag_cron, monkeypatch, CONFIG.replace('"@reboot"', '"* * * * *"')
    )
    job = cron.cron_jobs["one"]
    now = datetime.datetime(2026, 7, 1, 10, 3, 30, tzinfo=datetime.UTC)
    await cron.state_backend.append_record(
        "runs/one",
        {"outcome": "success", "finished_at": "2026-07-01T10:00:05+00:00"},
    )
    cron._last_run_slot["one"] = now.replace(minute=1, second=0)
    entry = await cron._pools.enqueue_job(job)
    key, deadline = entry["id"], entry["expiresAt"]
    await asyncio.sleep(0.05)  # more than a tick of the clock of Windows

    def change(body):
        entry = body["entries"][key]
        payload = {**entry["payload"], **changes.get("payload", {})}
        entry.update({**changes, "payload": payload})
        if "owner" in changes:
            entry["owner"] = cron._proc_token + changes["owner"]
        return body, None

    await cron.state_backend.mutate_document(NAMESPACE, "database", change)
    for job.onMissed, owed in ("run-all", run_all), ("run-once", run_once):
        count, _, _ = await cron._missed_occurrences(job, now)
        assert count == owed
    if run_once == 0:  # a waiting run gets the time of a late one
        body = await cron._pools._change("database", lambda body, _: body)
        assert body["entries"][key]["expiresAt"] > deadline


async def test_a_finished_late_run_covers_no_later_slot(dag_cron, monkeypatch):
    # The daemon was gone before it could close that run's checkpoint.
    cron = await make(
        dag_cron, monkeypatch, CONFIG.replace('"@reboot"', '"* * * * *"')
    )
    job = cron.cron_jobs["one"]
    job.onMissed = "run-once"
    before, ended = "2026-07-01T10:00:05+00:00", "2026-07-01T10:02:30+00:00"
    now = datetime.datetime(2026, 7, 1, 10, 2, 45, tzinfo=datetime.UTC)
    later = now + datetime.timedelta(minutes=1)
    await cron._checkpoint_catchup("one", "open", before)
    key = cron._pools.catchup_key(job, before, 0)
    await cron._pools.enqueue_job(job, with_retries=False, key=key)
    # Until it has run, it is the late run of every slot.
    assert await cron._missed_occurrences(job, later) == (1, before, True)

    def finish(body):
        body["entries"][key]["state"] = "finished"
        return body, None

    await cron.state_backend.mutate_document(NAMESPACE, "database", finish)
    record = {"outcome": "success", "finished_at": ended}
    await cron.state_backend.append_record("runs/one", record)
    assert await cron._missed_occurrences(job, now) == (0, ended, True)
    assert await cron._missed_occurrences(job, later) == (1, ended, True)
    job.onMissed = "run-all"  # it was only the first of the late runs
    assert await cron._missed_occurrences(job, later) == (3, before, True)


async def test_the_wait_of_a_first_run_starts_again(dag_cron, monkeypatch):
    cron = await make(
        dag_cron, monkeypatch, CONFIG.replace('"@reboot"', '"* * * * *"')
    )
    job = cron.cron_jobs["one"]
    job.onMissed = "run-once"
    entry = await cron._pools.enqueue_job(job)
    await asyncio.sleep(0.05)  # more than a tick of the clock of Windows
    now = datetime.datetime.now(datetime.UTC)
    assert (await cron._missed_occurrences(job, now))[0] == 0
    body = await cron._pools._change("database", lambda body, _: body)
    assert body["entries"][entry["id"]]["expiresAt"] > entry["expiresAt"]


@pytest.mark.parametrize("policy", ["Leader", "EveryNode"])
@pytest.mark.parametrize("deadline, saved", [(0, 1), (2e10, None), (None, 1)])
async def test_interrupted_boot_run_of_a_pool(
    dag_cron, monkeypatch, deadline, saved, policy
):
    # Until its queue deadline, the queue starts the run again. Without a
    # deadline, the entry has given way to those of 100 later runs.
    cron = await make(dag_cron, monkeypatch)
    job = cron.cron_jobs["one"]
    monkeypatch.setattr(job, "clusterPolicy", policy)
    monkeypatch.setitem(job.onFailure["retry"], "maximumRetries", -1)

    async def boot_run(**now):
        state = cron.retry_state["one"] = JobRetryState(1, 1, 1)
        key = (await cron._pools.enqueue_job(job))["id"]
        del cron.retry_state["one"]

        def update(body):
            body["entries"][key].update(now)
            if deadline is None:
                body["entries"].clear()
            return body, None

        await cron.state_backend.mutate_document(NAMESPACE, "database", update)
        return state.pool_retry

    # Neither an earlier boot's run nor one that someone starts by hand counts.
    await boot_run(state="finished", queuedAt=0)
    await cron._pools.enqueue_job(job, manual=True)
    guard = await boot_run(
        state="running", leaseUntil=1e10, expiresAt=deadline
    )
    await _seed_orphan_open(cron, "one", attempt=0)
    await cron._reconcile_inflight()
    await _drain_pending(cron)
    rec = await _newest(cron, "retries/one")
    assert (rec and rec["attempt"]) == saved
    assert not rec or rec["poolRetry"] == guard


async def test_boot_run_that_the_queue_has_started_again(
    dag_cron, monkeypatch
):
    before = await make(dag_cron, monkeypatch)
    _allow_retries(before.cron_jobs["one"])
    await before.launch_scheduled_job(before.cron_jobs["one"])
    cron = await make(dag_cron, monkeypatch)
    _allow_retries(cron.cron_jobs["one"])
    await cron._pools.tick()
    assert await _reap_running(cron)
    assert "one" not in cron.retry_state  # the run has succeeded
    launched = AsyncMock()
    monkeypatch.setattr(cron, "launch_scheduled_job", launched)
    await cron._launch_boot_gated([cron.cron_jobs["one"]])
    launched.assert_not_awaited()


# The job ``one`` keeps a process running.  Its command is the one that make()
# sets, so a restart finds the same job.
PROCESS = CONFIG.replace(
    "    command: ignored\n",
    """\
    command:
      - {}
      - -c
      - pass
    onFailure:
      retry:
        maximumRetries: -1
        initialDelay: 0.1
        maximumDelay: 0.1
        backoffMultiplier: 1
""".format(sys.executable),
    1,
)


async def _start_process_daemon(factory, monkeypatch, state=""):
    monkeypatch.setattr("cronstable.platform.os_boot_id", lambda: "boot-A")
    factory = functools.partial(factory, extra_state=state)
    cron = await make(factory, monkeypatch, PROCESS)
    return cron, cron.cron_jobs["one"]


def _refuse_next_entry(cron, monkeypatch, lands, seconds=0):
    """Let the next write to a pool time out, whether it ``lands`` or not.

    Returns the list that gets the arguments of the write.
    """
    backend = cron.state_backend
    mutate = backend.mutate_document
    write = []

    async def time_out(*args):
        monkeypatch.setattr(backend, "mutate_document", mutate)
        if lands:
            await mutate(*args)
        write.extend(args)
        await asyncio.sleep(seconds)
        raise TimeoutError

    monkeypatch.setattr(backend, "mutate_document", time_out)
    return write


def _lose_next_answer(cron, monkeypatch):
    """Let the next entry reach its pool, but time out all the same.

    Returns the set that gets the task that asked the pool.
    """
    change = cron._pools._change
    asked = set()

    async def time_out(pool, action, **options):
        result = await change(pool, action, **options)
        if action.__name__ == "add" and not asked:
            asked.add(asyncio.current_task())
            raise TimeoutError
        return result

    monkeypatch.setattr(cron._pools, "_change", time_out)
    return asked


@pytest.mark.parametrize("lands", ["never", "before the error", "after it"])
@pytest.mark.parametrize("then", ["retry", "queue", "restart"])
async def test_process_that_its_pool_refuses_starts_once(
    dag_cron, monkeypatch, caplog, lands, then
):
    # The boot marker is on record, so only the retry can start the process.
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    write = _refuse_next_entry(cron, monkeypatch, lands == "before the error")
    await cron._launch_boot_gated([job])
    assert "Job one could not enter pool database" in caplog.text
    if lands == "after it":
        await cron.state_backend.mutate_document(*write)
    await asyncio.sleep(0)
    if then == "restart":
        cron.retry_state["one"].task.cancel()
    await _drain_pending(cron)
    if then == "restart":
        cron, job = await _start_process_daemon(dag_cron, monkeypatch)
        await cron._launch_boot_gated([job])
    retry = cron.retry_state["one"].task
    if then == "queue":
        await cron._pools.tick()  # before the retry is due
    await asyncio.wait({retry})
    await cron._pools.tick()
    assert len(cron.running_jobs["one"]) == 1
    assert len((await cron._pools.snapshot())[0]["entries"]) == 1
    await _reap_running(cron)


async def test_late_first_entry_adds_no_second_process(dag_cron, monkeypatch):
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    late = _refuse_next_entry(cron, monkeypatch, False)
    await cron.launch_scheduled_job(job)
    await cron.retry_state["one"].task
    await cron._pools.tick()
    assert await _reap_running(cron)
    await cron.state_backend.mutate_document(*late)
    assert len((await cron._pools.snapshot())[0]["entries"]) == 1


@pytest.mark.parametrize("recorded", [True, False])
@pytest.mark.parametrize("entry", ["first", "first, after a retry", "retry"])
@pytest.mark.parametrize("end", ["finished", "canceled"])
async def test_run_of_a_late_entry_ends_for_good(
    dag_cron, monkeypatch, entry, end, recorded
):
    # On a shared store, no later run settles the saved retry.
    shared = "  topology: shared\n"
    cron, job = await _start_process_daemon(dag_cron, monkeypatch, shared)
    _refuse_next_entry(cron, monkeypatch, entry != "retry")
    await cron._launch_boot_gated([job])
    if entry == "retry":
        landed = _refuse_next_entry(cron, monkeypatch, True, 60)
        while not landed:
            await asyncio.sleep(0.01)
    await asyncio.sleep(0)
    if entry != "retry":
        cron.retry_state["one"].task.cancel()  # It isn't due yet.
    await _drain_pending(cron)
    with monkeypatch.context() as patch:
        if not recorded:
            refuse = AsyncMock(side_effect=OSError("refused"))
            patch.setattr(cron.state_backend, "append_record", refuse)
        if entry == "first, after a retry":
            await cron.schedule_retry_job("one", 0, 1)
        await cron._pools.tick()
        await _drain_pending(cron)
    # A crash would leave these records.
    retry = await cron._newest_retry_record(cron.state_backend, "one")
    assert (retry["kind"] == "settled") == recorded
    if end == "canceled":
        await cron.cancel_job_by_name("one")
    assert await _reap_running(cron)
    await cron._drain_completions()
    await _drain_pending(cron)
    cron, job = await _start_process_daemon(dag_cron, monkeypatch, shared)
    assert "one" not in cron.retry_state


@pytest.mark.parametrize("end", ["edit", "edit and undo", "queueTimeout"])
async def test_process_starts_after_its_late_entry_ends_unseen(
    dag_cron, monkeypatch, end
):
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    _refuse_next_entry(cron, monkeypatch, True)
    await cron._launch_boot_gated([job])
    cron.retry_state["one"].task.cancel()  # until the entry has ended
    if end == "queueTimeout":

        def expire(body):
            for entry in body["entries"].values():
                entry["expiresAt"] = 0
            return body, None

        await cron.state_backend.mutate_document(NAMESPACE, "database", expire)
    else:
        edited = PROCESS.replace("- pass", "- print()", 1)
        cron._apply_reload(parse_config_string(edited, ""))
        await cron._pools.tick()  # cancels the entry of the old definition
        if end == "edit and undo":
            cron._apply_reload(parse_config_string(PROCESS, ""))
    await cron.schedule_retry_job("one", 0, 1)
    await cron._pools.tick()
    assert await _reap_running(cron)


@pytest.mark.parametrize(
    "lease, first",
    [
        (0, "queue"),
        (0, "queue while the retry asks"),
        (0, "retry"),
        (1e10, "retry"),
        (1e10, "retry, and the pool never learns"),
        (1e10, "restart"),
    ],
)
@pytest.mark.parametrize("refused", [False, True])
async def test_process_whose_end_the_pool_misses_starts_once(
    dag_cron, monkeypatch, lease, first, refused
):
    # The queue starts the run again if its lease has ended.
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    if refused:
        _refuse_next_entry(cron, monkeypatch, False)
    await cron._launch_boot_gated([job])
    if refused:  # The run is the first retry.
        await asyncio.wait({cron.retry_state["one"].task})
    await cron._pools.tick()
    (run,) = cron.running_jobs["one"]
    (ticket,) = cron._pools.held.values()
    await run.wait()
    run.retcode = 1

    def set_lease(body, leaseUntil=lease):
        entry = body["entries"][ticket.key]
        entry.update(leaseUntil=leaseUntil, expiresAt=2e10)
        return body, None

    mutate = cron.state_backend.mutate_document
    await mutate(NAMESPACE, "database", set_lease)
    if first == "restart":
        cron._stop_event.set()  # the retry is saved, but doesn't start
    with monkeypatch.context() as patch:
        patch.setattr(cron._pools, "finish", AsyncMock())
        await cron._handle_finished_job(run)
        await cron._drain_completions()
    cron._pools.held.clear()
    retry = cron.retry_state["one"].task
    if first == "queue":
        await cron._pools.tick()
    elif first == "queue while the retry asks":
        retry_current = cron._pools.retry_current

        async def slow(guard):
            monkeypatch.setattr(cron._pools, "retry_current", retry_current)
            await cron._pools.tick()
            return await retry_current(guard)

        monkeypatch.setattr(cron._pools, "retry_current", slow)
    elif first == "restart":
        await _drain_pending(cron)
        cron, job = await _start_process_daemon(dag_cron, monkeypatch)
        retry = cron.retry_state["one"].task
    await asyncio.wait({retry})
    if first == "restart":
        set_lease = functools.partial(set_lease, leaseUntil=0)
        await mutate(NAMESPACE, "database", set_lease)
    elif first == "retry, and the pool never learns":  # after a crash

        def end_leases(body, now):
            for entry in body["entries"].values():
                entry["leaseUntil"] = 0

        await cron._pools._change("database", end_leases)
    else:
        await cron._pools.finish(ticket)
    await cron._pools.tick()
    assert len(cron.running_jobs["one"]) == 1
    assert not (await cron._pools.snapshot())[0]["queued"]
    await _reap_running(cron)


async def test_retry_that_asks_again_keeps_its_process(dag_cron, monkeypatch):
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    await cron.launch_scheduled_job(job)
    await cron._pools.tick()
    (run,) = cron.running_jobs["one"]
    await run.wait()
    run.retcode = 1
    retry = _lose_next_answer(cron, monkeypatch)
    await cron._handle_finished_job(run)
    while not retry:
        await asyncio.sleep(0.01)
    await cron._pools.tick()  # starts the process again
    await asyncio.wait(retry)
    await cron._pools.tick()  # stops a process whose entry has ended
    assert [ticket.valid for ticket in cron._pools.held.values()] == [True]
    await _reap_running(cron)


@pytest.mark.parametrize("refused", ["late", "full queue"])
async def test_canceled_first_entry_stays_canceled(
    dag_cron, monkeypatch, refused
):
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    pools = cron._pools
    if refused == "late":
        _refuse_next_entry(cron, monkeypatch, True)
        others = []
    else:
        others = [await pools.enqueue(cron.cron_jobs["two"]) for _ in "1234"]
    await cron._launch_boot_gated([job])
    retry = cron.retry_state["one"].task
    for entry in others:
        await pools.cancel("database", entry["id"])
    if others:
        await retry
    (entry,) = [
        e for e in (await pools.snapshot())[0]["entries"] if e["job"] == "one"
    ]
    await pools.cancel("database", entry["id"])
    await retry
    await _drain_pending(cron)
    assert not (await pools.snapshot())[0]["queued"]
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    assert "one" not in cron.retry_state


@pytest.mark.parametrize(
    "delay, pool, guard, leads, waits",
    [
        (0, "database", None, True, [1, 2, 4, 8, 16, 30, 30]),
        (60, "database", None, True, [60] * 7),
        (0, None, None, True, [1] * 7),
        (0, "database", None, False, [1] * 7),
        (0, "database", {}, True, [1] * 7),
    ],
)
async def test_only_the_wait_of_a_refused_boot_run_grows(
    dag_cron, monkeypatch, caplog, delay, pool, guard, leads, waits
):
    caplog.set_level("INFO")
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    job.pool = pool
    monkeypatch.setattr(cron, "maybe_launch_job", AsyncMock())
    state = cron.retry_state["one"] = JobRetryState(1, 1, 1)
    state.pool_retry = guard
    allows = Mock(side_effect=[leads] * 7 + [True])
    monkeypatch.setattr(cron, "_cluster_allows", allows)
    decide = AsyncMock(side_effect=["defer"] * 7 * leads + ["launch"])
    monkeypatch.setattr(cron, "_retry_consume_decision", decide)
    slept = []

    async def sleep(seconds):
        slept.append(seconds)

    with monkeypatch.context() as patch:
        patch.setattr(asyncio, "sleep", sleep)
        patch.setattr(time, "perf_counter", lambda: sum(slept))
        await cron.schedule_retry_job("one", delay, 1)
    assert slept == [delay, *waits]
    assert (
        f"retry (#1) deferred; re-checking in {waits[0]}.0 seconds"
        in caplog.text
    ) == leads


async def test_process_waits_for_room_in_the_queue(dag_cron, monkeypatch):
    monkeypatch.setattr("cronstable.cron.RETRY_GATE_RECHECK_FLOOR", 0.1)
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    for _ in range(4):
        await cron.start_job("two")
    await cron.launch_scheduled_job(job)
    retry = cron.retry_state["one"].task
    await asyncio.sleep(0.3)
    assert not retry.done()
    await cron._pools.tick()
    await _reap_running(cron)
    await retry
    await cron._pools.tick()
    await _reap_running(cron)
    await cron._pools.tick()
    assert len(cron.running_jobs["one"]) == 1
    await _reap_running(cron)


@pytest.mark.parametrize("retries, queued", [(-1, 0), (3, 1)])
async def test_cancel_during_the_first_entry(
    dag_cron, monkeypatch, caplog, retries, queued
):
    # A process ends with its retries, but the run of a job goes on.
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    _allow_retries(job, retries)
    flush = cron._pools._flush_retry_settlements

    async def cancel(pool):
        if "one" in cron.retry_state:
            monkeypatch.setattr(cron._pools, "_flush_retry_settlements", flush)
            await cron.cancel_job_retries("one")

    monkeypatch.setattr(cron._pools, "_flush_retry_settlements", cancel)
    retry = AsyncMock()
    monkeypatch.setattr(cron, "_arm_next_retry", retry)
    await cron.launch_scheduled_job(job)
    refusal = "Job one could not enter pool database: canceled"
    assert (refusal in caplog.text) != queued
    assert (await cron._pools.snapshot())[0]["queued"] == queued
    retry.assert_not_awaited()


async def test_refused_boot_run_leaves_the_saved_retry(dag_cron, monkeypatch):
    # After a crash at this point, only the saved retry starts the process.
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    saved = cron.retry_state["one"] = JobRetryState(1, 1, 1)
    entry = await cron._pools.enqueue_job(job)
    await cron._pools.finish(
        await cron._pools.acquire("database", entry["id"])
    )
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    _refuse_next_entry(cron, monkeypatch, False)
    await cron.launch_scheduled_job(job)
    await cron.launch_scheduled_job(job)  # the next retry counts as this run
    cron.retry_state["one"].task.cancel()
    assert not (await cron._pools.snapshot())[0]["queued"]
    assert await cron._pools.retry_current(saved.pool_retry)
    await cron.schedule_retry_job("one", 0, 1)
    assert not await cron._pools.retry_current(saved.pool_retry)


async def test_process_of_a_pool_whose_interrupted_run_is_read_later(
    dag_cron, monkeypatch
):
    # The process ran as the first retry, and its queue deadline has passed.
    a, job = await _start_process_daemon(dag_cron, monkeypatch)
    b, _ = await _start_process_daemon(dag_cron, monkeypatch)
    assert await a._reboot_boot_gate(job)  # the marker
    state = a.retry_state["one"] = JobRetryState(0, 1, 0)
    first = await a._pools.enqueue_job(job)
    await a._pools.cancel("database", first["id"])
    state.next_delay()
    await a.schedule_retry_job("one", 0, 1)
    await _seed_orphan_open(a, "one", attempt=1)
    await _drain_pending(a)

    def expire(body):
        for entry in body["entries"].values():
            entry["expiresAt"] = 0
        return body, None

    await a.state_backend.mutate_document(NAMESPACE, "database", expire)
    b._state_rehydrated = False
    with monkeypatch.context() as patch:
        patch.setattr(
            b.state_backend,
            "newest_record_with",
            AsyncMock(side_effect=OSError("boom")),
        )
        await b._rehydrate_from_state()
    assert "one" not in b.retry_state
    await b._read_unread_jobs()
    assert b.retry_state["one"].count == 2
    await b.retry_state["one"].task
    await b._pools.tick()
    assert await _reap_running(b)


@pytest.mark.parametrize(
    "case, queued",
    [
        ("same host", 1),
        ("no host", 1),  # an entry of an earlier version
        ("other host", 2),
        ("elected node", 1),
        ("canceled", 1),
        ("by hand", 2),
    ],
)
async def test_boot_run_joins_the_interrupted_run_of_the_process(
    dag_cron, monkeypatch, case, queued
):
    # If the boot marker can't be read, the boot run starts again.
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    state = cron.retry_state["one"] = JobRetryState(1, 1, 1)
    state.next_delay()
    old = await cron._pools.enqueue_job(job, manual=case == "by hand")
    lease = time.time() + 30 if case == "canceled" else 0

    def interrupt(body):
        entry = body["entries"][old["id"]]
        entry.update(
            state="running", leaseUntil=lease, expiresAt=time.time() + 60
        )
        if case == "no host":
            del entry["payload"]["host"]
        return body, None

    await cron.state_backend.mutate_document(NAMESPACE, "database", interrupt)
    if case == "canceled":
        await cron.cancel_job_retries("one")
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    if case in ("other host", "elected node"):
        cron._state_host = "other"
    cron._elect_leader_configured = case == "elected node"
    await cron.launch_scheduled_job(job)
    pool = (await cron._pools.snapshot())[0]
    assert pool["queued"] == queued
    joined = case in ("same host", "no host", "elected node")
    assert len(pool["entries"]) == (1 if joined else 2)
    assert max(e["expiresAt"] for e in pool["entries"]) > time.time() + 60
    if case == "same host":
        # The process goes on where the interrupted run was.
        await cron._pools.tick()
        assert cron.retry_state["one"].count == 1
        await _reap_running(cron)


@pytest.mark.parametrize(
    "host, ran_in, boot, starts",
    [
        ("this host", "boot-A", "boot-B", True),
        ("this host", "boot-A", "boot-A", False),
        ("this host", "boot-A", None, False),  # can't be read
        ("this host", None, "boot-B", False),
        ("other host", "boot-A", "boot-B", False),
    ],
)
@pytest.mark.parametrize("ran_long", [False, True])
async def test_process_starts_at_once_after_a_restart_of_the_computer(
    dag_cron, monkeypatch, host, ran_in, boot, starts, ran_long
):
    # The lease of the run before the restart still seems to be valid, and
    # keeps the last slot. If it ended after a jump of the clock, so could
    # the wait for it.
    before, job = await _start_process_daemon(dag_cron, monkeypatch)
    await before._launch_boot_gated([job])
    if host == "other host":
        before._state_host = host
    await before._pools.enqueue_job(job, manual=True)
    monkeypatch.setattr("cronstable.platform.os_boot_id", lambda: ran_in)
    await before._pools.tick()
    assert len(before.running_jobs["one"]) == 2

    def go_on(body, now):
        for entry in list(body["entries"].values()):
            if ran_long:  # than its queueTimeout
                entry["expiresAt"] = 0
            # The runs before these have finished.
            old = {**entry, "id": "old " + entry["id"], "state": "finished"}
            body["entries"][old["id"]] = old

    await before._pools._change("database", go_on)
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    monkeypatch.setattr("cronstable.platform.os_boot_id", lambda: boot)
    cron.retry_state["one"] = JobRetryState(1, 1, 1)
    await cron._pools.enqueue_job(job)
    await cron._pools.tick()
    assert len(cron.running_jobs.get("one", [])) == starts
    (pool,) = await cron._pools.snapshot()
    states = [entry["state"] for entry in pool["entries"]]
    # The queue starts the run again that someone started by hand.
    assert states.count("running") == states.count("finished") == 2
    assert states.count("queued") == (ran_long and not starts)
    ended = [e for e in pool["entries"] if e["state"] == "cancelled"]
    assert len(ended) == starts
    assert all(entry["finishedAt"] for entry in ended)
    for daemon in before, cron:
        await _reap_running(daemon)


@pytest.mark.parametrize("answer_lost", [False, True])
async def test_saved_retry_starts_after_a_restart_of_the_computer(
    dag_cron, monkeypatch, answer_lost
):
    # The process ran as the saved retry, so both have the same key. The boot
    # marker can't be read, so the retry counts as the boot run.
    shared = "  topology: shared\n"
    before, job = await _start_process_daemon(dag_cron, monkeypatch, shared)
    cron, _ = await _start_process_daemon(dag_cron, monkeypatch, shared)
    state = before.retry_state["one"] = JobRetryState(1, 1, 1)
    first = await before._pools.enqueue_job(job)
    await before._pools.finish(
        await before._pools.acquire("database", first["id"])
    )
    state.next_delay()
    due = datetime.datetime.now(datetime.UTC)
    before._persist_retry_pending(job, 1, due, state.pool_retry)
    await before._pools.enqueue_job(job)
    await before._pools.tick()
    assert len(before.running_jobs["one"]) == 1
    await _drain_pending(before)
    monkeypatch.setattr("cronstable.platform.os_boot_id", lambda: "boot-B")
    cron._reboot_marker_covers = AsyncMock(side_effect=OSError())
    if answer_lost:
        _lose_next_answer(cron, monkeypatch)
    cron._state_rehydrated = False
    await cron._rehydrate_from_state()
    await cron.retry_state["one"].task
    await cron._pools.tick()
    assert len(cron.running_jobs["one"]) == 1
    assert len((await cron._pools.snapshot())[0]["entries"]) == 2
    for daemon in before, cron:
        await _reap_running(daemon)


async def test_boot_run_during_a_claim_starts_no_second_process(
    dag_cron, monkeypatch
):
    # The entry waited for a slot when the computer restarted. Its claim has
    # landed, but the daemon doesn't know yet, and its deadline is so near
    # that it couldn't return to the queue.
    before, job = await _start_process_daemon(dag_cron, monkeypatch)
    await before._launch_boot_gated([job])
    cron, job = await _start_process_daemon(dag_cron, monkeypatch)
    change = cron._pools._change

    async def claim(pool, action, **kwargs):
        result = await change(pool, action, **kwargs)
        if action.__name__ == "claim":
            cron.retry_state["one"] = JobRetryState(1, 1, 1)
            await cron._pools.enqueue_job(job)
        return result

    def near(body, now):
        for entry in body["entries"].values():
            entry["expiresAt"] = now + 10

    await change("database", near)
    monkeypatch.setattr(cron._pools, "_change", claim)
    for _ in range(2):
        await cron._pools.tick()
    assert len(cron.running_jobs["one"]) == 1
    assert len((await cron._pools.snapshot())[0]["entries"]) == 1
    await _reap_running(cron)


async def test_catchup_shutdown_preserves_one_receipt(dag_cron, monkeypatch):
    cron = await make(
        dag_cron, monkeypatch, CONFIG.replace('"@reboot"', '"* * * * *"')
    )
    job = cron.cron_jobs["one"]
    job.onMissed = "run-all"
    now = datetime.datetime.now(datetime.UTC)
    watermark = (now - datetime.timedelta(minutes=3)).isoformat()
    monkeypatch.setattr(
        cron,
        "_missed_occurrences",
        AsyncMock(return_value=(3, watermark, True)),
    )
    checkpoint = AsyncMock()
    monkeypatch.setattr(cron, "_checkpoint_catchup", checkpoint)
    task = asyncio.create_task(cron._run_catch_up(job, 3, 0, now))
    try:
        await wait_queued(cron)
        cron._stop_event.set()
        await asyncio.wait_for(task, 5)
        checkpoint.assert_not_awaited()
        other = await make(
            dag_cron, monkeypatch, CONFIG.replace('"@reboot"', '"* * * * *"')
        )
        other_job = other.cron_jobs["one"]
        other_job.onMissed = "run-all"
        key = other._pools.catchup_key(other_job, watermark, 0)
        await other._pools.enqueue_job(other_job, with_retries=False, key=key)
        assert (await other._pools.snapshot())[0]["queued"] == 1
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_stop_during_a_tick_starts_no_further_job(dag_cron, monkeypatch):
    cron = await make(dag_cron, monkeypatch)
    for job in cron.cron_jobs.values():
        await cron._pools.enqueue_job(job)
    launch = cron.maybe_launch_job

    async def stop_meanwhile(job, **kwargs):
        cron._stop_event.set()
        return await launch(job, **kwargs)

    monkeypatch.setattr(cron, "maybe_launch_job", stop_meanwhile)
    await cron._pools.tick()
    assert len(cron.running_jobs) == 1
    assert (await cron._pools.snapshot())[0]["queued"] == 1
    await _reap_running(cron)


async def test_resume_run_once_coalesces_while_waiting_in_pool(
    dag_cron, monkeypatch
):
    cron = await make(dag_cron, monkeypatch)
    job = cron.cron_jobs["one"]
    job.onMissed = "run-once"
    after = datetime.datetime.now(datetime.UTC)
    await cron._pools.enqueue_job(job, with_retries=False, catchup_after=after)
    await wait_queued(cron)
    cron._sla_last_start[job.name] = after + datetime.timedelta(seconds=1)
    await cron._pools.tick()
    assert not cron.running_jobs
    assert (await cron._pools.snapshot())[0]["queued"] == 0
    # A satisfied receipt stays terminal on later admission passes.
    await cron._pools.tick()
    assert not cron.running_jobs


@pytest.mark.parametrize("expire_entry", [False, True])
async def test_timed_out_sensor_releases_queue_and_backlog(
    dag_cron, monkeypatch, expire_entry
):
    cron = await make(dag_cron, monkeypatch, SENSOR)
    entry = await cron._pools.enqueue(cron.cron_jobs["one"])
    held = await cron._pools.acquire("database", entry["id"])
    key = (await cron._dag.trigger("flow"))["runKey"]
    await _drain_pending(cron)
    body = await cron._dag.get_run("flow", key)
    assert body["tasks"]["task"]["queued"]

    def expire_sensor(body):
        body["tasks"]["task"]["firstPokeAt"] = 1
        return body, None

    await cron._dag._mutate("flow", key, expire_sensor)
    await cron._dag.advance_one(("flow", key))
    await _drain_pending(cron)
    assert (await cron._dag.get_run("flow", key))["state"] == "failed"
    await cron._pools.finish(held)
    if expire_entry:

        def expire(body):
            for queued in body["entries"].values():
                if queued["payload"].get("kind") == "task":
                    queued["expiresAt"] = 0
            return body, None

        await cron.state_backend.mutate_document(NAMESPACE, "database", expire)
    await cron.maybe_launch_job(cron.cron_jobs["two"])
    await cron._pools.tick()
    pool = (await cron._pools.snapshot())[0]
    assert pool["used"] == 1 and pool["queued"] == 0
    body = await cron._pools._change("database", lambda body, now: body)
    retired = next(
        e
        for e in body["entries"].values()
        if e["payload"].get("kind") == "task"
    )
    assert retired["observed"]
    assert retired["state"] == ("expired" if expire_entry else "cancelled")
    await _reap_running(cron)


async def test_capacity_change_keeps_existing_task_admission(
    dag_cron, monkeypatch
):
    from tests.test_state_dag_run import _drive

    config = SENSOR.replace(
        "        type: sensor\n        pokeTimeoutSeconds: 10\n", ""
    )
    cron = await make(dag_cron, monkeypatch, config)
    cron.cron_dags["flow"].task_templates["task"].command = cron.cron_jobs[
        "one"
    ].command
    entry = await cron._pools.enqueue(cron.cron_jobs["one"])
    held = await cron._pools.acquire("database", entry["id"])
    key = (await cron._dag.trigger("flow"))["runKey"]
    await _drain_pending(cron)
    cron.pool_config["database"]["slots"] = 3
    await cron._dag.advance_one(("flow", key))
    await _drain_pending(cron)
    body = await cron._dag.get_run("flow", key)
    assert body["tasks"]["task"]["state"] == "pending"
    assert body["tasks"]["task"]["attempt"] == 0
    await cron._pools.finish(held)
    assert (await _drive(cron, "flow", key))["state"] == "success"
    await cron._pools.enqueue(cron.cron_jobs["two"])
    assert (await cron._pools.snapshot())[0]["slots"] == 3


@pytest.mark.parametrize("manual", [False, True])
async def test_node_bound_entries_only_run_on_origin(
    dag_cron, monkeypatch, manual
):
    config = (
        CONFIG
        if manual
        else CONFIG.replace(
            "    pool: database",
            "    pool: database\n    clusterPolicy: EveryNode",
        )
    )
    a = await make(dag_cron, monkeypatch, config)
    b = await make(dag_cron, monkeypatch, config)
    a._state_host, b._state_host = "node-a", "node-b"
    first = await a._pools.enqueue_job(a.cron_jobs["one"], manual=manual)
    second = await b._pools.enqueue_job(b.cron_jobs["one"], manual=manual)
    assert await a._pools.acquire("database", second["id"]) is None
    assert await b._pools.acquire("database", first["id"]) is None
    await a._pools.tick()
    assert len(a.running_jobs["one"]) == 1
    assert not b.running_jobs
    await b._pools.tick()
    assert len(b.running_jobs["one"]) == 1
    await _reap_running(a)
    await _reap_running(b)


@pytest.mark.parametrize("reason", ["superseded", "succeeded", "cancelled"])
async def test_settled_retry_cannot_reappear_after_restart(
    dag_cron, monkeypatch, reason
):
    a = await make(dag_cron, monkeypatch)
    job = a.cron_jobs["one"]
    state = JobRetryState(60, 2, 120)
    state.next_delay()
    a.retry_state["one"] = state
    await a.maybe_launch_job(job)
    # Cancellation must also find the queue when memory was lost at restart.
    b = await make(dag_cron, monkeypatch)
    await b.cancel_job_retries("one", settle=reason)
    await b._pools.tick()
    assert not b.running_jobs
    assert (await b._pools.snapshot())[0]["queued"] == 0
    assert not await b._pools.retry_current(state.pool_retry)


async def test_new_schedule_runs_without_reviving_older_retry(
    dag_cron, monkeypatch
):
    cron = await make(dag_cron, monkeypatch)
    job = cron.cron_jobs["one"]
    _allow_retries(job)
    old = JobRetryState(60, 2, 120)
    old.next_delay()
    cron.retry_state["one"] = old
    await cron.maybe_launch_job(job)
    await cron.launch_scheduled_job(job)
    assert old.cancelled
    await cron._pools.tick()
    assert len(cron.running_jobs["one"]) == 1
    assert cron.running_jobs["one"][0].retry_state.count == 0
    await _reap_running(cron)


async def test_full_pool_defers_retry_without_consuming_it(
    dag_cron, monkeypatch
):
    cron = await make(dag_cron, monkeypatch)
    for _ in range(4):
        await cron._pools.enqueue(cron.cron_jobs["two"])
    state = JobRetryState(60, 2, 120)
    state.next_delay()
    cron.retry_state["one"] = state
    assert not await cron._retry_consume_ok("one", 1, quiet=False)
    assert state.count == 1 and not state.cancelled
    entries = (await cron._pools.snapshot())[0]["entries"]
    await cron._pools.cancel("database", entries[0]["id"])
    assert await cron._retry_consume_ok("one", 1, quiet=False)
    assert state.count == 1
    assert (await cron._pools.snapshot())[0]["queued"] == 4


async def test_superseded_initial_run_keeps_its_work_but_not_its_retry(
    dag_cron, monkeypatch
):
    cron = await make(dag_cron, monkeypatch)
    job = cron.cron_jobs["one"]
    _allow_retries(job)
    await cron.launch_scheduled_job(job)
    await cron.launch_scheduled_job(job)
    await cron._pools.tick()
    assert len(cron.running_jobs["one"]) == 2
    assert [r.retry_state is None for r in cron.running_jobs["one"]] == [
        True,
        False,
    ]
    await _reap_running(cron)


async def test_cancellation_rechecks_a_retry_already_claimed_by_a_peer(
    dag_cron, monkeypatch
):
    a = await make(dag_cron, monkeypatch)
    b = await make(dag_cron, monkeypatch)
    state = JobRetryState(1, 2, 60)
    state.next_delay()
    a.retry_state["one"] = state
    entry = await a._pools.enqueue_job(a.cron_jobs["one"])
    ticket = await b._pools.acquire("database", entry["id"])
    assert ticket is not None
    await a.cancel_job_retries("one")
    assert not await b.maybe_launch_job(b.cron_jobs["one"], pool_ticket=ticket)
    assert not b.running_jobs
    assert (await b._pools.snapshot())[0]["used"] == 0


async def test_every_node_settlement_preserves_the_other_nodes_retry(
    dag_cron, monkeypatch
):
    config = CONFIG.replace(
        "    pool: database",
        "    pool: database\n    clusterPolicy: EveryNode",
    )
    a = await make(dag_cron, monkeypatch, config)
    b = await make(dag_cron, monkeypatch, config)
    a._state_host, b._state_host = "node-a", "node-b"
    for cron in (a, b):
        state = JobRetryState(1, 2, 60)
        state.next_delay()
        cron.retry_state["one"] = state
        await cron._pools.enqueue_job(cron.cron_jobs["one"])
    await a.cancel_job_retries("one")
    await b._pools.tick()
    assert len(b.running_jobs["one"]) == 1
    assert b.running_jobs["one"][0].retry_state.count == 1
    await _reap_running(b)


async def test_retry_admission_survives_restart_without_duplicate_attempt(
    dag_cron, monkeypatch
):
    config = CONFIG.replace('"@reboot"', '"* * * * *"')
    a = await make(dag_cron, monkeypatch, config)
    b = await make(dag_cron, monkeypatch, config)
    _allow_retries(a.cron_jobs["one"])
    state = JobRetryState(1, 2, 60)
    a.retry_state["one"] = state
    initial = await a._pools.enqueue_job(a.cron_jobs["one"])
    await a._pools.cancel("database", initial["id"])
    state.next_delay()
    await a.schedule_retry_job("one", 0, 1)
    await _drain_pending(a)
    assert (await a._pools.snapshot())[0]["queued"] == 1
    job = b.cron_jobs["one"]
    _allow_retries(job)
    await b._rearm_pending_retry("one", job)
    restored = b.retry_state["one"]
    assert restored.pool_retry == state.pool_retry
    await asyncio.wait_for(restored.task, 5)
    assert (await b._pools.snapshot())[0]["queued"] == 1
    launched = Mock()
    monkeypatch.setattr(b.metrics, "job_retry_launched", launched)
    await b._pools.tick()
    launched.assert_called_once_with("one")
    assert len(b.running_jobs["one"]) == 1
    await _reap_running(b)


async def test_deferred_settlement_retries_before_dispatch(
    dag_cron, monkeypatch
):
    cron = await make(dag_cron, monkeypatch)
    state = JobRetryState(1, 2, 60)
    state.next_delay()
    cron.retry_state["one"] = state
    await cron._pools.enqueue_job(cron.cron_jobs["one"])
    with monkeypatch.context() as patch:
        patch.setattr(
            cron._pools, "_change", AsyncMock(side_effect=OSError("offline"))
        )
        await cron.cancel_job_retries("one")
    assert cron._pools._retry_settlements
    await cron._pools.tick()
    assert not cron._pools._retry_settlements
    assert not cron.running_jobs
    assert (await cron._pools.snapshot())[0]["queued"] == 0


async def test_jobs_that_start_together_share_a_settlement(
    dag_cron, monkeypatch
):
    # Otherwise, many jobs hold up all others if the store is slow.
    cron = await make(dag_cron, monkeypatch)
    cron.pool_config["other"] = cron.pool_config["database"]
    pools = cron._pools
    change, writes = pools._change, []
    newer = RetrySettlement("newer", "superseded")

    async def slow_change(pool, action, **kwargs):
        writes.append(pool)
        for job in "two", "three":
            pools._retry_settlements.setdefault(
                (pool, job), RetrySettlement(job, "superseded")
            )
        result = await change(pool, action, **kwargs)
        pools._retry_settlements[pool, "two"] = newer
        return result

    monkeypatch.setattr(pools, "_change", slow_change)
    await pools.settle_retries("one", "superseded")
    assert writes == ["database", "other"]
    assert pools._retry_settlements == {
        ("database", "two"): newer,
        ("other", "two"): newer,
    }


@pytest.mark.parametrize("peer", [False, True])
async def test_late_settlement_does_not_cancel_a_new_generation(
    dag_cron, monkeypatch, peer
):
    first = cron = await make(dag_cron, monkeypatch)
    original = cron._pools._change
    callbacks = []

    async def timeout_after_write(pool, action, **kwargs):
        await original(pool, action, **kwargs)
        callbacks.append((pool, action))
        raise TimeoutError()

    with monkeypatch.context() as patch:
        patch.setattr(cron._pools, "_change", timeout_after_write)
        await cron.cancel_job_retries("one")
    if peer:  # starts the job before this daemon tries again
        cron = await make(dag_cron, monkeypatch)
    job = cron.cron_jobs["one"]
    _allow_retries(job)
    await cron.launch_scheduled_job(job)
    current = cron.retry_state["one"]
    for pool, action in callbacks:
        await original(pool, action)
    await first._pools._flush_retry_settlements("database")
    assert not first._pools._retry_settlements
    assert await cron._pools.retry_current(current.pool_retry)
    await cron._pools.tick()
    assert cron.running_jobs["one"][0].retry_state is not None
    await _reap_running(cron)


async def test_unavailable_task_document_does_not_retire_live_work(
    dag_cron, monkeypatch
):
    cron = await make(dag_cron, monkeypatch, SENSOR)
    entry = await cron._pools.enqueue(cron.cron_jobs["one"])
    held = await cron._pools.acquire("database", entry["id"])
    await cron._dag.trigger("flow")
    await _drain_pending(cron)
    with monkeypatch.context() as patch:
        patch.setattr(
            cron._dag, "_read", AsyncMock(side_effect=OSError("offline"))
        )
        await cron._pools.tick()
    assert (await cron._pools.snapshot())[0]["queued"] == 1
    await cron._pools.finish(held)


@pytest.mark.parametrize("state", ["cancelled", "expired", "finished"])
async def test_catchup_resume_reuses_finished_work_only(
    dag_cron, monkeypatch, state
):
    cron = await make(dag_cron, monkeypatch)
    job = cron.cron_jobs["one"]
    key = cron._pools.catchup_key(job, "2026-01-01T00:00:00+00:00", 0)
    await cron._pools.enqueue_job(job, with_retries=False, key=key)
    ticket = await cron._pools.acquire("database", key)
    await cron._pools.finish(ticket, state)
    entry = await cron._pools.enqueue_job(
        job, with_retries=False, key=key, resume=True
    )
    assert entry["state"] == ("finished" if state == "finished" else "queued")


@pytest.mark.parametrize(
    "error", [OSError("offline"), asyncio.CancelledError()]
)
async def test_interrupted_completion_releases_capacity_without_finishing_receipt(
    dag_cron, monkeypatch, error
):
    cron = await make(dag_cron, monkeypatch)
    entry = await cron._pools.enqueue_job(cron.cron_jobs["one"])
    ticket = await cron._pools.acquire("database", entry["id"])
    monkeypatch.setattr(
        cron, "_record_finished_job", AsyncMock(side_effect=error)
    )
    with pytest.raises(type(error)):
        await cron._handle_finished_job(Mock(pool_ticket=ticket))
    assert (await cron._pools.snapshot())[0]["used"] == 0
    assert not await cron._pools.wait_finished("database", entry["id"])

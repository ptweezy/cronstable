"""The DAG runtime: the driver that turns the pure state machine durable.

:mod:`cronstable.dag` is the pure, I/O-free state machine; this module is the
daemon-side driver that gives it a store, a clock, leases and subprocesses.  It
is the DAG analogue of the retry / catch-up / slot machinery on
:class:`cronstable.cron.Cron`, kept in its own module so the (large)
orchestration
surface does not bloat cron.py; a :class:`DagScheduler` holds a back-reference
to the owning ``Cron`` and reuses its seams (the state backend, the loopback
job-state API, ``_compute_next_fire``, ``_cluster_allows``, ``running_jobs``,
the ``_proc_token`` / ``_state_host`` identity, ``_track_state_write``).

The durable model, in one paragraph: each ``dag_run`` is a single mutable
*document* (``dagrun/<dag>`` keyed by a run key), advanced only by the node
that holds that run's advance *lease* (``dagadvance/<dag>/<key>``).  An advance
is one flock-guarded read-modify-write that atomically claims every ready task
``pending -> running``; the driver then launches a real subprocess per claimed
task (through the same :class:`~cronstable.job.RunningJob` path a job uses,
with the durable env injected so the task can call ``cronstable xcom`` /
``artifact`` /
``state``), and records the pid in a second RMW.  A task's completion is routed
back here by the reaper, recorded, and triggers a fresh advance.  Because the
lease gates who advances *and* who reconciles, and the RMW claim is atomic, the
fleet never double-advances or double-launches a task; on a crash the durable
per-task state is the source of truth and a resumed (or adopting) node
reconciles interrupted tasks from it: at-least-once, never at-most-once.
"""

import asyncio
import datetime
import hashlib
import json
import logging
import os
import random
import re
import time
from collections.abc import Awaitable, Callable, Collection, Iterable
from dataclasses import dataclass
from typing import Any

# jobstate at module scope: it imports only state and _json, both on this
# module's graph anyway, so a deferred import buys no laziness.
from cronstable import _json, dag, jobstate, platform
from cronstable import params as run_params
from cronstable.cronexpr import CronTab
from cronstable.dag import DagSpec
from cronstable.job import RunningJob
from cronstable.state import (
    DOC_DELETE,
    DOC_KEEP,
    Lease,
    RenewalPace,
    StateBackend,
    _DocumentUnreadable,
)

logger = logging.getLogger("cronstable.dagrun")

# Every awaited backend op is capped so a wedged store cannot hang the advance
# loop forever (mirrors cron.STATE_OP_TIMEOUT; kept local so this module does
# not import cron, which imports it).
STATE_OP_TIMEOUT = 10.0

# TTL of the per-run advance lease; renewed at a third of it while the run is
# active on this node, so only its owner advances/reconciles it.  A lapse
# (owner stopped renewing == owner gone) lets a peer adopt the run.
DAG_LEASE_TTL = 30.0

# How often the scheduler re-checks for due scheduled runs and orphaned runs to
# adopt (leaderless per-node chore; the per-run lease does the real gating).
SCHEDULE_CHECK_INTERVAL = 20.0
ADOPT_SCAN_INTERVAL = 30.0
GC_INTERVAL = 3600.0

# How often a node re-reads the engine level each peer's manifest advertises
# (see DagScheduler._check_fleet), which bounds how long a fleet warning
# outlives a peer's upgrade in place.  A peer that stops, or returns under
# another host name, stays listed until its newest sign of life is
# cron.MANIFEST_LIVE_SECONDS old.  A reload that changes what the loaded
# dags need is checked on the next schedule pass.
FLEET_CHECK_INTERVAL = 300.0

# How often the adopt scan does a full body listing instead of the cheap
# keys-only pass.  Terminality is monotonic, so the per-dag terminal-key cache
# lets the ordinary scan skip re-reading runs already known finished (with
# retainRuns: 50 a full scan would re-read and re-parse all ~50 documents per
# dag every 30s mostly to rediscover that).  The periodic full pass, plus the
# hourly GC's full listing, rebuilds the cache from actual bodies, bounding
# how long the one known stale-cache corner (a terminal run GC-deleted and
# re-created under the same key by an operator backfill within a single scan
# interval, then orphaned) can delay that run's adoption.
ADOPT_FULL_REFRESH = 600.0

# How often the owner re-advances a run that is blocked on an approval gate, so
# a decision recorded on a peer node (which cannot advance a run it does not
# own) is acted on within a few seconds rather than a full idle re-advance.
APPROVAL_POLL_INTERVAL = 5.0

# The most artifact names one recovery plans over (see recovery_plan).
RECOVERY_MAX_ARTIFACTS = 10000

# How long a recovery batch stays open (its ``expiresAt``).  Run retention
# waits as long for a recovery document that it cannot read (see
# _referenced_runs): a batch last written longer ago has expired, and a
# recovery still in preparation by then is abandoned.
RECOVERY_BATCH_TTL = 7 * 86400.0

# TTL of the lease that recover_range holds on each source run while it
# writes a new batch.  It starts the write only in the first half of it.
RECOVERY_SOURCE_LEASE_TTL = 60.0

# Run retention deletes runs a batch at a time (see _delete_run_batch): the
# TTL of the lease it holds on each run of a batch, and the most runs in
# one.  One read of the recovery documents covers a batch.
GC_LEASE_TTL = 60.0
GC_LEASE_BATCH = 32

# Hard cap on how many missed occurrences a single catch-up replays, mirroring
# cron.MAX_CATCHUP_OCCURRENCES so a long outage cannot stampede.
DAG_MAX_CATCHUP = 100

# The longest requestId a manual trigger accepts.
REQUEST_ID_MAX = 200

# Durable checkpoint stream for a dag's catch-up cycles, the dag twin of the
# job engine's ``catchup/<job>`` stream (cron.CATCHUP_STREAM_PREFIX; a
# distinct prefix because dag and job names would otherwise share one stream
# namespace).  An ``open`` record persists the owed watermark before the
# jitter sleeper is spawned: the replay targets live only in task memory
# across the sleep, while the scheduled path (and _fire_past_gap's
# current-slot create) keeps landing newer run documents, so a restart
# mid-jitter would otherwise recompute "nothing missed" from the advanced
# document watermark and the backfill would vanish without a log line.  The
# boot-time _catch_up hoists its watermark back to an open checkpoint's,
# exactly as Cron._missed_occurrences does.  Keep depth mirrors
# cron.CATCHUP_STREAM_KEEP.
DAG_CATCHUP_STREAM_PREFIX = "catchup-dag/"
DAG_CATCHUP_STREAM_KEEP = 8

# The furthest back _fire_forward will retroactively replay occurrence by
# occurrence, mirroring cron.CATCHUP_LIMIT for jobs: a gap within this bound
# is tick overhead (a slow advance pass, many simultaneous fires) and every
# occurrence in it is fired so a frequent DAG is not silently dropped; a
# larger gap is a stall/suspend/clock jump while running, and replaying it
# blind would stampede backdated runs the operator's onMissed policy never
# asked for. Such a gap is instead resumed past like a boot outage: fire the
# current slot if it matches, resync strictly future, and leave the gap to
# the same onMissed catch-up the boot seed uses (see _fire_past_gap).
DAG_CATCHUP_LIMIT = datetime.timedelta(seconds=10)

# When an advance cannot proceed (a failed pass, or a lease that has lapsed or
# is about to), re-check after this long instead of leaving a due wake in
# place; a fast-failing store must not spin the main loop.
ADVANCE_RETRY_DELAY = 5.0

# How often the main loop re-reads a wake hint whose advance is already in
# flight (see _hold_advancing).  Such a hint says "this run wants servicing but
# the pass that will say when has not reported back yet": left due, it makes
# next_wake_delay return 0.0 for the pass's whole duration, so the loop re-runs
# its entire housekeeping block thousands of times a second.  Skipping it
# outright is not an option either (nothing wakes the loop when the pass
# lands, and the fresh hint can be nearer than the sleep already committed to,
# such as an approval poll, a due retry, or a sensor poke), so it is polled at
# this interval: the loop notices the pass's real hint within one poll of it
# being written, and pays a bounded handful of passes a second meanwhile.
ADVANCE_POLL_FLOOR = 0.2

# A run that startup continues can wait for a secret file on a mount that
# doesn't answer.  It holds up the next run for this long, and only this many
# runs wait at a time, because each keeps a worker thread.
ADOPTED_TURN = 1.0
ADOPTED_WAITING = 4

# A failed completion RMW is re-attempted on later service passes with this
# bounded backoff.  Retrying until it lands is safe (mark_task_finished is
# fenced and idempotent) and necessary: giving up would wedge the run forever,
# since the RUNNING entry is protected from reconciliation by its own proc
# token while this daemon lives.
COMPLETION_RETRY_DELAY = 5.0
COMPLETION_RETRY_MAX_DELAY = 60.0

#: In list_dags' cached rollup, when this many run docs of one dag still need a
#: body read (cold cache, or a burst of new/non-terminal runs), fetch them in
#: one list_documents sweep instead of that many individual read_document round
#: trips. The steady state (a handful of running runs, the rest terminal and
#: cached) stays below this and reads only the few that changed.
DAG_ROLLUP_BULK_THRESHOLD = 8

#: How long one dag's run-summary list may be served from memory before the
#: store is listed again.  The per-run summary cache above already avoids
#: re-parsing terminal runs, and this memo avoids hitting the store for the
#: keys listing on every request (such as the dashboard's /dags poll and any
#: open run drawer).  Every local write funnels through
#: _mutate/_delete_run_locked and pops the memo, so this-node changes render
#: immediately; the TTL only
#: bounds how late another node's writes appear in the index rollup, which is
#: well inside the gossip staleness the fleet view already tolerates.  Sits
#: beside the same tradeoff as cron's per-job trends cache (5s TTL, busted on
#: local completion).
DAG_SUMMARY_LIST_TTL = 5.0

RunRef = tuple[str, str]  # (dag_name, run_key)


class TriggerConflict(Exception):
    """A trigger's ``requestId`` names a run that another request created.

    ``message`` is the sentence the caller reads.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class TriggerInputError(ValueError):
    """A trigger argument, other than a parameter, that cannot be used.

    ``message`` is the sentence the caller reads.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


#: XCom payload size at or above which a mapped fan-out's parse (and its
#: portability walk) runs on a worker thread instead of the scheduler's
#: event loop.  The payload cap is dag.MAX_MAPPED_XCOM_BYTES (16 MiB), and
#: parsing a multi-MB list inline would stall every handler and heartbeat for
#: tens of ms per expansion; below this floor the parse is cheaper than the
#: thread hop it would buy (a 64 KiB parse is a few hundred us, about the
#: hop's own dispatch cost).
_XCOM_PARSE_OFFLOAD_MIN = 64 * 1024


def _parse_portable_xcom(data: bytes) -> Any:
    """Parse a mapped-task XCom payload; portability-check a usable list.

    Factored out of :meth:`DagScheduler._read_xcom_list` so the large-payload
    branch can run the whole thing on a worker thread.
    An over-long list skips the portability walk on purpose:
    ``_apply_expansion`` rejects it at its own MAX_MAPPED_ITEMS check, so
    the O(len) walk would be pure waste on a list never embedded in the run
    document.  Raises ``_json.UnsupportedValue`` for a non-portable value
    and any other ``ValueError`` for undecodable bytes or invalid JSON,
    which the caller maps to its existing warn-and-empty arms.
    """
    parsed = _json.loads(data)
    if isinstance(parsed, list) and len(parsed) <= dag.MAX_MAPPED_ITEMS:
        _json.ensure_portable(parsed)
    return parsed


def _now() -> float:
    """Wall-clock epoch seconds for document timestamps and poke schedules.

    A seam (like :func:`cronstable.jobstate._now`) so tests drive poke/retry
    timing without touching the lease clock; plain ``time.time`` in production.
    """
    return time.time()


def _reads_secret_file(dagcfg: Any) -> bool:
    return any(
        secret.get("fromFile")
        for task in dagcfg.task_templates.values()
        for secret in task.secrets
    )


def _jitter(max_jitter: float) -> float:
    """A random poke jitter in ``[0, max_jitter]`` (0 when disabled)."""
    if max_jitter <= 0:
        return 0.0
    return random.uniform(0.0, max_jitter)  # not cryptographic


class _ReferenceUnreadable(_DocumentUnreadable):
    """A recovery document that could reference a run cannot be read."""


class BackfillUnavailable(Exception):
    """A backfill request made while the daemon has no state backend.

    ``message`` is the sentence the caller reads, as for
    :class:`cronstable.recovery.RecoveryError`.
    """

    def __init__(self, message: str = "backfill state is unavailable") -> None:
        super().__init__(message)
        self.message = message


def _recovery_references(
    runs: Iterable[dict[str, Any]],
    batches: Iterable[dict[str, Any]],
    now: float,
) -> set[Any]:
    """The run keys that a recovery in preparation or an open recovery
    batch references.

    ``runs`` are run documents, and only a recovery run can be in
    preparation.  A batch is open until it is complete or its
    ``expiresAt`` has passed.  One with no ``expiresAt`` stays open.
    """
    referenced = {
        recovery.get("sourceRunKey")
        for recovery in (body.get("recovery") or {} for body in runs)
        if recovery.get("status") == "preparing"
    }
    for batch in batches:
        if (
            not batch.get("complete")
            and batch.get("expiresAt", float("inf")) > now
        ):
            referenced.update(
                plan.get("sourceRunKey") for plan in batch.get("plans", [])
            )
    return referenced


def _schedule_reference(
    runs: Iterable[dict[str, Any]],
) -> tuple[datetime.datetime, dict[str, Any]] | None:
    """The latest logical date among the scheduled and catch-up runs of
    ``runs``, with the first run that carries it.

    Catch-up counts missed slots from this date, so retention keeps the run.
    """
    latest: tuple[datetime.datetime, dict[str, Any]] | None = None
    for body in runs:
        if body.get("kind") not in ("scheduled", "catchup"):
            continue
        iso = body.get("logicalDate")
        when = _parse_iso(iso) if isinstance(iso, str) else None
        if when is not None and (latest is None or when > latest[0]):
            latest = (when, body)
    return latest


@dataclass(slots=True)
class _DagRef:
    """The marker a launched DAG-task :class:`RunningJob` carries.

    Lets the reaper route the task's completion back to the right run/task
    without the scheduler having to track every live subprocess itself.
    """

    dag_name: str
    run_key: str
    run_id: str
    task_id: str
    taskkey: str
    # the claim identity of this instance: the proc token that claimed it and
    # the attempt it is running.  Carried back to mark_task_finished so a
    # superseded attempt's late completion cannot terminalise a re-claimed one.
    proc: str
    attempt: int
    # for a sensor, the pokeCount observed at this poke's claim (None for a
    # plain task).  Extends the completion fence to pokes: a re-poke re-stamps
    # the same proc token and never bumps attempt, so only the poke number
    # distinguishes a stale queued completion from the live in-flight poke.
    poke: int | None = None


def _task_process_alive(pid: int) -> bool:
    """Whether the process that a previous daemon started for a task runs."""
    return bool(platform.pid_alive(pid)) and not platform.is_own_process(pid)


class DagScheduler:
    """Drives every DAG's runs: schedules, advances, launches, reconciles."""

    def __init__(self, cron: Any, began: float | None = None) -> None:
        self._cron = cron
        # runs this node owns (holds the advance lease for) -> the held lease.
        self._owned: dict[RunRef, Lease] = {}
        self._renewers: dict[RunRef, asyncio.Task] = {}
        self._locks: dict[RunRef, asyncio.Lock] = {}
        # set while a stop waits for the passes under way, and from then on
        # once nothing runs: no pass launches a task
        self._finishing = False
        # the interrupted runs that startup hasn't continued yet, and the runs
        # with a launch that reads its secrets (see _advance_adopted)
        self._adopted: list[RunRef] = []
        self._reading_secrets: set[RunRef] = set()
        # refs whose in-flight advance must run once more before its lock
        # is released: the burst-coalescing latch (see advance_one).
        self._advance_again: set[RunRef] = set()
        # soonest wall-clock instant an owned run wants another advance (a due
        # sensor poke or task retry); drives the loop's sleep cap.
        self._wake: dict[RunRef, float] = {}
        # refs whose advance pass is in flight, refcounted (a periodic sweep
        # holds its whole due batch while each ref's own advance_one holds it
        # again).  A held ref's wake hint is polled at ADVANCE_POLL_FLOOR
        # instead of read as due: the pass already under way is what decides
        # when this run next wants advancing, so a hint left due until it
        # reports back buys nothing and pins the main loop's sleep at zero
        # (a full-core housekeeping spin for the pass's whole duration).  Every
        # hold is paired with a drop in a ``finally``, so a failed or
        # cancelled advance cannot leave a run polling forever.
        self._advance_pending: dict[RunRef, int] = {}
        # deferred catch-up replays sleeping out their per-dag jitter offset
        # (see _catch_up), and the walk of startup (see _advance_adopted);
        # cancelled by shutdown() and forget(), since neither must ever land
        # on a torn-down or swapped store.
        self._catchup_tasks: set[asyncio.Task] = set()
        # (workflow, watermark) -> the slots of the replay under way, and
        # those that the last search since its try began has found
        self._replays: dict[
            tuple[str, str],
            tuple[list[datetime.datetime], list[datetime.datetime]],
        ] = {}
        # dag name -> run keys this node has seen terminal.  Terminality is
        # monotonic, so the adopt scan skips re-reading these (see
        # _adopt_one_dag); pruned against each key listing, rebuilt from
        # bodies by every full adopt pass and every GC pass, and a key is
        # evicted when this node (re-)creates a run under it.
        self._terminal_run_keys: dict[str, set[str]] = {}
        # dag name -> {run key -> cached per-run summary} backing list_dags'
        # rollup. A terminal run's summary is immutable, so it is cached and
        # never re-read; non-terminal (running/pending) runs are re-read each
        # call. Pruned against each key listing (GC'd runs drop out) and the
        # entry is evicted when a run is (re-)created under the key (see
        # _create_doc). Note this is only part of _terminal_run_keys'
        # invalidation: that one is additionally rebuilt from store bodies by
        # every full adopt and GC pass, whereas nothing rebuilds this cache on
        # a timer. A terminal entry therefore survives until something evicts
        # it by key, which is why forget() has to clear it explicitly on a move
        # to another store: run keys are deterministic, so the new store's runs
        # would otherwise read the old store's cached terminal state.
        self._dag_summary_cache: dict[str, dict[str, dict[str, Any]]] = {}
        # dag name -> (monotonic stamp, summaries): the short-TTL memo over
        # _run_summaries' result, so the /dags + run-drawer poll traffic of
        # a quiescent dag costs zero store listings between local writes.
        # Popped by _mutate/_delete_run_locked (local changes must render
        # at once), swept with the summary cache in forget(), and pruned of
        # removed dags by list_dags.  See DAG_SUMMARY_LIST_TTL.
        self._summaries_memo: dict[
            str, tuple[float, list[dict[str, Any]]]
        ] = {}
        # Requests for the same store, DAG and generation share a refresh.
        # Each caller shields the task from its own cancellation.
        self._summaries_inflight: dict[
            tuple[StateBackend, str, int],
            asyncio.Task[list[dict[str, Any]] | None],
        ] = {}
        # Bumped whenever the memo above is popped or cleared. The pop alone
        # cannot uphold the pop-on-local-write contract: an uncached rebuild
        # spans awaits, and a write landing in that window pops an entry that
        # does not exist yet, so the rebuild would memoize its pre-write
        # reads under a fresh stamp. _run_summaries samples this before its
        # first await and skips the store when it moved (the same guard as
        # Cron._memo_gen). One counter for the whole memo: a cross-dag write
        # costing one extra rebuild is cheap.
        self._summaries_gen = 0
        self._next_full_adopt = 0.0
        self._pool_waiting: set[RunRef] = set()
        # in-memory forward next-fire index per scheduled dag (like the job
        # next-fire index); catch-up of missed runs is a one-time seed step.
        self._next_logical: dict[str, datetime.datetime] = {}
        # dag name -> the schedule signature it was seeded under, so a reload
        # that changes a schedule (or disables a dag) re-seeds strictly-future
        # instead of replaying the gap (mirrors the job _refresh_schedule).
        self._seeded: dict[str, str] = {}
        # dag name -> the schedule signature whose seed raised, so a poisoned
        # dag is logged once and skipped (a reload changing its schedule
        # retries) instead of failing and spamming every seed cadence.
        self._seed_failed: dict[str, str] = {}
        # (ref, taskkey) -> a completion whose RMW failed, queued for retry on
        # later service passes (see COMPLETION_RETRY_DELAY).
        self._pending_completions: dict[
            tuple[RunRef, str], dict[str, Any]
        ] = {}
        # run ref -> task completions the reaper has handed over but not yet
        # recorded. on_task_finished buffers here; flush_completions (called
        # once the reaper has drained a whole batch of finished jobs) records
        # each run's buffered completions in one document RMW instead of one
        # per task, so a mapped fan-out finishing together shares a single
        # write.
        self._completion_buffer: dict[RunRef, list[dict[str, Any]]] = {}
        # run ref -> (taskkey, attempt, pokeCount) of every instance this
        # process claimed and was handed to launch, kept until its completion
        # settles or the run goes terminal.  An own-token RUNNING entry with
        # no key here is a claim whose launch intents never arrived (see
        # dag.release_lost_claims).  Per process, like the proc token.  Keyed
        # off this and never cron.running_jobs: an instance whose completion
        # is buffered, in flight or queued has no RunningJob and is still
        # ours.  Not pruned on ownership loss: our subprocesses outlive the
        # lease, and a later re-adopt must still know them.  The value tells
        # whether the instance has started, or None if it won't: its claim
        # is still in the store, for lack of a backend.
        self._launched: dict[
            RunRef, dict[tuple[str, int, int], bool | None]
        ] = {}
        # (dag, run_key, taskkey) approval gates this node has already fired an
        # `approval_waiting` notification for.  _do_advance observes a waiting
        # gate on every pass while it is parked, so this dedups to one alert
        # per gate; a run's entries drop when it reaches a terminal state.
        self._approval_notified: set[tuple[str, str, str]] = set()
        # run ref -> the fan-out list reads, each (run id, upstream task,
        # XCom key), that returned a definitive empty list.  An empty list
        # waits for the mapped task's trigger rule (dag._apply_expansion),
        # and every pass of that wait asks for it again, so _read_expansions
        # reads the store once and reuses the answer.  The run id keeps an
        # entry from answering for another run under the same key; a run's
        # entries drop when this node stops owning it.
        self._empty_expansions: dict[RunRef, set[tuple[str, str, str]]] = {}
        # active runs above this build's engine level (dag.supports_run),
        # each logged once.  The adopt scan meets such a run on every pass
        # until a newer node finishes it; pruned as its key leaves the scan.
        self._engine_refused: set[RunRef] = set()
        # dag name -> warnings naming the live hosts below the engine level
        # the dag needs (see _check_fleet); list_dags serves them as
        # ``fleetWarnings``.
        self._fleet_warnings: dict[str, list[str]] = {}
        # dag name -> engine level, as of the last completed check: a reload
        # that changes it is checked without waiting out the interval.
        self._fleet_needs: dict[str, int] = {}
        # (dag, host, the host's level) already logged, so a warning that
        # persists across checks is one log line, and a host that leaves
        # one is one more.
        self._fleet_logged: set[tuple[str, str, int]] = set()
        self._service_task: asyncio.Task | None = None
        self._startup_sigs: dict[str, str] = {}
        self._startup_owed: dict[str, datetime.datetime] = {}
        self._startup_failed = False
        self._begin_startup(began)
        # the workflow whose due runs a pass is starting
        self._firing = ""
        self._next_sched_check = 0.0
        self._next_adopt = 0.0
        self._next_gc = 0.0
        self._next_fleet_check = 0.0

    # --- accessors -------------------------------------------------------

    def _backend(self) -> StateBackend | None:
        backend: StateBackend | None = self._cron.state_backend
        return backend

    def _dags(self) -> dict[str, Any]:
        return getattr(self._cron, "cron_dags", {})

    def has_dags(self) -> bool:
        return bool(self._dags())

    @staticmethod
    def _ns(dag_name: str) -> str:
        return dag.DAG_RUN_NS_PREFIX + dag_name

    @staticmethod
    def _lease_name(ref: RunRef) -> str:
        return "{}{}/{}".format(dag.DAG_LEASE_PREFIX, ref[0], ref[1])

    def _wrap(self, transform):
        """Adapt a :mod:`cronstable.dag` transform to the backend sentinel.

        The pure module returns its own keep sentinel (to stay import-free of
        :mod:`cronstable.state`); translate it to the real ``DOC_KEEP`` the
        backend compares by identity.
        """

        def wrapped(body):
            new_body, result = transform(body)
            if dag.is_keep(new_body):
                return DOC_KEEP, result
            return new_body, result

        return wrapped

    # --- backend op helpers (all bounded) --------------------------------

    async def _mutate(
        self, dag_name: str, key: str, transform
    ) -> "tuple[dict[str, Any] | None, Any]":
        backend = self._backend()
        if backend is None:
            return None, None
        try:
            result = await asyncio.wait_for(
                backend.mutate_document(self._ns(dag_name), key, transform),
                timeout=STATE_OP_TIMEOUT,
            )
        finally:
            # every local run-doc write funnels through here: pop the
            # summary memo so this node's own changes (create, advance,
            # finish, adopt) render on the very next poll instead of aging
            # out by TTL. The bump is the half the pop cannot cover: it
            # voids a rebuild already in flight, whose entry is not there
            # to pop yet (see _summaries_gen). In a finally because a
            # timed-out or raised write may still have landed: wait_for
            # abandons the worker thread, it does not undo it (see
            # state.py _call), so invalidating only on success could serve
            # a stale summary for the whole TTL.
            self._summaries_memo.pop(dag_name, None)
            self._summaries_gen += 1
        return result

    async def _read(self, dag_name: str, key: str) -> dict[str, Any] | None:
        backend = self._backend()
        if backend is None:
            return None
        return await asyncio.wait_for(
            backend.read_document(self._ns(dag_name), key),
            timeout=STATE_OP_TIMEOUT,
        )

    # =====================================================================
    # Periodic entry point (called each scheduling tick from cron)
    # =====================================================================

    def service(self) -> None:
        """Spawn a single-flight service pass if there is DAG work to do.

        Synchronous and cheap, like ``Cron._state_periodic``: it only decides
        whether to spawn the async pass (scheduling due, an owned run's wake
        due, or an adoption/GC interval elapsed), never blocks the loop.
        """
        if self._backend() is None:
            self._startup_failed = True
            return
        if self._startup_sigs:
            # drops a workflow that a reload changed, even if the next one
            # changes it back
            self._startup_sigs = dict(
                self._startup_sigs.items() & self._sched_sigs().items()
            )
        if not self.has_dags():
            return
        if self._service_task is not None and not self._service_task.done():
            return
        now = _now()
        due = (
            now >= self._next_sched_check
            or now >= self._next_adopt
            or now >= self._next_gc
            # a ref whose advance is already in flight is not work this pass
            # could do: advance_one would only latch its rerun flag, making
            # the holder redo a pass nothing has changed under.
            or any(
                w <= now
                for ref, w in self._wake.items()
                if ref not in self._advance_pending
            )
            or any(
                pc["nextTryAt"] <= now
                for pc in self._pending_completions.values()
            )
            or any(when <= now for when in self._fires(now))
        )
        if not due:
            return
        self._service_task = self._cron._track_state_write(self._run_service())
        if self._startup_sigs:
            # The first pass finds out when runs are due.
            self._service_task.add_done_callback(self._wake_loop)

    def _wake_loop(self, *_: object) -> None:
        """Make the main loop look for due runs now, not at its next wake."""
        self._cron._dag_shortens_sleep = True  # no housekeeping for this
        self._cron._wake_event.set()

    async def _run_service(self) -> None:
        try:
            now = _now()
            # (re)seed new/changed dags + run one-time catch-up on the coarse
            # cadence (the seed is the one expensive durable read).
            if now >= self._next_sched_check:
                self._next_sched_check = now + SCHEDULE_CHECK_INTERVAL
                await self._seed_dags(now)
                await self._check_fleet(now)
            # fire due scheduled runs every pass (a cheap in-memory index
            # walk), so a fire lands at its instant, not a cadence late.
            await self._fire_scheduled(now)
            if now >= self._next_adopt:
                self._next_adopt = now + ADOPT_SCAN_INTERVAL
                await self._adopt_orphans()
            await self._retry_completions(now)
            await self._advance_owned(now)
            if now >= self._next_gc:
                self._next_gc = now + GC_INTERVAL
                await self._gc_runs()
        except Exception:  # noqa: BLE001 - a bad pass must not kill the loop
            logger.exception("dag: unexpected error in the service pass")

    def next_wake_delay(self) -> float | None:
        """Seconds until the scheduler next wants to run, or ``None``.

        Caps the main loop's sleep so a due sensor poke, task retry, or the
        next scheduled run is serviced on time even when no job is due.
        """
        if self._backend() is None or not self.has_dags():
            return None
        if self._service_task in self._catchup_tasks:
            # Startup's walk holds up the passes and wakes the loop when it
            # ends.  Each look before that would read every pool's file.
            return None
        now = _now()
        # prune wake hints for runs this node does not own (a decision or a
        # completion recorded here for a peer-owned run): a stale 0.0 entry
        # would pin the loop's sleep at 0 forever.
        for ref in list(self._wake):
            if ref not in self._owned:
                del self._wake[ref]
        # prune per-run advance locks the same way: advance_one setdefaults
        # an entry for every ref ever advanced here (including peer-owned
        # runs reached via an approval or a recorded completion) and
        # nothing else removes them (only a new store clears the map), so
        # a long-lived daemon would hold one Lock per run it ever touched.
        # Owned refs stay (they are hot), and a lock is never dropped while
        # held or awaited: a waiter resumes holding the old object, so
        # dropping it would let the next arrival mint a fresh Lock and
        # advance the same run concurrently.  asyncio.Lock has no public
        # waiter count; if the private _waiters peek ever stops resolving,
        # getattr's None keeps this pruning (fail-open) rather than the leak.
        for ref in list(self._locks):
            lock = self._locks[ref]
            if (
                ref not in self._owned
                and not lock.locked()
                and not getattr(lock, "_waiters", None)
            ):
                del self._locks[ref]
        candidates = [self._next_sched_check]
        # A hint whose advance is in flight is stale by construction (the pass
        # rewrites it on the way out), so it is polled rather than honored as
        # due; see ADVANCE_POLL_FLOOR.
        poll_floor = now + ADVANCE_POLL_FLOOR
        for ref, hint in self._wake.items():
            if ref in self._advance_pending and hint < poll_floor:
                hint = poll_floor
            candidates.append(hint)
        for pc in self._pending_completions.values():
            candidates.append(pc["nextTryAt"])
        candidates += self._fires(now)
        if self._owned:
            candidates.append(self._next_adopt)
        soonest = min(candidates)
        return max(0.0, soonest - now)

    # =====================================================================
    # Scheduling: create due runs (forward firing + one-time catch-up)
    # =====================================================================

    @staticmethod
    def _sched_sig(dagcfg: Any) -> str:
        """A signature of a dag's schedule + resolved timezone.

        Two configs fire on the same instants iff this matches (mirrors the job
        ``_same_schedule``), so a reload that changes the schedule re-seeds and
        one that leaves it alone keeps the existing next-fire (never skipping a
        fire on the reload's own boundary).
        """
        sched = dagcfg.schedule_job
        return "{}|{}".format(sched.schedule, sched.timezone)

    def _sched_sigs(self) -> dict[str, str]:
        """The schedule of each enabled dag that has one."""
        return {
            name: self._sched_sig(dagcfg)
            for name, dagcfg in self._dags().items()
            if dagcfg.schedule_job is not None and dagcfg.enabled
        }

    def _begin_startup(self, began: float | None = None) -> None:
        """Remember when startup began, and the schedules of that time.

        The first schedule check uses them, so that a run that fell due in
        between isn't lost, and neither is one that the previous store left
        due. An edit of ``state:`` begins another startup, and so does each
        new try after a store couldn't start.
        """
        now = datetime.datetime.now(datetime.UTC)
        # the search for missed slots starts just before the one that is due
        owed = {
            name: slot - datetime.timedelta(milliseconds=1)
            for name, slot in self._next_logical.items()
            if now - DAG_CATCHUP_LIMIT < slot <= now
        }
        sigs = self._sched_sigs()
        for name, sig in self._startup_sigs.items() & sigs.items():
            if self._seeded.get(name) != sig:
                # it still waits for the check of the startup before
                took = time.monotonic() - self._startup_began
                startup = now - datetime.timedelta(seconds=took)
                since = self._startup_owed.get(name, startup)
                if self._startup_failed:
                    # without a store, older ones are missed, not late
                    since = max(since, now - DAG_CATCHUP_LIMIT)
                owed[name] = since
        self._startup_began: float = began or time.monotonic()
        self._startup_sigs, self._startup_owed = sigs, owed
        self._startup_failed = False

    def _sees_every_run(self, sched: Any) -> bool:
        """Whether this node knows which slots of a workflow have run.

        With an election, another node can have led and run them. Only a
        shared store shows that.
        """
        backend = self._backend()
        return not self._cron._runs_on_one_node(sched) or (
            backend is not None and backend.supports_shared_locking()
        )

    def _look_again(self, name: str) -> None:
        """Have the next pass with a store search for missed runs again."""
        self._next_logical.pop(name, None)
        self._seeded.pop(name, None)

    async def _seed_dags(self, now: float) -> None:
        """Reconcile the next-fire index with the (reloaded) dag set.

        Drops the index for a removed or disabled dag (so a later re-enable
        seeds strictly-future rather than backfilling the disabled gap), and
        (re)seeds a new dag or one whose schedule changed, running its one-time
        missed-run catch-up.
        """
        now_dt = datetime.datetime.now(datetime.UTC)
        took = time.monotonic() - self._startup_began
        startup = now_dt - datetime.timedelta(seconds=took)
        startup_sigs, owed = self._startup_sigs, self._startup_owed
        live = self._dags()
        for name in list(self._seeded):
            dagcfg = live.get(name)
            if (
                dagcfg is None
                or dagcfg.schedule_job is None
                or not dagcfg.enabled
                or self._seeded.get(name) != self._sched_sig(dagcfg)
            ):
                self._next_logical.pop(name, None)
                self._seeded.pop(name, None)
        for name in list(self._seed_failed):
            dagcfg = live.get(name)
            if (
                dagcfg is None
                or dagcfg.schedule_job is None
                or self._seed_failed.get(name) != self._sched_sig(dagcfg)
            ):
                self._seed_failed.pop(name, None)  # removed/changed: retry
        for name, dagcfg in live.items():
            sched = dagcfg.schedule_job
            if sched is None or not dagcfg.enabled:
                continue
            if not self._cron._cluster_allows(sched):
                continue
            if name in self._seeded or name in self._seed_failed:
                continue
            since = None
            if name in startup_sigs and self._sees_every_run(sched):
                since = owed.get(name, startup)
            try:
                await self._seed_dag(dagcfg, now_dt, since)
            except Exception:  # noqa: BLE001 - isolate the poisoned dag
                # one dag's bad seed must not starve every other dag's
                # fire/adopt/advance; logged once per schedule signature.
                self._seed_failed[name] = self._sched_sig(dagcfg)
                logger.exception(
                    "dag %s: seeding its schedule failed; it will not fire "
                    "until a reload changes its schedule",
                    name,
                )
        if self._startup_owed is owed:  # no other startup has begun
            self._startup_sigs = {}

    def _next_fire(
        self, sched: Any, after: datetime.datetime
    ) -> datetime.datetime | None:
        """``Cron._compute_next_fire``, guarded for a non-crontab schedule.

        A schedule string the parser passes through verbatim (the documented
        "@reboot") has no computable occurrences; ``None`` (never fires) keeps
        the service pass alive instead of crashing it, since the isinstance
        assert inside ``_compute_next_fire`` is stripped in the -OO release
        binary, leaving a raw AttributeError.
        """
        if not isinstance(sched.schedule, CronTab):
            return None
        nxt: datetime.datetime | None = self._cron._compute_next_fire(
            sched, after
        )
        return nxt

    async def _seed_dag(
        self,
        dagcfg: Any,
        now_dt: datetime.datetime,
        since: datetime.datetime | None = None,
    ) -> None:
        sched = dagcfg.schedule_job
        nxt = self._next_fire(sched, now_dt)
        if nxt is not None:
            self._next_logical[dagcfg.name] = nxt
        self._seeded[dagcfg.name] = self._sched_sig(dagcfg)
        try:
            if sched.onMissed != "skip":
                await self._catch_up(dagcfg, now_dt, since)
            elif since is not None:
                # a slot that fell due during startup is late, not missed
                if sched.startingDeadlineSeconds:
                    since = max(
                        since,
                        now_dt
                        - datetime.timedelta(
                            seconds=sched.startingDeadlineSeconds
                        ),
                    )
                late, slot = None, self._next_fire(sched, since)
                while slot is not None and slot <= now_dt:
                    late, slot = slot, self._next_fire(sched, slot)
                if late is not None:
                    await self._create_run(dagcfg, late, "scheduled")
        except Exception:  # noqa: BLE001
            logger.exception("dag %s: catch-up seed failed", dagcfg.name)

    def _starts(self, name: str) -> bool:
        """Whether this node starts the scheduled runs of a workflow."""
        dagcfg = self._dags().get(name)
        return (
            dagcfg is not None
            and dagcfg.schedule_job is not None
            and dagcfg.enabled
            and name in self._seeded  # else it waits for the seed cadence
            and self._cron._cluster_allows(dagcfg.schedule_job)
        )

    def _fires(self, now: float) -> list[float]:
        """When to look at the schedules next.

        If another node starts a run that is due, this node looks once a
        second whether it leads by now.
        """
        return [
            now + 1
            if (when := slot.timestamp()) <= now and not self._starts(name)
            else when
            for name, slot in self._next_logical.items()
        ]

    async def _fire_scheduled(self, now: float) -> None:
        now_dt = datetime.datetime.now(datetime.UTC)
        for name, dagcfg in list(self._dags().items()):
            if not self._starts(name):
                continue
            self._firing = name
            try:
                await self._fire_forward(dagcfg, now_dt)
            except Exception:  # noqa: BLE001 - isolate per-dag failures
                logger.exception(
                    "dag %s: firing its scheduled runs failed", name
                )
        self._firing = ""

    async def _fire_forward(
        self, dagcfg: Any, now_dt: datetime.datetime
    ) -> None:
        sched = dagcfg.schedule_job
        stale = self._next_logical.get(dagcfg.name)
        if stale is not None and now_dt - stale >= DAG_CATCHUP_LIMIT:
            # A stall/suspend/forward clock jump, not tick overhead: the
            # replay loop below would fire a backdated run per missed
            # occurrence (per-pass capped, but every pass immediately due
            # again until the whole gap is drained) regardless of onMissed.
            # Both the boot seed and a mid-life gap honor that policy, so a
            # laptop resume never unleashes the stampede DAG_MAX_CATCHUP's
            # cap prevents.
            await self._fire_past_gap(dagcfg, stale, now_dt)
            return
        fired = 0
        while fired < DAG_MAX_CATCHUP:
            nxt = self._next_logical.get(dagcfg.name)
            if nxt is None or nxt > now_dt:
                break
            if await self._create_run(dagcfg, nxt, "scheduled") is None:
                break  # there is no store: the run stays due
            following = self._next_fire(sched, nxt)
            if following is None:
                # the schedule has no further occurrence (a fixed past year):
                # drop the index rather than poisoning it with None, which the
                # loop's ``.timestamp()`` sleep/due candidates would crash on
                # (mirrors the job next-fire index dropping an exhausted job).
                self._next_logical.pop(dagcfg.name, None)
                break
            self._next_logical[dagcfg.name] = following
            fired += 1

    async def _fire_past_gap(
        self,
        dagcfg: Any,
        stale: datetime.datetime,
        now_dt: datetime.datetime,
    ) -> None:
        """Resume a dag whose next-fire fell far behind (see Cron._advance).

        The same decision the job scheduler makes for a stall: fire the
        current slot only if now itself matches the schedule, resync to the
        first occurrence strictly after now, and hand the gap to the dag's
        ``onMissed`` policy: the boot catch-up, which already applies
        ``startingDeadlineSeconds``, the ``run-once`` coalesce and the
        ``DAG_MAX_CATCHUP`` bound, and whose create-if-absent dedup makes
        re-covering the current slot harmless. ``onMissed: skip`` (the
        default) thus skips a mid-life gap just as it skips a boot gap.
        """
        sched = dagcfg.schedule_job
        logger.warning(
            "dag %s: its next fire fell %.0fs behind (a slow pass, stall, "
            "suspend, or clock change); resuming at the current slot and "
            "leaving the gap to onMissed=%s instead of replaying it",
            dagcfg.name,
            (now_dt - stale).total_seconds(),
            sched.onMissed,
        )
        # Imported here: cron imports this module at load, so a top-level
        # import back into cron would be a cycle. schedule_slot renders now
        # into the schedule's own frame (timezone, second resolution);
        # sched is the dag's schedule carrier, a JobConfig, exactly what it
        # expects.
        from cronstable.cron import schedule_slot

        fired_now: datetime.datetime | None = None
        if isinstance(sched.schedule, CronTab):
            now_slot = schedule_slot(sched, now_dt)
            if sched.schedule.test(now_slot):
                # record as aware-UTC like every other run key; schedule_slot
                # renders now into the job's own frame (its zone, or the host
                # clock as LOCAL_ZONE) and astimezone maps it back.
                fired_now = now_slot.astimezone(datetime.UTC)
        # The current slot's run hides the missed ones. For run-once, it
        # makes up for them.
        replay_first = sched.onMissed == "run-all" and self._sees_every_run(
            sched
        )
        if replay_first:
            try:
                await self._catch_up(dagcfg, now_dt, current=fired_now)
            except Exception:  # noqa: BLE001 - the current slot still runs
                logger.exception("dag %s: catch-up failed", dagcfg.name)
        # Create then resync, like the replay loop above: a create that
        # raises (into _fire_scheduled's per-dag isolation) leaves the stale
        # index in place, so the next pass re-enters this branch and retries;
        # at most one scheduled run per pass by construction, so the
        # retry cannot stampede, and create-if-absent dedups the slot if the
        # raise landed after the document was written.
        if fired_now is not None:
            await self._create_run(dagcfg, fired_now, "scheduled")
        if self._backend() is None:
            return  # the gap stays open
        following = self._next_fire(sched, now_dt)
        if following is None:
            # no further occurrence (a fixed past year): drop the index
            # rather than poisoning it with None (see the loop above).
            self._next_logical.pop(dagcfg.name, None)
        else:
            self._next_logical[dagcfg.name] = following
        if sched.onMissed != "skip" and not replay_first:
            await self._catch_up(dagcfg, now_dt)

    async def _catch_up(
        self,
        dagcfg: Any,
        now_dt: datetime.datetime,
        since: datetime.datetime | None = None,
        current: datetime.datetime | None = None,
    ) -> None:
        sched = dagcfg.schedule_job
        after = await self._durable_watermark(dagcfg) or since
        # Hoist back to an open checkpoint's (older) watermark when a
        # previous deferred replay never closed (a restart mid-jitter, here
        # or on a crashed node): ordinary scheduled fires landing after that
        # cycle opened have advanced the document-derived watermark past the
        # still-unreplayed slots.  Mirrors Cron._missed_occurrences.
        pending = await self._pending_catchup_watermark(dagcfg.name)
        if self._backend() is None:
            self._look_again(dagcfg.name)
            return
        pending_dt = _parse_iso(pending) if pending else None
        if pending_dt is not None and (after is None or pending_dt < after):
            after = pending_dt
        if after is None:
            return  # the schedule has created no run, so it has missed none
        # The cycle's reference watermark: pre-deadline-cutoff, like the job
        # engine's (the cutoff moves with the clock, so recomputation on
        # resume re-applies it against the resume-time now).
        watermark = after.isoformat()
        deadline = sched.startingDeadlineSeconds
        if deadline:
            cutoff = now_dt - datetime.timedelta(seconds=deadline)
            if cutoff > after:
                after = cutoff
        missed: list[datetime.datetime] = []
        nxt = self._next_fire(sched, after)
        while (
            nxt is not None and nxt <= now_dt and len(missed) < DAG_MAX_CATCHUP
        ):
            missed.append(nxt)
            nxt = self._next_fire(sched, nxt)
        if current in missed:
            missed.remove(current)  # it starts as a scheduled run
        key = (dagcfg.name, watermark)
        if not missed:
            if key in self._replays:
                self._replays[key][1].clear()  # nothing for another try
            if pending is not None:
                # the open cycle was covered meanwhile (another node, or the
                # deadline expired the slots): close it so restarts stop
                # resuming it.
                await self._checkpoint_catchup(dagcfg.name, "close", watermark)
            return
        targets = missed[-1:] if sched.onMissed == "run-once" else missed
        if (
            sched.onMissed != "run-once"
            and len(missed) >= DAG_MAX_CATCHUP
            and nxt is not None
            and nxt <= now_dt
        ):
            # the job engine's cap (cron._missed_occurrences) warns when it
            # drops occurrences; truncating a dag's replay must be exactly
            # as loud, never silent.
            logger.warning(
                "dag catch-up: %s missed at least %d runs; replaying %d "
                "and dropping the rest (set startingDeadlineSeconds to "
                "bound the window, or use onMissed: run-once)",
                dagcfg.name,
                DAG_MAX_CATCHUP,
                DAG_MAX_CATCHUP,
            )
        # The same deterministic per-name spread the job engine applies
        # (Cron._catchup_offset, stable across boots and the fleet):
        # ``catchupJitterSeconds`` is accepted and validated on dag
        # schedules, so it must spread their replays too, not silently
        # apply to plain jobs only.
        offset = self._cron._catchup_offset(
            dagcfg.name, sched.catchupJitterSeconds
        )
        logger.info(
            "dag %s: catch-up replaying %d missed run(s)%s",
            dagcfg.name,
            len(targets),
            " after a %.1fs jitter offset" % offset if offset > 0 else "",
        )
        if offset <= 0:
            # Inline, on the service pass: no checkpoint needed for a fresh
            # cycle (creates ascend, so a crash mid-loop leaves the document
            # watermark at the last created target and the next boot's
            # recompute covers the remainder), but a resumed cycle must
            # close its checkpoint once the targets have all landed.
            for when in targets:
                if await self._create_run(dagcfg, when, "catchup") is None:
                    self._look_again(dagcfg.name)
                    return
            if pending is not None:
                await self._checkpoint_catchup(dagcfg.name, "close", watermark)
            return
        # Deferred on a spawned task, like Cron._run_catch_up: the seed and
        # gap-resume paths run on the service pass, which walks every dag
        # serially and must not sleep out one dag's offset inline.
        # Checkpoint the intent before spawning the sleeper (the job twin's
        # rule, cron._evaluate_catch_up): a crash/restart mid-jitter then
        # resumes from `watermark` instead of losing the owed slots to the
        # advancing run-document ledger.
        if key not in self._replays or pending != watermark:
            # a new replay, or one whose checkpoint the store refused
            await self._checkpoint_catchup(dagcfg.name, "open", watermark)
        # After another gap, or until the store takes the current run, a pass
        # finds the same runs and more. The replay under way adds them.
        owed, found = self._replays.setdefault(key, (targets, []))
        if owed is not targets:
            owed += [when for when in targets if when not in owed]
            found[:] = targets
            return
        task = asyncio.create_task(
            self._replay_owed(dagcfg, owed, found, offset, watermark)
        )
        self._catchup_tasks.add(task)
        task.add_done_callback(self._catchup_tasks.discard)

    async def _replay_owed(
        self,
        dagcfg: Any,
        owed: list[datetime.datetime],
        found: list[datetime.datetime],
        offset: float,
        watermark: str,
    ) -> None:
        """Replay ``owed``, which a later gap can add to (:meth:`_catch_up`).

        If that fails after a later gap, what the last search has ``found``
        gets another try after the same offset. It leaves out what
        ``startingDeadlineSeconds`` or the cap rules out by then. The next
        gap or a restart resumes what is still owed after that.
        """
        try:
            while owed:
                found.clear()
                await self._replay_catch_up(dagcfg, owed, offset, watermark)
                if owed:  # the replay failed
                    owed[:] = found
        finally:
            self._replays.pop((dagcfg.name, watermark), None)

    async def _replay_catch_up(
        self,
        dagcfg: Any,
        targets: list[datetime.datetime],
        offset: float,
        watermark: str,
    ) -> None:
        """Create ``dagcfg``'s catch-up runs after its jitter offset.

        The dag twin of ``Cron._run_catch_up``'s deferred start.  The dag is
        re-read after the sleep and revalidated like the job twin: a reload
        during the offset can remove or disable the dag, drop its schedule,
        or flip ``onMissed`` to ``skip`` (the operator saying "do not
        backfill"), and cluster ownership can move, in which case the new
        owner resumes from the open checkpoint and creating here too would
        double-run the backfill.  The run documents are materialised from
        the re-read object, not the one captured when the offset was
        scheduled: a reload can equally well rewrite the task graph, and
        creating from the captured config would seed runs against a spec the
        daemon no longer has.  The missed instants still come from the
        original computation, which is correct: the schedule they were
        derived from is what was actually missed.  The cycle's checkpoint is
        closed only after the last ``_create_run`` lands; every early return
        leaves it open on purpose, so a restart (or the new owner, or a
        re-enable) resumes the still-owed slots instead of losing them.
        (A move of the store cancels this task outright, see :meth:`forget`.)
        """
        try:
            if offset > 0:
                # interruptible, like the job twin: a bare sleep would let a
                # jitter elapsing during a graceful stop create runs and
                # fork task subprocesses mid-shutdown. The early return
                # leaves the checkpoint open, so the next boot resumes the
                # owed slots.
                try:
                    await asyncio.wait_for(
                        self._cron._stop_event.wait(), timeout=offset
                    )
                except TimeoutError:
                    pass  # normal: the jitter elapsed without a shutdown
            if self._cron._stop_event.is_set():
                return
            current = self._dags().get(dagcfg.name)
            sched = current.schedule_job if current is not None else None
            if (
                current is None
                or not current.enabled
                or sched is None
                or sched.onMissed == "skip"
                or not isinstance(sched.schedule, CronTab)
            ):
                logger.info(
                    "dag %s: removed or disabled during its catch-up jitter "
                    "window; dropping the backfill",
                    dagcfg.name,
                )
                return
            if not self._cron._cluster_allows(sched):
                logger.info(
                    "dag %s: ownership moved during its catch-up jitter "
                    "window; leaving the backfill to the new owner (which "
                    "resumes from the open checkpoint)",
                    dagcfg.name,
                )
                return
            for when in targets:
                # per-iteration abort, the dag twin of the job backfill's:
                # a stop landing mid-replay stops here, and the still-owed
                # slots ride the open checkpoint to the next boot
                if self._cron._stop_event.is_set():
                    return
                if await self._create_run(current, when, "catchup") is None:
                    self._look_again(dagcfg.name)  # at the open checkpoint
                    return
                if when is targets[-1]:  # the list can grow (_catch_up)
                    await self._checkpoint_catchup(
                        dagcfg.name, "close", watermark
                    )
            targets.clear()  # none is owed any more
        except Exception:  # noqa: BLE001 - per-dag isolation, like the seed
            logger.exception(
                "dag %s: deferred catch-up replay failed", dagcfg.name
            )

    async def _durable_watermark(
        self, dagcfg: Any
    ) -> datetime.datetime | None:
        """The newest logical date the schedule has created a run for.

        Only scheduled and catch-up runs count. Each one fills a slot of
        the schedule, so the newest shows how far the scheduler has served
        it. A manual run, a backfill, and a recovery each carry a date
        their caller chose, and that date says nothing about the slots
        before it.
        """
        backend = self._backend()
        if backend is None:
            return None
        docs = await asyncio.wait_for(
            backend.list_documents(self._ns(dagcfg.name)),
            timeout=STATE_OP_TIMEOUT,
        )
        reference = _schedule_reference(docs)
        return reference[0] if reference is not None else None

    @staticmethod
    def _catchup_stream(dag_name: str) -> str:
        """The durable checkpoint stream for a dag's catch-up cycles."""
        return DAG_CATCHUP_STREAM_PREFIX + dag_name

    async def _pending_catchup_watermark(self, dag_name: str) -> str | None:
        """The watermark of an unfinished backfill cycle, if one is open.

        The dag twin of ``Cron._pending_catchup_watermark``: an ``open``
        without a following ``close`` means a previous deferred replay (here
        or on a crashed node) never completed, and catch-up should resume
        from its watermark rather than the run documents': scheduled fires
        landing after that boot advanced the derived watermark past the
        still-unreplayed slots.
        """
        backend = self._backend()
        if backend is None:
            return None
        recs = await asyncio.wait_for(
            backend.list_records(
                self._catchup_stream(dag_name), limit=1, newest_first=True
            ),
            timeout=STATE_OP_TIMEOUT,
        )
        if recs and recs[0].get("kind") == "open":
            watermark = recs[0].get("watermark")
            if isinstance(watermark, str) and watermark:
                return watermark
        return None

    async def _checkpoint_catchup(
        self, dag_name: str, kind: str, watermark: str
    ) -> None:
        """Append an ``open``/``close`` catch-up checkpoint (best-effort).

        The dag twin of ``Cron._checkpoint_catchup``, with the same
        contract: a failure to checkpoint must never block the backfill
        itself (it only costs crash-resume fidelity, which is logged), and
        the stream is at-least-once by design; a resumed cycle merely
        re-creates run documents the create-if-absent dedup already has.
        """
        backend = self._backend()
        if backend is None:
            return
        record = {
            "kind": kind,
            "watermark": watermark,
            "at": datetime.datetime.now(datetime.UTC).isoformat(),
        }
        try:
            await asyncio.wait_for(
                backend.append_record(
                    self._catchup_stream(dag_name),
                    record,
                    prune_keep=DAG_CATCHUP_STREAM_KEEP,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - checkpoint is best-effort
            logger.warning(
                "dag %s: could not checkpoint catch-up %r (%s); a restart "
                "mid-backfill may not resume it",
                dag_name,
                kind,
                ex,
            )

    async def _create_run(
        self,
        dagcfg: Any,
        logical_dt: datetime.datetime,
        kind: str,
        *,
        params: dict[str, Any] | None = None,
        triggered_by: str | None = None,
    ) -> tuple[RunRef, bool] | None:
        """Create the run for ``logical_dt``; report whether this call did.

        The flag is False when a run document already exists under the key.
        ``params`` and ``triggered_by`` are stored on a run this call
        creates (see :meth:`_create_run_doc`), and an existing run keeps
        what it has. ``None`` when there is no state backend to hold the
        run.
        """
        # Canonicalise the instant to UTC before it becomes the run key. The
        # scheduled/catch-up paths already hand in UTC-aware instants, but
        # backfill preserves whatever offset the operator's ISO range carried,
        # so 14:00Z and 09:00-05:00 (the same instant) would otherwise derive
        # different keys and defeat the create-if-absent dedup, re-running
        # every task for an instant that already executed. A naive instant is
        # read as UTC (matching the scheduled path), never shifted by local
        # time.
        if logical_dt.tzinfo is None:
            logical_dt = logical_dt.replace(tzinfo=datetime.UTC)
        else:
            logical_dt = logical_dt.astimezone(datetime.UTC)
        run_key = dag.run_key_for_logical(logical_dt.isoformat())
        created = await self._create_doc(
            dagcfg,
            run_key,
            logical_dt.isoformat(),
            kind,
            params=params,
            triggered_by=triggered_by,
        )
        if created is None:
            # no state backend: no run is written
            return None
        ref = (dagcfg.name, run_key)
        if created:
            await self._try_own(dagcfg, ref)
        return ref, created

    async def _create_doc(
        self,
        dagcfg: Any,
        run_key: str,
        logical_iso: str | None,
        kind: str,
        *,
        params: dict[str, Any] | None = None,
        triggered_by: str | None = None,
    ) -> bool | None:
        """:meth:`_create_run_doc` for a caller that asks only whether this
        call created the document.

        ``True`` when this call wrote the document and ``False`` when the
        key already held one.  ``None`` when there is no state backend to
        hold the document.
        """
        created, existing = await self._create_run_doc(
            dagcfg,
            run_key,
            logical_iso,
            kind,
            params=params,
            triggered_by=triggered_by,
        )
        if not created and existing is None:
            return None
        return created

    @staticmethod
    def _resolve_params(
        dagcfg: Any,
        supplied: Any,
        scopes: Collection[str] | None = None,
    ) -> dict[str, Any] | None:
        """The parameters a new run of ``dagcfg`` stores.

        :func:`cronstable.params.for_run` for the DAG's declaration:
        ``None`` for a DAG that declares none when nothing is supplied, and
        :class:`cronstable.params.ParamError` for values the declaration
        refuses or the caller's ``scopes`` do not allow.
        """
        return run_params.for_run(
            dagcfg.spec.params,
            supplied,
            "workflow {!r}".format(dagcfg.name),
            scopes,
        )

    async def _create_run_doc(
        self,
        dagcfg: Any,
        run_key: str,
        logical_iso: str | None,
        kind: str,
        *,
        params: dict[str, Any] | None = None,
        triggered_by: str | None = None,
    ) -> tuple[bool, dict[str, Any] | None]:
        """Create the run document if the key is free.

        The one create transform for scheduled, catch-up, backfill, and
        manual runs. Returns ``(True, None)`` when this call created the
        document, ``(False, body)`` when one already exists under the key,
        and ``(False, None)`` when no state backend answered.

        ``params`` is the run's resolved parameter map. Without it, a DAG
        that declares parameters stores its defaults, so every run of that
        DAG has the same parameter names. ``triggered_by`` is the label of
        whoever asked for the run.
        """
        run_id = os.urandom(16).hex()
        now = _now()
        spec = dagcfg.spec
        from cronstable.recovery import configuration_revision

        revision = configuration_revision(dagcfg)
        if params is None:
            params = self._resolve_params(dagcfg, None)

        def _create(current):
            if current is not None:
                return DOC_KEEP, current
            body = dag.new_run_body(
                dag=dagcfg.name,
                run_key=run_key,
                run_id=run_id,
                logical_date=logical_iso,
                kind=kind,
                now=now,
                spec=spec,
                params=None if params is None else dict(params),
            )
            body["configurationRevision"] = revision
            if triggered_by is not None:
                body["triggeredBy"] = triggered_by
            return body, True

        _stored, result = await self._mutate(dagcfg.name, run_key, _create)
        created = result is True
        if created:
            # a fresh run now lives under this key: it must not inherit a
            # stale "known terminal" marking from a GC'd predecessor (an
            # operator backfill legitimately re-creates a logical date's key).
            known = self._terminal_run_keys.get(dagcfg.name)
            if known is not None:
                known.discard(run_key)
            # same reason for list_dags' rollup cache: a re-created key must
            # not keep serving the GC'd predecessor's terminal summary.
            summaries = self._dag_summary_cache.get(dagcfg.name)
            if summaries is not None:
                summaries.pop(run_key, None)
        return created, (result if isinstance(result, dict) else None)

    # =====================================================================
    # Ownership: the per-run advance lease (the TTL lease trio, per run)
    # =====================================================================

    async def _try_own(
        self, dagcfg: Any, ref: RunRef, *, advance: bool = True
    ) -> bool:
        """Take ``ref``'s advance lease; on success reconcile + advance it.

        ``advance=False`` leaves the advance to the caller.

        A ``None`` from ``acquire_lease`` (held elsewhere, or the store could
        not answer) means "not mine": fail closed and do not advance, just
        like the cluster slot claim.
        """
        if ref in self._owned:
            return True
        backend = self._backend()
        if backend is None:
            return False
        holder = self._cron._slot_holder()
        try:
            lease = await asyncio.wait_for(
                backend.acquire_lease(
                    self._lease_name(ref), holder, DAG_LEASE_TTL
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except TimeoutError:
            return False
        if lease is None:
            return False
        self._owned[ref] = lease
        if ref not in self._locks:
            self._locks[ref] = asyncio.Lock()
        self._renewers[ref] = asyncio.ensure_future(self._renew_loop(ref))
        self._wake[ref] = _now()  # advance promptly
        self._hold_advancing(ref)  # ...but the loop must not spin meanwhile
        try:
            await self._reconcile_run(dagcfg, ref)
            if advance:
                await self.advance_one(ref)
        finally:
            self._drop_advancing(ref)
        return True

    async def _renew_loop(self, ref: RunRef) -> None:
        pace = RenewalPace()
        while (lease := self._owned.get(ref)) is not None:
            await pace.wait(lease, DAG_LEASE_TTL)
            await self._renew(ref)

    async def _renew(self, ref: RunRef) -> None:
        """Renew ``ref``'s advance lease, or let the run go if it's lost."""
        backend = self._backend()
        if backend is None and ref in self._launched:
            # An edit's backend couldn't start. The previous one keeps the
            # runs with a task here. Other nodes can take the others.
            backend = self._cron._job_api_backend
        lease = self._owned.get(ref)
        if backend is None or lease is None:
            return
        seen = None
        try:
            renewed = await asyncio.wait_for(
                backend.renew_lease(lease, DAG_LEASE_TTL),
                timeout=STATE_OP_TIMEOUT,
            )
            if renewed is None:
                # The store also refuses when it can't write the lease.
                seen = await asyncio.wait_for(
                    backend.read_lease(lease.name), timeout=STATE_OP_TIMEOUT
                )
        except Exception:  # noqa: BLE001 - unknown: the loop tries again
            return
        if self._owned.get(ref) is not lease:
            return  # renewed or let go meanwhile
        if renewed is not None:
            self._owned[ref] = renewed
            return
        if seen is None:
            # unreadable, or free again after a peer's turn. That begins
            # after our lease expires, unless the peer's clock is ahead.
            lost = lease.expires_at <= _now()
        else:
            lost = (seen.holder, seen.fence) != (lease.holder, lease.fence)
        if not lost:
            return
        # A peer can have adopted the run.
        # Stop advancing it; in-flight tasks keep running and their
        # completions RMW the doc harmlessly (the new owner's state wins).
        logger.warning(
            "dag run %s/%s: advance lease lapsed, so another node may "
            "have the run; stopping advancement here (at-least-once)",
            ref[0],
            ref[1],
        )
        self._drop_owned(ref)

    def _drop_owned(self, ref: RunRef) -> None:
        self._owned.pop(ref, None)
        self._wake.pop(ref, None)
        self._advance_again.discard(ref)
        self._empty_expansions.pop(ref, None)
        renewer = self._renewers.pop(ref, None)
        if renewer is not None and not renewer.done():
            renewer.cancel()

    async def _release(self, ref: RunRef) -> None:
        lease = self._owned.get(ref)
        self._drop_owned(ref)
        backend = self._backend()
        if lease is not None and backend is not None:
            try:
                await asyncio.wait_for(
                    backend.release_lease(lease), timeout=STATE_OP_TIMEOUT
                )
            except Exception:  # noqa: BLE001 - the TTL frees it regardless
                pass

    async def _adopt_orphans(self) -> None:
        """Adopt active runs whose owner is gone (its lease lapsed)."""
        backend = self._backend()
        if backend is None:
            return
        now = _now()
        full = now >= self._next_full_adopt
        if full:
            self._next_full_adopt = now + ADOPT_FULL_REFRESH
        if self._engine_refused:
            # a dag removed on reload is no longer scanned below.
            live = self._dags()
            self._engine_refused = {
                r for r in self._engine_refused if r[0] in live
            }
        for name, dagcfg in list(self._dags().items()):
            try:
                await self._adopt_one_dag(backend, name, dagcfg, full=full)
            except Exception:  # noqa: BLE001 - isolate per-dag failures
                logger.exception("dag %s: orphan adoption failed", name)

    async def _adopt_one_dag(
        self, backend: StateBackend, name: str, dagcfg: Any, *, full: bool
    ) -> None:
        if not full:
            try:
                keys = await asyncio.wait_for(
                    backend.list_document_keys(self._ns(name)),
                    timeout=STATE_OP_TIMEOUT,
                )
            except TimeoutError:
                return
            if keys is not None:
                # Keys-only pass: one directory listing, plus a body read for
                # only the runs not already owned here or known terminal;
                # the steady state re-reads nothing.  A key that vanished
                # from the listing (GC'd, here or on a peer) is dropped from
                # the cache by the intersection below.
                known = self._terminal_run_keys.setdefault(name, set())
                known.intersection_update(keys)
                for key in keys:
                    if key in known or (name, key) in self._owned:
                        continue
                    try:
                        body = await asyncio.wait_for(
                            backend.read_document(self._ns(name), key),
                            timeout=STATE_OP_TIMEOUT,
                        )
                    except TimeoutError:
                        return
                    if body is None:
                        continue  # deleted (or unreadable) since the listing
                    if dag.is_terminal_run(body):
                        known.add(key)
                        continue
                    if not isinstance(body.get("runKey"), str):
                        continue
                    if self._refuse_engine((name, key), body):
                        continue
                    await self._try_own(dagcfg, (name, key))
                self._prune_launched(name, known)
                if self._engine_refused:
                    self._prune_refused(name, set(keys) - known)
                return
        known = self._terminal_run_keys.setdefault(name, set())
        before = set(known)
        try:
            docs = await asyncio.wait_for(
                backend.list_documents(self._ns(name)),
                timeout=STATE_OP_TIMEOUT,
            )
        except TimeoutError:
            return
        terminal: set[str] = set()
        active: set[str] = set()
        for body in docs:
            run_key = body.get("runKey")
            if dag.is_terminal_run(body):
                if isinstance(run_key, str):
                    terminal.add(run_key)
                continue
            if not isinstance(run_key, str):
                continue
            active.add(run_key)
            ref = (name, run_key)
            if ref in self._owned:
                continue
            if self._refuse_engine(ref, body):
                continue
            await self._try_own(dagcfg, ref)
        # a full pass parsed every body: correct the cache from truth (also
        # the self-heal for the stale-terminal corner ADOPT_FULL_REFRESH
        # documents).  A run that ended since the listing stays, and
        # _on_terminal adds the ones owned here: it reports only a run that
        # isn't in the cache yet.
        known -= before - terminal
        known |= {k for k in terminal if (name, k) not in self._owned}
        self._prune_launched(name, terminal)
        self._prune_refused(name, active)

    def _refuse_engine(self, ref: RunRef, body: dict[str, Any]) -> bool:
        """Whether ``body``'s run is above this build's engine level.

        Such a run is left for a newer node: this build takes no lease on it
        and never rewrites its document.  Logged once per run.
        """
        if dag.supports_run(body):
            return False
        if ref not in self._engine_refused:
            self._engine_refused.add(ref)
            logger.warning(
                "dag run %s/%s: needs run engine level %r and this build "
                "supports level %d; leaving the run for an upgraded node",
                ref[0],
                ref[1],
                body.get("engine"),
                dag.ENGINE_LEVEL,
            )
        return True

    def _prune_refused(self, name: str, active: set[str]) -> None:
        """Forget the refused runs of ``name`` that are no longer active."""
        for ref in [
            r
            for r in self._engine_refused
            if r[0] == name and r[1] not in active
        ]:
            self._engine_refused.discard(ref)

    # =====================================================================
    # Advancing an owned run
    # =====================================================================

    def _hold_advancing(self, ref: RunRef) -> None:
        """Take ``ref``'s wake hint out of the loop's sleep index."""
        self._advance_pending[ref] = self._advance_pending.get(ref, 0) + 1

    def _drop_advancing(self, ref: RunRef) -> None:
        """Release one :meth:`_hold_advancing` hold on ``ref``."""
        left = self._advance_pending.get(ref, 0) - 1
        if left > 0:
            self._advance_pending[ref] = left
        else:
            self._advance_pending.pop(ref, None)

    async def _advance_owned(self, now: float) -> None:
        # startup continues the runs in _adopted, one after the other
        due = [
            ref
            for ref in self._owned
            if self._wake.get(ref, 0.0) <= now and ref not in self._adopted
        ]
        if not due:
            return
        # Hold the whole due batch, not one ref at a time: the walk is
        # sequential and every advance awaits the store, so each ref this pass
        # has not reached yet still carries a due wake and would keep
        # next_wake_delay pinned at 0 for the pass's whole duration.
        for ref in due:
            self._hold_advancing(ref)
        try:
            for ref in due:
                await self.advance_one(ref)
        finally:
            for ref in due:
                self._drop_advancing(ref)

    async def _advance_adopted(self, refs: list[RunRef]) -> None:
        """Advance the runs adopted at startup, one after the other.

        Side by side, runs that queue tasks in a pool would wait for one
        another's next poll and, on a slow store, for the pool's lock.  A run
        that waits for a secret file lets the next one start.  When too many
        wait, only the rest of ``refs`` waits with them.
        """
        waiting, left = self._reading_secrets, list(refs)
        self._adopted = left
        for ref in left:
            self._hold_advancing(ref)
        try:
            while left and self._may_launch():
                ref = left[0]
                task = self._spawn_advance(ref)
                while not task.done():
                    await asyncio.wait({task}, timeout=ADOPTED_TURN)
                    if ref not in waiting:
                        continue
                    if len(waiting) < ADOPTED_WAITING:
                        break
                    if self._service_task is asyncio.current_task():
                        self._service_task = None  # lets the next pass start
                        self._wake_loop()
                self._drop_advancing(left.pop(0))
        finally:
            for ref in left:
                self._drop_advancing(ref)
            left.clear()

    async def advance_one(self, ref: RunRef) -> None:
        """Advance ``ref`` once, coalescing concurrent requests.

        Completions arrive in bursts (a mapped fan-in can finish many
        instances near-simultaneously) and each spawns an advance.
        Queueing them all behind the per-ref lock would still run one
        full reconcile+claim pass per completion against the same
        document, most finding nothing left to claim.  Instead, a call
        that finds an advance already in flight latches a rerun flag and
        returns; the in-flight holder loops one more time when the flag
        was set while it worked.  A burst of any size therefore costs at
        most the pass already running plus one fresh pass that observes
        everything the burst recorded.
        """
        # get-then-insert: the single event loop runs this without an await
        # in between, and the miss path (a run's first advance) is the rare
        # one, so the held lock is reused without constructing a fresh one.
        lock = self._locks.get(ref)
        if lock is None:
            lock = self._locks[ref] = asyncio.Lock()
        if lock.locked():
            # No await between this check and the holder's own re-check
            # under the lock, so the flag cannot be missed.
            self._advance_again.add(ref)
            return
        self._hold_advancing(ref)
        try:
            async with lock:
                while True:
                    self._advance_again.discard(ref)
                    await self._advance_locked(ref)
                    if ref not in self._advance_again:
                        return
        finally:
            self._drop_advancing(ref)

    def _spawn_advance(self, ref: RunRef) -> asyncio.Task[None]:
        """Advance ``ref`` soon, off the caller's critical path.

        Used by the completion and approval paths, which must not block the
        reaper (or an HTTP handler) on the per-run lock a periodic advance may
        be holding.  The hint left behind is one poll out rather than 0.0
        ("due now"): the advance is already spawned, so the hint is
        only the backstop for the window before that task starts (and for the
        case where it never does because ``_track_state_write`` sheds writes
        under overload), whereas a due-now hint would pin
        :meth:`next_wake_delay` at 0 and spin the whole main loop until the
        advance rewrote it.
        """
        self._wake[ref] = _now() + ADVANCE_POLL_FLOOR
        task: asyncio.Task[None] = self._cron._track_state_write(
            self.advance_one(ref)
        )
        return task

    async def _advance_locked(self, ref: RunRef) -> None:
        lease = self._owned.get(ref)
        if lease is None:
            # not ours to advance (e.g. a decision/completion recorded
            # here for a run a peer owns): drop the wake hint too, or
            # next_wake_delay() would return 0.0 forever and busy-spin
            # the main loop.  The durable record itself is safe; the
            # owner picks it up via its own poll/advance wakes.
            self._wake.pop(ref, None)
            return
        dagcfg = self._dags().get(ref[0])
        if dagcfg is None:
            await self._release(ref)  # dag removed on reload
            return
        if not await self._lease_usable(ref, lease):
            # about to expire, unverifiable (store unreachable), or
            # expired-but-untaken: skip this advance and re-check shortly;
            # the renew loop re-establishes a live TTL or learns of the
            # takeover.
            self._retry_advance(ref)
            return
        try:
            await self._do_advance(dagcfg, ref)
        except asyncio.CancelledError:
            # The store moves, or the daemon stops.  If this daemon returns
            # to the store, a later pass releases the claims without a key
            # (_repair_lost_claims).
            for key in list(self._launched.get(ref, ())):
                self._settle_launch(ref, *key, unless_started=True)
            raise
        except Exception:  # noqa: BLE001 - never kill the loop
            logger.exception("dag run %s/%s: advance failed", ref[0], ref[1])
            # a due wake left in place would retry instantly every
            # loop pass against a fast-failing store; back off a bit.
            self._retry_advance(ref)

    def _retry_advance(self, ref: RunRef) -> None:
        """Advance a run again after a delay, if it is still ours.

        Without a store, it goes on as soon as there is one.
        """
        if ref in self._owned:
            self._wake[ref] = _now()
            if self._backend() is not None:
                self._wake[ref] += ADVANCE_RETRY_DELAY
            self._wake_loop()  # it can sleep for longer

    async def _lease_usable(self, ref: RunRef, lease: Lease) -> bool:
        """Whether our advance lease still plausibly gates ``ref``.

        ``ref in _owned`` alone is not enough: while the store is unreachable
        the renew loop cannot positively learn of a takeover, so a lapsed
        lease lingers in ``_owned``, and advancing on it would reconcile-fail
        the new owner's live tasks.  A lease past its ``expires_at`` is
        verified against the store's fence (the field exists for stale-holder
        detection): positively superseded -> drop ownership;
        expired-but-untaken or unverifiable -> fail closed and skip the
        advance (renewing an expired lease nobody took over is still allowed,
        so the renew loop recovers).
        """
        backend = self._backend()
        if backend is None:
            return False
        left = lease.expires_at - _now()
        if left > 0:
            # With less, a renewal has failed or is very slow. The advance
            # can outlast the lease, or a peer whose clock is ahead can have
            # taken it over.
            return left > DAG_LEASE_TTL / 3
        try:
            observed = await asyncio.wait_for(
                backend.read_lease(self._lease_name(ref)),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception:  # noqa: BLE001 - unverifiable: fail closed
            return False
        if self._owned.get(ref) is not lease:
            return False  # renewed, let go, or taken back meanwhile
        if observed is not None and (
            observed.holder != lease.holder or observed.fence != lease.fence
        ):
            logger.warning(
                "dag run %s/%s: advance lease lapsed and was taken over; "
                "dropping ownership here (at-least-once)",
                ref[0],
                ref[1],
            )
            self._drop_owned(ref)
            return False
        return False

    async def _recheck_lease(self, ref: RunRef) -> bool:
        """Whether a pass that awaited store reads may go on to claim.

        A pass reads the store to prepare a recovery run and to fetch the
        XCom values a fan-out or a ``when:`` comparison needs. The reads
        can outlast the advance lease, and a peer adopts a run whose lease
        ran out, so the pass claims only on a lease this node still holds.
        A lease that was renewed lately passes with no store read (see
        :meth:`_lease_usable`). Otherwise, unless a peer has the lease, this
        node keeps the run and advances it later (see
        :meth:`_retry_advance`).
        """
        lease = self._owned.get(ref)
        if lease is not None and await self._lease_usable(ref, lease):
            return True
        self._retry_advance(ref)
        return False

    async def _do_advance(self, dagcfg: Any, ref: RunRef) -> None:
        self._pool_waiting.discard(ref)
        if ref[1].startswith("recovery-") and not (
            await self._prepare_recovery_or_fail(ref)
            and await self._recheck_lease(ref)
        ):
            return  # the preparation failed the run, or outlasted the lease
        spec = dagcfg.spec
        now = _now()
        proc = self._cron._proc_token
        host = self._cron._state_host
        # 1. reconcile and claim in one RMW (dag.reconcile_and_plan): fail
        # any task a crash left running with a dead process (protects our
        # own live tasks by proc token), then, unless mapped tasks are
        # awaiting expansion, continue straight into propagate/claim/
        # terminalise on the same body.  In the common case this is the
        # advance's only document RMW (and on a quiescent run it keeps the
        # document without a rewrite), avoiding separate reconcile and claim
        # RMWs on every owned run's wake and after every task completion.
        transform = self._wrap(
            dag.reconcile_and_plan(
                spec, now, proc, host, _task_process_alive, self._may_launch()
            )
        )
        body, combined = await self._mutate(ref[0], ref[1], transform)
        if body is None:
            # the run document does not exist (or no backend answered):
            # nothing to advance.
            await self._release(ref)
            return
        if combined.unsupported:
            # the transform kept the document untouched: hand the run to a
            # node whose build reaches its engine level.
            self._refuse_engine(ref, body)
            await self._release(ref)
            return
        if combined.reconciled:
            logger.info(
                "dag run %s/%s: reconciled %d interrupted task(s)",
                ref[0],
                ref[1],
                combined.reconciled,
            )
        if dag.is_terminal_run(body):
            await self._on_terminal(ref, body)
            return
        run_id = str(body.get("runId"))
        result = combined.advance
        # an XCom value a when: comparison needs that the store could not
        # answer for; the task stays pending and the read is retried
        unread = False
        if combined.expansions_needed or combined.conditions_needed:
            # 2. mapped tasks await their upstream lists, or ready tasks
            # compare XCom values: pre-read them from the reconciled body
            # (outside any document lock), then run the claim RMW as the
            # second step.
            expansions = await self._read_expansions(dagcfg, ref, run_id, body)
            conditions = await self._read_conditions(dagcfg, run_id, body)
            if not await self._recheck_lease(ref):
                return  # nothing is claimed yet
            unread = any(value is None for value in conditions.values())
            now = _now()
            transform = self._wrap(
                dag.plan_and_claim(
                    spec,
                    now,
                    proc,
                    host,
                    expansions,
                    conditions,
                    self._may_launch(),
                )
            )
            claimed, result = await self._mutate(ref[0], ref[1], transform)
            if result is None:
                return
            if claimed is not None:
                body = claimed
        # register this pass's claims before anything awaits, then release
        # any own-token claim an earlier pass lost on the way back.
        self._register_launches(ref, result.launches)
        repair_owed = await self._repair_lost_claims(spec, ref, body, proc)
        # 3. launch each claimed task (subprocess), collecting the launched
        # pids to stamp in one batched RMW below; a launch that fails is
        # failed explicitly (exit 127) per task.  Each launch is independent:
        # one failing must not skip the rest of the batch (which would
        # strand them claimed-but-unlaunched).
        pid_stamps: list[tuple[str, str, int | None, int | None]] = []
        while result.launches and self._may_launch():
            intent = result.launches.pop(0)
            try:
                stamp = await self._launch_task(
                    dagcfg,
                    ref,
                    run_id,
                    intent,
                    body.get("params"),
                    body.get("logicalDate"),
                )
            except Exception:  # noqa: BLE001 - fail just this task, keep going
                logger.exception(
                    "dag run %s/%s: launching task %s failed",
                    ref[0],
                    ref[1],
                    intent.taskkey,
                )
                await self._finish_task(
                    dagcfg,
                    ref,
                    intent.taskkey,
                    intent.task_id,
                    success=False,
                    exit_code=127,
                    # the one vocabulary for a task that never started, shared
                    # with _launch_task's own cleanup path below
                    fail_reason="launch failed",
                    proc=proc,
                    attempt=intent.attempt,
                    poke=intent.poke_number if intent.is_sensor else None,
                )
            else:
                if stamp is not None:
                    pid_stamps.append(stamp)
        await self._give_back(spec, ref, result.launches)
        if pid_stamps:
            # 4. One RMW stamps every launched pid instead of paying a full
            # document parse+rewrite+fsync per subprocess on a mapped fan-out.
            # Best-effort: each task already owns its slot (proc was set at
            # claim, so reconciliation protects it even without a pid), and
            # the reaper will record its completion; a failed batch write
            # must not fail already-running tasks.
            try:
                await self._set_pids(ref, pid_stamps)
            except Exception:  # noqa: BLE001 - the pids are an optimisation
                logger.warning(
                    "dag run %s/%s: could not record pids for %d launched "
                    "task(s)",
                    ref[0],
                    ref[1],
                    len(pid_stamps),
                )
        # 5. terminal? release the lease; else schedule the next wake.
        if dag.is_terminal_run(body):
            await self._on_terminal(ref, body)
        else:
            # a non-terminal run may have just parked an approval gate; alert
            # on it once (deduped) before scheduling the next wake.
            self._notify_pending_approvals(dagcfg, ref, run_id, body)
            if result.deferred or (result.again and not unread):
                # the claim quota capped this pass (dag.MAX_CLAIMS_PER_PASS)
                # or the pass left a step for the next one (a comparison to
                # read, a fan-out to expand): re-service promptly.
                self._wake[ref] = now
            else:
                self._wake[ref] = self._compute_wake(spec, body, now)
            if repair_owed or (result.again and unread):
                # a failed release, or a comparison the store could not
                # answer for, retries on the advance-failed backoff, not on
                # the run's own (up to a minute) cadence.
                self._wake[ref] = min(
                    self._wake[ref], now + ADVANCE_RETRY_DELAY
                )
            if ref in self._pool_waiting:
                self._wake[ref] = now + 1.0

    def _may_launch(self) -> bool:
        """Whether this daemon can still watch a task that it launches.

        When a daemon stops, its reaper ends with the last running job and
        the job API closes after it.  A task launched then would lose its
        result, so it stays claimable for the daemon that runs next.
        """
        return not self._finishing and bool(
            self._cron.running_jobs or not self._cron._stop_event.is_set()
        )

    async def finish_passes(self) -> None:
        """Wait for the passes under way, which can still launch a task.

        Bounded, so a stuck store cannot hang the daemon's exit.
        """
        self._finishing = True
        try:
            async with asyncio.timeout(5):
                # A pass can start another one as it ends, and a new pass takes
                # its lock in its first turn, so one look can miss it.
                looks = 0
                while looks < 2:
                    await asyncio.sleep(0)
                    looks += 1
                    for lock in list(self._locks.values()):
                        if lock.locked():
                            async with lock:
                                looks = 0
        except TimeoutError:
            logger.warning("A dag run is still advancing; not waiting for it")
        # The stop waits for a task that one of them launched.  While it runs,
        # the next ones can launch too.
        self._finishing = not self._cron.running_jobs

    def _register_launches(
        self, ref: RunRef, launches: list[Any], started: bool = False
    ) -> None:
        if not launches:
            return
        keys = self._launched.get(ref)
        if keys is None:
            keys = self._launched[ref] = {}
        keys.update(
            ((li.taskkey, li.attempt, li.poke_number), started)
            for li in launches
        )

    def _settle_launch(
        self,
        ref: RunRef,
        taskkey: Any,
        attempt: int | None,
        poke: int | None,
        unless_started: bool = False,
    ) -> None:
        """Drop one launch's registry key once its completion is settled.

        ``unless_started`` keeps the key of an instance that has started.
        """
        keys = self._launched.get(ref)
        if keys is None:
            return
        key = (taskkey, int(attempt or 0), int(poke or 0))
        started = keys.get(key)
        if started and unless_started:
            return
        if not started and self._backend() is None:
            keys[key] = None  # the next pass with a store releases the claim
            return
        keys.pop(key, None)
        if not keys:
            del self._launched[ref]

    def _settle_completion(
        self,
        ref: RunRef,
        taskkey: Any,
        attempt: int | None,
        poke: int | None,
    ) -> None:
        """Retire a completion that is applied, fenced out or dropped: its
        queued retry, if any, and the launch key it settles go together."""
        self._pending_completions.pop((ref, taskkey), None)
        self._settle_launch(ref, taskkey, attempt, poke)

    def _drop_completion(self, ref: RunRef, taskkey: Any) -> None:
        """Drop a completion that will never be recorded (its DAG or task
        left the config, or its store is gone) without settling the launch.

        The subprocess did run here, so the registry key stays: the entry
        it left RUNNING under our token is a launch whose result was
        dropped, not a lost claim, and :meth:`_repair_lost_claims` must
        not release it to run again.  The key goes with the run
        (:meth:`_prune_launched`).  A task that never started loses its key.
        """
        pc = self._pending_completions.pop((ref, taskkey), None)
        if pc is not None:
            self._settle_launch(
                ref, taskkey, pc["attempt"], pc["poke"], unless_started=True
            )

    def _prune_launched(self, name: str, finished: set[str]) -> None:
        """Forget the launch registry of every run of ``name`` the store
        shows terminal, whichever node finished it (a run finished here
        is pruned by ``_on_terminal``)."""
        for ref in [
            r for r in self._launched if r[0] == name and r[1] in finished
        ]:
            del self._launched[ref]

    async def _repair_lost_claims(
        self, spec: DagSpec, ref: RunRef, body: dict[str, Any], proc: str
    ) -> bool:
        """Release own-token RUNNING entries that won't start here.

        Only a claim RMW built here writes our token and every intent it
        returns is registered before launch, so an entry with no launch
        registry key is a claim whose result was lost (see
        ``dag.release_lost_claims``).  ``None`` marks a claim that had no
        store for its release.  Returns True while a release is still owed: a
        failed release RMW must not abort the pass, or this pass's registered
        claims would never launch.
        """
        launched = self._launched.get(ref) or {}
        lost: list[tuple[str, str, int, int]] = []
        for taskkey, entry in body.get("tasks", {}).items():
            if entry.get("state") != dag.RUNNING or entry.get("proc") != proc:
                continue
            attempt = int(entry.get("attempt", 0))
            poke = int(entry.get("pokeCount", 0))
            if launched.get((taskkey, attempt, poke)) is None:
                lost.append((taskkey, proc, attempt, poke))
        if not lost:
            return False
        transform = self._wrap(dag.release_lost_claims(spec, lost, _now()))
        try:
            _, released = await self._mutate(ref[0], ref[1], transform)
        except Exception:  # noqa: BLE001 - retried on the next advance
            logger.warning(
                "dag run %s/%s: releasing lost claim(s) %s failed; retried "
                "on the next advance",
                ref[0],
                ref[1],
                ", ".join(taskkey for taskkey, *_ in lost),
            )
            return True
        if released:
            logger.warning(
                "dag run %s/%s: claim of task(s) %s landed but its launch "
                "was lost to a timed-out store write; released for re-claim",
                ref[0],
                ref[1],
                ", ".join(released),
            )
            self._advance_again.add(ref)
        return released is None  # there is no store

    async def _read_expansions(
        self, dagcfg: Any, ref: RunRef, run_id: str, body: dict[str, Any]
    ) -> dict[str, list[Any] | None]:
        """The list each mapped task awaiting expansion fans out over.

        The pass that reads a list with items records it, and a later pass
        retries a read the store could not answer (``None``). An empty list
        can wait many passes for the task's trigger rule (see
        :func:`dag._apply_expansion`): a parked gate alone brings a pass
        every few seconds. The upstream has succeeded, so its output is
        final, and the first definitive empty read answers for the rest of
        the wait (:attr:`_empty_expansions`). While this node owns the run,
        the wait costs one store read, and an output that maps to empty logs
        its warning once.
        """
        expansions: dict[str, list[Any] | None] = {}
        for tid, from_task, key in dag.tasks_awaiting_expansion(
            dagcfg.spec, body
        ):
            read = (run_id, from_task, key)
            if read in self._empty_expansions.get(ref, ()):
                expansions[tid] = []
                continue
            items = await self._read_xcom_list(
                run_id, dagcfg.name, from_task, key
            )
            # ownership can end during the read, and nothing drops an entry
            # added after that
            if items == [] and ref in self._owned:
                self._empty_expansions.setdefault(ref, set()).add(read)
            expansions[tid] = items
        return expansions

    async def _read_conditions(
        self, dagcfg: Any, run_id: str, body: dict[str, Any]
    ) -> dict[tuple[str, str], Any]:
        """The XCom values that ready tasks' ``when:`` comparisons read."""
        conditions: dict[tuple[str, str], Any] = {}
        for taskkey, key in dag.tasks_awaiting_conditions(dagcfg.spec, body):
            conditions[taskkey, key] = await self._read_xcom_text(
                run_id, dagcfg.name, taskkey, key
            )
        return conditions

    async def _read_xcom_text(
        self, run_id: str, dag_name: str, taskkey: str, key: str
    ) -> "str | dag.NoXcomValue | None":
        """The text an upstream published, for a ``when:`` comparison.

        Read only once the upstream is terminal, so its output is final. The
        published bytes are UTF-8 text with one trailing newline removed. A
        key the upstream **definitely** did not publish, a value over
        ``dag.MAX_CONDITION_XCOM_BYTES``, and bytes that are not UTF-8 each
        return the :class:`dag.NoXcomValue` that says so.

        A store that could not answer (a timeout, an I/O error, a record
        this build cannot read) returns ``None``, and the task stays pending
        for a later pass. The read is strict for the reason
        :meth:`_read_xcom_list` gives: the decision is recorded once, so a
        blip must never read back as "not published".
        """
        backend = self._backend()
        if backend is None:
            return None
        scope = dag.xcom_scope(dag_name, run_id)
        name = dag.xcom_name(taskkey, key)
        try:
            got = await asyncio.wait_for(
                jobstate.artifact_get(
                    backend,
                    scope,
                    name,
                    strict=True,
                    max_bytes=dag.MAX_CONDITION_XCOM_BYTES,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except TimeoutError:
            return None  # transient: retry next pass
        except jobstate.JobStateError as ex:
            if getattr(ex, "status", None) == 413:
                return dag.XCOM_TOO_LARGE  # refused before the blob loads
            # the record survives but its blob is gone (410)
            return dag.XCOM_GONE
        except Exception as ex:  # noqa: BLE001 - the store, not the xcom
            logger.warning(
                "dag %s: xcom %r from %r could not be read (%s); leaving "
                "the task that compares it pending to retry",
                dag_name,
                key,
                taskkey,
                ex,
            )
            return None
        if got is None:
            return dag.XCOM_UNPUBLISHED
        _record, data = got
        if len(data) > dag.MAX_CONDITION_XCOM_BYTES:
            return dag.XCOM_TOO_LARGE  # a record with no usable size
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            return dag.XCOM_NOT_TEXT
        # one trailing newline, as `echo value | cronstable xcom push` writes
        if text.endswith("\n"):
            text = text[:-1]
            if text.endswith("\r"):
                text = text[:-1]
        return text

    async def _read_xcom_list(
        self, run_id: str, dag_name: str, taskkey: str, key: str
    ) -> list[Any] | None:
        """The JSON list an upstream published, for a mapped task to fan out.

        Only ever read after the upstream has *succeeded*, so its output is
        final: a genuine list expands to itself; a **definitively** absent,
        non-list or unrecoverable output (including a swept blob) expands to
        the **empty list** (a mapped task with no items follows its trigger
        rule, and reads success when the rule says ready), so a
        mis-publishing upstream cannot wedge the run forever.

        A store failure that says nothing about what the upstream published
        (a timeout, an I/O error, a record this build cannot read) returns
        ``None`` instead, leaving the task unexpanded to retry on a later pass.
        The distinction is the whole point: the expansion is recorded once and
        never recomputed, so guessing "empty" on a bad instant would silently
        skip the task's entire fan-out and still report success downstream.
        Hence the strict read below; under best-effort, an unreadable record is
        skipped, and absence becomes indistinguishable from a blip.
        """
        backend = self._backend()
        if backend is None:
            return None
        scope = dag.xcom_scope(dag_name, run_id)
        name = dag.xcom_name(taskkey, key)
        try:
            # strict: an unreadable record must not read back as "never
            # published". The expansion below is recorded once and never
            # recomputed, so a best-effort read that swallowed an ESTALE/EIO
            # blip would turn one bad instant into a permanent, vacuously
            # successful empty fan-out, silently skipping the task's whole
            # work with downstream tasks seeing success. Strict turns that
            # blip back into the exception this returns None for.
            got = await asyncio.wait_for(
                jobstate.artifact_get(
                    backend,
                    scope,
                    name,
                    strict=True,
                    max_bytes=dag.MAX_MAPPED_XCOM_BYTES,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except TimeoutError:
            return None  # transient: retry next pass
        except jobstate.JobStateError as ex:
            if getattr(ex, "status", None) == 413:
                # the blob is larger than a fan-out can safely materialise
                # (an upstream with maxArtifactBytes: 0): refuse it before it
                # is loaded rather than OOM the daemon, and map to empty like
                # the other definitively-unusable-output cases below.  The
                # blob was never fetched.
                logger.warning(
                    "dag %s: xcom %r from %r is too large to fan out (%s); "
                    "mapping to an empty fan-out",
                    dag_name,
                    key,
                    taskkey,
                    ex,
                )
                return []
            # the record survives but its blob is gone (410): definitively
            # unrecoverable, so map to empty rather than retry forever.  The
            # orphan-blob sweep never deletes a blob a surviving record
            # references, so this arises only from external interference
            # (a partial restore, manual deletion).
            logger.warning(
                "dag %s: xcom %r from %r has a missing blob; mapping to an "
                "empty fan-out",
                dag_name,
                key,
                taskkey,
            )
            return []
        except Exception as ex:  # noqa: BLE001 - the store, not the xcom
            # A store that could not be read (an I/O error, a record only a
            # newer node understands) leaves the fan-out unknown, never empty:
            # stay unexpanded and retry on a later pass.
            logger.warning(
                "dag %s: xcom %r from %r could not be read (%s); leaving the "
                "task unexpanded to retry",
                dag_name,
                key,
                taskkey,
                ex,
            )
            return None
        if got is None:
            # upstream succeeded without publishing this key: no items to map.
            return []
        _record, data = got
        try:
            # parse + portability walk together (see _parse_portable_xcom);
            # a large payload takes them both to a worker thread, because a
            # multi-MB inline parse stalls dispatch, every web handler and
            # the cluster heartbeats for its whole duration.
            if len(data) >= _XCOM_PARSE_OFFLOAD_MIN:
                parsed = await asyncio.to_thread(_parse_portable_xcom, data)
            else:
                parsed = _parse_portable_xcom(data)
        except _json.UnsupportedValue as exc:
            # a value that is not fleet-portable (an int outside the 64-bit
            # window, a non-finite float, deep nesting): embedding it in the
            # run document would make _json.dumps_bytes raise on every
            # advance, wedging the run forever. Treat a mis-published
            # upstream like the not-a-list case: warn and map to empty.
            # (Ordered before ValueError: UnsupportedValue subclasses it.)
            logger.warning(
                "dag %s: xcom %r from %r contains a non-portable value "
                "(%s); mapping it to an empty fan-out",
                dag_name,
                key,
                taskkey,
                exc,
            )
            return []
        except ValueError:
            # undecodable bytes land here too: loads raises ValueError for
            # both invalid UTF-8 and invalid JSON.
            logger.warning(
                "dag %s: xcom %r from %r is not valid JSON; mapping it to an "
                "empty fan-out",
                dag_name,
                key,
                taskkey,
            )
            return []
        if isinstance(parsed, list):
            return parsed
        logger.warning(
            "dag %s: xcom %r from %r is a %s, not a list; mapping it to an "
            "empty fan-out",
            dag_name,
            key,
            taskkey,
            type(parsed).__name__,
        )
        return []

    def _compute_wake(
        self, spec: DagSpec, body: dict[str, Any], now: float
    ) -> float:
        """The soonest instant this run wants advancing again.

        The nearest due sensor poke or task retry; a short poll while a gate is
        awaiting a decision (so an approval made on a *different* node, which
        cannot advance a run it does not own, is picked up by the owner in a
        few seconds, not a full idle cycle); a longer floor otherwise (each
        task completion on the owning node also forces an advance).
        """
        soonest = now + 60.0
        for entry in body.get("tasks", {}).values():
            state = entry.get("state")
            if state == dag.RUNNING:
                if entry.get("awaitingApproval"):
                    soonest = min(soonest, now + APPROVAL_POLL_INTERVAL)
                elif entry.get("nextPokeAt") is not None:
                    # only an idle sensor's due instant is a wake candidate:
                    # with a poke in flight (proc/pid set) a stale past
                    # nextPokeAt (written before claims cleared it) would
                    # pin the loop's sleep at 0 for the poke's whole
                    # duration.  The completion itself forces the next
                    # advance.
                    if entry.get("proc") is None and entry.get("pid") is None:
                        soonest = min(soonest, float(entry["nextPokeAt"]))
            elif state == dag.UP_FOR_RETRY and entry.get("nextRetryAt"):
                soonest = min(soonest, float(entry["nextRetryAt"]))
        return soonest

    async def _on_terminal(self, ref: RunRef, body: dict[str, Any]) -> None:
        logger.info("dag run %s/%s reached a terminal state", ref[0], ref[1])
        # terminality is monotonic: remember it so the adopt scan never
        # re-reads this run's document just to rediscover it finished.
        seen = self._terminal_run_keys.setdefault(ref[0], set())
        first_time = ref[1] not in seen
        seen.add(ref[1])
        # nothing in a terminal run can be re-claimed: its launch registry
        # has no claim left to guard.
        self._launched.pop(ref, None)
        # a terminal run has no waiting gates: drop its approval-dedup entries
        # so a long-lived daemon does not accumulate them run after run.
        self._approval_notified = {
            k for k in self._approval_notified if (k[0], k[1]) != ref
        }
        # fire the notify `dag_failure` event once, only on the transition this
        # node observed (first_time), never on a re-service or a re-adopt of an
        # already-known-terminal run.
        if first_time and body.get("state") == dag.FAILED:
            self._notify_dag_failure(ref, body)
        await self._release(ref)

    def _notify_dag_failure(self, ref: RunRef, body: dict[str, Any]) -> None:
        """Fire the notify ``dag_failure`` event for a FAILED run."""
        dag_name, run_key = ref
        failed = sorted(
            tk
            for tk, entry in body.get("tasks", {}).items()
            if entry.get("state") in (dag.FAILED, dag.UPSTREAM_FAILED)
        )
        detail = ", ".join(failed) if failed else "(no task detail)"
        self._cron._dispatch_notify(
            "dag_failure",
            success=False,
            name=dag_name,
            subject=("Workflow {!r} run {} failed").format(dag_name, run_key),
            message="{} task(s) failed: {}".format(len(failed), detail),
            dag=dag_name,
            run_key=run_key,
            run_id=str(body.get("runId")),
            failed_tasks=failed,
        )

    def _notify_pending_approvals(
        self, dagcfg: Any, ref: RunRef, run_id: str, body: dict[str, Any]
    ) -> None:
        """Fire ``approval_waiting`` once per process for a waiting gate.

        ``_do_advance`` re-reads the run body every pass, so a parked gate is
        observed repeatedly; :attr:`_approval_notified` dedups to one alert per
        gate.  Best-effort and synchronous (the dispatch itself is
        fire-and-forget), so it never delays the advance.
        """
        for taskkey, entry in body.get("tasks", {}).items():
            if entry.get("state") != dag.RUNNING or not entry.get(
                "awaitingApproval"
            ):
                continue
            key = (ref[0], ref[1], taskkey)
            if key in self._approval_notified:
                continue
            self._approval_notified.add(key)
            self._cron._dispatch_notify(
                "approval_waiting",
                success=False,
                name=dagcfg.name,
                subject=(
                    "Workflow {!r} run {} is waiting for approval: {}"
                ).format(dagcfg.name, ref[1], taskkey),
                message=(
                    "Task {} is an approval gate awaiting a decision; "
                    "approve or reject it to let the run continue.".format(
                        taskkey
                    )
                ),
                dag=dagcfg.name,
                run_key=ref[1],
                run_id=run_id,
                taskkey=taskkey,
            )

    # =====================================================================
    # Launching a task instance (reuses the RunningJob/job-API machinery)
    # =====================================================================

    async def _give_back(
        self, spec: DagSpec, ref: RunRef, intents: list[Any]
    ) -> None:
        """Release claimed tasks for the daemon that runs next."""
        if not intents:
            return
        proc = self._cron._proc_token
        claims = [(i.taskkey, proc, i.attempt, i.poke_number) for i in intents]
        release = dag.release_lost_claims(spec, claims, _now())
        await self._mutate(*ref, self._wrap(release))
        for taskkey, _, attempt, poke in claims:
            self._settle_launch(ref, taskkey, attempt, poke)

    async def _launch_task(
        self,
        dagcfg: Any,
        ref: RunRef,
        run_id: str,
        intent,
        params: dict[str, Any] | None = None,
        logical_date: Any = None,
    ) -> tuple[str, str, int | None, int | None] | None:
        template = dagcfg.task_templates[intent.task_id]
        taskkey = intent.taskkey
        pool_ticket = None
        if template.pool is not None:
            from cronstable.pools import PoolError

            try:
                pool_ticket, queued = await self._cron._pools.admit_task(
                    template, ref, run_id, intent
                )
            except PoolError as ex:
                await self._finish_task(
                    dagcfg,
                    ref,
                    taskkey,
                    intent.task_id,
                    success=False,
                    exit_code=None,
                    fail_reason=str(ex),
                    proc=self._cron._proc_token,
                    attempt=intent.attempt,
                    poke=intent.poke_number if intent.is_sensor else None,
                )
                await self._cron._pools.acknowledge_task(ex)
                return None
            if pool_ticket is None:
                release = dag.release_lost_claims(
                    dagcfg.spec,
                    [
                        (
                            taskkey,
                            self._cron._proc_token,
                            intent.attempt,
                            intent.poke_number,
                        )
                    ],
                    _now(),
                )

                def defer(body):
                    updated, released = release(body)
                    if released:
                        updated["tasks"][taskkey]["queued"] = {
                            "pool": template.pool,
                            "id": queued["id"],
                            "since": queued["queuedAt"],
                            "reason": "waiting for pool capacity",
                        }
                    return updated, released

                await self._mutate(ref[0], ref[1], self._wrap(defer))
                self._settle_launch(
                    ref, taskkey, intent.attempt, intent.poke_number
                )
                self._pool_waiting.add(ref)
                return None
        try:
            token, env = await self._prepare_task_run(
                dagcfg, run_id, ref[1], intent, template, params, logical_date
            )
        except BaseException:
            await self._cron._pools.finish(
                pool_ticket, "queued", "launch interrupted"
            )
            raise
        if not self._may_launch():
            # The preparation can outlast finish_passes, and nothing would
            # watch the task then: it goes back for the daemon that runs next.
            await self._cron._pools.finish(
                pool_ticket, "queued", "launch interrupted"
            )
            await self._give_back(dagcfg.spec, ref, [intent])
            return None
        dref = _DagRef(
            dag_name=dagcfg.name,
            run_key=ref[1],
            run_id=run_id,
            task_id=intent.task_id,
            taskkey=taskkey,
            proc=self._cron._proc_token,
            attempt=intent.attempt,
            poke=intent.poke_number if intent.is_sensor else None,
        )
        running = RunningJob(
            template,
            None,
            extra_env=env,
            state_token=token,
            run_id=env.get(dag.ENV_DAG_RUN_ID),
            dag_ref=dref,
        )
        running.pool_ticket = pool_ticket
        # the codes travel with the launch: an exit code means what the
        # command that produced it was configured to mean.
        running.skip_exit_codes = dagcfg.spec.by_id[
            intent.task_id
        ].skip_exit_codes
        running.on_verifying = lambda: self.on_task_verifying(running)
        if pool_ticket is not None:
            pool_ticket.running = running
        try:
            # a mapped fan-out launches up to MAX_CLAIMS_PER_PASS instances
            # back to back: share the daemon-wide spawn gate so the burst's
            # synchronous fork/exec work interleaves with other loop work
            # (see cron._SPAWN_BURST_LIMIT).
            async with self._cron._spawn_gate:
                if pool_ticket is not None:
                    self._cron._pools.check_ticket(pool_ticket)
                await running.start()
        except asyncio.CancelledError:
            # Shutdown/restart while queued behind the spawn gate (the
            # minute-boundary burst can hold a launch back there for a
            # while): the task never started, so recording it FAILED would
            # persist a wrong terminal state and burn a retry attempt, and
            # swallowing the cancel would let the launch loop keep
            # launching the rest of the batch mid-shutdown.  Clean up the
            # run registration and re-raise, like maybe_launch_job.  The
            # claim stays RUNNING under our token; with its registry key
            # dropped, the next advance releases and re-claims it
            # (_repair_lost_claims).  A start cancelled during its limits
            # attach has killed its child (start_discarded) and is released
            # the same way.  Any other cancel after the spawn keeps the
            # key: that launch is live.
            if running.proc is None or running.start_discarded:
                await self._cron._pools.finish(
                    pool_ticket, "queued", "launch interrupted"
                )
            else:
                self._register_launches(ref, [intent], started=True)
            if token is not None and self._cron._job_api is not None:
                await self._cron._job_api.finish_run(token)
            raise
        except BaseException:  # noqa: BLE001 - mirror maybe_launch_job cleanup
            await self._cron._pools.finish(
                pool_ticket, "cancelled", "launch failed"
            )
            if token is not None and self._cron._job_api is not None:
                await self._cron._job_api.finish_run(token)
            await self._finish_task(
                dagcfg,
                ref,
                taskkey,
                intent.task_id,
                success=False,
                exit_code=127,
                fail_reason="launch failed",
                proc=dref.proc,
                attempt=dref.attempt,
                poke=dref.poke,
            )
            return None
        self._cron._add_running_instance(running)
        self._register_launches(
            ref, [intent], started=not running.start_failed
        )
        pid = running.proc.pid if running.proc is not None else None
        # the pid is not stamped here: the caller collects every launched
        # (taskkey, proc, pid, attempt) and stamps the whole batch in one
        # RMW after the launch loop (see _do_advance), instead of one full
        # document rewrite per subprocess.  Deferring it is safe because the
        # pid is only an optimisation: the task already owns its slot (proc
        # was set at claim, so reconciliation protects it even without a
        # pid), and the reaper will record its completion.
        return (taskkey, dref.proc, pid, dref.attempt)

    async def _prepare_task_run(
        self,
        dagcfg: Any,
        run_id: str,
        run_key: str,
        intent,
        template,
        params: dict[str, Any] | None = None,
        logical_date: Any = None,
    ) -> tuple[str | None, dict[str, str]]:
        """Register the task run with the loopback API; return its env.

        Mirrors ``Cron._prepare_job_api_run`` but scopes the run's default
        namespace to the DAG run's XCom scope and injects the
        ``CRONSTABLE_DAG_*``
        vars, so ``cronstable xcom`` / ``artifact`` land in the run scope.
        Secret staging (including the fromFile executor offload) lives in
        :func:`cronstable.jobapi.stage_secrets`.

        ``params`` is the run document's stored parameter map. Each entry
        becomes a ``CRONSTABLE_PARAM_*`` variable, and the loopback API
        serves the map to ``cronstable param``. ``logical_date`` is the run
        document's ``logicalDate``, exported as it is stored. A run with
        none exports the empty string.
        """
        if not isinstance(params, dict):
            params = {}
        scope = dag.xcom_scope(dagcfg.name, run_id)
        dag_env = {
            dag.ENV_DAG_NAME: dagcfg.name,
            dag.ENV_DAG_RUN_ID: run_id,
            dag.ENV_DAG_RUN_KEY: run_key,
            dag.ENV_DAG_LOGICAL_DATE: (
                logical_date if isinstance(logical_date, str) else ""
            ),
            dag.ENV_DAG_TASK: intent.task_id,
            dag.ENV_DAG_TASKKEY: intent.taskkey,
            dag.ENV_DAG_MAP_INDEX: (
                "" if intent.map_index is None else str(intent.map_index)
            ),
            dag.ENV_DAG_MAP_ITEM: (
                "" if intent.map_item is None else json.dumps(intent.map_item)
            ),
            dag.ENV_DAG_XCOM_SCOPE: scope,
        }
        dag_env.update(run_params.environment(params))
        await self._cron._job_api_ready.wait()
        api = self._cron._job_api
        if api is None or api.base_url is None:
            return None, dag_env
        from cronstable.jobapi import (
            RunContext,
            run_environment,
            stage_secrets,
        )

        ref = (dagcfg.name, run_key)
        self._reading_secrets.add(ref)
        try:
            secrets = await stage_secrets(
                template.secrets,
                "dag {} task {}".format(dagcfg.name, intent.task_id),
            )
        finally:
            self._reading_secrets.discard(ref)
        await self._cron._job_api_ready.wait()
        api = self._cron._job_api  # an edit can end or replace it meanwhile
        if api is None or api.base_url is None:
            return None, dag_env
        ctx = RunContext(
            token=os.urandom(32).hex(),
            run_id=os.urandom(16).hex(),
            job_name=template.name,
            attempt=intent.attempt,
            scheduled_at=None,
            host=self._cron._state_host,
            default_scope=scope,
            allowed_scopes=set(template.stateAllowedScopes),
            secrets=secrets,
            params=params,
        )
        api.register_run(ctx)
        env = run_environment(ctx, api.base_url, api.cacert)
        env.update(dag_env)
        return ctx.token, env

    async def _set_pids(
        self,
        ref: RunRef,
        stamps: list[tuple[str, str, int | None, int | None]],
    ) -> None:
        """Record a whole launch loop's pids in one batched RMW.

        ``stamps`` carries ``(taskkey, proc, pid, attempt)`` per launched
        instance; :func:`dag.set_task_pids` applies each under the same
        per-entry proc-token/attempt fence as :func:`dag.set_task_pid`, so
        batching only removes RMWs, never a fence.
        """
        transform = self._wrap(dag.set_task_pids(stamps, _now()))
        await self._mutate(ref[0], ref[1], transform)

    # =====================================================================
    # Completion (called by the reaper via cron._handle_finished_job)
    # =====================================================================

    async def on_task_verifying(self, running: RunningJob) -> None:
        dref = running.dag_ref
        assert dref is not None

        def update(body):
            entry = (body or {}).get("tasks", {}).get(dref.taskkey, {})
            if (
                entry.get("state") != "running"
                or entry.get("proc") != dref.proc
                or entry.get("attempt") != dref.attempt
                or entry.get("pokeCount") != dref.poke
            ):
                return DOC_KEEP, None
            entry["verification"] = {"outcome": "running"}
            body["updatedAt"] = _now()
            return body, None

        await self._mutate(dref.dag_name, dref.run_key, update)

    async def on_task_finished(self, running: RunningJob) -> None:
        dref = running.dag_ref
        assert dref is not None  # only called for a DAG-task RunningJob
        ref = (dref.dag_name, dref.run_key)
        if dref.dag_name not in self._dags():
            # dag removed mid-run; the doc is orphaned, GC handles it.  The
            # completion is dropped; its launch key stays (it did run).
            self._drop_completion(ref, dref.taskkey)
            return
        success = running.fail_reason is None
        # sampled usage (monitorResources) and the caps record
        # (resourceLimits) ride the completion into the dag_run document,
        # serialised here so dag.py stays data-only.
        usage = running.resource_usage
        caps = getattr(running, "limits_record", None)
        # Buffer, don't record: the reaper hands over each finished task one at
        # a time, and flush_completions (invoked once it has drained the whole
        # batch) folds a run's completions into a single RMW. Recording here
        # would require one full-document write+fsync per task.
        buffer = self._completion_buffer.get(ref)
        if buffer is None:
            buffer = self._completion_buffer[ref] = []
        buffer.append(
            {
                "taskkey": dref.taskkey,
                "taskId": dref.task_id,
                "success": success,
                "skipped": running.skipped,
                "exitCode": running.retcode,
                "failReason": running.fail_reason,
                "proc": dref.proc,
                "attempt": dref.attempt,
                "poke": dref.poke,
                "resources": usage.to_dict() if usage is not None else None,
                "verification": running.verification,
                "limits": caps.to_dict() if caps is not None else None,
            }
        )

    async def flush_completions(self) -> None:
        """Record every buffered task completion, one batched RMW per run.

        Called by the reaper after it has handled a whole batch of finished
        jobs (see ``Cron._run``'s reaper loop).  A mapped fan-out whose N
        instances finish together is recorded in one full-document
        read-modify-write + fsync per run instead of N, and the run gets a
        single graph advance rather than one per task.  Robust by
        construction: a run whose flush raises has its whole batch re-queued
        for retry, never dropped, and one run's failure never affects another.
        """
        if not self._completion_buffer:
            return
        buffered = self._completion_buffer
        self._completion_buffer = {}
        for ref, entries in buffered.items():
            try:
                await self._flush_run_completions(ref, entries)
            except Exception:  # noqa: BLE001 - never lose a completion
                # An unrecorded completion leaves its entry RUNNING forever
                # (trusted by reconciliation while this daemon lives); queue
                # the whole batch for retry rather than dropping it. A
                # removed-task entry self-drops on the retry (see
                # _finish_task), so queueing unconditionally is safe.
                logger.exception(
                    "dag run %s/%s: flushing task completions failed; "
                    "re-queued for retry",
                    ref[0],
                    ref[1],
                )
                self._requeue_entries(ref, entries)

    async def _flush_run_completions(
        self, ref: RunRef, entries: list[dict[str, Any]]
    ) -> None:
        dagcfg = self._dags().get(ref[0])
        if dagcfg is None:
            # dag removed on reload: drop these completions (and any queued
            # retry of them), exactly as _finish_task drops a removed task's.
            for entry in entries:
                self._drop_completion(ref, entry["taskkey"])
            return
        marks: list[dict[str, Any]] = []
        live: list[dict[str, Any]] = []
        for entry in entries:
            task = dagcfg.spec.by_id.get(entry["taskId"])
            if task is None:
                # the task was removed from the DAG (a config reload) while its
                # instance was running: drop the stale completion (and a queued
                # retry of it, which would otherwise re-run forever).
                self._drop_completion(ref, entry["taskkey"])
                continue
            jitter = (
                _jitter(task.poke_jitter) if task.type == dag.SENSOR else 0.0
            )
            marks.append(
                {
                    "taskkey": entry["taskkey"],
                    "success": entry["success"],
                    "skipped": entry.get("skipped", False),
                    "exit_code": entry["exitCode"],
                    "fail_reason": entry["failReason"],
                    "task": task,
                    "jitter": jitter,
                    "expected_proc": entry["proc"],
                    "expected_attempt": entry["attempt"],
                    "expected_poke": entry["poke"],
                    "resources": entry.get("resources"),
                    "verification": entry.get("verification"),
                    "limits": entry.get("limits"),
                }
            )
            live.append(entry)
        if not marks:
            return  # every entry was a removed task: nothing to record/advance
        if self._backend() is None:
            # no store to record into (an edit's backend couldn't start):
            # queue the batch for retry instead of settling it against
            # nothing, which would drop it and its launch keys
            self._requeue_entries(ref, live)
            return
        transform = self._wrap(dag.mark_tasks_finished(marks, _now()))
        try:
            _, applied = await self._mutate(ref[0], ref[1], transform)
        except Exception:  # noqa: BLE001 - one failed RMW must not wedge the run
            # Unlike a pid write, a lost completion is not best-effort:
            # unrecorded, the entry stays RUNNING under our proc token, which
            # reconciliation trusts forever while this daemon lives (and the
            # lease keeps peers out). So every entry in the batch is queued for
            # retry, not just one.
            self._requeue_entries(ref, live)
        else:
            applied_set = set(applied or [])
            for entry in live:
                # settled (applied, or fenced out as a duplicate/superseded/
                # stale-poke completion): a queued copy must not retry forever.
                self._settle_completion(
                    ref, entry["taskkey"], entry["attempt"], entry["poke"]
                )
                if entry["taskkey"] not in applied_set:
                    logger.debug(
                        "dag run %s/%s: task %s completion dropped as "
                        "stale/duplicate by the fence",
                        ref[0],
                        ref[1],
                        entry["taskkey"],
                    )
        # one fresh advance for the whole batch, off the reaper's critical path
        # (a concurrent periodic advance may hold the per-run lock).
        self._spawn_advance(ref)

    async def _finish_task(
        self,
        dagcfg: Any,
        ref: RunRef,
        taskkey: str,
        task_id: str,
        *,
        success: bool,
        exit_code: int | None,
        fail_reason: str | None,
        proc: str | None = None,
        attempt: int | None = None,
        poke: int | None = None,
        resources: dict[str, Any] | None = None,
        skipped: bool = False,
    ) -> None:
        task = dagcfg.spec.by_id.get(task_id)
        if task is None:
            # the task was removed from the DAG (a config reload) while its
            # instance was running: drop the stale completion (including a
            # queued retry of it, which would otherwise re-run forever).
            self._drop_completion(ref, taskkey)
            return
        jitter = _jitter(task.poke_jitter) if task.type == dag.SENSOR else 0.0
        transform = self._wrap(
            dag.mark_task_finished(
                taskkey,
                success=success,
                exit_code=exit_code,
                fail_reason=fail_reason,
                now=_now(),
                task=task,
                jitter=jitter,
                expected_proc=proc,
                expected_attempt=attempt,
                expected_poke=poke,
                resources=resources,
                skipped=skipped,
            )
        )
        try:
            _, applied = await self._mutate(ref[0], ref[1], transform)
        except Exception:  # noqa: BLE001 - one failed RMW must not wedge
            # the run: unrecorded, the entry stays RUNNING under our proc
            # token, which reconciliation trusts forever while this daemon
            # lives (and the lease keeps peers out), so queue the
            # completion for retry on later service passes.
            self._queue_completion(
                ref,
                taskkey,
                task_id,
                success=success,
                exit_code=exit_code,
                fail_reason=fail_reason,
                proc=proc,
                attempt=attempt,
                poke=poke,
                resources=resources,
                skipped=skipped,
            )
        else:
            # fenced out (a duplicate, a superseded attempt, or a stale poke's
            # queued retry) or applied: either way this completion is settled,
            # so a queued copy must not retry forever.
            self._settle_completion(ref, taskkey, attempt, poke)
            if not applied:
                logger.debug(
                    "dag run %s/%s: task %s completion dropped as "
                    "stale/duplicate by the fence",
                    ref[0],
                    ref[1],
                    taskkey,
                )
        # trigger a fresh advance without blocking the reaper on the per-run
        # lock (a concurrent periodic advance may hold it).
        self._spawn_advance(ref)

    def _requeue_entries(
        self, ref: RunRef, entries: list[dict[str, Any]]
    ) -> None:
        """Queue buffered completion entries (buffer-key dicts) for retry."""
        for entry in entries:
            self._queue_completion(
                ref,
                entry["taskkey"],
                entry["taskId"],
                success=entry["success"],
                exit_code=entry["exitCode"],
                fail_reason=entry["failReason"],
                proc=entry["proc"],
                attempt=entry["attempt"],
                poke=entry["poke"],
                resources=entry.get("resources"),
                skipped=entry.get("skipped", False),
            )

    def _queue_completion(
        self,
        ref: RunRef,
        taskkey: str,
        task_id: str,
        *,
        success: bool,
        exit_code: int | None,
        fail_reason: str | None,
        proc: str | None,
        attempt: int | None,
        poke: int | None,
        resources: dict[str, Any] | None = None,
        skipped: bool = False,
    ) -> None:
        key = (ref, taskkey)
        prior = self._pending_completions.get(key)
        delay = COMPLETION_RETRY_DELAY
        if prior is not None:
            delay = min(prior["delay"] * 2.0, COMPLETION_RETRY_MAX_DELAY)
        self._pending_completions[key] = {
            "ref": ref,
            "taskkey": taskkey,
            "taskId": task_id,
            "success": success,
            "skipped": skipped,
            "exitCode": exit_code,
            "failReason": fail_reason,
            "proc": proc,
            "attempt": attempt,
            "poke": poke,
            "resources": resources,
            "delay": delay,
            "nextTryAt": _now() + delay,
        }
        logger.warning(
            "dag run %s/%s: recording task %s completion failed; retrying "
            "in %.0fs",
            ref[0],
            ref[1],
            taskkey,
            delay,
        )

    async def _retry_completions(self, now: float) -> None:
        """Re-attempt completion records an earlier store hiccup dropped.

        ``mark_task_finished`` is fenced and idempotent (a duplicate or
        superseded apply is a no-op), so re-running the whole transform is
        safe even when the failed mutate partially landed: a sensor
        completion that landed despite the timeout bumped ``pokeCount``, so
        the queued copy fails the poke fence and is dropped instead of being
        applied to a later in-flight poke (proc/attempt alone cannot tell
        pokes apart).  A settled entry (applied or fenced out as stale) pops
        the queue entry; another failure re-queues it with a bounded backoff.
        """
        for key in list(self._pending_completions):
            if self._backend() is None:
                return  # nothing to record into; the queue keeps its entries
            pc = self._pending_completions.get(key)
            if pc is None or pc["nextTryAt"] > now:
                continue
            ref = pc["ref"]
            dagcfg = self._dags().get(ref[0])
            if dagcfg is None:
                # dag removed on reload: the stale completion is dropped,
                # like on_task_finished drops it.
                self._drop_completion(ref, pc["taskkey"])
                continue
            await self._finish_task(
                dagcfg,
                ref,
                pc["taskkey"],
                pc["taskId"],
                success=pc["success"],
                exit_code=pc["exitCode"],
                fail_reason=pc["failReason"],
                proc=pc["proc"],
                attempt=pc["attempt"],
                poke=pc["poke"],
                resources=pc.get("resources"),
                skipped=pc.get("skipped", False),
            )

    # =====================================================================
    # Crash reconciliation
    # =====================================================================

    async def reconcile_on_boot(self) -> None:
        """Adopt and reconcile this node's active runs after a restart.

        Called from rehydration (after the job reconciler).  Lists every dag's
        active runs and tries to take each one's lease; a run still owned by a
        live peer stays with it, one whose owner is gone is adopted here and
        its interrupted tasks reconciled from durable state, the DAG analogue
        of ``Cron._reconcile_inflight``.
        """
        backend = self._backend()
        if backend is None or not self.has_dags():
            return
        if self._service_task is not None or self._adopted:
            # An edit kept the store, and this node still has its runs. The
            # next pass takes back those that it let go without a backend,
            # and those whose lease ran out meanwhile, unless another node
            # has them. A run with a task here can't wait for that. Its old
            # lease is renewed at once, like one that is about to run out.
            for ref, lease in sorted(
                self._owned.items(), key=lambda item: item[1].expires_at
            ):
                left = lease.expires_at - _now()
                if left <= 0 and ref not in self._launched:
                    self._drop_owned(ref)
                elif left < DAG_LEASE_TTL / 2:
                    self._cron._track_state_write(self._renew(ref))
            self._next_sched_check = self._next_adopt = 0.0
            return
        adopted: list[RunRef] = []
        # A run that waits for a secret file holds up only runs after it.
        for name, dagcfg in sorted(
            self._dags().items(), key=lambda item: _reads_secret_file(item[1])
        ):
            try:
                docs = await asyncio.wait_for(
                    backend.list_documents(self._ns(name)),
                    timeout=STATE_OP_TIMEOUT,
                )
            except TimeoutError:
                logger.warning(
                    "dag %s: boot reconciliation timed out reading runs", name
                )
                continue
            except Exception as ex:  # noqa: BLE001 - degrade, never crash
                logger.warning(
                    "dag %s: boot reconciliation could not read runs "
                    "(continuing with the remaining dags): %s",
                    name,
                    ex,
                )
                continue
            for body in docs:
                if dag.is_terminal_run(body):
                    continue
                run_key = body.get("runKey")
                if not isinstance(run_key, str):
                    continue
                ref = (name, run_key)
                if self._refuse_engine(ref, body):
                    continue
                try:
                    if await self._try_own(dagcfg, ref, advance=False):
                        adopted.append(ref)
                except Exception as ex:  # noqa: BLE001 - degrade, never crash
                    # One stalled or strict-unreadable run document must not
                    # abort boot reconciliation: this loop runs inside the
                    # state-rehydration tail, and an escaping raise would skip
                    # every remaining run and the last-run scan after
                    # it, for the life of the backend generation (the
                    # rehydrated latch is already set, so no later pass
                    # retries). The run stays unowned here; the next service
                    # pass retries owning it.
                    logger.warning(
                        "dag %s: boot reconciliation of run %s failed "
                        "(continuing with the remaining runs): %s",
                        name,
                        run_key,
                        ex,
                    )
        # In the background, because the daemon starts nothing else until this
        # returns, and a launch can wait on a secret file.
        if adopted:
            walk = self._cron._track_state_write(
                self._advance_adopted(adopted)
            )
            self._catchup_tasks.add(walk)
            walk.add_done_callback(self._catchup_tasks.discard)
            if self._cron.pool_config:
                # counts as a service pass, so new runs enter the pools later
                self._service_task = walk
                walk.add_done_callback(self._wake_loop)

    async def _reconcile_run(
        self, dagcfg: Any, ref: RunRef
    ) -> dict[str, Any] | None:
        """Fail tasks a crash left running; return the observed document.

        The RMW already read the run document under its lock (and
        ``mutate_document`` hands the current body back even on a kept
        document), so the caller reuses the returned body instead of
        paying a second full read of the same document right after.
        ``None`` when the document does not exist (or no backend).
        """
        transform = self._wrap(
            dag.reconcile_crashed(
                dagcfg.spec,
                _now(),
                self._cron._proc_token,
                self._cron._state_host,
                _task_process_alive,
            )
        )
        stored, changed = await self._mutate(ref[0], ref[1], transform)
        if changed:
            logger.info(
                "dag run %s/%s: reconciled %d interrupted task(s)",
                ref[0],
                ref[1],
                changed,
            )
        return stored

    # =====================================================================
    # Control-API surface: approvals, introspection, manual trigger, backfill
    # =====================================================================

    async def approve(
        self,
        dag_name: str,
        run_key: str,
        taskkey: str,
        *,
        approved: bool,
        by: str,
    ) -> dict[str, Any]:
        """Record an approval-gate decision, then advance the run."""
        dagcfg = self._dags().get(dag_name)
        if dagcfg is None:
            return {"ok": False, "reason": ("workflow not found")}
        task_id = taskkey.split("#", 1)[0]
        task = dagcfg.spec.by_id.get(task_id)
        on_reject = task.on_reject if task is not None else dag.FAILED
        transform = self._wrap(
            dag.apply_approval(
                taskkey,
                approved=approved,
                by=by,
                now=_now(),
                on_reject=on_reject,
            )
        )
        _stored, result = await self._mutate(dag_name, run_key, transform)
        if result and result.get("ok"):
            self._spawn_advance((dag_name, run_key))
        return result or {"ok": False, "reason": "no such run"}

    def _recovery_backend(self, name: str, absent: str) -> StateBackend:
        """The state backend for a recovery request about workflow ``name``.

        Without one the request is unavailable.  A daemon that has neither
        the workflow nor a ``state`` section has no store to wait for, and
        the request fails as ``absent``.
        """
        from cronstable import recovery

        backend = self._backend()
        if backend is not None:
            return backend
        if name not in self._dags() and not self._cron._state_configured:
            raise recovery.RecoveryError(absent)
        raise recovery.RecoveryUnavailable()

    async def _recovery_read(self, name: str, read: Awaitable[Any]) -> Any:
        """Await ``read``, a strict read for a recovery of workflow ``name``.

        A recovery plans from the runs that the store holds, so it reads
        them strictly: a document that cannot be read raises, after a
        warning that names it.
        """
        try:
            return await asyncio.wait_for(read, STATE_OP_TIMEOUT)
        except _DocumentUnreadable as ex:
            logger.warning(
                "dag %s: recovery is unavailable while a document cannot "
                "be read: %s",
                name,
                ex,
            )
            raise

    async def recovery_plan(self, name, run_key, *, mode="failed", tasks=()):
        from cronstable import recovery

        backend = self._recovery_backend(name, "workflow run not found")
        config = self._dags().get(name)
        if config is None:
            # a workflow that the configuration lacks has no run to recover
            raise recovery.RecoveryError("workflow run not found")
        source = await self._recovery_read(
            name, backend.read_document(self._ns(name), run_key, strict=True)
        )
        if source is None:
            raise recovery.RecoveryError("workflow run not found")
        # The cap counts artifact names.  A scope's stream can hold more
        # records than names (see append_record's ``prune_latest_by``), so
        # the listing takes the newest record of each name and stops at
        # the first name over the cap.
        records = await asyncio.wait_for(
            backend.newest_records_by(
                jobstate.ARTIFACT_STREAM_PREFIX
                + dag.xcom_scope(name, source["runId"]),
                "name",
                strict=True,
                max_values=RECOVERY_MAX_ARTIFACTS + 1,
            ),
            STATE_OP_TIMEOUT,
        )
        if len(records) > RECOVERY_MAX_ARTIFACTS:
            raise recovery.RecoveryError(
                "recovery supports at most {} artifacts".format(
                    RECOVERY_MAX_ARTIFACTS
                )
            )
        plan = recovery.plan(
            config,
            source,
            mode=mode,
            tasks=tasks,
            artifacts=sorted(records, key=lambda record: record["name"]),
        )
        return plan, source

    async def recover(
        self,
        name,
        run_key,
        *,
        mode="failed",
        tasks=(),
        plan_token=None,
        allow_config_change=False,
        scopes=None,
    ):
        from cronstable import recovery

        if plan_token is None:
            plan, _ = await self.recovery_plan(
                name, run_key, mode=mode, tasks=tasks
            )
            return {"dryRun": True, **plan}
        backend = self._recovery_backend(name, "workflow run not found")
        accepted_key = "recovery-" + plan_token
        accepted = await self._recovery_read(
            name,
            backend.read_document(self._ns(name), accepted_key, strict=True),
        )
        if accepted is not None:
            detail = accepted.get("recovery") or {}
            if (
                detail.get("sourceRunKey") != run_key
                or detail.get("mode") != mode
                or detail.get("requestedTasks") != sorted(tasks)
            ):
                raise recovery.RecoveryError(
                    "selection differs from the accepted preview"
                )
            config = self._dags().get(name)
            if config is not None and not self._refuse_engine(
                (name, accepted_key), accepted
            ):
                await self._try_own(config, (name, accepted_key))
            return {
                **{
                    k: v
                    for k, v in detail.items()
                    if k not in ("status", "error")
                },
                "dryRun": False,
                "runKey": accepted_key,
                "created": False,
            }
        holder = self._cron._proc_token + ":recovery:" + os.urandom(12).hex()
        lease = await asyncio.wait_for(
            backend.acquire_lease(
                self._lease_name((name, run_key)), holder, 60
            ),
            STATE_OP_TIMEOUT,
        )
        if lease is None:
            raise recovery.RecoveryError("source run is busy; retry shortly")
        try:
            plan, source = await self.recovery_plan(
                name, run_key, mode=mode, tasks=tasks
            )
            if plan_token != plan["planToken"]:
                raise recovery.RecoveryError(
                    "recovery preview is stale; preview again"
                )
            if plan["configurationChanged"] and not allow_config_change:
                raise recovery.RecoveryError(
                    "configuration differs; acknowledge the current "
                    "revision to recover"
                )
            config = self._dags()[name]
            # reusing the source run's values is choosing them
            run_params.check_reuse(
                config.spec.params, plan.get("params", {}), scopes
            )
            for record in plan["artifacts"]:
                if not await asyncio.wait_for(
                    backend.blob_exists(record["sha256"], record["size"]),
                    STATE_OP_TIMEOUT,
                ):
                    raise recovery.RecoveryError(
                        "recovery artifact is missing: " + record["name"]
                    )
            body = recovery.new_run(config, source, plan, _now())
            key = body["runKey"]

            def create(current):
                if current is not None:
                    return DOC_KEEP, False
                return body, True

            try:
                _, created = await self._mutate(name, key, create)
            except (TimeoutError, asyncio.CancelledError):
                # the abandoned create can still land
                lease = None
                raise
            if created:
                # as in _create_run_doc: the key can have held a run before
                self._terminal_run_keys.get(name, set()).discard(key)
                self._dag_summary_cache.get(name, {}).pop(key, None)
        finally:
            if lease is not None:
                await asyncio.wait_for(
                    backend.release_lease(lease), STATE_OP_TIMEOUT
                )
        await self._try_own(config, (name, key))
        return {
            "dryRun": False,
            "runKey": key,
            "created": bool(created),
            **plan,
        }

    async def recover_range(
        self,
        name,
        start_iso,
        end_iso,
        *,
        plan_token=None,
        allow_config_change=False,
        scopes=None,
    ):
        from cronstable import recovery

        backend = self._recovery_backend(name, "workflow not found")
        config = self._dags().get(name)
        start, end = _parse_iso(start_iso), _parse_iso(end_iso)
        if config is None:
            raise recovery.RecoveryError("workflow not found")
        if start is None or end is None or end < start:
            raise recovery.RecoveryError("invalid recovery date range")
        ns = "recoverybatch/" + name
        request = {"from": start.isoformat(), "to": end.isoformat()}
        existing = None
        if plan_token is not None:
            existing = await self._recovery_read(
                name, backend.read_document(ns, plan_token, strict=True)
            )
        if existing is not None:
            if existing["request"] != request:
                raise recovery.RecoveryError(
                    "date range differs from the preview"
                )
            plans = existing["plans"]
            token = plan_token
        else:
            docs = await self._recovery_read(
                name, backend.list_documents(self._ns(name), strict=True)
            )
            latest = {}
            for body in docs:
                logical = _parse_iso(body.get("logicalDate") or "")
                if logical is None or not start <= logical <= end:
                    continue
                previous = latest.get(logical)
                if (
                    previous is None
                    or body["createdAt"] > previous["createdAt"]
                ):
                    latest[logical] = body
            failed = [
                body
                for _, body in sorted(latest.items())
                if body["state"] == dag.FAILED
            ]
            if len(failed) > 100:
                raise recovery.RecoveryError(
                    "select at most 100 failed dates per recovery"
                )
            plans = []
            for body in failed:
                plan, _ = await self.recovery_plan(name, body["runKey"])
                plans.append(plan)
            token = recovery.digest({"request": request, "plans": plans})
            if plan_token is not None and token != plan_token:
                raise recovery.RecoveryError(
                    "recovery preview is stale; preview again"
                )
        if plan_token is None:
            return {
                "dryRun": True,
                "planToken": token,
                "plans": plans,
                "dates": len(plans),
                **request,
            }
        if (
            any(p["configurationChanged"] for p in plans)
            and not allow_config_change
        ):
            raise recovery.RecoveryError(
                "configuration differs; acknowledge the current revision"
            )
        # Check every date before the first run starts, so a refused
        # request starts none and records no incomplete batch to hold its
        # source runs back from retention. recover() checks each date
        # again as it creates the run.
        for plan in plans:
            run_params.check_reuse(
                config.spec.params, plan.get("params", {}), scopes
            )

        def create(current):
            if current is not None:
                return DOC_KEEP, current
            body = {
                "request": request,
                "plans": plans,
                "results": {},
                "createdAt": _now(),
                "expiresAt": _now() + RECOVERY_BATCH_TTL,
                "planToken": token,
                "complete": not plans,
            }
            return body, body

        # a batch that exists holds its sources without their leases
        batch = await self._write_recovery_batch(
            backend, name, token, create, plans if existing is None else []
        )
        for plan in plans:
            source = plan["sourceRunKey"]
            if source in batch["results"]:
                continue
            result = await self.recover(
                name,
                source,
                plan_token=plan["planToken"],
                allow_config_change=allow_config_change,
                scopes=scopes,
            )

            def record(current, source=source, run_key=result["runKey"]):
                current["results"][source] = run_key
                current["complete"] = len(current["results"]) == len(
                    current["plans"]
                )
                return current, current

            _, batch = await asyncio.wait_for(
                backend.mutate_document(ns, token, record), STATE_OP_TIMEOUT
            )
        return {
            "dryRun": False,
            "planToken": token,
            "dates": len(plans),
            "runs": list(batch["results"].values()),
            "complete": True,
        }

    async def _write_recovery_batch(
        self,
        backend: StateBackend,
        name: str,
        token: str,
        create: Callable[[dict[str, Any] | None], tuple[Any, dict[str, Any]]],
        plans: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """Apply ``create`` to recovery batch ``token`` and return the batch.

        Run retention deletes a run under its lease after one read of the
        recovery batches (see _delete_run_batch).  A new batch is therefore
        written under the lease of the source run of each of ``plans``,
        after a listing under those leases shows each source to be the run
        that was planned.  The write starts only within half the lease TTL
        of the first acquire.  recover() takes the same leases, so this
        releases them before it returns.  A write that ends in a timeout
        or a cancellation can still land, so its leases stay until their
        TTL.
        """
        from cronstable import recovery

        holder = self._cron._proc_token + ":recovery:" + os.urandom(12).hex()
        leases: list[Lease] = []
        try:
            if plans:
                started = time.monotonic()
                for plan in plans:
                    lease = await asyncio.wait_for(
                        backend.acquire_lease(
                            self._lease_name((name, plan["sourceRunKey"])),
                            holder,
                            RECOVERY_SOURCE_LEASE_TTL,
                        ),
                        STATE_OP_TIMEOUT,
                    )
                    if lease is None:
                        raise recovery.RecoveryError(
                            "source run is busy; retry shortly"
                        )
                    leases.append(lease)
                stored = {
                    body["runKey"]: body.get("runId")
                    for body in await self._recovery_read(
                        name,
                        backend.list_documents(self._ns(name), strict=True),
                    )
                    if isinstance(body.get("runKey"), str)
                }
                if any(
                    stored.get(plan["sourceRunKey"]) != plan["sourceRunId"]
                    for plan in plans
                ):
                    raise recovery.RecoveryError(
                        "recovery preview is stale; preview again"
                    )
                if time.monotonic() - started >= RECOVERY_SOURCE_LEASE_TTL / 2:
                    raise recovery.RecoveryError(
                        "leasing the source runs took too long; retry or "
                        "select fewer dates"
                    )
            try:
                _, batch = await asyncio.wait_for(
                    backend.mutate_document(
                        "recoverybatch/" + name, token, create
                    ),
                    STATE_OP_TIMEOUT,
                )
            except (TimeoutError, asyncio.CancelledError):
                # the abandoned write can still land
                leases.clear()
                raise
        finally:
            await asyncio.gather(
                *(
                    asyncio.wait_for(
                        backend.release_lease(lease), STATE_OP_TIMEOUT
                    )
                    for lease in leases
                ),
                return_exceptions=True,
            )
        return batch

    async def _prepare_recovery_or_fail(self, ref: RunRef) -> bool:
        from cronstable.recovery import RecoveryError

        try:
            await self._prepare_recovery(ref)
        except RecoveryError as ex:
            reason = str(ex)

            def preparation_failed(body):
                if body is None:
                    return DOC_KEEP, None
                now = _now()
                body["recovery"].update(status="failed", error=reason)
                body.update(state=dag.FAILED, updatedAt=now)
                for entry in body["tasks"].values():
                    if entry["state"] not in dag.TERMINAL_STATES | {
                        dag.EXPANDED
                    }:
                        entry.update(
                            state=dag.FAILED, failReason=reason, finishedAt=now
                        )
                return body, None

            await self._mutate(*ref, preparation_failed)
            await self._release(ref)
            return False
        return True

    async def _prepare_recovery(self, ref):
        from cronstable.recovery import RecoveryError, configuration_revision

        backend = self._backend()
        body = None
        if backend is not None:
            # strict: only a run that the store lacks has disappeared
            body = await asyncio.wait_for(
                backend.read_document(self._ns(ref[0]), ref[1], strict=True),
                STATE_OP_TIMEOUT,
            )
        if body is None:
            raise RecoveryError("recovery run disappeared")
        detail = body.get("recovery") or {}
        if detail.get("status") != "preparing":
            return
        if not dag.supports_run(body):
            # the advance's own transform reports the run and releases it.
            return
        config = self._dags()[ref[0]]
        if configuration_revision(config) != body.get("configurationRevision"):
            raise RecoveryError(
                "recovery configuration changed before preparation"
            )
        backend = self._backend()
        if backend is None:
            raise RecoveryError("state is unavailable")
        scope = dag.xcom_scope(ref[0], body["runId"])
        for record in detail["artifacts"]:
            present = await asyncio.wait_for(
                backend.blob_exists(record["sha256"], record["size"]),
                STATE_OP_TIMEOUT,
            )
            if not present:
                raise RecoveryError(
                    "recovery artifact is missing: " + record["name"]
                )
            await asyncio.wait_for(
                backend.append_record(
                    jobstate.ARTIFACT_STREAM_PREFIX + scope,
                    {**record, "at": _now()},
                    prune_latest_by="name",
                ),
                STATE_OP_TIMEOUT,
            )

        def prepared(current):
            if current is None or current["recovery"]["status"] != "preparing":
                return DOC_KEEP, None
            current["recovery"]["status"] = "ready"
            current["updatedAt"] = _now()
            return current, None

        await self._mutate(ref[0], ref[1], prepared)

    async def trigger(
        self,
        dag_name: str,
        *,
        params: Any = None,
        logical_date: Any = None,
        request_id: Any = None,
        triggered_by: str | None = None,
        scopes: Collection[str] | None = None,
    ) -> dict[str, Any] | None:
        """Create a manual run of ``dag_name`` now.

        Returns ``runKey``, ``created``, and, for a DAG that declares
        parameters, the ``params`` the run stores. ``None`` for an unknown
        dag.

        ``params`` are the caller's values and ``scopes`` the scopes of the
        caller's token (see :func:`cronstable.params.for_run`), checked
        before anything is written. ``logical_date`` is an ISO 8601 instant
        the run records as its logical date. ``request_id`` makes the call
        repeatable: the run key is derived from it, so a second call with
        the same id returns the first run with ``created`` false. The three
        arrive as a request carried them, so each is checked here.

        Raises :class:`cronstable.params.ParamError` for refused values,
        :class:`TriggerInputError` for an unusable ``logical_date`` or
        ``request_id``, :class:`TriggerConflict` when ``request_id`` names
        a run with other parameters or another logical date, and
        :class:`RuntimeError` when the run document could not be created
        (no state backend available), so the caller never gets a run key
        for a run that does not exist.
        """
        dagcfg = self._dags().get(dag_name)
        if dagcfg is None:
            return None
        resolved = self._resolve_params(dagcfg, params, scopes)
        if request_id is not None and not (
            isinstance(request_id, str)
            and 1 <= len(request_id) <= REQUEST_ID_MAX
        ):
            raise TriggerInputError(
                "requestId must be a string of 1 to {} characters".format(
                    REQUEST_ID_MAX
                )
            )
        logical_iso = None
        if logical_date is not None:
            logical_dt = (
                _parse_iso(logical_date)
                if isinstance(logical_date, str)
                else None
            )
            if logical_dt is None:
                raise TriggerInputError(
                    "logicalDate must be an ISO 8601 date and time"
                )
            # the instant in UTC, the form a scheduled run records
            try:
                logical_iso = logical_dt.astimezone(datetime.UTC).isoformat()
            except (OverflowError, ValueError) as ex:
                # an instant at the edge of the calendar has no UTC form
                raise TriggerInputError(
                    "logicalDate is outside the supported date range"
                ) from ex
        if request_id is None:
            run_key = "manual-" + os.urandom(6).hex()
        else:
            run_key = (
                "manual-"
                + hashlib.sha256(
                    # surrogatepass: a JSON string can hold a lone surrogate
                    request_id.encode("utf-8", "surrogatepass")
                ).hexdigest()[:32]
            )
        created, existing = await self._create_run_doc(
            dagcfg,
            run_key,
            logical_iso,
            "manual",
            params=resolved,
            triggered_by=triggered_by,
        )
        if not created:
            if existing is None or request_id is None:
                # a random key never names an existing run, so not-created
                # means no backend was available to write the document.
                raise RuntimeError(
                    "dag {}: the manual run could not be recorded (state "
                    "backend unavailable)".format(dag_name)
                )
            if (
                existing.get("params") != resolved
                or existing.get("logicalDate") != logical_iso
            ):
                raise TriggerConflict(
                    "requestId {!r} belongs to run {} of workflow {!r}, "
                    "which has different parameters or another logical "
                    "date".format(request_id, run_key, dag_name)
                )
            result: dict[str, Any] = {"runKey": run_key, "created": False}
            if existing.get("params") is not None:
                result["params"] = existing["params"]
            return result
        if params:
            # names only: a value never reaches the log
            logger.info(
                "dag %s: run %s created with parameters %s%s",
                dag_name,
                run_key,
                ", ".join(sorted(params)),
                "" if triggered_by is None else " by " + triggered_by,
            )
        await self._try_own(dagcfg, (dag_name, run_key))
        result = {"runKey": run_key, "created": True}
        if resolved is not None:
            result["params"] = resolved
        return result

    async def backfill(
        self,
        dag_name: str,
        start_iso: str,
        end_iso: str,
        *,
        params: Any = None,
        triggered_by: str | None = None,
        scopes: Collection[str] | None = None,
    ) -> dict[str, Any]:
        """Create runs for every scheduled instant in ``[start, end]``.

        A deliberate replay: it is bounded by ``DAG_MAX_CATCHUP`` but ignores
        the automatic catch-up deadline (the operator asked for it).
        Idempotent: each date's run key create-if-absents, so re-running a
        backfill does not duplicate runs.

        The result counts the runs this call created (``created``,
        ``runKeys``) apart from the instants that already had a run
        (``existing``, ``existingRunKeys``).  ``truncated`` is true when
        the bound ended the call before the range did, and ``nextFrom`` is
        then the first instant the call left, in UTC, for the ``from`` of
        the call that continues.  Without a state backend the
        request raises :class:`BackfillUnavailable`, so an unwritable store
        never reads as a range of existing runs.  A store fault on a run
        raises, after a warning that names the run's instant and the cause.
        A daemon that has neither the workflow nor a ``state`` section has
        no store to wait for, and its request is refused as one for an
        unknown workflow.

        ``params`` are checked once under the caller's ``scopes``, before
        any run is created, and stored on every run this call creates. A
        date that already has a run keeps that run's parameters. Raises
        :class:`cronstable.params.ParamError` for refused values.
        """
        if self._backend() is None and (
            dag_name in self._dags() or self._cron._state_configured
        ):
            raise BackfillUnavailable()
        dagcfg = self._dags().get(dag_name)
        if dagcfg is None or dagcfg.schedule_job is None:
            return {"ok": False, "reason": ("scheduled workflow not found")}
        sched = dagcfg.schedule_job
        if not isinstance(sched.schedule, CronTab):
            # e.g. the literal "@reboot": no computable instants to replay, so
            # return a clean refusal (-> 400), not a 500 out of
            # _compute_next_fire.
            return {
                "ok": False,
                "reason": ("the workflow has no future scheduled run times"),
            }
        start = _parse_iso(start_iso)
        end = _parse_iso(end_iso)
        if start is None or end is None or end < start:
            return {"ok": False, "reason": "bad date range"}
        resolved = self._resolve_params(dagcfg, params, scopes)
        created: list[str] = []
        existing: list[str] = []
        # step from just before start so an instant exactly at start counts
        try:
            cursor = start - datetime.timedelta(seconds=1)
        except OverflowError:
            return {"ok": False, "reason": "bad date range"}
        nxt = self._next_fire(sched, cursor)
        while (
            nxt is not None
            and nxt <= end
            and len(created) + len(existing) < DAG_MAX_CATCHUP
        ):
            try:
                run = await self._create_run(
                    dagcfg,
                    nxt,
                    "backfill",
                    params=resolved,
                    triggered_by=triggered_by,
                )
            except (TimeoutError, OSError, _DocumentUnreadable) as ex:
                # a timeout carries no message
                logger.warning(
                    "dag %s: backfill is unavailable at the run for %s: %s",
                    dag_name,
                    nxt.isoformat(),
                    str(ex) or type(ex).__name__,
                )
                raise
            if run is None:
                # the backend stopped during the request
                raise BackfillUnavailable()
            ref, was_created = run
            (created if was_created else existing).append(ref[1])
            nxt = self._next_fire(sched, nxt)
        if params and created:
            # names only: a value never reaches the log
            logger.info(
                "dag %s: backfill created %d run(s) with parameters %s%s",
                dag_name,
                len(created),
                ", ".join(sorted(params)),
                "" if triggered_by is None else " by " + triggered_by,
            )
        result: dict[str, Any] = {
            "ok": True,
            "created": len(created),
            "existing": len(existing),
            "runKeys": created,
            "existingRunKeys": existing,
            # the loop ended with an instant of the range still unvisited
            "truncated": nxt is not None and nxt <= end,
        }
        if result["truncated"]:
            assert nxt is not None
            result["nextFrom"] = nxt.astimezone(datetime.UTC).isoformat()
        return result

    async def _check_fleet(self, now: float) -> None:
        """Warn about live peers below the engine level a loaded dag needs.

        Such a peer leaves the dag's runs for a newer node.  A build with no
        engine check advances them under the rules it knows, which is why
        the operator is told to upgrade it.  That build also records no
        manifest while it refuses its configuration, so a peer is live on
        either sign of life: its newest manifest, or a task it started
        (:meth:`_task_starts`, ``Cron._peer_dag_engines``).  A peer that
        leaves a warning is logged with the reason.  Every build reaches
        ``dag.BASE_ENGINE_LEVEL``, so the store is read only while a loaded
        dag needs more.
        """
        needs = {
            name: cfg.spec.engine
            for name, cfg in self._dags().items()
            if cfg.spec.engine > dag.BASE_ENGINE_LEVEL
        }
        if not needs:
            self._fleet_needs = needs
            self._fleet_warnings = {}
            self._fleet_logged.clear()
            return
        if needs == self._fleet_needs and now < self._next_fleet_check:
            return
        # both recorded before the read, so a store that cannot answer is
        # asked again once the interval is over
        self._next_fleet_check = now + FLEET_CHECK_INTERVAL
        self._fleet_needs = needs
        started = await self._task_starts()
        if started is None:
            return  # the store could not answer: keep the last result
        peers = await self._cron._peer_dag_engines(started)
        if peers is None:
            return  # as above
        warnings: dict[str, list[str]] = {}
        logged: set[tuple[str, str, int]] = set()
        for name, level in needs.items():
            for host, peer_level in sorted(peers.items()):
                if peer_level >= level:
                    continue
                text = (
                    "host {} runs a build at run engine level {} and this "
                    "workflow needs level {}; upgrade cronstable on that "
                    "host".format(host, peer_level, level)
                )
                warnings.setdefault(name, []).append(text)
                seen = (name, host, peer_level)
                logged.add(seen)
                if seen not in self._fleet_logged:
                    logger.warning("dag %s: %s", name, text)
        # Imported here: cron imports this module at load (see _fire_past_gap).
        from cronstable.cron import MANIFEST_LIVE_SECONDS

        # A host that leaves a dag's warning is logged with what the store
        # shows.  Two exits log nothing: a reload that ends the dag's own
        # need, and a host listed again at another level.
        listed = {(name, host) for name, host, _ in logged}
        for name, host, _ in sorted(self._fleet_logged - logged):
            if name not in needs or (name, host) in listed:
                continue
            if host in peers:
                reason = "its manifest advertises run engine level {}".format(
                    peers[host]
                )
            else:
                reason = (
                    "this node finds no manifest or task start from it in "
                    "the last {:g} hours".format(MANIFEST_LIVE_SECONDS / 3600)
                )
            logger.info(
                "dag %s: host %s leaves the fleet warning: %s",
                name,
                host,
                reason,
            )
        self._fleet_needs = needs
        self._fleet_warnings = warnings
        self._fleet_logged = logged

    async def _task_starts(self) -> dict[str, float] | None:
        """When each host last started a task in a run of a loaded dag.

        Host to epoch seconds, over every retained run.  A host that starts
        a task is running, whatever its manifest says, and a task start is
        the one sign of life a build leaves while it records no manifest
        (see :meth:`_check_fleet`).  Read through the run summaries, which
        parse a finished run once.  ``None`` when the store cannot answer.
        """
        backend = self._backend()
        if backend is None:
            return None
        started: dict[str, float] = {}
        try:
            for name in list(self._dags()):
                summaries = await self._run_summaries(backend, name)
                if summaries is None:
                    return None
                for summary in summaries:
                    for host, at in summary["taskStarts"].items():
                        started[host] = max(at, started.get(host, 0.0))
        except Exception as ex:  # noqa: BLE001 - advisory; retried later
            logger.debug("dag: cannot read the task starts: %s", ex)
            return None
        return started

    async def list_dags(self) -> list[dict[str, Any]]:
        """Per-DAG summary for the dashboard index.

        Carries the static graph (nodes + edges + per-task type/triggerRule/
        retries/fan-out marker, and ``skipExitCodes`` and ``when`` on a task
        that sets them) plus, when a backend is present, the latest
        run's state and a run-state histogram, enough to render a health
        card without an N+1 of per-DAG ``/runs`` calls.  The durable read is
        best-effort: a slow/absent backend simply omits the run rollup rather
        than failing the whole index (mirrors ``_web_job_trends``).  The
        human-readable schedule string is grafted on by the web handler, which
        owns ``schedule_str`` (avoiding a cron<->dagrun import cycle).
        """
        backend = self._backend()
        # a reload that removed (or renamed) a dag must not leave its run
        # summaries pinned in the caches for the life of the process; the
        # live config is the authority on which keys may stay.
        live = self._dags()
        for stale in [k for k in self._summaries_memo if k not in live]:
            del self._summaries_memo[stale]
        for stale in [k for k in self._dag_summary_cache if k not in live]:
            del self._dag_summary_cache[stale]
        out = []
        for name, dagcfg in live.items():
            entry: dict[str, Any] = {
                "name": name,
                "enabled": dagcfg.enabled,
                "scheduled": dagcfg.schedule_job is not None,
                "retainRuns": dagcfg.retain_runs,
                "tasks": [
                    {
                        "id": t.spec.id,
                        "type": t.spec.type,
                        "dependsOn": list(t.spec.depends_on),
                        "triggerRule": t.spec.trigger_rule,
                        "retries": max(0, t.spec.max_attempts - 1),
                        "mapped": t.spec.expand is not None,
                    }
                    for t in dagcfg.tasks
                ],
            }
            if dagcfg.spec.engine > dag.BASE_ENGINE_LEVEL:
                # only a dag above the base level can carry either key, so
                # every other dag skips this second walk.
                for exported, t in zip(
                    entry["tasks"], dagcfg.tasks, strict=True
                ):
                    if t.spec.skip_exit_codes:
                        exported["skipExitCodes"] = list(
                            t.spec.skip_exit_codes
                        )
                    if t.spec.when:
                        exported["when"] = dag.when_export(t.spec.when)
            if dagcfg.spec.params:
                entry["params"] = run_params.declaration(dagcfg.spec.params)
            fleet = self._fleet_warnings.get(name)
            if fleet:
                entry["fleetWarnings"] = list(fleet)
            if backend is not None:
                rollup = await self._dag_run_rollup(backend, name)
                if rollup:
                    entry.update(rollup)
            out.append(entry)
        return out

    @staticmethod
    def _summarize_run(body: dict[str, Any]) -> dict[str, Any]:
        """Everything the run listings need from a run document, plus whether
        the run is terminal (so its summary can be cached).

        Serves both list_dags' rollup and :meth:`list_runs`, so it carries the
        run-list fields (``runId``/``logicalDate``/``taskStates``) too: one
        cache entry per run, filled once, rather than each caller re-reading
        and re-parsing every retained document.  The task histogram is a walk
        of the body the caller has already parsed, which is cheap next to the
        parse it saves on later calls.  The same walk collects
        ``taskStarts``, the newest task start per host, for
        :meth:`_task_starts`.
        """
        counts: dict[str, int] = {}
        starts: dict[str, float] = {}
        for entry in body.get("tasks", {}).values():
            st = entry.get("state", "unknown")
            counts[st] = counts.get(st, 0) + 1
            # startedAt, never updatedAt: only the host that claims a task
            # stamps it, while a peer that reconciles a dead host's task
            # stamps updatedAt on an entry that still names the dead host.
            host, at = entry.get("host"), entry.get("startedAt")
            if isinstance(host, str) and isinstance(at, (int, float)):
                starts[host] = max(at, starts.get(host, 0.0))
        return {
            "runKey": body.get("runKey"),
            "runId": body.get("runId"),
            "state": str(body.get("state", "running")),
            "kind": body.get("kind"),
            "logicalDate": body.get("logicalDate"),
            "createdAt": body.get("createdAt"),
            "updatedAt": body.get("updatedAt"),
            "taskStates": counts,
            "taskStarts": starts,
            "terminal": dag.is_terminal_run(body),
        }

    @staticmethod
    def _rollup_from_summaries(
        summaries: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """latestRun (newest by createdAt), runCounts histogram, totalRuns."""
        if not summaries:
            return {}
        latest = max(summaries, key=lambda s: float(s.get("createdAt") or 0))
        counts: dict[str, int] = {}
        for s in summaries:
            counts[s["state"]] = counts.get(s["state"], 0) + 1
        return {
            "latestRun": {
                "runKey": latest.get("runKey"),
                "state": latest.get("state"),
                "kind": latest.get("kind"),
                "createdAt": latest.get("createdAt"),
                "updatedAt": latest.get("updatedAt"),
            },
            "runCounts": counts,
            "totalRuns": len(summaries),
        }

    async def _bulk_summaries(
        self, backend: StateBackend, ns: str, name: str
    ) -> list[dict[str, Any]] | None:
        """One list_documents sweep: rebuild the cache from every body. Used
        for the cold cache / large-delta case and when the backend cannot list
        keys only. Returns None on a hiccup so the caller degrades
        gracefully."""
        gen = self._summaries_gen
        try:
            docs = await asyncio.wait_for(
                backend.list_documents(ns), timeout=STATE_OP_TIMEOUT
            )
        except Exception:  # noqa: BLE001 - degrade, never fail /dags
            return None
        cache = {}
        summaries = []
        for body in docs:
            s = self._summarize_run(body)
            summaries.append(s)
            if isinstance(s["runKey"], str):
                cache[s["runKey"]] = s
        if gen == self._summaries_gen and backend is self._backend():
            self._dag_summary_cache[name] = cache
        return summaries

    async def _bulk_rollup(
        self, backend: StateBackend, ns: str, name: str
    ) -> dict[str, Any] | None:
        """The full-sweep rollup: :meth:`_bulk_summaries`, rolled up."""
        summaries = await self._bulk_summaries(backend, ns, name)
        if summaries is None:
            return None
        return self._rollup_from_summaries(summaries)

    async def _run_summaries(
        self, backend: StateBackend, name: str
    ) -> list[dict[str, Any]] | None:
        """Every retained run's summary, memoized for DAG_SUMMARY_LIST_TTL.

        Concurrent requests share a refresh for the same store, DAG and
        generation. Cancelling a request leaves the shared refresh running.
        Each caller gets a shallow copy because list_runs sorts in place.
        Failed reads are shared with waiting callers but remain uncached.
        Local writes invalidate the memo and start a new generation, so
        requests arriving after a write read fresh state.
        """
        memo = self._summaries_memo.get(name)
        if (
            memo is not None
            and time.monotonic() - memo[0] < DAG_SUMMARY_LIST_TTL
        ):
            return list(memo[1])
        gen = self._summaries_gen
        key = (backend, name, gen)
        pending = self._summaries_inflight.get(key)
        if pending is None:
            pending = asyncio.create_task(
                self._refresh_run_summaries(backend, name, gen)
            )
            self._summaries_inflight[key] = pending

            def finished(done: asyncio.Task) -> None:
                if self._summaries_inflight.get(key) is done:
                    del self._summaries_inflight[key]
                # Retrieve unexpected errors even if every caller cancelled.
                if not done.cancelled():
                    done.exception()

            pending.add_done_callback(finished)
        summaries = await asyncio.shield(pending)
        return list(summaries) if summaries is not None else None

    async def _refresh_run_summaries(
        self, backend: StateBackend, name: str, gen: int
    ) -> list[dict[str, Any]] | None:
        """Cache a shared result while its generation is current."""
        summaries = await self._run_summaries_uncached(backend, name)
        if (
            summaries is not None
            and gen == self._summaries_gen
            and backend is self._backend()
        ):
            self._summaries_memo[name] = (time.monotonic(), summaries)
        return summaries

    async def _run_summaries_uncached(
        self, backend: StateBackend, name: str
    ) -> list[dict[str, Any]] | None:
        """Every retained run's summary, caching immutable terminal runs.

        Lists keys only, drops cache entries for GC'd runs, and re-reads just
        the new or still-running documents (terminal ones are served from
        cache), so a ~3s /dags poll and every run-list request avoid
        re-parsing every retained run of every dag. Falls back to a single
        full parse when the backend cannot list keys only or when many bodies
        need reading at once (cold cache). Best-effort: returns None (the
        caller degrades) rather than failing the request.
        """
        gen = self._summaries_gen
        # Build privately: an older read must not overwrite a newer
        # generation's terminal summaries or restore a deleted run.
        cache = dict(self._dag_summary_cache.get(name, {}))
        ns = self._ns(name)
        try:
            keys = await asyncio.wait_for(
                backend.list_document_keys(ns), timeout=STATE_OP_TIMEOUT
            )
        except Exception:  # noqa: BLE001 - degrade, never fail /dags
            return None
        if keys is None:
            # backend has no keys-only listing: one full parse, no caching win
            return await self._bulk_summaries(backend, ns, name)
        keyset = set(keys)
        for gone in [k for k in cache if k not in keyset]:
            del cache[gone]
        to_read = [
            k for k in keys if not (k in cache and cache[k]["terminal"])
        ]
        if len(to_read) > DAG_ROLLUP_BULK_THRESHOLD:
            return await self._bulk_summaries(backend, ns, name)
        for key in to_read:
            try:
                body = await asyncio.wait_for(
                    backend.read_document(ns, key), timeout=STATE_OP_TIMEOUT
                )
            except Exception:  # noqa: BLE001 - degrade, never fail /dags
                return None
            if body is None:
                cache.pop(key, None)  # deleted since the listing
                continue
            cache[key] = self._summarize_run(body)
        if gen == self._summaries_gen and backend is self._backend():
            self._dag_summary_cache[name] = cache
        return list(cache.values())

    async def _dag_run_rollup(
        self, backend: StateBackend, name: str
    ) -> dict[str, Any] | None:
        """Per-dag run rollup for list_dags, over the cached summaries."""
        summaries = await self._run_summaries(backend, name)
        if summaries is None:
            return None
        return self._rollup_from_summaries(summaries)

    async def get_run(
        self, dag_name: str, run_key: str
    ) -> dict[str, Any] | None:
        if dag_name not in self._dags():
            return None
        return await self._read(dag_name, run_key)

    async def xcom_for_run(
        self,
        dag_name: str,
        run_key: str,
        *,
        max_value_bytes: int = 65536,
        max_entries: int = 500,
    ) -> dict[str, Any] | None:
        """Every XCom value published by this run's tasks, for the dashboard.

        XCom lives in the artifact store under ``dagxcom/<dag>/<run_id>`` with
        each hand-off named ``<taskkey>/<key>`` (see :func:`dag.xcom_scope` /
        :func:`dag.xcom_name`); this reassembles those into a flat list with
        small values inlined (decoded as text) and larger ones surfaced as
        metadata only.  ``None`` if the dag or run is unknown; degrades to an
        empty list on a backend hiccup rather than failing.
        """
        backend = self._backend()
        if backend is None or dag_name not in self._dags():
            return None
        body = await self._read(dag_name, run_key)
        if body is None:
            return None
        run_id = body.get("runId")
        result: dict[str, Any] = {
            "dag": dag_name,
            "runKey": run_key,
            "runId": run_id,
            "entries": [],
            "truncated": False,
        }
        if not run_id:
            return result
        scope = dag.xcom_scope(dag_name, str(run_id))
        try:
            records = await asyncio.wait_for(
                jobstate.artifact_list(backend, scope),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception:  # noqa: BLE001 - degrade, never 500 the tab
            return result
        result["truncated"] = len(records) > max_entries
        for rec in records[:max_entries]:
            full = str(rec.get("name") or "")
            taskkey, _, key = full.partition("/")
            size = rec.get("size")
            entry: dict[str, Any] = {
                "taskkey": taskkey,
                "key": key,
                "sha256": rec.get("sha256"),
                "size": size,
                "at": rec.get("at"),
            }
            if isinstance(size, int) and 0 <= size <= max_value_bytes:
                # fetch the payload by the digest this record already
                # carries: an artifact_get here would re-list and re-parse
                # the run's whole artifact stream per entry (quadratic in
                # the stream), only to resolve the very record in hand.
                # A swept blob reads back as None and is skipped, exactly
                # like any other unreadable value.
                digest = rec.get("sha256")
                data = None
                if digest:
                    try:
                        data = await asyncio.wait_for(
                            backend.get_blob(str(digest)),
                            timeout=STATE_OP_TIMEOUT,
                        )
                    except Exception:  # noqa: BLE001 - unreadable; skip it
                        data = None
                if data is not None:
                    try:
                        entry["value"] = data.decode("utf-8")
                    except UnicodeDecodeError:
                        entry["binary"] = True
            else:
                entry["oversize"] = True
            result["entries"].append(entry)
        return result

    async def list_runs(
        self, dag_name: str, *, limit: int = 50
    ) -> list[dict[str, Any]] | None:
        """The newest ``limit`` runs of ``dag_name``, newest first.

        Served from the same per-key summary cache list_dags' rollup fills, so
        a drawer open (or an MCP run listing) re-reads only the runs that are
        still going, avoiding reading and parsing all ``retainRuns`` documents
        for runs that finished long ago.
        """
        backend = self._backend()
        if backend is None or dag_name not in self._dags():
            return None
        summaries = await self._run_summaries(backend, dag_name)
        if summaries is None:
            # the keys-only listing or a body read failed: take the plain
            # full-listing path, which surfaces a store failure to the caller.
            docs = await asyncio.wait_for(
                backend.list_documents(self._ns(dag_name)),
                timeout=STATE_OP_TIMEOUT,
            )
            docs.sort(
                key=lambda b: float(b.get("createdAt") or 0), reverse=True
            )
            return [_listed_run(self._summarize_run(b)) for b in docs[:limit]]
        summaries.sort(
            key=lambda s: float(s.get("createdAt") or 0), reverse=True
        )
        return [_listed_run(s) for s in summaries[:limit]]

    # =====================================================================
    # Retention GC (DAG-owned; dag_run documents live outside the record GC)
    # =====================================================================

    async def _gc_runs(self) -> None:
        backend = self._backend()
        if backend is None:
            return
        for name, dagcfg in list(self._dags().items()):
            try:
                await self._gc_one_dag(backend, name, dagcfg)
            except Exception:  # noqa: BLE001
                logger.exception("dag %s: run GC failed", name)

    async def _gc_one_dag(
        self, backend: StateBackend, name: str, dagcfg: Any
    ) -> None:
        known = self._terminal_run_keys.setdefault(name, set())
        before = set(known)
        docs = await asyncio.wait_for(
            backend.list_documents(self._ns(name)),
            timeout=STATE_OP_TIMEOUT,
        )
        batches = await asyncio.wait_for(
            backend.list_documents("recoverybatch/" + name), STATE_OP_TIMEOUT
        )
        now = _now()
        kept: list[dict[str, Any]] = []
        for batch in batches:
            if batch.get("planToken") and batch.get("expiresAt", 0) < now:
                await asyncio.wait_for(
                    backend.delete_document(
                        "recoverybatch/" + name, batch["planToken"]
                    ),
                    STATE_OP_TIMEOUT,
                )
            else:
                kept.append(batch)
        # A first cut that spares the leases of the runs it names.
        # _delete_run_batch reads the references again under the leases.
        protected = _recovery_references(docs, kept, now)
        # Catch-up counts from this run. Only a run created after this
        # listing can take its place, and this pass cannot delete that run,
        # so the check needs no second read under the leases.
        reference = _schedule_reference(docs)
        if reference is not None and isinstance(
            reference[1].get("runKey"), str
        ):
            protected.add(reference[1]["runKey"])
        terminal = [b for b in docs if dag.is_terminal_run(b)]
        # this pass parsed every body anyway: correct the adopt scan's
        # terminal-key cache from truth, as its own full pass does.
        ended = {
            b["runKey"] for b in terminal if isinstance(b.get("runKey"), str)
        }
        known -= before - ended
        known |= {k for k in ended if (name, k) not in self._owned}
        terminal.sort(key=lambda b: float(b.get("createdAt") or 0))
        excess = len(terminal) - dagcfg.retain_runs
        if excess <= 0:
            return
        await self._delete_runs(
            backend,
            name,
            [
                (body["runKey"], body.get("runId"), body.get("createdAt"))
                for body in terminal[:excess]
                if body.get("runKey") and body["runKey"] not in protected
            ],
        )

    async def _delete_runs(
        self,
        backend: StateBackend,
        name: str,
        runs: list[tuple[str, Any, Any]],
    ) -> None:
        """Delete each listed ``(run key, run ID, createdAt)`` of ``runs``
        that no recovery references, :data:`GC_LEASE_BATCH` runs at a time.

        A recovery document that cannot be read holds every run of the
        workflow, so the pass over them ends there with one warning.
        """
        for start in range(0, len(runs), GC_LEASE_BATCH):
            try:
                await self._delete_run_batch(
                    backend, name, runs[start : start + GC_LEASE_BATCH]
                )
            except _ReferenceUnreadable as ex:
                logger.warning(
                    "dag %s: run retention waits for a recovery document "
                    "that cannot be read: %s",
                    name,
                    ex,
                )
                return

    async def _delete_run_batch(
        self,
        backend: StateBackend,
        name: str,
        runs: list[tuple[str, Any, Any]],
    ) -> None:
        """Delete the runs of one batch that no recovery references.

        The references are read under the lease of every run that the
        batch holds.  recover() holds a run's lease while it creates a
        recovery run, and recover_range() holds the lease of every source
        while it writes a new batch, so that read lists each recovery
        accepted before it, and no recovery is accepted between it and the
        delete.  A run whose lease is held elsewhere stays.

        The batch deletes a run within half of :data:`GC_LEASE_TTL` of
        that run's acquire, which keeps the delete inside its lease, and
        releases the lease as soon as the run is settled.  A delete that
        ends in a timeout or a cancellation can still land, so its lease
        stays until its TTL.  On a slow store the batch stops taking
        leases after a quarter of the TTL, so the runs it holds still have
        time for the read and their deletes.  The runs it leaves wait for
        the next pass.

        When a release fails, that lease lapses with its TTL and the batch
        goes on deleting.  It releases the leases behind the failure
        together at the end, so a store that fails every release costs the
        batch two timeouts.
        """
        holder = self._cron._proc_token + ":gc:" + os.urandom(12).hex()

        async def release(lease: Lease) -> bool:
            try:
                await asyncio.wait_for(
                    backend.release_lease(lease), STATE_OP_TIMEOUT
                )
            except Exception:  # noqa: BLE001 - the TTL frees it regardless
                return False
            return True

        # (lease, when its delete must have started, run key, run ID,
        # listed createdAt)
        held: list[tuple[Lease, float, str, Any, Any]] = []
        try:
            started = time.monotonic()
            for run_key, run_id, created_at in runs:
                taken = time.monotonic()
                if held and taken - started >= GC_LEASE_TTL / 4:
                    break
                lease = await asyncio.wait_for(
                    backend.acquire_lease(
                        self._lease_name((name, run_key)), holder, GC_LEASE_TTL
                    ),
                    STATE_OP_TIMEOUT,
                )
                if lease is not None:
                    deadline = taken + GC_LEASE_TTL / 2
                    held.append((lease, deadline, run_key, run_id, created_at))
            if not held:
                return
            referenced = await self._referenced_runs(backend, name)
            releasing = True
            for entry in list(held):
                lease, deadline, run_key, run_id, created_at = entry
                if run_key not in referenced and time.monotonic() < deadline:
                    try:
                        await self._delete_run_locked(
                            backend, name, run_key, run_id, created_at
                        )
                    except (TimeoutError, asyncio.CancelledError):
                        # the abandoned delete can still land
                        held.remove(entry)
                        raise
                if releasing:
                    held.remove(entry)
                    releasing = await release(lease)
        finally:
            await asyncio.gather(*(release(entry[0]) for entry in held))

    async def _referenced_runs(
        self, backend: StateBackend, name: str
    ) -> set[Any]:
        """The run keys that a recovery in preparation or an open recovery
        batch references.

        Only a recovery run's own document can be "preparing", and its key
        carries the "recovery-" prefix.  One store call reads each kind, so
        the check fits the leases of a batch.  A recovery run or a recovery
        batch that cannot be read raises :class:`_ReferenceUnreadable`,
        until the document has gone RECOVERY_BATCH_TTL without a write.
        """
        try:
            references = await asyncio.wait_for(
                backend.list_documents_keyed(
                    self._ns(name),
                    "recovery-",
                    strict=True,
                    unreadable_ttl=RECOVERY_BATCH_TTL,
                ),
                STATE_OP_TIMEOUT,
            )
            batches = await asyncio.wait_for(
                backend.list_documents_keyed(
                    "recoverybatch/" + name,
                    "",
                    strict=True,
                    unreadable_ttl=RECOVERY_BATCH_TTL,
                ),
                STATE_OP_TIMEOUT,
            )
        except _DocumentUnreadable as ex:
            raise _ReferenceUnreadable(str(ex)) from ex
        return _recovery_references(references, batches, _now())

    async def _delete_run_locked(
        self,
        backend: StateBackend,
        name: str,
        run_key: str,
        run_id: Any,
        created_at: Any,
    ) -> None:
        """Delete one run document and prune its XCom record stream.

        The document goes only while it is the finished run that the
        caller listed.  ``created_at`` is that run's ``createdAt``: a
        recovery that is accepted again takes the key and the run ID of
        the recovery run before it.  ``run_id`` names the listed run as
        well, and without one any run ID counts.  When the key holds
        another document, that document and the stream stay.  When it
        holds none, another pass took the run, and this pass prunes the
        stream.

        The stream's blobs become unreferenced once the records are gone;
        the state GC's orphan-blob sweep (cron._collect_state_garbage /
        `cronstable state gc`) reclaims them on its next pass.  Record order
        matters: the document goes first, so a crash between the two leaves
        a doc-less stream the stream GC ages out, never a live run whose
        XCom vanished.
        """

        def delete(current):
            if current is None:
                # another pass took the run
                return DOC_KEEP, True
            if (
                not dag.is_terminal_run(current)
                or (run_id and current.get("runId") != run_id)
                or current.get("createdAt") != created_at
            ):
                return DOC_KEEP, False
            return DOC_DELETE, True

        try:
            _, gone = await asyncio.wait_for(
                backend.mutate_document(self._ns(name), run_key, delete),
                timeout=STATE_OP_TIMEOUT,
            )
        finally:
            # the other local write shape (_mutate covers the rest): the
            # memo must not keep serving a run the GC just deleted, and the
            # bump voids a rebuild in flight, same as _mutate's. In a
            # finally for the same reason: an abandoned delete may still
            # have landed.
            self._summaries_memo.pop(name, None)
            self._summaries_gen += 1
        # the discard stays on the success path: _gc_one_dag rebuilds this
        # cache from truth, so a failed delete must leave the key known.
        known = self._terminal_run_keys.get(name)
        if known is not None:
            # the key may legitimately come back (an operator backfill of the
            # same logical date re-creates it): a deleted key must not linger
            # as "known terminal".
            known.discard(run_key)
        # same for the rollup cache, which serves a terminal summary without
        # reading the key again.
        summaries = self._dag_summary_cache.get(name)
        if summaries is not None:
            summaries.pop(run_key, None)
        if not gone:
            # another run holds the key: the registry and the stream stay
            return
        # nothing of a collected run is left to claim: the launch registry
        # this node may keep for it goes with the document
        self._launched.pop((name, run_key), None)
        if run_id:
            scope = dag.xcom_scope(name, str(run_id))
            try:
                await asyncio.wait_for(
                    backend.prune_records(
                        jobstate.ARTIFACT_STREAM_PREFIX + scope, keep=0
                    ),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception:  # noqa: BLE001 - best effort
                pass

    async def gc_removed_dags(
        self,
        backend: StateBackend,
        dag_names: "set[str]",
        grace: float,
    ) -> None:
        """Collect run documents (and XCom) of dags gone from every config.

        Called from the daemon's state GC pass (cron._collect_state_garbage)
        with the dag names that exist in the store's ``dagrun/`` namespaces
        but are in neither this node's config nor any recent manifest, the
        same absence anchor job streams use, so a dag briefly removed during
        a config edit keeps its whole run history for a full gcGraceSeconds.
        Belt and braces on top of that anchor: only a terminal run whose
        last update is itself older than ``grace`` is deleted; an active,
        owned, or undatable run is never touched, so a re-added dag resumes
        it where it stopped.
        """
        now = _now()
        for name in sorted(dag_names):
            if name in self._dags():
                continue  # re-added since the caller built the live set
            try:
                docs = await asyncio.wait_for(
                    backend.list_documents(self._ns(name)),
                    timeout=STATE_OP_TIMEOUT,
                )
                runs = []
                for body in docs:
                    if not dag.is_terminal_run(body):
                        continue
                    run_key = body.get("runKey")
                    if not isinstance(run_key, str) or not run_key:
                        continue
                    if (name, run_key) in self._owned:
                        continue
                    updated = body.get("updatedAt") or body.get("createdAt")
                    if (
                        not isinstance(updated, (int, float))
                        or now - float(updated) < grace
                    ):
                        continue  # too recent, or undatable: keep
                    runs.append(
                        (run_key, body.get("runId"), body.get("createdAt"))
                    )
                await self._delete_runs(backend, name, runs)
            except Exception:  # noqa: BLE001 - one dag must not stop the pass
                logger.exception("dag %s: removed-dag run GC failed", name)

    # =====================================================================
    # Shutdown
    # =====================================================================

    async def shutdown(self) -> None:
        """Release every held advance lease and stop the renewers."""
        tasks = [*self._summaries_inflight.values(), *self._catchup_tasks]
        if self._service_task is not None:
            tasks.append(self._service_task)
        for task in tasks:
            task.cancel()
        # a canceled pass still gives back its pool slot
        await asyncio.gather(*tasks, return_exceptions=True)
        self._catchup_tasks.clear()
        for ref in list(self._owned):
            await self._release(ref)

    def forget(self) -> None:
        """Drop all in-memory run ownership when the daemon leaves a store.

        The old store's advance leases lapse by TTL (their renewers are
        cancelled here, since renewing them against a dead store is pointless);
        the new store's active runs are adopted from scratch by
        :meth:`reconcile_on_boot`.  No store ops here.
        """
        for refresh in self._summaries_inflight.values():
            refresh.cancel()
        self._summaries_inflight.clear()
        if self._service_task is not None and not self._service_task.done():
            self._service_task.cancel()
            # it can have started this workflow's due run
            self._next_logical.pop(self._firing, None)
            self._firing = ""
        self._service_task = None
        # a deferred catch-up replay sleeping out its jitter targeted the
        # old store; the new store's own seed pass owes it nothing.
        for task in list(self._catchup_tasks):
            if not task.done():
                task.cancel()
        self._catchup_tasks.clear()
        self._replays.clear()
        for renewer in list(self._renewers.values()):
            if not renewer.done():
                renewer.cancel()
        self._renewers.clear()
        self._owned.clear()
        self._wake.clear()
        self._empty_expansions.clear()
        self._advance_pending.clear()
        self._locks.clear()
        self._begin_startup()
        self._next_logical.clear()
        self._seeded.clear()
        self._seed_failed.clear()
        # The launch registry is per process and survives the swap: a
        # subprocess that ran here stays ours on the new store, and an
        # entry it left RUNNING must never be released as a lost claim
        # and run twice.  Queued completions belong to the old store's runs
        # and are dropped.
        for ref, taskkey in list(self._pending_completions):
            self._drop_completion(ref, taskkey)
        self._completion_buffer.clear()
        # Run keys are deterministic (dag name + logical date), so the new
        # store's runs collide with whatever the old store left cached here.
        # _dag_summary_cache is the load-bearing one: _dag_run_rollup skips
        # re-reading any key whose cached summary is terminal, and unlike
        # _terminal_run_keys nothing rebuilds it on a timer, so without this
        # clear, /dags serves the old store's finished state for the new
        # store's live run until an unrelated eviction happens to knock the
        # key out. _terminal_run_keys would self-heal at the next full adopt
        # pass, but until then it suppresses adoption of the new store's runs,
        # so drop it here and bring that pass forward to now.
        self._dag_summary_cache.clear()
        self._summaries_memo.clear()
        # a rebuild in flight across the swap read the old store; void it
        # (see _summaries_gen).
        self._summaries_gen += 1
        self._terminal_run_keys.clear()
        self._advance_again.clear()
        # the refused runs and the peers behind the fleet warnings belong to
        # the old store.
        self._engine_refused.clear()
        self._fleet_warnings = {}
        self._fleet_needs = {}
        self._fleet_logged.clear()
        self._next_sched_check = 0.0
        self._next_adopt = 0.0
        self._next_full_adopt = 0.0
        self._next_gc = 0.0
        self._next_fleet_check = 0.0


# --------------------------------------------------------------------------
# module helpers
# --------------------------------------------------------------------------


# The date and time forms a request or a stored record carries: an RFC 3339
# date-time and its shorter forms. The time, its minutes and seconds, and
# the offset are each optional. A space can replace the "T", and an offset
# can drop its colon or its minutes.
_ISO_INSTANT = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})"
    r"(?:[Tt ](\d{2})(?::(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?"
    r"(?:[Zz]|([+-])(\d{2})(?::?([0-5]\d))?)?)?",
    re.ASCII,
)


def _parse_iso(value: str | None) -> datetime.datetime | None:
    """Read an ISO 8601 date and time as an aware datetime, or ``None``.

    The pattern :data:`_ISO_INSTANT` is the whole grammar, so every
    interpreter reads the same forms. This function avoids
    ``datetime.fromisoformat``, which reads a different set of forms on
    each Python version. A value without an offset reads as UTC, and the
    fraction keeps its first six digits.
    """
    match = _ISO_INSTANT.fullmatch(value) if value else None
    if match is None:
        return None
    year, month, day, hour, minute, second, fraction, sign, off_h, off_m = (
        match.groups()
    )
    try:
        zone = datetime.UTC
        if sign:
            offset = datetime.timedelta(
                hours=int(off_h), minutes=int(off_m or 0)
            )
            zone = datetime.timezone(-offset if sign == "-" else offset)
        return datetime.datetime(
            int(year),
            int(month),
            int(day),
            int(hour or 0),
            int(minute or 0),
            int(second or 0),
            # the first six fraction digits are the microseconds
            int((fraction or "")[:6].ljust(6, "0")),
            zone,
        )
    except ValueError:
        # a field outside the calendar, the clock, or a day's offset
        return None


def _listed_run(summary: dict[str, Any]) -> dict[str, Any]:
    """One run summary as the run-list payload.

    Rebuilt field by field rather than returned as-is: a summary carries the
    private ``terminal`` flag and ``taskStarts`` map, and callers must never
    see them (nor be able to mutate the cached dict it may have come from).
    The single definition of that payload, so the cached and full-listing
    paths of :meth:`DagScheduler.list_runs` cannot drift apart.
    """
    return {
        "runKey": summary.get("runKey"),
        "runId": summary.get("runId"),
        "state": summary.get("state"),
        "kind": summary.get("kind"),
        "logicalDate": summary.get("logicalDate"),
        "createdAt": summary.get("createdAt"),
        "updatedAt": summary.get("updatedAt"),
        "taskStates": dict(summary.get("taskStates") or {}),
    }

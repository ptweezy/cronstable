"""Durable admission queues shared by jobs and DAG tasks."""

import asyncio
import copy
import hashlib
import heapq
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from cronstable import _json, platform
from cronstable.fingerprint import job_digest_cached
from cronstable.state import DOC_KEEP, _DocumentUnreadable

logger = logging.getLogger(__name__)
NAMESPACE = "scheduler-pools"
OP_TIMEOUT = 5.0
LEASE_SECONDS = 30.0
TERMINAL = frozenset({"finished", "expired", "cancelled"})


class PoolError(Exception):
    """A pool operation that cannot proceed.

    ``message`` is the sentence the caller reads: the web API and the MCP
    server return it as the reason.  Write it for that caller, and keep
    paths, errno text, and library wording in the log.
    """

    def __init__(self, message: str, *, pool=None, key=None) -> None:
        super().__init__(message)
        self.message = message
        self.pool = pool
        self.key = key


class PoolUnavailable(PoolError):
    """A pool operation made while the daemon has no state backend."""

    def __init__(self, message: str = "pool state is unavailable") -> None:
        super().__init__(message)


# What a pool operation raises when its state cannot be read or written.
# Catch these ahead of PoolError: PoolUnavailable is one.
POOL_UNAVAILABLE = (
    PoolUnavailable,
    OSError,
    TimeoutError,
    _DocumentUnreadable,
)


def _unobserved_task(entry) -> bool:
    return (
        entry["state"] in ("cancelled", "expired")
        and entry["payload"].get("kind") == "task"
        and not entry.get("observed")
    )


@dataclass
class Ticket:
    pool: str
    key: str
    owner: str
    backend: Any
    deadline: float
    running: Any = None
    completion: tuple[str, str | None] | None = None
    payload: dict[str, Any] = field(default_factory=dict)
    valid: bool = True


@dataclass
class RetrySettlement:
    generation: str
    reason: str
    previous: str | None = None


# why the dispatcher cancels an entry
CHANGED = "job removed, disabled, or configuration changed"
# why a supervised process gets a new entry
RESTARTED = "the computer restarted"


def _maintain(body: dict[str, Any], now: float) -> None:
    entries = body["entries"]
    for entry in entries.values():
        if entry["state"] == "running" and entry["leaseUntil"] <= now:
            entry["state"] = "queued"
            entry["owner"] = None
        if entry["state"] == "queued" and entry["expiresAt"] <= now:
            entry.update(
                state="expired", reason="queue timeout", finishedAt=now
            )
    finished = sorted(
        (
            e
            for e in entries.values()
            if e["state"] in TERMINAL and not _unobserved_task(e)
        ),
        key=lambda e: (e.get("finishedAt", 0), e["id"]),
        reverse=True,
    )
    for entry in finished[100:]:
        entries.pop(entry["id"], None)


def _queue_order(entry):
    return (-entry["priority"], entry["queuedAt"], entry["id"])


def _waiting(body, limit=None):
    entries = (e for e in body["entries"].values() if e["state"] == "queued")
    if limit is not None:
        return heapq.nsmallest(limit, entries, key=_queue_order)
    return sorted(entries, key=_queue_order)


def _used_slots(body):
    return sum(
        e["slots"] for e in body["entries"].values() if e["state"] == "running"
    )


def _slot_count(count):
    """``count`` slots in words: "1 slot", "2 slots"."""
    return "{} slot{}".format(count, "" if count == 1 else "s")


class _Queue:
    """One copy of a pool's document, and the rule on which waiting entry
    starts next: the one at the head, when the free slots hold it.

    A claim asks the stored document.  A tick asks the copy that it read,
    and :meth:`left` keeps that copy current.
    """

    __slots__ = ("body", "head", "free")

    def __init__(self, body):
        self.body = body
        self._refresh()

    def _refresh(self):
        body = self.body
        self.head = min(
            (e for e in body["entries"].values() if e["state"] == "queued"),
            key=_queue_order,
            default=None,
        )
        self.free = body["slots"] - _used_slots(body)

    def admits(self, entry):
        head = self.head
        return (
            head is not None
            and head["id"] == entry["id"]
            and entry["slots"] <= self.free
        )

    def left(self, entry, *, running=False):
        """Follow ``entry`` out of the queue, into its slots when it
        started."""
        if running:
            self.body["entries"][entry["id"]]["state"] = "running"
        else:
            del self.body["entries"][entry["id"]]
        self._refresh()


def _read_body(body, now):
    # a read-only _change action: the transform already works on a private
    # copy of the stored document, so that copy can go to the caller as-is
    return body


class PoolScheduler:
    def __init__(self, cron: Any) -> None:
        self.cron = cron
        self.held: dict[tuple[str, str], Ticket] = {}
        self._task: asyncio.Task | None = None
        self._heartbeat: asyncio.Task | None = None
        self._wake = asyncio.Event()
        self._retry_settlements: dict[tuple[str, str], RetrySettlement] = {}

    def service(self) -> None:
        if self._task is None or self._task.done():
            if self.cron.pool_config or self.held:
                self._task = asyncio.create_task(self._run())
        if (self.cron.pool_config or self.held) and (
            self._heartbeat is None or self._heartbeat.done()
        ):
            self._heartbeat = asyncio.create_task(self._renew_loop())
        self._wake.set()

    async def close(self) -> None:
        tasks = [t for t in (self._task, self._heartbeat) if t is not None]
        # Retire ownership before cancellation: older asyncio.wait_for can
        # swallow it when the awaited operation completes at the same time.
        self._task = self._heartbeat = None
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _renew_loop(self) -> None:
        while True:
            await asyncio.gather(
                *(self._renew(t) for t in list(self.held.values()))
            )
            await asyncio.sleep(5)

    @staticmethod
    def check_ticket(ticket: Ticket) -> None:
        if not ticket.valid or time.monotonic() >= ticket.deadline:
            raise PoolError("pool lease was lost before launch")

    async def _run(self) -> None:
        me = asyncio.current_task()
        while self._task is me:
            self._wake.clear()
            try:
                await self.tick()
            except Exception:
                logger.exception("pool queue service failed; retrying")
            if self._task is not me:
                return
            try:
                await asyncio.wait_for(self._wake.wait(), 1.0)
            except TimeoutError:
                pass

    async def _change(self, pool, action, *, backend=None, strict=False):
        backend = backend or self.cron.state_backend
        conf = self.cron.pool_config.get(pool)
        if backend is None:
            if conf is None and not self.cron._state_configured:
                # no ``state`` section either: there is no store to wait for
                raise PoolError("unknown pool {!r}".format(pool))
            raise PoolUnavailable()
        if strict and conf is None:
            raise PoolError("unknown pool {!r}".format(pool))
        if strict and await self.cron._slot_fidelity_reason():
            raise PoolError("pool state requires reliable exclusive locks")
        now = time.time()

        def transform(current):
            if current is not None and not (
                isinstance(current, dict)
                and isinstance(current.get("entries"), dict)
                and "slots" in current
            ):
                # a body that no pool scheduler wrote
                raise _DocumentUnreadable(
                    "pool {!r}: not a pool document".format(pool)
                )
            body = (
                _json.deepcopy_json(current)
                if current is not None
                else {
                    "slots": conf["slots"] if conf is not None else 0,
                    "entries": {},
                }
            )
            _maintain(body, now)
            if strict and conf is not None and body["slots"] != conf["slots"]:
                if not any(
                    e["state"] not in TERMINAL
                    for e in body["entries"].values()
                ):
                    body["slots"] = conf["slots"]
            result = action(body, now)
            return (DOC_KEEP if body == current else body), result

        _, result = await asyncio.wait_for(
            backend.mutate_document(NAMESPACE, pool, transform), OP_TIMEOUT
        )
        return result

    async def enqueue(
        self, job, *, key=None, payload=None, retry_state=None, resume=False
    ):
        key = key or uuid.uuid4().hex
        conf = self.cron.pool_config.get(job.pool)
        if conf is None:
            raise PoolError("unknown pool {!r}".format(job.pool))
        # Only for the boot run of a supervised process, or for the retry of
        # one that the pool seemed to refuse.
        first = (
            retry_state is not None
            and retry_state.pool_retry is None
            and self.cron._supervised(job)
        )
        if first:
            # A try that timed out can have landed, and its run can be over.
            # The dispatcher cancels it if the job has changed since.
            generation = retry_state.first_entry = (
                retry_state.first_entry or uuid.uuid4().hex
            )
            key = self._key(("first", generation, job_digest_cached(job)))

        def add(body, now):
            if first and retry_state.cancelled:
                raise PoolError("canceled")
            if retry_state is not None and self.cron._supervised(job):
                self._end_runs_before_boot(body, job, now)
                # The pool may not know yet that the run before this retry
                # has ended, and a crash could keep it from learning that. A
                # try that timed out can have started the retry itself.
                for old in body["entries"].values():
                    if (
                        old["owner"] == retry_state.pool_claim
                        and old["id"] != key
                    ):
                        old.update(
                            state="finished",
                            reason=None,
                            finishedAt=now,
                            owner=None,
                        )
                # The queue starts a run again that a crash or a lost lease
                # cut off.
                old = self._process_entry(body, job)
                if old is not None:
                    old["expiresAt"] = max(
                        old["expiresAt"], now + job.queueTimeout
                    )
                    return old
            old = body["entries"].get(key)
            if old is not None and not (
                (resume and old["state"] in ("cancelled", "expired"))
                # Nobody has learned of a first entry that landed late, so
                # only its run or a cancel by hand is final.
                or (first and old["state"] == "expired")
                or (first and old.get("reason") == CHANGED)
                # The saved retry can be the run before the restart.
                or old.get("reason") == RESTARTED
            ):
                return old
            if body["slots"] != conf["slots"]:
                raise PoolError("pool is draining before a capacity change")
            if (
                sum(e["state"] == "queued" for e in body["entries"].values())
                + sum(_unobserved_task(e) for e in body["entries"].values())
                >= conf["maxQueued"]
            ):
                raise PoolError("pool queue is full")
            context = dict(payload or {})
            if retry_state is not None:
                scope = self._retry_scope(job.name, context.get("targetHost"))
                if first:
                    # The retries of earlier runs stay valid until their
                    # successor is in the queue.
                    body.setdefault("retryGenerations", {})[scope] = generation
                guard = retry_state.pool_retry or self._current_guard(
                    body, job.pool, scope
                )
                context["retryGuard"] = guard
                context["retryCancelled"] = retry_state.cancelled
                context["retry"] = {
                    "count": retry_state.count,
                    "delay": retry_state.delay,
                }
            entry = {
                "id": key,
                "job": job.name,
                "state": "queued",
                "slots": job.poolSlots,
                "priority": job.queuePriority,
                "queuedAt": now,
                "expiresAt": now + job.queueTimeout,
                "digest": job_digest_cached(job),
                "owner": None,
                "payload": context,
            }
            if payload and payload.get("kind") == "task":
                entry.update(
                    {k: payload[k] for k in ("dag", "runKey", "task")}
                )
            body["entries"][key] = entry
            return entry

        await self._flush_retry_settlements(job.pool)
        entry = await self._change(job.pool, add, strict=True)
        if retry_state is not None:
            retry_state.pool_retry = entry["payload"].get("retryGuard")
        self.service()
        return entry

    async def enqueue_job(
        self,
        job,
        *,
        with_retries=True,
        manual=False,
        key=None,
        resume=False,
        catchup_after=None,
        params=None,
        triggered_by=None,
    ):
        slot = self.cron._last_run_slot.get(job.name)
        retry_state = (
            self.cron.retry_state.get(job.name)
            if with_retries and not manual
            else None
        )
        if (
            key is None
            and retry_state is not None
            and retry_state.count > 0
            and retry_state.pool_retry
        ):
            # Rehydration or a timed-out admission must find the same attempt.
            key = self._key(
                ("retry", retry_state.pool_retry, retry_state.count)
            )
        payload = {
            "kind": "job",
            "withRetries": with_retries,
            "manual": manual,
            "catchupAfter": catchup_after.isoformat()
            if catchup_after is not None
            else None,
            "host": self.cron._state_host,
            "targetHost": self.cron._state_host
            if manual or job.clusterPolicy == "EveryNode"
            else None,
            "scheduledAt": slot.isoformat()
            if slot is not None and not manual
            else None,
        }
        if params is not None:
            # the run parameter values a manual start supplied, already
            # checked; the launch reads them back from the entry. An entry
            # without the key runs with the job's defaults.
            payload["params"] = params
            if triggered_by is not None:
                # the label of the token that supplied them, for the run's
                # record
                payload["triggeredBy"] = triggered_by
        return await self.enqueue(
            job,
            key=key,
            payload=payload,
            retry_state=retry_state,
            resume=resume,
        )

    @staticmethod
    def _key(parts):
        return hashlib.sha256(
            json.dumps(parts, sort_keys=True).encode()
        ).hexdigest()

    def _entries_here(self, body, job):
        """The entries of ``job`` that are not another host's."""
        return [
            entry
            for entry in body["entries"].values()
            if entry["job"] == job.name
            and entry["payload"].get("targetHost")
            in (None, self.cron._state_host)
        ]

    def _still_runs(self, job, entry):
        """Whether the run of ``entry`` is under way or still to come."""
        if entry["digest"] != job_digest_cached(job):
            return False  # the dispatcher cancels it
        if entry["state"] == "running":
            # The entry of a run that a crash interrupted returns to the
            # queue when its lease ends, and expires if its deadline passed.
            return self._claimed_here(entry) or (
                entry["leaseUntil"] < entry["expiresAt"]
            )
        return entry["state"] == "queued"

    def _claimed_here(self, entry):
        """Whether ``entry`` is this daemon's.

        A claim can have landed before the daemon knows and holds its ticket.
        """
        return (entry["owner"] or "").startswith(self.cron._proc_token + ":")

    def _process_entry(self, body, job):
        """The entry that still runs the supervised process of ``job``, or
        None if the process needs a new one."""
        one_node = self.cron._runs_on_one_node(job)
        for entry in self._entries_here(body, job):
            payload = entry["payload"]
            if (
                payload.get("retryGuard")
                and (
                    one_node
                    # an entry of an earlier version names no host
                    or payload.get("host") in (None, self.cron._state_host)
                )
                and self._still_runs(job, entry)
                and self._retry_current(body, payload)
            ):
                return entry
        return None

    def _end_runs_before_boot(self, body, job, now):
        """Cancel the entries that ran the process of ``job`` before this
        computer restarted, whatever their leases and deadlines say."""
        boot = platform.os_boot_id()
        for entry in self._entries_here(body, job):
            payload = entry["payload"]
            host, ran_in = payload.get("ranOn") or (None, None)
            if (
                entry["state"] not in TERMINAL
                and payload.get("retryGuard")
                and host == self.cron._state_host
                and None not in (boot, ran_in)
                and boot != ran_in
            ):
                entry.update(
                    state="cancelled",
                    reason=RESTARTED,
                    finishedAt=now,
                    owner=None,
                )

    async def scheduled_slots(self, job):
        """The slots of ``job`` whose runs finished in its pool or are still
        to come from it, and whether a run waits in its queue.

        The waiting run stands for a late one, so it gets as much time.
        """

        def read(body, now):
            slots, waiting = set(), False
            for entry in self._entries_here(body, job):
                payload = entry["payload"]
                if not payload.get("withRetries", True):
                    continue  # a late run, which its key finds
                if self._still_runs(job, entry):
                    if self._retry_superseded(body, payload):
                        continue
                    # another daemon's run can have begun before a missed slot
                    if entry["state"] == "queued" or self._claimed_here(entry):
                        waiting = True
                        entry["expiresAt"] = max(
                            entry["expiresAt"], now + job.queueTimeout
                        )
                elif entry["state"] != "finished":
                    continue
                slots.add(payload.get("scheduledAt"))
            return slots, waiting

        return await self._change(job.pool, read)

    async def interrupted_retry(self, job):
        """The guard for a retry of the run of ``job`` that a crash
        interrupted, or None if the queue starts that run again."""
        body = await self._change(job.pool, _read_body)
        entries = [
            entry
            for entry in self._entries_here(body, job)
            if entry["payload"].get("retryGuard")
        ]
        if any(self._still_runs(job, entry) for entry in entries):
            return None
        if entries:
            return max(entries, key=lambda e: e["queuedAt"])["payload"][
                "retryGuard"
            ]
        # The pool has removed the entry since (see _maintain).
        return self._current_guard(
            body,
            job.pool,
            self._retry_scope(
                job.name,
                self.cron._state_host
                if job.clusterPolicy == "EveryNode"
                else None,
            ),
        )

    def catchup_key(self, job, watermark, index):
        host = (
            self.cron._state_host if job.clusterPolicy == "EveryNode" else None
        )
        return self._key(
            (
                "catchup",
                job.name,
                job_digest_cached(job),
                host,
                watermark,
                index,
            )
        )

    async def late_run_ended(self, job, watermark):
        """Whether the pooled ``run-once`` run for ``watermark`` has ended."""
        if job.pool is None or job.onMissed != "run-once":
            return False
        key = self.catchup_key(job, watermark, 0)
        body = await self._change(job.pool, _read_body)
        return body["entries"].get(key, {}).get("state") == "finished"

    @staticmethod
    def _retry_scope(name, host):
        return json.dumps([name, host], separators=(",", ":"))

    @staticmethod
    def _current_guard(body, pool, scope):
        return {
            "pool": pool,
            "scope": scope,
            "generation": body.get("retryGenerations", {}).get(scope, ""),
        }

    @staticmethod
    def restore_retry(state, record):
        guard = record.get("poolRetry")
        if isinstance(guard, dict) and all(
            isinstance(guard.get(key), str)
            for key in ("pool", "scope", "generation")
        ):
            state.pool_retry = guard

    @staticmethod
    def _retry_current(body, payload):
        if payload.get("retryCancelled"):
            return False
        guard = payload.get("retryGuard")
        return (
            guard is None
            or body.get("retryGenerations", {}).get(guard["scope"], "")
            == guard["generation"]
        )

    def _retry_superseded(self, body, payload):
        """Whether ``payload`` is a retry whose ladder was cancelled or
        replaced."""
        retry = payload.get("retry")
        return bool(
            retry
            and retry["count"] > 0
            and not self._retry_current(body, payload)
        )

    async def retry_current(self, guard):
        if guard is None:
            return True
        await self._flush_retry_settlements(guard["pool"])
        return await self._change(
            guard["pool"],
            lambda body, now: self._retry_current(body, {"retryGuard": guard}),
        )

    async def settle_retries(self, name, reason):
        job = self.cron.cron_jobs.get(name)
        # EveryNode ladders and explicit starts belong to their node.
        scopes = {self._retry_scope(name, self.cron._state_host)}
        if job is None or job.clusterPolicy != "EveryNode":
            scopes.add(self._retry_scope(name, None))
        # all of them first, so that jobs that start together share writes
        for pool in self.cron.pool_config:
            for scope in scopes:
                self._retry_settlements.setdefault(
                    (pool, scope), RetrySettlement(uuid.uuid4().hex, reason)
                )
        for pool in self.cron.pool_config:
            try:
                await self._flush_retry_settlements(pool)
            except (PoolError, *POOL_UNAVAILABLE):
                logger.warning("pool %s: retry settlement deferred", pool)
        self.service()

    async def _flush_retry_settlements(self, pool):
        if not any(name == pool for name, _ in self._retry_settlements):
            return

        def settle(body, now):
            # read here, so that one write serves all jobs that start together
            pending = {
                scope: settlement
                for (name, scope), settlement in (
                    self._retry_settlements.copy().items()
                )
                if name == pool
            }
            generations = body.setdefault("retryGenerations", {})
            settled = {}
            for scope, settlement in pending.items():
                current = generations.get(scope, "")
                if settlement.previous is None:
                    settlement.previous = current
                # A timed-out mutation can land after its retry. Never
                # repeat cancellation or overwrite a newer generation.
                if current == settlement.previous:
                    generations[scope] = settlement.generation
                    settled[scope] = settlement
            for entry in body["entries"].values():
                payload = entry["payload"]
                retry = payload.get("retry")
                settlement = settled.get(
                    self._retry_scope(entry["job"], payload.get("targetHost"))
                )
                if retry is None or settlement is None:
                    continue
                payload["retryCancelled"] = True
                if entry["state"] == "queued" and retry["count"] > 0:
                    entry.update(
                        state="cancelled",
                        reason=settlement.reason,
                        finishedAt=now,
                    )
            return pending

        for scope, settlement in (await self._change(pool, settle)).items():
            if self._retry_settlements.get((pool, scope)) == settlement:
                del self._retry_settlements[(pool, scope)]

    async def acquire(self, pool: str, key: str) -> Ticket | None:
        return (await self._claim(pool, key))[0]

    async def _claim(self, pool: str, key: str) -> tuple[Ticket | None, bool]:
        """:meth:`acquire`, with whether a refused entry is still queued."""
        if (pool, key) in self.held:
            return None, False
        owner = self.cron._proc_token + ":" + uuid.uuid4().hex
        ran_on = [self.cron._state_host, platform.os_boot_id()]
        backend = self.cron.state_backend
        cut = False

        def claim(body, now):
            entry = body["entries"].get(key)
            if cut or entry is None or entry["state"] != "queued":
                return None, False
            target = entry["payload"].get("targetHost")
            if target is not None and target != self.cron._state_host:
                return None, True
            if self._retry_superseded(body, entry["payload"]):
                entry.update(
                    state="cancelled",
                    reason="retry superseded",
                    finishedAt=now,
                )
                return None, False
            if not _Queue(body).admits(entry):
                return None, True
            entry.update(
                state="running", owner=owner, leaseUntil=now + LEASE_SECONDS
            )
            entry["payload"]["ranOn"] = ran_on
            return copy.deepcopy(entry), False

        started = time.monotonic()
        ticket = Ticket(pool, key, owner, backend, started + LEASE_SECONDS)
        try:
            entry, queued = await self._change(
                pool, claim, backend=backend, strict=True
            )
        except (asyncio.CancelledError, TimeoutError):
            # The store can still grant the claim, for example after a stop,
            # and the entry would wait for the end of its lease.
            cut = True
            self.cron._track_state_write(
                self.finish(ticket, "queued", "launch interrupted", wake=False)
            )
            raise
        if entry is None:
            return None, queued
        ticket.payload = entry["payload"]
        self.held[(pool, key)] = ticket
        return ticket, False

    async def finish(
        self,
        ticket: Ticket | None,
        state="finished",
        reason=None,
        *,
        wake=True,
    ):
        """Close ``ticket``'s entry as ``state`` and give back its slots.

        ``wake`` runs the next tick at once, for the entries that the
        freed slots can admit.
        """
        if ticket is None:
            return
        # The run this ticket admitted is over. A renewal that finds the
        # entry closed has no process to cancel.
        ticket.running = None

        def finish(body, now):
            entry = body["entries"].get(ticket.key)
            if entry is not None and entry.get("owner") == ticket.owner:
                entry.update(
                    state=state, reason=reason, finishedAt=now, owner=None
                )
            return None

        try:
            await self._change(ticket.pool, finish, backend=ticket.backend)
        except Exception:
            logger.exception("pool completion could not be recorded")
            # Retry the completion on the next heartbeat.
            ticket.completion = (state, reason)
            return
        # A retried completion can land after a later ticket claims the
        # key, and that ticket stays held.
        if self.held.get((ticket.pool, ticket.key)) is ticket:
            del self.held[(ticket.pool, ticket.key)]
        if wake:
            self._wake.set()

    async def cancel(self, pool, key, reason="cancelled by operator"):
        def cancel(body, now):
            entry = body["entries"].get(key)
            if entry is None:
                raise PoolError("queue entry not found")
            if entry["state"] == "cancelled":
                return entry
            if entry["state"] != "queued":
                raise PoolError("only waiting entries can be cancelled")
            entry.update(
                state="cancelled",
                reason=reason,
                finishedAt=now,
            )
            return entry

        return await self._change(pool, cancel)

    async def snapshot(self):
        result = []
        for name, conf in self.cron.pool_config.items():
            body = await self._change(name, _read_body)
            entries = list(body["entries"].values())
            waiting = _waiting(body)
            positions = {e["id"]: i + 1 for i, e in enumerate(waiting)}
            used = _used_slots(body)
            free = body["slots"] - used
            visible = []
            for entry in entries:
                item = {
                    k: v
                    for k, v in entry.items()
                    if k not in ("owner", "payload")
                }
                if entry["state"] == "queued":
                    item["position"] = positions[entry["id"]]
                    item["waitingReason"] = (
                        "Waiting behind higher-priority or earlier work"
                        if item["position"] > 1
                        else f"Needs {_slot_count(entry['slots'])}; "
                        f"{free} available"
                        if entry["slots"] > free
                        else entry.get("reason") or "Waiting for admission"
                    )
                visible.append(item)
            result.append(
                {
                    "name": name,
                    **conf,
                    "slots": body["slots"],
                    "configuredSlots": conf["slots"],
                    "used": used,
                    "queued": sum(e["state"] == "queued" for e in entries),
                    "entries": sorted(
                        visible,
                        key=lambda e: (
                            0
                            if e["state"] == "running"
                            else 1
                            if e["state"] == "queued"
                            else 2,
                            e.get("position", e["queuedAt"]),
                            e["id"],
                        ),
                    ),
                }
            )
        return result

    async def _renew(self, ticket):
        completion = ticket.completion
        if completion is not None:
            await self.finish(ticket, *completion)
            return
        if not ticket.valid:
            return

        def renew(body, now):
            entry = body["entries"].get(ticket.key)
            if (
                entry is None
                or entry["state"] != "running"
                or entry.get("owner") != ticket.owner
            ):
                return False
            entry["leaseUntil"] = now + LEASE_SECONDS
            return True

        try:
            started = time.monotonic()
            renewed = await self._change(
                ticket.pool, renew, backend=ticket.backend
            )
        except Exception:  # noqa: BLE001 - treated as a lost lease
            renewed = False
        if renewed:
            ticket.deadline = started + LEASE_SECONDS
        else:
            ticket.valid = False
            running = ticket.running
            # A run that has ended keeps its result; only a live one is
            # cancelled.
            if running is not None and not running.ended:
                logger.error(
                    "pool lease lost for %s; cancelling its process",
                    ticket.key,
                )
                await running.cancel()

    async def tick(self):
        await asyncio.gather(
            *(self._renew(t) for t in list(self.held.values()))
        )
        if self.cron._stop_event.is_set() or self.cron.state_backend is None:
            return
        for pool in self.cron.pool_config:
            try:
                await self._tick_pool(pool)
            except Exception:
                logger.exception("pool %s could not dispatch; retrying", pool)

    async def _tick_pool(self, pool):
        await self._flush_retry_settlements(pool)
        body = await self._change(pool, _read_body)
        if await self._retire_tasks(pool, body):
            body = await self._change(pool, _read_body)
        queue = _Queue(body)
        for entry in _waiting(body, limit=32):
            if self.cron._stop_event.is_set():
                return
            await self._admit(pool, queue, entry)

    async def _admit(self, pool, queue, entry):
        """Admit, retire, or pass over one waiting entry of a tick.

        :meth:`_claim` rules on every admission.  ``queue`` is the tick's
        copy of the pool: it spares the claim the entries that the same
        rule holds back, and follows the ones that leave the queue here.
        """
        payload = entry["payload"]
        if payload.get("kind") != "job":
            return
        target = payload.get("targetHost")
        if target is not None and target != self.cron._state_host:
            return
        job = self.cron.cron_jobs.get(entry["job"])
        if (
            job is None
            or not job.enabled
            or job.pool != pool
            or job_digest_cached(job) != entry["digest"]
        ):
            await self.cancel(
                pool,
                entry["id"],
                CHANGED,
            )
            queue.left(entry)
            return
        if not payload.get("manual") and not self.cron._cluster_allows(job):
            return
        if not payload.get("manual") and self.cron._pause_active(job.name):
            return
        if job.concurrencyPolicy == "Forbid" and self.cron._live_instances(
            job.name
        ):
            return
        # The claim cancels a superseded retry wherever it waits, so that
        # entry goes to it even when the rule holds it back.
        if not queue.admits(entry) and not self._retry_superseded(
            queue.body, payload
        ):
            return
        key = (pool, entry["id"])
        ticket, queued = await self._claim(*key)
        if ticket is None:
            # The claim cancelled a superseded retry, or the queue has
            # moved since the tick read it.
            if not queued:
                queue.left(entry)
            return
        try:
            launched = await self.cron.maybe_launch_job(
                job,
                with_retries=payload.get("withRetries", True),
                pool_ticket=ticket,
            )
            if not launched and key in self.held:
                # Declined: the entry goes back to the head. No wake,
                # because the next tick would decline it again at once.
                # The except arm repeats a requeue that is interrupted.
                await self.finish(
                    ticket,
                    "queued",
                    "waiting for concurrency admission",
                    wake=False,
                )
                return
        except BaseException:
            await self.finish(
                ticket, "queued", "launch interrupted", wake=False
            )
            raise
        if key not in self.held:
            # The launch closed the entry itself.
            queue.left(entry)
        else:
            queue.left(entry, running=True)

    async def _retire_tasks(self, pool, body):
        """Retire orphaned claims, including failures nobody can observe.

        Read each run once, with a bounded scan. Never infer absence from
        an unavailable store. Terminal task states cannot become live again
        under the same run ID and attempt.
        """
        from cronstable import dag

        candidates = [
            e for e in _waiting(body) if e["payload"].get("kind") == "task"
        ][:32] + [e for e in body["entries"].values() if _unobserved_task(e)][
            :32
        ]
        runs = {}
        retired = set()
        for entry in candidates:
            payload = entry["payload"]
            if payload.get("kind") != "task":
                continue
            ref = (payload["dag"], payload["runKey"])
            if ref not in runs:
                runs[ref] = await self.cron._dag._read(*ref)
            run = runs[ref]
            task = (run or {}).get("tasks", {}).get(payload["task"])
            if (
                run is None
                or task is None
                or dag.is_terminal_run(run)
                or task["state"] in dag.TERMINAL_STATES
                or (
                    payload.get("runId") is not None
                    and payload["runId"] != run["runId"]
                )
                or (
                    payload.get("attempt") is not None
                    and payload["attempt"] != task.get("attempt", 0)
                )
                or (
                    payload.get("poke") is not None
                    and payload["poke"] != task.get("pokeCount", 0)
                )
            ):
                retired.add(entry["id"])
        if not retired:
            return False

        def retire(body, now):
            for key in retired:
                entry = body["entries"].get(key)
                if entry is None or entry["state"] == "running":
                    continue
                if entry["state"] == "queued":
                    entry.update(
                        state="cancelled",
                        reason="task is no longer waiting",
                        finishedAt=now,
                    )
                entry["observed"] = True
            return True

        return await self._change(pool, retire)

    async def wait_finished(self, pool, key):
        """Wait for this receipt, not for an instant of local idleness."""
        while not self.cron._stop_event.is_set():
            entry = await self._change(
                pool, lambda body, now: body["entries"].get(key)
            )
            if entry is None or entry["state"] in TERMINAL:
                return entry is not None and entry["state"] == "finished"
            try:
                await asyncio.wait_for(self.cron._stop_event.wait(), 0.25)
            except TimeoutError:
                pass
        return False

    async def admit_task(self, job, ref, run_id, intent):
        raw = repr(
            (ref, run_id, intent.taskkey, intent.attempt, intent.poke_number)
        )
        key = "dag-" + hashlib.sha256(raw.encode()).hexdigest()
        entry = await self.enqueue(
            job,
            key=key,
            payload={
                "kind": "task",
                "dag": ref[0],
                "runKey": ref[1],
                "task": intent.taskkey,
                "runId": run_id,
                "attempt": intent.attempt,
                "poke": intent.poke_number,
            },
        )
        if entry["state"] in TERMINAL:
            raise PoolError(
                entry.get("reason") or "queue entry is closed",
                pool=job.pool,
                key=key,
            )
        return await self.acquire(job.pool, key), entry

    async def acknowledge_task(self, error: PoolError) -> None:
        if error.pool is None or error.key is None:
            return

        def acknowledge(body, now):
            entry = body["entries"].get(error.key)
            if entry is not None:
                entry["observed"] = True
            return None

        await self._change(error.pool, acknowledge)

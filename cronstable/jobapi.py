"""Loopback HTTP API for job access to durable state.

The daemon starts this server when ``state.jobApi.enabled`` is configured.
It injects the endpoint URL and a bearer token into each run's environment.
Job commands use :mod:`cronstable.jobcli` to call the API.

The daemon manages three aspects of job state access:

* It renews mutex and semaphore leases while a run holds them and releases
  them when the run ends. A short-lived CLI process cannot manage this
  lifecycle.
* It resolves secrets for each run and keeps them in memory until the run
  ends. Secrets are never written to the state store.
* It uses the bearer token to identify the calling run and authorize
  access to its scopes.

:mod:`cronstable.jobstate` implements key-value storage, cursors,
idempotency keys, and artifacts as functions over the backend. This module
adds the token registry, in-memory secrets, lock manager, and HTTP API.
"""

import asyncio
import hmac
import json
import logging
import math
import os
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse

from aiohttp import web

from cronstable import _json, jobstate, netutil, tlsutil
from cronstable.config import ConfigError, _is_wildcard_host, _resolve_secret
from cronstable.jobstate import GLOBAL_SCOPE, JobStateError
from cronstable.state import (
    Lease,
    RenewalPace,
    StateBackend,
    _DocumentUnreadable,
)

logger = logging.getLogger("cronstable.jobapi")

# Every awaited backend call is capped so a wedged store cannot hang a job's
# loopback request forever (mirrors cron.STATE_OP_TIMEOUT; kept local to avoid
# importing cron, which imports this module).
STATE_OP_TIMEOUT = 10.0

# The lease-name prefix for job mutex/semaphore permits.  A permit slot is
# ``lock/<scope>/<name>#<i>``; distinct from every scheduler lease name.
LOCK_LEASE_PREFIX = "lock/"

# Ceiling on a semaphore's permit count.  Every permit is a distinct lease
# the acquire loop probes SEQUENTIALLY per pass, so ``permits`` comes straight
# from the request body and an absurd value (--permits 1000000000) would turn
# one CLI call into up to a billion awaited store operations.  1024 is far
# beyond typical job-coordination semaphores while keeping a full
# under-contention pass bounded.
MAX_LOCK_PERMITS = 1024

# Ceiling on a per-acquire lock TTL, bounding the other caller-supplied
# dimension of the acquire loop.  ``ttl`` comes straight from the request body
# (argparse ``type=float`` happily produces ``inf``/``nan``), and a non-finite
# value has no JSON form, so the store can't write the lease that holds it.
# Non-finite is rejected outright; a finite TTL is clamped into
# [5s, MAX_LOCK_TTL]. The 30-day maximum allows long-running jobs while
# keeping a crashed holder's lease reclaimable.
MAX_LOCK_TTL = 30 * 86400.0

#: Why a lock request fails if its run ends meanwhile.
_RUN_ENDED = "the run has lost its access to the store"


def _json_response(payload: Any, *, status: int = 200) -> web.Response:
    """A JSON ``web.Response``.

    The local twin of :func:`cronstable.cron._json_response` (this module
    deliberately does not import cron, which imports it).
    """
    return web.Response(
        body=_json.response_bytes(payload),
        status=status,
        content_type="application/json",
    )


# Environment variables injected into every job when the endpoint is enabled.
# CRONSTABLE_JOB_NAME deliberately matches the key ShellReporter already sets.
ENV_URL = "CRONSTABLE_STATE_URL"
ENV_TOKEN = "CRONSTABLE_STATE_TOKEN"
ENV_RUN_ID = "CRONSTABLE_RUN_ID"
ENV_JOB_NAME = "CRONSTABLE_JOB_NAME"
ENV_ATTEMPT = "CRONSTABLE_ATTEMPT"
ENV_SCHEDULED_AT = "CRONSTABLE_SCHEDULED_AT"
ENV_HOST = "CRONSTABLE_HOST"
# Set only when the endpoint serves TLS with a CA configured: the path the
# job CLI should verify the endpoint against. An internally-issued
# certificate is signed by nothing the job's Python already trusts, so
# without this the job cannot verify the URL it was just handed.
ENV_CACERT = "CRONSTABLE_STATE_CACERT"


@dataclass
class RunContext:
    """One running job's identity, as the loopback endpoint sees it.

    Keyed by its opaque ``token`` (the bearer secret injected into the job's
    environment).  ``default_scope`` is the job's own name, so a job's KV /
    cursor / artifact calls land in its private namespace unless it names a
    shared scope.  ``allowed_scopes`` is the operator-configured allowlist
    (``job.stateAllowedScopes``) of additional scope names this run may name
    explicitly -- without it, a run could pass ANY string as ``scope`` and
    reach straight into another job's private namespace (which is simply that
    job's name), reading, overwriting or destroying its state.  ``secrets`` is
    the run-scoped, in-memory staging table -- resolved by the daemon at
    launch and dropped when the run ends.  ``params`` is the workflow run's
    stored parameter map, empty for a run that has none.

    ``token_bytes`` is the token pre-encoded for the constant-time compare in
    :meth:`JobStateAPI._run`, which scans every live run on every request:
    encoding inside that loop allocated one throwaway bytes object per live
    run per request.  The web API's ``_WebToken`` precomputes it for the same
    reason.
    """

    token: str
    run_id: str
    job_name: str
    attempt: int
    scheduled_at: str | None
    host: str
    default_scope: str
    allowed_scopes: set[str] = field(default_factory=set)
    secrets: dict[str, str] = field(default_factory=dict)
    params: dict[str, Any] = field(default_factory=dict)
    token_bytes: bytes = field(init=False, repr=False, default=b"")

    def __post_init__(self) -> None:
        self.token_bytes = self.token.encode("utf-8")


@dataclass
class _LockHold:
    """One held mutex/semaphore permit, on a run's behalf."""

    hold_token: str
    run_token: str
    lease_name: str
    lease: Lease
    scope: str
    name: str
    slot: int
    # the TTL this hold's lease was actually taken with (a per-acquire --ttl
    # may differ from the manager default), so the renewer renews on the right
    # schedule -- renewing a short lease on the default cadence would let it
    # lapse before its first renewal and be stolen.
    ttl: float = 0.0
    renewer: asyncio.Task | None = None
    lost: bool = False


def run_environment(
    ctx: RunContext, base_url: str, cacert: str | None = None
) -> dict[str, str]:
    """The ``CRONSTABLE_*`` env the daemon injects for one run.

    All values are ``str`` (Windows and POSIX both reject non-str env values);
    an unknown scheduled time is the empty string rather than absent, so a job
    can test the variable rather than guess whether it was set.

    ``cacert`` is added only when set, so a plaintext or publicly-trusted
    endpoint leaves the job's environment exactly as it was before TLS
    existed.
    """
    env = {
        ENV_URL: base_url,
        ENV_TOKEN: ctx.token,
        ENV_RUN_ID: ctx.run_id,
        ENV_JOB_NAME: ctx.job_name,
        ENV_ATTEMPT: str(ctx.attempt),
        ENV_SCHEDULED_AT: ctx.scheduled_at or "",
        ENV_HOST: ctx.host,
    }
    if cacert:
        env[ENV_CACERT] = cacert
    return env


def _stage_secrets_sync(
    specs: list[dict[str, Any]], owner: str
) -> dict[str, str]:
    """Resolve ``secrets`` blocks into a fresh in-memory map, synchronously.

    The ONE staging implementation shared by job launches and DAG task
    launches (``owner`` is the ``_resolve_secret`` "what" label, e.g.
    ``"job X"`` or ``"dag D task T"``).  Pure sync (``fromFile`` opens and
    reads), so :func:`stage_secrets` can push it to the default executor
    when a file read is involved.
    """
    # unified semantics: a secret that cannot be resolved right now (an
    # unreadable fromFile, an unset fromEnvVar) is skipped WITH a warning,
    # never fatal: the run sees a 404 for it and fails as it sees fit.
    # _resolve_secret wraps every plausible resolution error in
    # ConfigError, so ConfigError is the whole expected surface.
    secrets: dict[str, str] = {}
    for spec in specs:
        name = spec.get("name")
        try:
            value = _resolve_secret(spec, "{} secret {}".format(owner, name))
        except ConfigError as ex:
            logger.warning(
                "%s: could not stage secret %r: %s", owner, name, ex
            )
            continue
        if name and value is not None:
            secrets[name] = value
    return secrets


async def stage_secrets(
    specs: list[dict[str, Any]], owner: str
) -> dict[str, str]:
    """Stage a run's secrets, off the event loop when files are involved.

    The offload rule both callers used: any ``fromFile`` secret stages on
    the default executor (a slow or hung secret mount must stall a worker
    thread, never the event loop); value/env secrets stay inline where the
    thread hop costs more than the dict it builds.
    """
    if any(spec.get("fromFile") for spec in specs):
        return await asyncio.get_running_loop().run_in_executor(
            None, _stage_secrets_sync, specs, owner
        )
    return _stage_secrets_sync(specs, owner)


class JobLockManager:
    """Holds job mutex/semaphore leases on the run's behalf, renewing them.

    A job acquires a lock by name; the daemon takes a TTL lease per permit
    slot, renews it at a third of the TTL while the job holds it, and releases
    it the instant the job releases OR the run ends -- so a job that crashes or
    forgets to unlock never leaks a lock (the lease also self-frees by TTL as
    the ultimate backstop).  This mirrors the cluster concurrency-slot
    machinery in :mod:`cronstable.cron`; it is the same lease API and the same
    at-least-once honesty (a holder that loses its lease to a store outage is
    warned but its job keeps running -- the fence token in the acquire reply
    is there for a job that needs true fencing).

    Each hold takes a *unique* lease holder string, so an acquire never renews
    the lease of another hold. Two runs on the *same* daemon exclude each other
    even after a lease lapsed, because :meth:`acquire` skips the leases of this
    daemon's holds.
    """

    def __init__(
        self,
        backend_getter: Callable[[], StateBackend | None],
        base_holder: str,
        ttl: float,
        is_run_live: Callable[[str], bool],
    ) -> None:
        self._backend_getter = backend_getter
        self._base_holder = base_holder
        self.set_ttl(ttl)
        # whether a run token is still a live, registered run.  A blocking
        # acquire can win its lease *after* its run has already ended (the run
        # was killed while the acquire request sat in the wait loop); recording
        # a hold + renewer then would pin the lease forever, since finish_run
        # already ran and released nothing.  Checked before every hold is
        # recorded, with no await between the check and the record so the run
        # cannot end in the gap.
        self._is_run_live = is_run_live
        self._holds: dict[str, _LockHold] = {}
        self._run_holds: dict[str, set[str]] = {}

    def set_ttl(self, ttl: float) -> None:
        """Set the TTL of an acquire that names none. A hold keeps its own."""
        self._ttl = max(5.0, float(ttl))

    @staticmethod
    def _slot_lease_name(scope: str, name: str, slot: int) -> str:
        return "{}{}/{}#{}".format(LOCK_LEASE_PREFIX, scope, name, slot)

    async def acquire(
        self,
        run_token: str,
        scope: str,
        name: str,
        *,
        permits: int = 1,
        ttl: float | None = None,
        wait: bool = False,
        block_seconds: float = 0.0,
    ) -> dict[str, Any]:
        """Acquire one of ``permits`` slots of lock ``name``.

        Returns ``{"acquired": bool, ...}``; on success also ``token`` (the
        opaque hold id to release with), ``slot`` (which permit) and ``fence``
        (the lease's monotonic fence, for a job that wants to fence its own
        writes).  With ``wait`` it retries up to ``block_seconds`` before
        giving up; without, it makes a single pass over the slots.
        """
        if permits < 1:
            raise JobStateError("permits must be >= 1")
        if permits > MAX_LOCK_PERMITS:
            raise JobStateError(
                "permits must be <= {}".format(MAX_LOCK_PERMITS)
            )
        if ttl is None:
            ttl = self._ttl
        else:
            ttl = float(ttl)
            if not math.isfinite(ttl):
                # the store can't write a non-finite expires_at (see
                # MAX_LOCK_TTL)
                raise JobStateError("ttl must be a finite number")
            ttl = min(max(5.0, ttl), MAX_LOCK_TTL)
        block_seconds = float(block_seconds)
        if not math.isfinite(block_seconds):
            raise JobStateError("blockSeconds must be a finite number")
        hold_token = os.urandom(16).hex()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, block_seconds) if wait else None
        while True:
            # read for each pass, because an edit of `state:` replaces it
            backend = self._backend_getter()
            if backend is None:
                raise JobStateError("state backend is unavailable", status=503)
            # A run of this daemon stays in, even if its lease lapsed while
            # the computer slept or the store hung.
            ours = {hold.lease_name for hold in self._holds.values()}
            for slot in range(permits):
                lease_name = self._slot_lease_name(scope, name, slot)
                if lease_name in ours:
                    continue
                holder = "{}#{}".format(self._base_holder, hold_token)
                try:
                    lease = await asyncio.wait_for(
                        backend.acquire_lease(lease_name, holder, ttl),
                        timeout=STATE_OP_TIMEOUT,
                    )
                except TimeoutError:
                    # unknown, not denied: skip this slot for now (a later
                    # pass, or the TTL, sorts out an acquire that did land).
                    lease = None
                for hold in self._holds.values():
                    if lease is not None and hold.lease_name == lease_name:
                        # Another run got in first. One of the two leases had
                        # lapsed before the store granted the other. That run
                        # gets the newer one, and this run a new token.
                        if lease.fence > hold.lease.fence:
                            hold.lease, hold.lost = lease, False
                        lease = None
                        hold_token = os.urandom(16).hex()
                if lease is not None:
                    if not self._is_run_live(run_token):
                        # the run ended while we were blocked here: do NOT
                        # record a hold or start a renewer for a dead run (it
                        # would pin the lease until the daemon restarts, since
                        # finish_run already ran and found nothing to release).
                        # Hand the lease straight back.
                        await self._safe_release(backend, lease)
                        raise JobStateError(_RUN_ENDED, status=503)
                    return await self._record_hold(
                        backend,
                        run_token,
                        hold_token,
                        lease,
                        scope,
                        name,
                        slot,
                        ttl,
                    )
            if deadline is None or loop.time() >= deadline:
                return {"acquired": False}
            await asyncio.sleep(min(1.0, max(0.05, self._ttl / 10)))
            if not self._is_run_live(run_token):
                # the run ended, or the API stops and waits for this request
                raise JobStateError(_RUN_ENDED, status=503)

    @staticmethod
    async def _safe_release(backend: StateBackend, lease: Lease) -> None:
        try:
            await asyncio.wait_for(
                backend.release_lease(lease), timeout=STATE_OP_TIMEOUT
            )
        except Exception:  # noqa: BLE001 - the TTL frees it regardless
            pass

    async def _record_hold(
        self,
        backend: StateBackend,
        run_token: str,
        hold_token: str,
        lease: Lease,
        scope: str,
        name: str,
        slot: int,
        ttl: float,
    ) -> dict[str, Any]:
        hold = _LockHold(
            hold_token=hold_token,
            run_token=run_token,
            lease_name=lease.name,
            lease=lease,
            scope=scope,
            name=name,
            slot=slot,
            ttl=ttl,
        )
        self._holds[hold_token] = hold
        self._run_holds.setdefault(run_token, set()).add(hold_token)
        hold.renewer = asyncio.ensure_future(self._renew_loop(hold_token))
        return {
            "acquired": True,
            "token": hold_token,
            "slot": slot,
            "fence": lease.fence,
            "ttl": ttl,
        }

    async def _renew_loop(self, hold_token: str) -> None:
        hold = self._holds.get(hold_token)
        pace = RenewalPace()
        while hold is not None:
            # renew on THIS hold's TTL (a per-acquire --ttl may be shorter than
            # the manager default)
            await pace.wait(hold.lease, hold.ttl)
            hold = self._holds.get(hold_token)
            backend = self._backend_getter()
            if hold is None or backend is None:
                return
            lease = hold.lease
            try:
                renewed = await asyncio.wait_for(
                    backend.renew_lease(lease, hold.ttl),
                    timeout=STATE_OP_TIMEOUT,
                )
            except TimeoutError:
                continue  # unknown: try again
            except Exception:  # noqa: BLE001 - renewal is best-effort
                continue
            if hold.lease is not lease:
                continue  # acquire() has brought a newer one meanwhile
            if renewed is not None:
                hold.lease, hold.lost = renewed, False
                continue
            # The store also refuses when it can't read or write the lease.
            try:
                seen = await asyncio.wait_for(
                    backend.read_lease(hold.lease.name),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception:  # noqa: BLE001 - unknown: try again
                continue
            if seen is None:
                # unreadable, or free again after a peer's turn. That begins
                # after our lease expires, unless the peer's clock is ahead.
                lost = hold.lease.expires_at <= time.time()
            else:
                lost = seen.holder != hold.lease.holder
            if not lost or hold.lost or hold.lease is not lease:
                continue
            # Leave the hold recorded and flag it lost -- the job believes it
            # still holds the lock, which is the documented at-least-once
            # overlap. Go on trying: an unreadable lease can still be ours.
            hold.lost = True
            logger.warning(
                "job lock %s (%s slot %d) lapsed, so another job may have it; "
                "the job still believes it holds it (at-least-once)",
                hold.name,
                hold.scope,
                hold.slot,
            )

    async def release(self, run_token: str, hold_token: str) -> bool:
        """Release a hold this run owns; return whether it was held."""
        hold = self._holds.get(hold_token)
        if hold is None or hold.run_token != run_token:
            return False
        return await self._release_hold(hold)

    async def _release_hold(self, hold: _LockHold) -> bool:
        self._holds.pop(hold.hold_token, None)
        held = self._run_holds.get(hold.run_token)
        if held is not None:
            held.discard(hold.hold_token)
            if not held:
                self._run_holds.pop(hold.run_token, None)
        if hold.renewer is not None and not hold.renewer.done():
            hold.renewer.cancel()
        backend = self._backend_getter()
        if backend is not None and not hold.lost:
            try:
                await asyncio.wait_for(
                    backend.release_lease(hold.lease), timeout=STATE_OP_TIMEOUT
                )
            except Exception:  # noqa: BLE001 - the TTL frees it regardless
                pass
        return True

    async def release_all(self, run_token: str) -> None:
        """Release every lock a finishing (or gone) run still holds."""
        for hold_token in list(self._run_holds.get(run_token, ())):
            hold = self._holds.get(hold_token)
            if hold is not None:
                await self._release_hold(hold)


class JobStateAPI:
    """The loopback HTTP server plus its per-run token and secret registry.

    Constructed with a *getter* for the current state backend (which the
    scheduler may swap on a config reload), a base lease-holder string, and
    the resolved ``state.jobApi`` config.  Owned by
    :class:`cronstable.cron.Cron`, which registers a run before launching it
    and
    finishes it (dropping its token and secrets, releasing its locks) when it
    ends.
    """

    def __init__(
        self,
        backend_getter: Callable[[], StateBackend | None],
        *,
        base_holder: str,
        config: dict[str, Any],
    ) -> None:
        self._backend_getter = backend_getter
        self._config: dict[str, Any] = {}
        self._runs: dict[str, RunContext] = {}
        self._runner: web.AppRunner | None = None
        self._base_url: str | None = None
        self.locks = JobLockManager(
            lambda: self._backend_getter(),  # stop() replaces it
            base_holder,
            0,  # configure() sets it
            is_run_live=lambda token: token in self._runs,
        )
        self.configure(config)

    # --- lifecycle -------------------------------------------------------

    def configure(self, config: dict[str, Any]) -> bool:
        """Apply ``config`` and return whether the running listener fits it.

        The limits and the lock TTL apply at once. Another address needs a
        new listener: see :meth:`detach_runner`. So does another certificate,
        which ``Cron._maybe_restart_job_api_for_tls`` notices.
        """
        same_address = bool(config.get("enabled", True)) and (
            config.get("listen") == self._config.get("listen")
        )
        if not same_address:
            self._end_access()
        self._config = config
        self._max_value_bytes = int(config.get("maxValueBytes") or 0)
        self._max_artifact_bytes = int(config.get("maxArtifactBytes") or 0)
        self.locks.set_ttl(float(config.get("lockTtlSeconds") or 30))
        return same_address and self._runner is not None

    def _end_access(self) -> None:
        """Refuse the tokens of the running jobs.

        The jobs go on sending them to the old address, where another local
        account can listen now.
        """
        for ctx in self._runs.values():
            ctx.token_bytes = b""

    def detach_runner(self) -> web.AppRunner | None:
        """Give the listener's runner to the caller, who takes it down.

        The runs stay registered and keep their locks.
        """
        runner, self._runner = self._runner, None
        return runner

    @property
    def base_url(self) -> str | None:
        return self._base_url if self._runner is not None else None

    @property
    def cacert(self) -> str | None:
        """The CA path a job needs to verify this endpoint, if any."""
        return (self._config.get("tls") or {}).get("ca") or None

    def _bind_target(self) -> "tuple[str, str, int]":
        """``(scheme, host, port)`` to bind: the configured listen, or the
        ephemeral loopback default."""
        listen = self._config.get("listen")
        if not listen:
            return "http", "127.0.0.1", 0
        text = str(listen)
        if "://" not in text:
            text = "http://" + text
        parsed = urlparse(text)
        scheme = parsed.scheme or "http"
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port if parsed.port is not None else 0
        return scheme, host, port

    def _client_max_size(self) -> int:
        """The transport-level body cap, derived from the configured limits.

        aiohttp defaults ``client_max_size`` to 1 MiB, which would silently
        override ``maxArtifactBytes``/``maxValueBytes`` (a put under the
        64 MiB artifact default would 413 at 1 MiB regardless).  0 in either
        configured limit is the documented "no limit", so the transport cap
        is lifted too (0 disables aiohttp's check); otherwise allow the
        larger limit plus JSON-envelope headroom (string escaping can
        inflate a maxValueBytes value up to 6x on the wire).  The handlers
        still enforce the configured limits with truthful 413s.
        """
        if self._max_value_bytes <= 0 or self._max_artifact_bytes <= 0:
            return 0
        return (
            max(self._max_artifact_bytes, self._max_value_bytes * 6)
            + 64 * 1024
        )

    async def start(self) -> None:
        address, self._base_url = self._base_url, None
        app = web.Application(middlewares=self._middlewares())
        app.add_routes(self._routes())
        runner = web.AppRunner(app, shutdown_timeout=netutil.SHUTDOWN_TIMEOUT)
        await runner.setup()
        scheme, host, port = self._bind_target()
        # Built HERE rather than in __init__ so a bad certificate lands inside
        # the caller's try (Cron._start_job_api catches OSError, and
        # ssl.SSLError is one), degrading to "jobs run without the state
        # endpoint" with a clear log instead of escaping into the state
        # backend's own startup path.
        ssl_context = None
        if scheme == "https":
            tls = self._config.get("tls") or {}
            ssl_context = tlsutil.build_listener_ssl_context(
                tls["cert"], tls["key"], label="state job API"
            )
        site = web.TCPSite(runner, host, port, ssl_context=ssl_context)
        await site.start()
        # read the actually-bound address (the port is OS-assigned when 0).
        bound_host, bound_port = "127.0.0.1", port
        if runner.addresses:
            addr = runner.addresses[0]
            bound_host, bound_port = str(addr[0]), int(addr[1])
        # Advertise the CONFIGURED host rather than the bound one: a wildcard
        # bind reports 0.0.0.0 / ::, which is not an address a job on another
        # host can dial (and on Windows not one it can dial at all). Config
        # validation already refuses a wildcard over https, where it could
        # additionally never match a certificate SAN. Fall back to the bound
        # address only when nothing was configured, i.e. the ephemeral
        # loopback default, where the bound host is the right answer.
        advertise = bound_host
        if self._config.get("listen") and not _is_wildcard_host(host):
            advertise = host
        # getsockname() gives an IPv6 address bare (``::1``), and every job
        # gets this URL as CRONSTABLE_STATE_URL, where ``http://::1:8080``
        # does not parse.
        self._base_url = "{}://{}".format(
            scheme, netutil.netloc(advertise, bound_port)
        )
        if self._base_url != address:
            # `listen` names no port, or the previous start failed
            self._end_access()
        self._runner = runner
        logger.info("state job API listening on %s", self._base_url)

    async def stop(self) -> None:
        # release every still-held lock before dropping the server, so a
        # shutdown does not leave the fleet's locks pinned for a whole TTL.
        # The runs end first, or a waiting one could take a released lock.
        tokens = list(self._runs)
        self._runs.clear()
        for token in tokens:
            await self.locks.release_all(token)
        # a slow request to a listener that was replaced can end after the
        # store has moved, and must not reach the new one
        self._backend_getter = lambda: None
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None

    # --- run registry ----------------------------------------------------

    def register_run(self, ctx: RunContext) -> None:
        self._runs[ctx.token] = ctx

    async def finish_run(self, token: str | None) -> None:
        """Drop a finished run's token/secrets and release its locks."""
        if not token:
            return
        self._runs.pop(token, None)
        await self.locks.release_all(token)

    # --- backend access --------------------------------------------------

    def _backend(self) -> StateBackend:
        backend = self._backend_getter()
        if backend is None:
            raise JobStateError("state backend is unavailable", status=503)
        return backend

    # --- middlewares -----------------------------------------------------

    def _middlewares(self) -> list[Any]:
        @web.middleware
        async def error_mw(request: web.Request, handler: Any) -> Any:
            try:
                return await handler(request)
            except web.HTTPException as ex:
                # No route in this module can reach either disjunct today:
                # nothing here redirects, and the bare-raise guard
                # (tests/_helpers.py) forbids naming a web.HTTP* class
                # outside the reasonless 401. Kept so the arm stays
                # diff-identical with its cron.py twin, and pinned by
                # test_job_api_error_mw_passes_through_non_rewrap_cases
                # rather than left as an uncovered line.
                if ex.status < 400 or ex.content_type == "application/json":
                    raise
                # The local twin of cron._error_envelope_middleware's
                # HTTPException arm, spelled here because this module
                # deliberately does not import cron (see _json_response
                # above). Change one, change the other. The pairing is
                # this arm only: the two modules' body readers
                # deliberately differ on 413, since Cron._web_json_body
                # masks it as a 400 "not valid JSON" while _json_body
                # below re-raises it unmasked.
                #
                # What lands here: the deliberately reasonless 401s from
                # _run, the router's own 404 on an unrouted /v1 path and
                # 405 on a wrong method, and the transport 413 that
                # _json_body re-raises unmasked. aiohttp answers each as
                # text/plain, which is the one shape a job's client cannot
                # parse like the rest. Rewrap, keeping headers the error
                # owns (a 405's Allow) and dropping only the pair that
                # describes the body being replaced.
                headers = {
                    key: value
                    for key, value in dict(ex.headers).items()
                    if key.lower() not in ("content-type", "content-length")
                }
                return web.Response(
                    text=json.dumps({"error": ex.text or ex.reason}),
                    status=ex.status,
                    headers=headers,
                    content_type="application/json",
                )
            except JobStateError as ex:
                # ex.message is the sentence the raise site writes for the
                # caller, and cron.ApiActionError's handler reads the same
                # field.  str(ex) sends the same text, but CodeQL reports
                # any caught exception's text in a response body as
                # py/stack-trace-exposure.  The arm below reads ex.message
                # for the same reason.
                return _json_response({"error": ex.message}, status=ex.status)
            except _json.UnsupportedValue as ex:
                # defense in depth: the value primitives pre-validate via
                # _check_size, but any handler that writes a client value
                # without it would otherwise let a non-portable value surface
                # as a 500.  It is the caller's bad input -> a clean 400.
                return _json_response({"error": ex.message}, status=400)
            except (TimeoutError, OSError, _DocumentUnreadable) as ex:
                # The exception text stays OUT of the body.  An OSError
                # reads "[Errno 13] Permission denied: <absolute document
                # path>", and _DocumentUnreadable is built from exactly
                # that text (state.py), so echoing it would hand the
                # calling job the daemon's store layout and errno.  The
                # caller is a job command, which is a less trusted party
                # than the daemon: it runs the operator's arbitrary shell
                # and may already be demoted to another uid.  Same move as
                # Cron._push_store_unavailable (cron.py): the detail goes
                # to the log an operator reads, the caller gets a fixed
                # sentence.
                logger.warning(
                    "state job API: backend error serving %s: %s",
                    request.rel_url.path,
                    ex,
                )
                return _json_response(
                    {
                        "error": "state backend unavailable; the reason "
                        "is in the cronstable log"
                    },
                    status=503,
                )
            except Exception:  # noqa: BLE001 - the envelope's last arm
                # Without this the 500 was the one status a job's client
                # could not parse like the rest: an unhandled error escaped
                # to aiohttp's own handler, which answers text/plain. The
                # message is fixed and the reason goes to the log, the same
                # no-leak rule the backend arm above follows. Mirrors
                # cron._error_envelope_middleware's last arm.
                logger.exception(
                    "state job API: internal error serving %s",
                    request.rel_url.path,
                )
                return _json_response(
                    {
                        "error": "internal error; the reason is in the "
                        "cronstable log"
                    },
                    status=500,
                )

        return [error_mw]

    def _run(self, request: web.Request) -> RunContext:
        """The authenticated run for ``request``, or raise 401.

        Every handler resolves its caller here rather than through middleware
        request-storage: the bearer token is matched in constant time against
        the (tiny) live run set, so a forged or stale token is rejected before
        any state is touched.
        """
        header = request.headers.get("Authorization", "")
        scheme, _, presented = header.partition(" ")
        if scheme.lower() != "bearer" or not presented:
            # Deliberately reasonless, and the ONE class the bare-raise
            # guard allowlists (tests/_helpers.py). A 401 that said which
            # half of a guess was wrong would let an unauthenticated caller
            # enumerate against it; error_mw still gives the body the JSON
            # envelope, so only the reason is withheld. Same rule as
            # cron.py's auth_middleware.
            raise web.HTTPUnauthorized()
        try:
            # compare as bytes: compare_digest raises TypeError on any
            # non-ASCII str (turning a garbage token into a 500, not a 401),
            # and a header that cannot even encode (surrogates from raw
            # header bytes) can never match a real token.
            presented_bytes = presented.encode("utf-8")
        except UnicodeEncodeError:
            # reasonless by design: see the 401 note above.
            raise web.HTTPUnauthorized() from None
        for ctx in self._runs.values():
            if hmac.compare_digest(presented_bytes, ctx.token_bytes):
                return ctx
        # reasonless by design: see the 401 note above.
        raise web.HTTPUnauthorized()

    def _routes(self) -> list[Any]:
        return [
            web.get("/v1/run", self._h_run),
            web.get("/v1/kv/get", self._h_kv_get),
            web.post("/v1/kv/set", self._h_kv_set),
            web.post("/v1/kv/delete", self._h_kv_delete),
            web.get("/v1/kv/list", self._h_kv_list),
            web.get("/v1/cursor/get", self._h_cursor_get),
            web.post("/v1/cursor/advance", self._h_cursor_advance),
            web.post("/v1/idempotency/claim", self._h_idem_claim),
            web.post("/v1/idempotency/release", self._h_idem_release),
            web.post("/v1/artifact/put", self._h_artifact_put),
            web.get("/v1/artifact/get", self._h_artifact_get),
            web.get("/v1/artifact/list", self._h_artifact_list),
            web.post("/v1/lock/acquire", self._h_lock_acquire),
            web.post("/v1/lock/release", self._h_lock_release),
            web.get("/v1/secret/get", self._h_secret_get),
            web.get("/v1/secret/list", self._h_secret_list),
            web.get("/v1/param/get", self._h_param_get),
            web.get("/v1/param/list", self._h_param_list),
        ]

    # --- request helpers -------------------------------------------------

    def _capped(self, request: web.Request) -> web.Request:
        """``request`` with the body cap of the present limits."""
        return request.clone(client_max_size=self._client_max_size())

    async def _json_body(self, request: web.Request) -> dict[str, Any]:
        if not request.can_read_body:
            return {}
        try:
            body = await self._capped(request).json()
        except web.HTTPRequestEntityTooLarge:
            # the transport cap fired while reading the body: that is a
            # truthful 413, not "not valid JSON" -- let it out unmasked.
            raise
        except Exception as ex:  # noqa: BLE001 - a malformed body is a 400
            raise JobStateError("request body is not valid JSON") from ex
        if not isinstance(body, dict):
            raise JobStateError("request body must be a JSON object")
        return body

    @staticmethod
    def _scope(ctx: RunContext, given: str | None) -> str:
        """The scope a call may act in, authorising any explicitly-named one.

        A run always reaches its own ``default_scope`` and the conventional
        shared ``global`` namespace (the documented ``--global`` coordination
        path); any OTHER name must be in the job's configured
        ``stateAllowedScopes`` -- otherwise it is most likely another job's
        own name, i.e. that job's private scope, and letting it through would
        let one job read, overwrite or destroy an unrelated job's state.
        """
        if not given:
            return ctx.default_scope
        if (
            given != ctx.default_scope
            and given != GLOBAL_SCOPE
            and given not in ctx.allowed_scopes
        ):
            raise JobStateError(
                "scope {!r} is not permitted for job {!r}; add it to "
                "stateAllowedScopes to allow this job to use it".format(
                    given, ctx.job_name
                ),
                status=403,
            )
        return given

    @staticmethod
    def _require(value: Any, what: str) -> str:
        # a JSON body reaches us as arbitrary types: a number, a bool or a
        # container satisfies a bare truthiness test and only fails much
        # later inside a string-only encoder (state._fs_safe), as a 500.
        # Every required field is a string, so say so here, as a 400.
        if value is not None and not isinstance(value, str):
            raise JobStateError("{} must be a string".format(what))
        if not value:
            raise JobStateError("{} is required".format(what))
        return value

    # --- handlers: run ---------------------------------------------------

    async def _h_run(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        return _json_response(
            {
                "runId": ctx.run_id,
                "job": ctx.job_name,
                "attempt": ctx.attempt,
                "scheduledAt": ctx.scheduled_at,
                "host": ctx.host,
                "defaultScope": ctx.default_scope,
            }
        )

    # --- handlers: kv ----------------------------------------------------

    async def _h_kv_get(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        scope = self._scope(ctx, request.query.get("scope"))
        key = self._require(request.query.get("key"), "key")
        body = await jobstate.kv_get(self._backend(), scope, key)
        if body is None:
            raise JobStateError(
                "key {!r} is not set in scope {!r}".format(key, scope),
                status=404,
            )
        return _json_response(
            {"value": body.get("value"), "updatedAt": body.get("updatedAt")}
        )

    async def _h_kv_set(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        payload = await self._json_body(request)
        scope = self._scope(ctx, payload.get("scope"))
        key = self._require(payload.get("key"), "key")
        body = await jobstate.kv_set(
            self._backend(),
            scope,
            key,
            payload.get("value"),
            max_bytes=self._max_value_bytes,
        )
        return _json_response({"ok": True, "updatedAt": body["updatedAt"]})

    async def _h_kv_delete(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        payload = await self._json_body(request)
        scope = self._scope(ctx, payload.get("scope"))
        key = self._require(payload.get("key"), "key")
        existed = await jobstate.kv_delete(self._backend(), scope, key)
        return _json_response({"existed": existed})

    async def _h_kv_list(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        scope = self._scope(ctx, request.query.get("scope"))
        bodies = await jobstate.kv_list(self._backend(), scope)
        return _json_response(
            {
                "scope": scope,
                "keys": [
                    {
                        "key": b.get("key"),
                        "value": b.get("value"),
                        "updatedAt": b.get("updatedAt"),
                    }
                    for b in bodies
                ],
            }
        )

    # --- handlers: cursor ------------------------------------------------

    async def _h_cursor_get(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        scope = self._scope(ctx, request.query.get("scope"))
        name = self._require(request.query.get("name"), "name")
        body = await jobstate.cursor_get(self._backend(), scope, name)
        if body is None:
            raise JobStateError(
                "cursor {!r} is not set in scope {!r}".format(name, scope),
                status=404,
            )
        return _json_response(
            {"value": body.get("value"), "updatedAt": body.get("updatedAt")}
        )

    async def _h_cursor_advance(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        payload = await self._json_body(request)
        scope = self._scope(ctx, payload.get("scope"))
        name = self._require(payload.get("name"), "name")
        if "value" not in payload:
            raise JobStateError("value is required")
        result = await jobstate.cursor_advance(
            self._backend(),
            scope,
            name,
            payload["value"],
            force=bool(payload.get("force")),
            max_bytes=self._max_value_bytes,
        )
        return _json_response(result)

    # --- handlers: idempotency -------------------------------------------

    async def _h_idem_claim(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        payload = await self._json_body(request)
        scope = self._scope(ctx, payload.get("scope"))
        key = self._require(payload.get("key"), "key")
        try:
            ttl = float(payload.get("ttl") or 0.0)
        except (TypeError, ValueError) as ex:
            raise JobStateError("ttl must be a number") from ex
        if not math.isfinite(ttl):
            # inf would make the claim's expiresAt non-finite, which the
            # store refuses to write.
            raise JobStateError("ttl must be a finite number")
        result = await jobstate.idempotency_claim(
            self._backend(), scope, key, ttl=ttl
        )
        return _json_response(result)

    async def _h_idem_release(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        payload = await self._json_body(request)
        scope = self._scope(ctx, payload.get("scope"))
        key = self._require(payload.get("key"), "key")
        released = await jobstate.idempotency_release(
            self._backend(), scope, key
        )
        return _json_response({"released": released})

    # --- handlers: artifact ----------------------------------------------

    async def _h_artifact_put(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        scope = self._scope(ctx, request.query.get("scope"))
        name = self._require(request.query.get("name"), "name")
        data = await self._capped(request).read()
        record = await jobstate.artifact_put(
            self._backend(),
            scope,
            name,
            data,
            max_bytes=self._max_artifact_bytes,
        )
        return _json_response(
            {"sha256": record["sha256"], "size": record["size"]}
        )

    async def _h_artifact_get(
        self, request: web.Request
    ) -> web.StreamResponse:
        ctx = self._run(request)
        scope = self._scope(ctx, request.query.get("scope"))
        name = self._require(request.query.get("name"), "name")
        got = await jobstate.artifact_get(self._backend(), scope, name)
        if got is None:
            # naming the scope is the useful half: it defaults to the
            # run's own job name, so a caller who omitted it and looked in
            # the wrong namespace otherwise has nothing to go on.
            raise JobStateError(
                "artifact {!r} not found in scope {!r}".format(name, scope),
                status=404,
            )
        record, data = got
        return web.Response(
            body=data,
            content_type="application/octet-stream",
            headers={
                "X-Cronstable-Sha256": str(record.get("sha256", "")),
                "X-Cronstable-Size": str(record.get("size", len(data))),
            },
        )

    async def _h_artifact_list(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        scope = self._scope(ctx, request.query.get("scope"))
        listing = await jobstate.artifact_list(self._backend(), scope)
        return _json_response(
            {
                "scope": scope,
                "artifacts": [
                    {
                        "name": r.get("name"),
                        "sha256": r.get("sha256"),
                        "size": r.get("size"),
                        "at": r.get("at"),
                    }
                    for r in listing
                ],
            }
        )

    # --- handlers: lock --------------------------------------------------

    async def _h_lock_acquire(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        payload = await self._json_body(request)
        scope = self._scope(ctx, payload.get("scope"))
        name = self._require(payload.get("name"), "name")
        # int()/float() raise OverflowError -- not ValueError -- for a
        # non-finite or arbitrarily-wide JSON number, both of which stdlib
        # json.loads produces without complaint from a well-formed body.
        try:
            permits = int(payload.get("permits", 1))
        except (TypeError, ValueError, OverflowError) as ex:
            raise JobStateError("permits must be an integer") from ex
        ttl = payload.get("ttl")
        try:
            ttl_seconds = float(ttl) if ttl is not None else None
            block_seconds = float(payload.get("blockSeconds") or 0.0)
        except (TypeError, ValueError, OverflowError) as ex:
            raise JobStateError("ttl and blockSeconds must be numbers") from ex
        for label, value in (
            ("ttl", ttl_seconds),
            ("blockSeconds", block_seconds),
        ):
            if value is not None and not math.isfinite(value):
                raise JobStateError("{} must be a finite number".format(label))
        result = await self.locks.acquire(
            ctx.token,
            scope,
            name,
            permits=permits,
            ttl=ttl_seconds,
            wait=bool(payload.get("wait")),
            block_seconds=block_seconds,
        )
        return _json_response(result)

    async def _h_lock_release(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        payload = await self._json_body(request)
        token = self._require(payload.get("token"), "token")
        released = await self.locks.release(ctx.token, token)
        return _json_response({"released": released})

    # --- handlers: secret ------------------------------------------------

    async def _h_secret_get(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        name = self._require(request.query.get("name"), "name")
        if name not in ctx.secrets:
            # naming it leaks nothing: the caller supplied the name, and
            # the status already says it is not staged. The VALUE is what
            # this endpoint guards.
            raise JobStateError(
                "secret {!r} is not staged for this run".format(name),
                status=404,
            )
        return _json_response({"value": ctx.secrets[name]})

    async def _h_secret_list(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        return _json_response({"names": sorted(ctx.secrets)})

    # --- handlers: param -------------------------------------------------

    async def _h_param_get(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        name = self._require(request.query.get("name"), "name")
        if name not in ctx.params:
            raise JobStateError(
                "this run has no parameter {!r}".format(name), status=404
            )
        return _json_response({"value": ctx.params[name]})

    async def _h_param_list(self, request: web.Request) -> web.Response:
        ctx = self._run(request)
        return _json_response({"params": ctx.params})

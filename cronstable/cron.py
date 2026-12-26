# PEP 563 string annotations: the many `web.Request` / `web.Response`
# signatures below must never evaluate at def time, or importing this module
# would pull in aiohttp (see the _AiohttpDoor block after the imports).
from __future__ import annotations

import asyncio
import asyncio.subprocess
import contextlib
import copy
import datetime
import errno
import gc
import hashlib
import heapq
import hmac
import importlib.resources
import itertools
import json
import logging
import logging.config
import os
import secrets
import socket
import ssl
import stat
import sys
import time
import weakref
import zlib
from collections import defaultdict, deque
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Iterable,
)
from dataclasses import dataclass, field
from functools import lru_cache, partial, wraps
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    NamedTuple,
    TypeVar,
)
from urllib.parse import urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

if TYPE_CHECKING:  # the loopback job-state API is imported lazily at runtime
    import aiohttp
    from aiohttp import web

    from cronstable._webkeys import WebAppSettings
    from cronstable.jobapi import JobStateAPI

import cronstable.dag
import cronstable.version
from cronstable import (
    _gzip,
    _json,
    discovery,
    limits,
    netutil,
    pairlink,
    platform,
    push,
    statsd,
    tlsutil,
)
from cronstable import params as run_params
from cronstable._gzip import gzip_body as _gzip_body
from cronstable._gzip import gzip_static as _gzip_static
from cronstable.badge import (
    BADGE_STYLES,
    VERDICT_COLORS,
    fleet_message,
    job_verdict,
    label_error,
    render_badge,
)
from cronstable.config import (
    WEB_TOKEN_SCOPES,
    ClusterConfig,
    ConfigError,
    CronstableConfig,
    DagConfig,
    JobConfig,
    JobDefaults,
    LoggingConfig,
    MCPConfig,
    StateConfig,
    WebConfig,
    capped_jobs,
    cluster_config_warnings,
    entry_read_waits,
    parse_config_string,
    parse_config_with_sources,
    parsed_entry_drained,
    parsed_listing_unchanged,
    parsed_sources_unchanged,
    resolve_badges_config,
    resolve_bonjour_config,
    validate_pools,
)
from cronstable.cronexpr import CronTab
from cronstable.croninfo import (
    PRESSURE_DEFAULT_HOURS,
    PRESSURE_MAX_HOURS,
    PREVIEW_COUNT_DEFAULT,
    PREVIEW_COUNT_MAX,
    ScheduleEntry,
    describe_cron,
    duplicate_schedules,
    schedule_pressure,
    schedule_preview,
    suggest_slot,
    why_no_run,
    zone_from_name,
)
from cronstable.dagrun import (
    DAG_CATCHUP_STREAM_PREFIX,
    BackfillUnavailable,
    DagScheduler,
    TriggerConflict,
    TriggerInputError,
)
from cronstable.fingerprint import job_digest_cached, job_set_id
from cronstable.ical import CalendarEntry, render_calendar
from cronstable.job import (
    JobOutputStream,
    JobRetryState,
    NotifyEventContext,
    RunningJob,
    SlaBreachContext,
    close_event_log_writers,
    report_config_enabled,
    report_event,
    report_hostname,
    report_sla_breach,
    retire_event_log_writers,
    schedule_string,
)
from cronstable.leadership import LeadershipBackend, make_backend
from cronstable.limits import LimitsRecord
from cronstable.params import ParamError, ParamScopeError
from cronstable.pools import (
    POOL_UNAVAILABLE,
    PoolError,
    PoolScheduler,
    Ticket,
)
from cronstable.prometheus import (
    CONTENT_TYPE_OPENMETRICS,
    CONTENT_TYPE_TEXT,
    PrometheusMetrics,
    resolve_metrics_config,
)
from cronstable.recovery import RecoveryError, RecoveryUnavailable
from cronstable.redact import redact_lines
from cronstable.resources import (
    NodeResourceSampler,
    ResourceUsage,
    resolve_node_history_config,
)
from cronstable.state import (
    INFLIGHT_STREAM_PREFIX,
    REBOOT_STREAM_PREFIX,
    RETRY_STREAM_PREFIX,
    Lease,
    RenewalPace,
    StateBackend,
    _DocumentUnreadable,
    make_state_backend,
    store_identity,
)

# What a recovery request raises when the store cannot answer it.
# _DocumentUnreadable covers a record or a document that cannot be read.
# Catch these ahead of RecoveryError: RecoveryUnavailable is one.
_RECOVERY_UNAVAILABLE = (
    RecoveryUnavailable,
    OSError,
    TimeoutError,
    _DocumentUnreadable,
)

# What a backfill request raises when the store cannot answer it.
_BACKFILL_UNAVAILABLE = (
    BackfillUnavailable,
    OSError,
    TimeoutError,
    _DocumentUnreadable,
)


class _AiohttpDoor:
    """Stand-in for ``aiohttp`` / ``aiohttp.web`` that imports on first touch.

    aiohttp is 144 ms and 14 MB of RSS, roughly half the time of importing
    this module and a bit under a third of its memory, and every one of its
    consumers here is optional: the web listener, the cluster gossip client,
    the push relay. A daemon with none of them configured avoids loading the
    web stack, as does every offline caller that merely reaches into this
    module for a constant or a helper (``cronstable state gc`` and friends go
    through state_admin, which imports the stream prefixes from here).

    A module-level ``__getattr__`` (PEP 562) cannot do this job: it is
    consulted for attribute access on the module object from outside, not for
    the ``LOAD_GLOBAL`` that a ``web.Response(...)`` inside this file compiles
    to. An instance in the module globals is, so ``web`` and ``aiohttp`` are
    bound to one of these instead of to the modules themselves.

    The first attribute access rebinds BOTH globals to the real modules, so the
    proxy is passed exactly once per process: after that ``web.Response`` is an
    ordinary module attribute lookup with no indirection, which matters because
    it sits on every request path. ``__slots__`` is here to keep the proxy
    small, NOT to stop recursion: what stops it is that ``__init__`` always
    binds ``_target``, since an unset slot falls into ``__getattr__``, which
    reads ``self._target``, which falls into ``__getattr__``. Any path that
    builds one of these without running ``__init__`` therefore recurses;
    ``__new__``, ``copy.copy``, ``copy.deepcopy`` and ``pickle.loads`` all do
    (verified). Nothing copies or pickles these globals today, so this is a
    constraint on future edits rather than a live bug: adding a second slot,
    a ``__reduce__``, or anything that reconstructs the proxy needs the
    ``_target`` lookup made recursion-proof first.

    The two figures above are the marginal cost of opening this door, measured
    in CI (run 31170258121, which compared a door-open tree against a
    door-closed one): ``startup.import_daemon`` 179 ms to 323 ms and
    ``mem.rss_daemon_import`` 35.4 MB to 49.1 MB. They are quoted again at the
    other deferral sites (:func:`_access_log_class`, ``job.py``'s webhook
    reporter, ``push.py``'s relay client) and gated as a COUNT by
    ``tests/test_perf_invariants.py``, which fails if importing this module
    loads any aiohttp at all.
    """

    __slots__ = ("_target",)

    def __init__(self, target: str) -> None:
        self._target = target

    def __getattr__(self, name: str) -> Any:
        import aiohttp
        from aiohttp import web

        namespace = globals()
        namespace["aiohttp"] = aiohttp
        namespace["web"] = web
        return getattr(namespace[self._target], name)


if not TYPE_CHECKING:
    aiohttp = _AiohttpDoor("aiohttp")
    web = _AiohttpDoor("web")

logger = logging.getLogger("cronstable")
WAKEUP_INTERVAL = datetime.timedelta(minutes=1)
# Floor on subsystem wake hints (Cron._sleep_interval); only a real due
# fire may drive the sleep below this, so near-zero hints cannot busy-spin.
MIN_TICK_SLEEP = 0.02
# Max lateness replayed after a slow pass or clock jump (Cron._advance);
# past it only the current slot fires inline; onMissed recovery is detached.
CATCHUP_LIMIT = datetime.timedelta(seconds=10)
# Cap on onMissed: run-all replays per job when no startingDeadlineSeconds
# bounds the window; run-once always launches exactly once.
MAX_CATCHUP_OCCURRENCES = 100
# Finished runs retained per job, in memory only (web UI history/stats).
RUN_HISTORY_LIMIT = 50

#: Boot warm-up read parallelism; matches the filesystem store's 16-slot
#: bulk lane and bounds a hung mount to ~one STATE_OP_TIMEOUT of boot delay.
_REHYDRATE_CONCURRENCY = 16

#: Cap on same-slot subprocess spawns per loop pass (spawn work is
#: synchronous on the loop). Held only across RunningJob.start() itself.
_SPAWN_BURST_LIMIT = 16
# First ledger page _depends_on_past_ok reads; widens to RUN_HISTORY_LIMIT
# only when the whole probe page is non-run outcomes.
DEPENDS_GATE_PROBE = 8
# Run summaries inlined per job in /jobs; full history at /jobs/{name}/runs.
JOBS_INLINE_HISTORY = 20
# Durable finished-run ledger, one stream per job, scoped by JOB NAME so
# history survives an ordinary config reload.
RUN_STREAM_PREFIX = "runs/"
# Archived captured output (opt-in archiveOutput), pruned to maxRunsPerJob.
LOG_STREAM_PREFIX = "logs/"
# Catch-up checkpoints: "open" intent before a backfill, "close" after, so a
# restart resumes from the intent's watermark. At-least-once by design.
CATCHUP_STREAM_PREFIX = "catchup/"
# Checkpoint records retained per job (each cycle writes two).
CATCHUP_STREAM_KEEP = 8
# Cap on awaited state READS from scheduling paths: a hung mount degrades
# stateful features, never stalls scheduling.
STATE_OP_TIMEOUT = 10.0
# Total store wait in a manual start's cluster slot claim: the API answers
# before the dashboards' request timeouts (15 s in the TUI, 20 s on the page).
MANUAL_START_STORE_BUDGET = 10.0
# Cap on the tracked fire-and-forget write set; sheds new best-effort
# writes against a wedged store instead of growing without bound.
MAX_PENDING_STATE_WRITES = 8192
# Retry cadence when catch-up could not resolve (backend/cluster not ready).
CATCHUP_RECHECK_INTERVAL = 30.0
#: Passes a job whose catch-up pin cannot be read or closed stays
#: unresolved before it latches with the pin left open: a store outage
#: must not keep re-evaluating (and re-listing) jobs nothing will backfill
#: for its whole length; the next boot reads the pin as it always has.
CATCHUP_PIN_RETRIES = 3
# Idle wait between serialized backfill launches (pacing, not correctness);
# Forbid waits unbounded because launching would be swallowed.
CATCHUP_IDLE_WAIT_LIMIT = 30.0
# Gate re-check floor so a tiny backoff cannot hot-loop on a closed cluster
# gate. See schedule_retry_job.
RETRY_GATE_RECHECK_FLOOR = 1.0
# Ladder records retained per job (only the newest is ever read back, or a
# host's own newest, see _records_kept).
RETRY_STREAM_KEEP = 8
# @reboot markers retained per job; several standalone hosts may share one
# store.
REBOOT_STREAM_KEEP = 32
# Other records retained per @reboot job on a shared store: the newest of
# each host, but not of every container that ever ran.
PEER_STREAM_KEEP = 256
# Slack comparing DERIVED boot times (now - uptime) across NTP steps; an
# exact boot_id (Linux) is used instead where available.
BOOT_TIME_TOLERANCE = 60.0
# Per-HOST job manifests anchoring cross-jobset GC. MUST stay per-host: a
# shared count-pruned stream's span shrinks as the fleet grows, eventually
# falling under gcGraceSeconds and deferring GC forever.
MANIFEST_STREAM_PREFIX = "manifests/"
# Per-host retention; GC also refuses to run until retained history
# provably covers one full grace window.
MANIFEST_STREAM_KEEP = 512
# Cap on per-host manifest streams read per GC pass; truncation is logged.
MANIFEST_HOSTS_CAP = 2000
# Manifest re-record and GC cadences. Loop-clock gated, per process.
STATE_MANIFEST_INTERVAL = 21600.0
STATE_GC_INTERVAL = 86400.0
# How long a host counts as live after its newest sign of life on the
# store: a manifest, which a running node re-records every
# STATE_MANIFEST_INTERVAL, or a DAG task it started (see _peer_dag_engines).
# Bounds how long a stopped or decommissioned host counts toward the DAG
# fleet warning.
MANIFEST_LIVE_SECONDS = 2 * STATE_MANIFEST_INTERVAL
# Store-hit cadence for the paused/ refresh and foreign-retry claim scans
# (single-flight only stops overlap). Just under a minute so a pass landing
# a hair early still sweeps instead of halving the cadence.
PAUSE_REFRESH_INTERVAL = 55.0
RETRY_CLAIM_INTERVAL = 55.0
# Bound on one GC pass so a wedged mount cannot leave the single-flight
# _gc_task pending and silently disable GC for the process.
STATE_GC_TIMEOUT = 600.0
# Durable Prometheus counter snapshots, host-scoped (a restart reclaims the
# host name, unlike the backend's per-process instance id).
COUNTER_STREAM_PREFIX = "counters/"
COUNTER_STREAM_KEEP = 4
# Floor between counter snapshots (they ride the per-run persist task); the
# tail is flushed at shutdown.
COUNTER_SNAPSHOT_INTERVAL = 15.0
# In-flight records retained per job.
INFLIGHT_STREAM_KEEP = 8
# Slot-signalling stream (cluster-scoped Replace cancels); the slot LEASE
# shares the same "slots/<name>" name in the lease namespace.
SLOT_STREAM_PREFIX = "slots/"
SLOT_STREAM_KEEP = 8
# Lease serializing cross-node retry claims; TTL bounds a crashed claimer.
RETRY_CLAIM_PREFIX = "retry-claim/"
RETRY_CLAIM_TTL = 30.0
# Staleness before a foreign pending retry may be claimed; covers a live
# owner firing late only. The consume-time newest-record re-check under the
# claim lease is what prevents a double-fire, and is load-bearing.
RETRY_CLAIM_GRACE = 30.0
# Runtime pause defaults, hard ceiling (30 days), and audit-field caps.
PAUSE_DEFAULT_SECONDS = 3600
PAUSE_MAX_SECONDS = 2592000
PAUSE_NOTE_MAX = 500
PAUSE_BY_MAX = 100
# Recovery request caps: tasks listed per request, and the plan token's
# length (a SHA-256 hex digest).
RECOVERY_TASKS_MAX = 2000
PLAN_TOKEN_LENGTH = 64
# Durable pause stream, newest wins; expiry is reader-enforced (see
# _pause_active) and every node sharing the store honors a pause.
PAUSE_STREAM_PREFIX = "paused/"
PAUSE_STREAM_KEEP = 8
# SLA check labels (the sla config keys minus "Seconds"): one vocabulary for
# the breach latch, metric labels, payload "check" field and {{sla_check}}.
SLA_CHECK_STALE = "maxTimeSinceSuccess"
SLA_CHECK_LATE = "lateAfter"
SLA_CHECK_RUNTIME = "maxRuntime"
# The only check names ever keyed into _sla_state; latch bookkeeping walks
# these three, keeping a widespread breach O(jobs).
SLA_CHECKS = (SLA_CHECK_STALE, SLA_CHECK_LATE, SLA_CHECK_RUNTIME)
# The sla config key behind each check; a check is configured while its key
# is not null.
SLA_CHECK_KEYS = {
    SLA_CHECK_STALE: "maxTimeSinceSuccessSeconds",
    SLA_CHECK_LATE: "lateAfterSeconds",
    SLA_CHECK_RUNTIME: "maxRuntimeSeconds",
}
# Boot ledger re-read depth when the warm window holds no success at all
# (maxTimeSinceSuccess jobs only).
SLA_SUCCESS_SCAN_LIMIT = 1000
# Cap on the ledger re-read for a job's last real run after a boot, and its
# depth under unbounded retention (maxRunsPerJob <= 0).
LAST_RUN_SCAN_LIMIT = 10000
# Pause windows kept per job for the staleness credit; overflow drops the
# oldest, understating the credit rather than overstating it.
SLA_PAUSE_SPANS_MAX = 64
# Aggregation windows for GET /jobs/{name}/trends (label, seconds).
TREND_WINDOWS: tuple[tuple[str, float], ...] = (
    ("1h", 3600.0),
    ("24h", 86400.0),
    ("7d", 604800.0),
    ("30d", 2592000.0),
)
# Newest ledger records read per trends request (bounds unbounded-retention
# scans on every dashboard poll).
TREND_SCAN_LIMIT = 5000
# Trends payload TTL; a locally finished run busts the cache, so this only
# bounds re-reads of other cluster nodes' ledger writes.
JOB_TRENDS_CACHE_TTL = 5.0
# Served without bearer auth: only the UI page, which carries no secrets.
WEB_PUBLIC_PATHS = frozenset({"/"})

# Methods the cross-site Origin gate waves through (reads mutate nothing);
# OPTIONS passes so the /mcp CORS preflight keeps answering.
WEB_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
# Paths enforcing their OWN Origin allow-list (/mcp validates against
# mcp.allowedOrigins); gating here too would 403 an allow-listed client.
WEB_ORIGIN_EXEMPT_PATHS = frozenset({"/mcp"})

# What the scalar web.authToken grants; `control`, `approve`, and `params`
# imply `view`, expanded by _effective_web_scopes at token-resolution time.
_WEB_ALL_SCOPES = frozenset(WEB_TOKEN_SCOPES)

# The scope a caller holds, on top of the route's own, to choose run
# parameter values. No route requires it by itself: the methods that start
# runs check it where they resolve the values (cronstable.params.for_run)
# or reuse a finished run's (cronstable.params.check_reuse).
WEB_PARAMS_SCOPE = run_params.SCOPE
# What a recovery needs that scope for, as its 403 words it.
_WEB_RECOVERY_ACTION = (
    "recover a run with parameter values other than the declared defaults"
)

# Routes whose required scope differs from the method default (safe method
# -> `view`, else `control`), keyed by canonical path. Unlisted routes use
# the method default, so new routes cannot slip through unguarded.
_WEB_SCOPE_OVERRIDES = {
    # the DAG approval-gate decision is the one action gated by `approve`.
    "/dags/{name}/runs/{run_key}/tasks/{taskkey}/decision": "approve",
    # /mcp opens to `view`; each tool then demands its REST twin's scope
    # (mcp.MCPHandler._m_tools_call).
    "/mcp": "view",
}

# The challenge every 401 carries (RFC 9110). Browsers open no sign-in
# dialog for the Bearer scheme.
_WWW_AUTHENTICATE = {"WWW-Authenticate": 'Bearer realm="cronstable"'}

# Routes a view-scoped anonymous grant (web.anonymousScopes) deliberately
# does not cover, keyed by canonical path like _WEB_SCOPE_OVERRIDES, each
# with what its refusal names. The device registry names every paired phone
# (name, platform, createdBy): a token-holding viewer may see it, an
# anonymous stranger may not. /mcp serves agents, which carry a token.
_WEB_ANONYMOUS_EXCLUDED = {
    "/push/devices": "device access",
    "/mcp": "MCP access",
}

# Fallback base for the dashboard's pairing deep link while no push section
# is applied. With one, /whoami derives the base from push.relay.url's
# origin, so a self-hosted relay keeps camera pairing on its own domain.
WEB_PAIR_LINK_FALLBACK = pairlink.PAIR_LINK_FALLBACK

# The web API's complete route table: (method, path, handler, gate).
# `handler` names a Cron method except "mcp"-gated rows (MCPHandler);
# `gate` marks conditionally registered groups (None, "mcp", "metrics",
# "ui", "badges"). start_stop_web_app builds the aiohttp routes from it
# and tests/test_openapi.py diffs it (plus _WEB_SCOPE_OVERRIDES' keys)
# against docs/openapi.yaml. Rows keep registration order; append
# conditional groups at the end.
WEB_ROUTES: "tuple[tuple[str, str, str, str | None], ...]" = (
    ("GET", "/version", "_web_get_version", None),
    ("GET", "/job-set-id", "_web_job_set_id", None),
    ("GET", "/cluster", "_web_get_cluster", None),
    ("GET", "/fleet", "_web_get_fleet", None),
    ("GET", "/node", "_web_get_node", None),
    ("GET", "/node/history", "_web_node_history", None),
    ("GET", "/status", "_web_get_status", None),
    ("GET", "/summary", "_web_get_summary", None),
    ("GET", "/schedule/preview", "_web_schedule_preview", None),
    ("GET", "/schedule/pressure", "_web_schedule_pressure", None),
    ("GET", "/schedule/duplicates", "_web_schedule_duplicates", None),
    ("GET", "/schedule/suggest", "_web_schedule_suggest", None),
    ("GET", "/schedule/why", "_web_schedule_why", None),
    ("GET", "/calendar.ics", "_web_calendar", None),
    ("GET", "/jobs", "_web_list_jobs", None),
    # top-level on purpose: /jobs/activity would shadow a job named
    # "activity" under the /jobs/{name} dynamic route.
    ("GET", "/activity", "_web_get_activity", None),
    ("GET", "/jobs/{name}", "_web_get_job", None),
    ("GET", "/jobs/{name}/runs", "_web_job_runs", None),
    ("GET", "/jobs/{name}/calendar.ics", "_web_job_calendar", None),
    ("GET", "/jobs/{name}/resources", "_web_job_resources", None),
    ("GET", "/jobs/{name}/trends", "_web_job_trends", None),
    ("POST", "/jobs/{name}/start", "_web_start_job", None),
    ("POST", "/jobs/{name}/cancel", "_web_cancel_job", None),
    ("POST", "/jobs/{name}/pause", "_web_pause_job", None),
    ("POST", "/jobs/{name}/resume", "_web_resume_job", None),
    ("GET", "/jobs/{name}/logs", "_web_job_logs", None),
    # DAG introspection + control
    ("GET", "/dags", "_web_list_dags", None),
    ("GET", "/dags/{name}/runs", "_web_dag_runs", None),
    ("GET", "/dags/{name}/runs/{run_key}", "_web_dag_run", None),
    ("GET", "/dags/{name}/runs/{run_key}/xcom", "_web_dag_xcom", None),
    (
        "GET",
        "/dags/{name}/runs/{run_key}/tasks/{taskkey}/logs",
        "_web_dag_task_logs",
        None,
    ),
    ("POST", "/dags/{name}/trigger", "_web_dag_trigger", None),
    ("POST", "/dags/{name}/backfill", "_web_dag_backfill", None),
    ("GET", "/pools", "_web_pools", None),
    ("POST", "/pools/{name}/queue/{key}/cancel", "_web_pool_cancel", None),
    ("POST", "/dags/{name}/runs/{run_key}/recover", "_web_dag_recover", None),
    ("POST", "/dags/{name}/recover", "_web_dag_recover_range", None),
    (
        "POST",
        "/dags/{name}/runs/{run_key}/tasks/{taskkey}/decision",
        "_web_dag_decision",
        None,
    ),
    # durable state inspector (KV values redacted, records in full)
    ("GET", "/state", "_web_state", None),
    ("GET", "/state/documents", "_web_state_documents", None),
    ("GET", "/state/records", "_web_state_records", None),
    # bearer-token introspection: which token authenticated me, what scopes
    ("GET", "/whoami", "_web_whoami", None),
    # push pairing registry; registered unconditionally so a reload adding
    # `push:` needs no web-app restart (handlers 404 until configured).
    ("GET", "/push/devices", "_web_push_devices", None),
    ("POST", "/push/devices", "_web_push_pair", None),
    ("DELETE", "/push/devices/{id}", "_web_push_revoke", None),
    ("POST", "/push/devices/{id}/test", "_web_push_test", None),
    # Daemon lifecycle: the graceful stop for deployments with no console
    # to press Ctrl-C in (service wrappers, supervisors, headless boxes;
    # on Windows there is no SIGTERM to send). The handler refuses unless
    # the request was bearer-token authenticated, so an unauthenticated
    # local listener never hands every local process a stop switch.
    ("POST", "/shutdown", "_web_shutdown", None),
    # /mcp is NEVER in WEB_PUBLIC_PATHS: it inherits the bearer-token gate
    # (and the `view` scope override above) on every method.
    ("POST", "/mcp", "handle_http", "mcp"),
    ("GET", "/mcp", "handle_http_get", "mcp"),
    ("OPTIONS", "/mcp", "handle_options", "mcp"),
    ("GET", "/metrics", "_web_metrics", "metrics"),
    ("GET", "/", "_web_index", "ui"),
    ("GET", "/badge.svg", "_web_fleet_badge", "badges"),
    ("GET", "/jobs/{name}/badge.svg", "_web_job_badge", "badges"),
)

# The status badge routes, by canonical path. web.badges.public serves them
# without bearer auth, so a README or wiki can embed them: each badge shows
# one name and one verdict, and every other route keeps the token gate.
WEB_BADGE_ROUTES = frozenset(
    path for _method, path, _handler, gate in WEB_ROUTES if gate == "badges"
)


def _effective_web_scopes(scopes: Iterable[str]) -> "frozenset[str]":
    """Expand declared token scopes: ``control``, ``approve``, and
    ``params`` imply ``view`` (an action UI must read state first)."""
    effective = set(scopes)
    if effective & {"control", "approve", WEB_PARAMS_SCOPE}:
        effective.add("view")
    return frozenset(effective)


def _web_public_paths(
    ui_enabled: bool, metrics_config: dict[str, Any] | None
) -> "frozenset[str]":
    """The literal paths an authenticated web app serves without a token."""
    # the UI page is served unauthenticated (it holds no data); the
    # browser then sends the token on every data request.
    public = set(WEB_PUBLIC_PATHS) if ui_enabled else set()
    if metrics_config is not None and metrics_config["public"]:
        # deliberate operator opt-out for scrapers that cannot send a
        # bearer token; everything else stays gated.
        public.add("/metrics")
    return frozenset(public)


def _web_public_routes(
    badges_config: dict[str, Any] | None,
) -> "frozenset[str]":
    """The routes, by canonical path, served without a token."""
    if badges_config is not None and badges_config["public"]:
        # the operator's opt-in for embedding: image fetchers (GitHub's
        # camo, a wiki) cannot send a bearer token.
        return WEB_BADGE_ROUTES
    return frozenset()


def _route_canonical(request) -> str | None:
    """The matched route's canonical path, such as ``/jobs/{name}``.

    ``None`` when the router matched no resource (a path about to 404),
    and for a stand-in request that carries no route at all.
    """
    route = getattr(getattr(request, "match_info", None), "route", None)
    return getattr(getattr(route, "resource", None), "canonical", None)


def _required_web_scope(request) -> str:
    """The scope a request must hold, from its matched route and method.

    Safe methods default to ``view``, mutating ones to ``control``, with
    _WEB_SCOPE_OVERRIDES on top. An unmatched route (about to 404) falls
    back to the method default but is still authenticated first.
    """
    route = request.match_info.route
    resource = getattr(route, "resource", None)
    if resource is not None:
        override = _WEB_SCOPE_OVERRIDES.get(resource.canonical)
        if override is not None:
            return override
    if request.method in WEB_SAFE_METHODS:
        return "view"
    return "control"


#: Request-storage key the auth middleware files the matched token under,
#: so handlers can see who authenticated the caller without re-deriving it
#: (GET /whoami; the pairing endpoints' createdBy audit field). Absent when
#: no auth middleware is installed (no token configured).
WEB_TOKEN_REQUEST_KEY = "cronstable_web_token"

#: Request-storage key the auth middleware files the granted scope set
#: under when a credential-less request is served via web.anonymousScopes.
#: Deliberately distinct from WEB_TOKEN_REQUEST_KEY: handlers keying on
#: that key's absence (the /shutdown refusal, the pairing createdBy audit)
#: keep treating anonymous callers as unauthenticated.
WEB_ANON_REQUEST_KEY = "cronstable_web_anonymous"


class _WebToken(NamedTuple):
    """A resolved web bearer token: its raw bytes (for the constant-time
    compare), the scopes it grants (view already implied by control/approve),
    and a human label used to identify and revoke it."""

    token_bytes: bytes
    scopes: "frozenset[str]"
    label: str


def _accepts_json(request: "web.Request") -> bool:
    """Whether the ``Accept`` header explicitly names ``application/json``.

    Parses media ranges (generated clients send compound headers) and
    deliberately ignores ``*/*``/``application/*`` wildcards: honouring
    them would flip curl's default Accept from text to JSON and break
    every script parsing the text form of the dual-format endpoints.
    """
    accept = request.headers.get("Accept", "")
    for media_range in accept.split(","):
        if media_range.split(";", 1)[0].strip().lower() == "application/json":
            return True
    return False


def _origin_matches_host(origin: str, host: str | None) -> bool:
    """Whether a browser ``Origin`` header names this request's own ``Host``.

    The same-origin test behind the CSRF/DNS-rebinding gate. Compares
    authority only (hostname + port, defaults from the Origin scheme); the
    scheme is deliberately NOT compared, or a TLS-terminating reverse proxy
    would 403 the operator's own dashboard. ``Origin: null`` and anything
    unparsable never match: fail closed.
    """
    if not host:
        return False
    try:
        parsed = urlparse(origin)
        if not parsed.scheme or not parsed.hostname:
            return False  # "null", garbage, or a scheme-less token
        default_port = 443 if parsed.scheme == "https" else 80
        origin_port = parsed.port if parsed.port is not None else default_port
        # the Host header is an authority, not a URL; give urlparse a
        # netloc-shaped string so bracketed IPv6 hosts parse correctly.
        hparsed = urlparse("//" + host)
        if not hparsed.hostname:
            return False
        host_port = hparsed.port if hparsed.port is not None else default_port
    except ValueError:
        # urlparse defers port validation to .port; a malformed port in
        # either header can never match anything.
        return False
    # .hostname lowercases both sides already
    return parsed.hostname == hparsed.hostname and origin_port == host_port


class ApiActionError(Exception):
    """A read/control action that failed with a client-facing reason.

    Carries an HTTP-style ``status`` so the shared payload/action helpers can
    raise one place and each surface translate it: the aiohttp handlers into
    the matching ``web.HTTP*`` response, and the MCP layer into an ``isError``
    tool result the model can read and correct.
    """

    def __init__(self, message: str, *, status: int = 400) -> None:
        super().__init__(message)
        self.message = message
        self.status = status


def _refuse(
    refusals: "list[tuple[int, str]] | None", status: int, reason: str
) -> None:
    """Add a held-back launch's ``(status, reason)`` for a caller that
    collects them (see :meth:`Cron.start_job`)."""
    if refusals is not None:
        refusals.append((status, reason))


def _launch_request(
    with_retries: bool,
    params: dict[str, Any] | None,
    triggered_by: str | None = None,
) -> dict[str, Any]:
    """The keyword arguments of one :meth:`Cron.maybe_launch_job` call, in
    the form a Replace pursuit holds while the launch waits for the job's
    cluster slot. ``triggered_by`` is a key only when it is set."""
    launch: dict[str, Any] = {"with_retries": with_retries, "params": params}
    if triggered_by is not None:
        launch["triggered_by"] = triggered_by
    return launch


async def _bounded(
    op: Coroutine[Any, Any, Any], cap: float | None, deadline: float | None
) -> Any:
    """``op``'s result within ``cap`` seconds and before ``deadline`` (loop
    time), else ``None``."""
    if deadline is not None:
        left = deadline - asyncio.get_running_loop().time()
        if left <= 0:
            op.close()  # never started: no store call left running
            return None
        cap = left if cap is None else min(cap, left)
    try:
        return await (op if cap is None else asyncio.wait_for(op, cap))
    except TimeoutError:
        return None


async def _wait_up_to(seconds: float, tasks: set[asyncio.Task]) -> None:
    """Wait until ``tasks`` have ended, but not longer."""
    if tasks:
        await asyncio.wait(tasks, timeout=seconds)


def _strip_headers(headers: Any | None, *names: str) -> dict[str, str]:
    """A fresh dict of ``headers`` minus ``names``, case-insensitively.

    ``names`` must be given lowercase.  ``None`` or an empty mapping
    yields an empty dict, so callers may mutate the result freely.
    """
    if not headers:
        return {}
    return {
        key: value
        for key, value in dict(headers).items()
        if key.lower() not in names
    }


def _strip_content_type(headers: Any | None) -> dict[str, str]:
    """The mapping minus any Content-Type, in any spelling.

    An endpoint's own Content-Type wins over an operator-configured
    ``web.headers`` one: aiohttp refuses ``content_type=`` when the mapping
    already carries one, and a case-variant leftover would be emitted as a
    second, conflicting header.
    """
    return _strip_headers(headers, "content-type")


def _error_body(message: str) -> str:
    """The web API's ONE error envelope: a JSON object ``{"error": msg}``.

    Every 4xx/5xx body this origin's application serves carries it, matching
    the jobapi and MCP surfaces, so a client parses failures one way.  A
    handler builds its own through :func:`_api_error` or
    ``_json_response({"error": ...})``, so the reason is a sentence the
    caller can act on rather than aiohttp's ``"404: Not Found"``;
    :func:`_error_envelope_middleware` is the BACKSTOP, not an equal third
    route, and what legitimately reaches it is the deliberately reasonless
    401s, the router's own 404/405, and a transport 413 from a chunked body
    past aiohttp's ``client_max_size``.  A handler that raises a bare
    ``web.HTTP*``, or returns one, is a defect, pinned by
    ``tests/_helpers.py:bare_http_raises``.
    """
    return json.dumps({"error": message})


def _api_error(
    factory: "type[web.HTTPException]",
    message: str,
    headers: Any | None = None,
) -> web.HTTPException:
    """An aiohttp error response carrying the uniform JSON envelope.

    The envelope's own Content-Type wins over any configured ``web.headers``
    one, in any spelling (see :func:`_strip_content_type`).
    """
    if headers is not None:
        clean = _strip_content_type(headers)
        return factory(
            text=_error_body(message),
            content_type="application/json",
            headers=clean,
        )
    return factory(text=_error_body(message), content_type="application/json")


def _refused_body(request: Any, reason: str) -> web.HTTPException:
    """The 400 for a request body that the API refuses, logged at WARNING.

    The log line names the request and ``reason``, the sentence the caller
    gets, so an operator can see why a caller's requests fail. ``reason``
    holds no value from the body. A stand-in request with no method or
    path reads as ``a request``.
    """
    method = getattr(request, "method", None)
    path = getattr(request, "path", None)
    if isinstance(method, str) and isinstance(path, str):
        # the path is the caller's text: escaped and cut
        target = "{} {}".format(method, json.dumps(path)[:200])
    else:
        target = "a request"
    logger.warning("web: refused %s: %s", target, reason)
    return _api_error(web.HTTPBadRequest, reason)


def _http_for_action_error(
    ex: "ApiActionError", headers: Any | None = None
) -> web.HTTPException:
    """Map an :class:`ApiActionError` to the matching aiohttp response.

    ``headers`` (the operator's ``web.headers``) is applied only on the 409
    conflict bodies of the job start/cancel routes.
    """
    status_map = {
        400: web.HTTPBadRequest,
        403: web.HTTPForbidden,
        404: web.HTTPNotFound,
        409: web.HTTPConflict,
        503: web.HTTPServiceUnavailable,
    }
    factory = status_map.get(ex.status, web.HTTPBadRequest)
    return _api_error(factory, ex.message, headers)


def _maps_action_errors(
    handler: Callable[["Cron", web.Request], Awaitable[web.Response]],
) -> Callable[["Cron", web.Request], Awaitable[web.Response]]:
    """Translate an escaping :class:`ApiActionError` into its HTTP response.

    Shared ``except ApiActionError`` wrapper for the action and
    state-inspection handlers.  The status mapping and the headers-on-409
    rule live in :meth:`Cron._action_http_error` (the state-inspection
    payloads never raise 409, so that rule is inert for them).
    """

    @wraps(handler)
    async def wrapper(self: "Cron", request: web.Request) -> web.Response:
        try:
            return await handler(self, request)
        except ApiActionError as ex:
            raise self._action_http_error(ex) from ex

    return wrapper


async def _error_envelope_middleware(request, handler):
    """Give every escaping HTTP error the one JSON envelope.

    Installed outermost, as the BACKSTOP under the handlers: each builds its
    own envelope through :func:`_api_error` so the reason names what went
    wrong, and what legitimately arrives here is the deliberately reasonless
    401s, the router's own 404/405, and a transport 413 (``/mcp`` reads its
    body after a ``content_length`` pre-check a chunked request has no
    length for, so aiohttp's own ``client_max_size`` failure escapes the
    handler; pinned by tests/test_cron_web.py's
    ``test_chunked_oversized_mcp_body_413s_with_the_envelope``). Errors
    already carrying the envelope pass through; headers the error
    legitimately owns (a 405's ``Allow``) are preserved.

    What it cannot reach: a transport-level failure (a malformed request
    line, an unparseable method token, oversized request headers, a failed
    ``Expect:``) is answered by aiohttp's own ``RequestHandler.handle_error``
    as text/plain and never enters the middleware chain, so the published
    claim is scoped to what the application serves (wiki/HTTP-API.md).  The
    cluster peer transport is a second aiohttp ``Application`` on its own
    mTLS listener (cronstable/cluster.py) and is outside this contract too;
    it answers its own bodyless 4xx.

    ``JobStateAPI._middlewares`` (cronstable/jobapi.py) carries a local twin
    of the ``web.HTTPException`` arm below; that module deliberately does not
    import cron. Change one, change the other.  The pairing is that arm
    only: the two modules' body readers deliberately differ on 413, since
    :meth:`Cron._web_json_body` masks it as a 400 "not valid JSON" while
    ``JobStateAPI._json_body`` re-raises it unmasked.

    Marked new-style below rather than with ``@web.middleware`` here.  The
    decorator reads an attribute off the lazy aiohttp door above while this
    module's body is still executing, which drags the whole web stack into
    every offline caller: 144 ms and 14 MB of RSS on an import that needs
    none of it (measured, and gated by
    ``tests/test_perf_invariants.py``).  The marker itself must stay at
    module scope, because an UNMARKED middleware is not refused: aiohttp
    reads it as a pre-3.0 middleware FACTORY, calls it as ``m(app,
    handler)``, and every request 500s behind nothing louder than a
    DeprecationWarning.  Applying the marker at the one construction site
    would leave that trap armed for the next one.
    """
    try:
        return await handler(request)
    except web.HTTPException as ex:
        if ex.status < 400 or ex.content_type == "application/json":
            raise
        headers = _strip_headers(ex.headers, "content-type", "content-length")
        return web.Response(
            text=_error_body(ex.text or ex.reason),
            status=ex.status,
            headers=headers,
            content_type="application/json",
        )
    except TimeoutError:
        # a store call that outran its budget: aiohttp would answer 500,
        # but the accurate status is a gateway timeout, and either way the
        # body must be the envelope like every other error.
        logger.exception("web: timed out serving %s", request.rel_url.path)
        return web.Response(
            text=_error_body(
                "the request timed out; the reason is in the cronstable log"
            ),
            status=504,
            content_type="application/json",
        )
    except Exception:  # noqa: BLE001 - the envelope's last arm
        # Without this arm, an unhandled error would escape to aiohttp's
        # own handler, which answers text/plain (or text/html on an Accept),
        # leaving 500 as the one status a client could not parse uniformly.
        # Message is fixed: the reason goes to the log, never to the caller
        # (the rule _push_store_unavailable and the MCP/jobapi surfaces
        # follow). aiohttp's own log_exception is lost once this arm handles
        # it, so log here or the traceback disappears.
        logger.exception(
            "web: internal error serving %s", request.rel_url.path
        )
        return web.Response(
            text=_error_body(
                "internal error; the reason is in the cronstable log"
            ),
            status=500,
            content_type="application/json",
        )


# aiohttp's decorator is this assignment plus a return, so this is the same
# marker without the attribute read that would open the door.  Pinned by
# tests/test_cron_web.py, so an aiohttp release that moves the marker cannot
# silently demote the envelope to an old-style factory.
_error_envelope_middleware.__middleware_version__ = 1  # type: ignore[attr-defined]


# Defense-in-depth security headers for the dashboard HTML document. The
# page is fully self-contained (one inline <script>, inline styles, no
# external assets) and only ever talks to its own origin, so this CSP is
# deliberately strict:
#   - 'unsafe-inline' for script/style is unavoidable (everything is inlined),
#     but connect-src 'self' confines any hypothetical injected script to this
#     origin: it cannot exfiltrate to an attacker's server;
#   - frame-ancestors 'none' (plus X-Frame-Options) blocks clickjacking of the
#     run/cancel controls; base-uri/form-action 'none' close those vectors.
# Operators can override any of these via the web.headers config option, which
# is merged on top of these defaults (see _security_headers).
WEB_SECURITY_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'self'; "
        "script-src 'self' 'unsafe-inline'; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; "
        "connect-src 'self'; "
        "base-uri 'none'; "
        "form-action 'none'; "
        "frame-ancestors 'none'; "
        "object-src 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
}

# The same defense in depth for the SVG status badges. A browser opens a
# badge as a document of this origin when someone follows its image URL.
# A badge holds no script, style sheet, or link, so its policy refuses
# everything. A page on another origin could load a badge as an image, or
# frame it in an <object> or <embed>, and read the verdict from its size:
# CORP refuses the image and frame-ancestors the frame. X-Frame-Options
# refuses the frame when an operator's CSP leaves out frame-ancestors, as
# on the page. web.headers overrides these too.
WEB_BADGE_SECURITY_HEADERS = {
    "Content-Security-Policy": "default-src 'none'; frame-ancestors 'self'",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "SAMEORIGIN",
    "Cross-Origin-Resource-Policy": "same-origin",
}

# web.badges.public badges load and frame on any origin (see
# _badge_response).
WEB_PUBLIC_BADGE_SECURITY_HEADERS = {
    "Content-Security-Policy": "default-src 'none'",
    "X-Content-Type-Options": "nosniff",
    "Cross-Origin-Resource-Policy": "cross-origin",
}


@dataclass(frozen=True, slots=True)
class ResumeCatchup:
    """A skipped scheduling window: exclusive bounds and detection time."""

    after: datetime.datetime
    before: datetime.datetime
    observed: datetime.datetime


@dataclass(slots=True)
class JobRunInfo:
    """In-memory summary of a job's most recent finished run (web UI history).

    Retains the run's output stream so the UI can replay the last run's logs
    after the job is no longer running. Never persisted to disk. Only the
    newest record's stream keeps its ring: when a later run supersedes this
    one, :meth:`Cron._record_run` releases the ring (see
    :meth:`cronstable.job.JobOutputStream.release_lines`), and the object
    stays in ``run_history`` as the summary the history endpoints read.
    """

    # "success" | "failure" | "cancelled" | "skipped" (a pause held the slot
    # back) | "unknown" (rehydrated row whose outcome did not survive)
    outcome: str
    exit_code: int | None
    started_at: datetime.datetime | None
    finished_at: datetime.datetime
    fail_reason: str | None
    output: JobOutputStream
    # sampled CPU time + peak RSS when the job opted into monitorResources;
    # None otherwise. The reaper fills it from the finished RunningJob.
    resource_usage: ResourceUsage | None = None
    verification: dict[str, Any] | None = None
    # why a synthetic "skipped" row exists ("paused"); None for real runs.
    skip_reason: str | None = None
    # the run's caps and what the kernel recorded; None without
    # resourceLimits. The reaper fills it from the finished RunningJob.
    limits: LimitsRecord | None = None
    # the run parameter values of a job that declares `params`; None for a
    # job that declares none.
    params: dict[str, Any] | None = None
    # whether a manual start supplied those values (see
    # RunningJob.supplied_params)
    supplied_params: bool = False
    # the label of the token that supplied them (see
    # RunningJob.triggered_by)
    triggered_by: str | None = None
    # Elapsed seconds, derived once at construction (both operands are
    # immutable). compare=False keeps equality over the recorded fields.
    duration: float | None = field(default=None, init=False, compare=False)

    def __post_init__(self) -> None:
        if self.started_at is not None:
            self.duration = (
                self.finished_at - self.started_at
            ).total_seconds()

    @property
    def supersedes_retries(self) -> bool:
        """Whether the superseded-by-run guards count this row.

        A pause-held slot ran nothing, and a run with supplied values
        stays outside the job's retry ladder, so neither one is evidence
        that a pending retry was resolved.
        """
        return self.outcome != "skipped" and not self.supplied_params

    def to_dict(self, *, include_series: bool = False) -> dict[str, Any]:
        """JSON-serializable summary (everything except the output stream).

        ``include_series`` embeds the downsampled CPU/RSS chart series: on
        for the durable ledger record and the resources endpoint, off for
        the polled payloads.

        ``ranAt`` mirrors ``finished_at`` on the runs that
        :attr:`supersedes_retries` counts and is omitted entirely (never
        nulled: ``derive_max`` folds over present values) on every other
        row. That gives :meth:`Cron.durable_last_completed_at` a watermark
        that neither a pause nor a run with supplied values can move, while
        ``finished_at`` stays unfiltered for the catch-up watermark, which
        intentionally advances over pause-skipped slots. A run with
        supplied values carries ``suppliedParams`` and mirrors the instant
        under ``suppliedRanAt``, the key that catch-up's skip-blind
        watermark folds in beside ``ranAt``. ``triggeredBy`` is present on
        such a run when a labeled token started it.
        """
        # one isoformat for the two keys that carry the same instant
        finished = self.finished_at.isoformat()
        data: dict[str, Any] = {
            "outcome": self.outcome,
            "exit_code": self.exit_code,
            "started_at": (
                self.started_at.isoformat()
                if self.started_at is not None
                else None
            ),
            "finished_at": finished,
            "duration": self.duration,
            "fail_reason": self.fail_reason,
            "skip_reason": self.skip_reason,
            # omitted (null) for unmonitored runs so the record shape is
            # unchanged for the default config; a monitored run carries the
            # cpu/rss sub-object (see ResourceUsage.to_dict).
            "resources": (
                self.resource_usage.to_dict(include_series=include_series)
                if self.resource_usage is not None
                else None
            ),
        }
        if self.supersedes_retries:
            data["ranAt"] = finished
        elif self.supplied_params:
            data["suppliedParams"] = True
            data["suppliedRanAt"] = finished
        if self.verification is not None:
            data["verification"] = self.verification
        if self.limits is not None:
            data["limits"] = self.limits.to_dict()
        if self.params is not None:
            data["params"] = self.params
        if self.triggered_by is not None:
            data["triggeredBy"] = self.triggered_by
        return data


@dataclass(slots=True)
class PauseInfo:
    """One job's runtime pause window (see :meth:`Cron.pause_job_by_name`).

    All datetimes are aware UTC.  A record whose ``until`` has passed is
    treated as absent at every read site (:meth:`Cron._pause_active`);
    auto-expiry is reader-enforced, never stored.
    """

    since: datetime.datetime
    until: datetime.datetime
    note: str
    by: str
    channel: str

    def to_dict(self) -> dict[str, Any]:
        """JSON-safe form (the /jobs "paused" object and pause responses)."""
        return {
            "since": self.since.isoformat(),
            "until": self.until.isoformat(),
            "note": self.note,
            "by": self.by,
            "channel": self.channel,
        }


#: What a row with no finish instant sorts as: OLDEST.  Shared by
#: :func:`_run_finish_key` and the copy of it inlined into :func:`_run_stats`.
_OLDEST_INSTANT = datetime.datetime.min.replace(tzinfo=datetime.UTC)


def _run_finish_key(info: "JobRunInfo") -> datetime.datetime:
    """The instant a finished-run row is ordered by.

    Every reader that has to answer "which of these runs is the newest"
    folds on this key rather than trusting the row's position in the
    stream. The per-job write chain orders the appends THIS node makes to
    ``runs/<job>`` by record time, which trails the finish of a killed run
    (see :meth:`Cron._finished_at`); it cannot order appends a peer node
    sharing the mount issues through its own process. Either way the last
    record in a listing can be an older run.

    ``finished_at`` is the key, and on a crash-reconciled row it is the
    interrupted run's START instant: the ledger record for an
    ``onMissed`` run-once/run-all reconcile deliberately carries
    ``interruptedAt`` and NO ``finished_at`` (see
    :meth:`Cron._reconcile_open_record`, which keeps the occurrence owed
    to catch-up), and :func:`_job_run_info_from_dict` substitutes the
    interruption instant when it rebuilds the row. So an interrupted run
    sorts where it started, which is the only instant it has.

    The None arm is a totality guarantee for the key function, not a
    path that the ledger can reach: a hand-constructed JobRunInfo without
    a finish instant sorts OLDEST rather than making ``max``/``sort``
    raise TypeError, so no caller has to pre-filter its rows. Rehydration
    cannot produce one, because :func:`_job_run_info_from_dict` returns
    None for a record carrying neither ``finished_at`` nor
    ``interruptedAt``.

    What deliberately does NOT fold on this key: the display tails over
    ``run_history``. The ``/jobs`` inline sparkline, ``/activity``'s
    per-job rows and ``/jobs/{name}/resources``' monitored tail all stay
    positional cuts of the bounded ring. Three reasons. They render every
    row in the cut, so an inverted pair moves a cell one column, it does
    not produce a wrong verdict the way a wrong ``last_run`` does. The
    ring is not in finish order at the end of boot anyway, because
    :meth:`Cron._reconcile_inflight` runs after the warm loop and
    installs a reconciled row carrying the interrupted run's START
    instant. And sorting them would file that interruption BEFORE runs
    that finished while it was still running, which is not where an
    operator looks for the run that just died. Ordering a display is a
    presentation question; these three answer it with "the order this
    node observed", and only the single-value readers (``last_run`` and
    the ``last_*`` stats) answer "which run is newest". ``last_run`` has
    one deliberate exception to the fold, this host's own crash-reconciled
    run; see :meth:`Cron._install_run_info`.
    """
    finished = info.finished_at
    if finished is None:
        return _OLDEST_INSTANT
    return finished


_MapValueT = TypeVar("_MapValueT")


def _kept(
    mapping: dict[str, _MapValueT], keep: set[str]
) -> dict[str, _MapValueT]:
    """``mapping`` without the entries whose key is not in ``keep``.

    Returns the mapping itself when nothing is dropped (the ordinary
    reload), so only the maps that change are rebuilt; otherwise a fresh
    dict, never an in-place delete, so an iteration parked at an await
    keeps its snapshot.
    """
    if mapping.keys() <= keep:
        return mapping
    return {name: value for name, value in mapping.items() if name in keep}


def _run_stats(runs: list[JobRunInfo]) -> dict[str, Any]:
    """Aggregate stats over a job's retained run history, for the web UI.

    Order-independent: every field is a fold over ``runs``, and "last"
    means newest by ``finished_at`` (:func:`_run_finish_key`), not last
    in the list. Records are appended unserialized and a peer node
    sharing the mount interleaves its own appends, so list position is
    not finish order.

    Equal instants resolve to the LATER list position, which for a single
    node is append (completion) order. Callers: the trends builder per
    window, :meth:`Cron.job_runs_payload`, and :meth:`Cron._avg_duration`
    (the .ics event lengths, which read ``avg_duration`` only).
    """
    total = len(runs)
    success = failure = cancelled = unknown = 0
    durations: list[float] = []
    # resource-monitored runs only (monitorResources); an unmonitored history
    # leaves these all None/absent so the dashboard hides the section.
    cpu_totals: list[float] = []
    rss_values: list[int] = []
    newest: JobRunInfo | None = None
    newest_key: datetime.datetime | None = None
    # One walk over `runs`: the trends builder folds five windows of up to
    # TREND_SCAN_LIMIT records per build, so each extra pass over the list
    # is paid five times over.  The sums and extremes run over the collected
    # lists vs. accumulating in the loop: sum() compensates float
    # error, and a scalar accumulator would move avg_duration by an ULP and
    # churn the /trends ETag.
    for r in runs:
        outcome = r.outcome
        if outcome == "success":
            success += 1
        elif outcome == "failure":
            failure += 1
        elif outcome == "cancelled":
            cancelled += 1
        elif outcome == "unknown":
            # crash-reconciled runs, bucketed on their own so they are
            # neither hidden in `total` nor miscounted as real failures.
            unknown += 1
        duration = r.duration
        if duration is not None:
            durations.append(duration)
        usage = r.resource_usage
        if usage is not None:
            cpu_totals.append(usage.cpu_total_seconds)
            rss_values.append(usage.max_rss_bytes)
        # Newest by finish time, NOT by list position: equivalent to
        # max(reversed(runs), key=_run_finish_key), with the key inlined
        # to keep the fold call-free.  `>=` resolves an equal instant to
        # the LAST such row in list order.
        finished = r.finished_at
        key = _OLDEST_INSTANT if finished is None else finished
        if newest_key is None or key >= newest_key:
            newest_key = key
            newest = r
    last_usage = newest.resource_usage if newest is not None else None
    return {
        "total": total,
        "success": success,
        "failure": failure,
        "cancelled": cancelled,
        "unknown": unknown,
        # success rate over runs that ran to completion (excludes
        # cancellations: user-initiated, not a verdict on the job itself).
        "success_rate": (
            success / (success + failure) if (success + failure) else None
        ),
        "avg_duration": (
            (sum(durations) / len(durations)) if durations else None
        ),
        "min_duration": min(durations) if durations else None,
        "max_duration": max(durations) if durations else None,
        # from the same fold as last_cpu_seconds/last_rss_bytes below, so
        # the three "last" fields can never describe two different runs.
        "last_duration": newest.duration if newest is not None else None,
        # CPU time (seconds) and peak resident memory (bytes) over the
        # monitored runs; None when no run in the window was monitored.
        "avg_cpu_seconds": (
            (sum(cpu_totals) / len(cpu_totals)) if cpu_totals else None
        ),
        "max_cpu_seconds": max(cpu_totals) if cpu_totals else None,
        "last_cpu_seconds": (
            last_usage.cpu_total_seconds if last_usage is not None else None
        ),
        "avg_rss_bytes": (
            (sum(rss_values) / len(rss_values)) if rss_values else None
        ),
        "max_rss_bytes": max(rss_values) if rss_values else None,
        "last_rss_bytes": (
            last_usage.max_rss_bytes if last_usage is not None else None
        ),
    }


def _activity_jobs(
    histories: dict[str, list[JobRunInfo]], limit: int
) -> dict[str, Any]:
    """The ``/activity`` payload over a snapshot of per-job run histories.

    Each job maps to its newest ``limit`` retained runs, oldest first,
    each row exactly ``{started_at, finished_at, outcome}``.  Pure over
    its arguments, and the three fields it reads are frozen at row
    construction, so the large-fleet branch of the product build runs
    this on a worker thread beside the serialize/hash/gzip.

    "Newest" here is a positional cut of the retained ring, not a fold
    by finish time; see :func:`_run_finish_key` for why the display tails
    stay positional while the single-value readers do not.
    """
    return {
        "jobs": {
            name: [
                {
                    "started_at": (
                        r.started_at.isoformat()
                        if r.started_at is not None
                        else None
                    ),
                    "finished_at": r.finished_at.isoformat(),
                    "outcome": r.outcome,
                }
                for r in (rows if len(rows) <= limit else rows[-limit:])
            ]
            for name, rows in histories.items()
        }
    }


def _parse_iso_utc(value: Any) -> datetime.datetime | None:
    """Parse an ISO-8601 string to an AWARE datetime, or ``None``.

    Ledger records written by cronstable are always aware UTC, but the parsers
    must survive foreign/hand-written records: a naive timestamp is pinned to
    UTC rather than returned naive, because a naive datetime escaping into
    schedule arithmetic (``_compute_next_fire``) or a ``duration`` subtraction
    raises TypeError against the aware datetimes everything else uses, and
    on the catch-up path that would crash the scheduler at every boot until
    the record is deleted.
    """
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.UTC)
    return parsed


def _in_pause_window(
    when: datetime.datetime,
    window: tuple[datetime.datetime | None, datetime.datetime],
) -> bool:
    """Whether ``when`` falls inside a durable pause window.

    Half-open ``[since, until)``, the same window :meth:`Cron._pause_active`
    enforces live (it reports a pause whose ``until`` has arrived as absent),
    so a slot landing exactly on ``until`` is owed rather than excused.  A
    ``since`` of ``None`` (a record without the field) means the window has
    no known start and covers everything before ``until``.
    """
    since, until = window
    return when < until and (since is None or when >= since)


def _fold_manifest(
    rec: dict[str, Any],
    names: set[str],
    hosts: set[str],
    art_scopes: set[str],
    live_dags: set[str],
) -> None:
    """Accumulate one recent manifest record into the GC keep sets.

    Shared by the daemon pass and `cronstable state gc` so both read a
    manifest identically; a missing/mis-typed key contributes nothing (an
    older node's record simply advertises less; see
    :func:`_manifests_cover_scopes` for why that also gates artifact GC).
    """
    jobs = rec.get("jobs")
    if isinstance(jobs, list):
        names.update(str(job) for job in jobs)
    host = rec.get("host")
    if isinstance(host, str) and host:
        hosts.add(host)
    if isinstance(rec.get("scopes"), list):
        art_scopes.update(str(s) for s in rec["scopes"])
    if isinstance(rec.get("dags"), list):
        live_dags.update(str(d) for d in rec["dags"])


def _manifests_cover_scopes(recent: list[dict[str, Any]]) -> bool:
    """Whether artifact streams / dag-run documents may be managed at all.

    Only once EVERY recent manifest advertises its scopes and dags: a
    pre-scopes node's manifest proves nothing about the shared artifact
    scopes its jobs may write or the dags it runs, so treating its silence
    as absence would collect a live peer's artifacts mid-rolling-upgrade.
    An empty ``recent`` also fails: with no manifest to anchor absence,
    nothing artifact-related may be collected.
    """
    return bool(recent) and all(
        isinstance(rec.get("scopes"), list)
        and isinstance(rec.get("dags"), list)
        for rec in recent
    )


def build_gc_keep_set(
    manifests: list[dict[str, Any]],
    now: datetime.datetime,
    grace: float,
    names: set[str],
    hosts: set[str],
    art_scopes: set[str],
    live_dags: set[str],
) -> tuple[dict[str, set[str]], list[dict[str, Any]]]:
    """Fold recent manifests and build the stream keep-set for one GC pass.

    The ONE spelling of the prefix-to-keep-names map, shared by the
    daemon's automatic pass and `cronstable state gc` so the two cannot
    drift (a prefix missing from one pass would let it reclaim live
    bookkeeping the other protects). The passed sets are mutated in
    place. Returns ``(keep, recent)``; each caller layers its own extras
    on ``keep`` (live-pause streams, dag catch-up checkpoints, artifact
    scopes) since those need I/O or coverage guards the caller owns.
    Abandoned per-host streams (counters, manifests) age out because only
    recently-manifesting hosts land in ``hosts``.
    """
    recent: list[dict[str, Any]] = []
    for rec in manifests:
        at = _parse_iso_utc(rec.get("at"))
        if at is None or (now - at).total_seconds() > grace:
            continue
        recent.append(rec)
        _fold_manifest(rec, names, hosts, art_scopes, live_dags)
    # job names keep their default artifact scope too.
    art_scopes |= names
    keep: dict[str, set[str]] = {
        RUN_STREAM_PREFIX: names,
        LOG_STREAM_PREFIX: names,
        CATCHUP_STREAM_PREFIX: names,
        RETRY_STREAM_PREFIX: names,
        REBOOT_STREAM_PREFIX: names,
        COUNTER_STREAM_PREFIX: hosts,
        INFLIGHT_STREAM_PREFIX: names,
        SLOT_STREAM_PREFIX: names,
        MANIFEST_STREAM_PREFIX: hosts,
    }
    return keep, recent


def _parse_retry_record(
    rec: dict[str, Any],
) -> tuple[int, datetime.datetime] | None:
    """Parse ``(attempt, notBefore)`` out of a ladder record.

    ``None`` for unparseable content; the caller decides whether that
    settles the ladder (rehydration) or merely declines it (the
    cross-node claim scan). The arm time stays out of the tuple:
    :func:`_retry_armed_at` parses it on first use, after the caller's
    cheap decline gates, because the once-a-minute claim scan declines
    most records (foreign or stale ladders) before ever needing it.
    """
    attempt = rec.get("attempt")
    not_before = _parse_iso_utc(rec.get("notBefore"))
    if (
        isinstance(attempt, bool)
        or not isinstance(attempt, int)
        or attempt < 1
        or not_before is None
    ):
        return None
    return attempt, not_before


def _retry_armed_at(
    rec: dict[str, Any], not_before: datetime.datetime
) -> datetime.datetime:
    """The arm time of a ladder record ``_parse_retry_record`` accepted.

    A handoff carries the original arm time in ``armedAt``; a pending's
    own ``at`` IS its arm time (a handoff's ``at`` is the hand-off
    instant, which would hide a completed run). Falls back to
    ``notBefore`` when the record spells neither.
    """
    return (
        _parse_iso_utc(rec.get("armedAt"))
        or _parse_iso_utc(rec.get("at"))
        or not_before
    )


def _job_run_info_from_dict(
    rec: dict[str, Any], *, output: JobOutputStream | None = None
) -> "JobRunInfo | None":
    """Rebuild a :class:`JobRunInfo` from a durable ledger record.

    Inverse of :meth:`JobRunInfo.to_dict`, used to warm in-memory history
    on restart. Output is not persisted, so a rehydrated run gets an empty,
    closed stream; a record with no parseable ``finished_at`` returns None
    rather than crashing the rehydration.

    ``output`` lets a bulk caller (the trends aggregation) supply one
    shared closed placeholder; leave it None for infos entering
    ``run_history``, where log replay expects each run's own stream.
    """
    # _parse_iso_utc pins naive timestamps to UTC: a rehydrated JobRunInfo
    # mixing naive and aware datetimes would raise TypeError from the
    # `duration` property on every dashboard request.
    finished = _parse_iso_utc(rec.get("finished_at"))
    if finished is None:
        # a crash-reconciled record deliberately omits finished_at so the
        # catch-up watermark stays put; its interruption instant stands in
        # for display ordering only.
        finished = _parse_iso_utc(rec.get("interruptedAt"))
    if finished is None:
        return None
    started = _parse_iso_utc(rec.get("started_at"))
    if output is None:
        output = JobOutputStream()
        output.closed = True
    outcome = rec.get("outcome")
    exit_code = rec.get("exit_code")
    fail_reason = rec.get("fail_reason")
    skip_reason = rec.get("skip_reason")
    return JobRunInfo(
        # an absent/corrupt outcome must NOT rehydrate as a fabricated
        # "success" (it would skew stats and could open the depends-on-past
        # gate); "unknown" is skipped by every outcome-sensitive consumer.
        outcome=outcome if isinstance(outcome, str) else "unknown",
        exit_code=exit_code if isinstance(exit_code, int) else None,
        started_at=started,
        finished_at=finished,
        fail_reason=fail_reason if isinstance(fail_reason, str) else None,
        skip_reason=skip_reason if isinstance(skip_reason, str) else None,
        output=output,
        # ResourceUsage.from_dict tolerates absent/foreign "resources" fields
        # (returns None), so a pre-monitoring or hand-edited record rehydrates
        # cleanly with no resource stats.
        resource_usage=ResourceUsage.from_dict(rec.get("resources")),
        verification=rec.get("verification")
        if isinstance(rec.get("verification"), dict)
        else None,
        # None for an absent or malformed record, like the resources parse
        limits=LimitsRecord.from_dict(rec.get("limits")),
        params=rec.get("params")
        if isinstance(rec.get("params"), dict)
        else None,
        supplied_params=rec.get("suppliedParams") is True,
        triggered_by=_triggered_by(rec),
    )


def _triggered_by(rec: dict[str, Any]) -> str | None:
    """A stored record's ``triggeredBy``, or ``None`` for a record with no
    label."""
    label = rec.get("triggeredBy")
    return label if isinstance(label, str) else None


def _load_index_bytes() -> bytes:
    """Read the bundled single-page web UI in its wire encoding.

    Read from package data so it works identically for pip installs and the
    PyInstaller binary; falls back to a path relative to this module if the
    importlib.resources lookup is unavailable.
    """
    try:
        return (
            importlib.resources.files("cronstable.web")
            .joinpath("index.html")
            .read_bytes()
        )
    except (FileNotFoundError, ModuleNotFoundError, OSError):
        here = os.path.dirname(os.path.abspath(__file__))
        with open(os.path.join(here, "web", "index.html"), "rb") as fobj:
            return fobj.read()


def load_index_html() -> str:
    """Return the dashboard source for callers that need text.

    Serving the page uses the byte cache directly: keeping a decoded copy
    too multiplies the resident size of this Unicode-heavy document.
    """
    return _index_document()[0].decode("utf-8")


@lru_cache(maxsize=1)
def _index_document() -> tuple[bytes, str]:
    """The dashboard as ``(utf-8 bytes, ETag)``, built once.

    Cache only the wire bytes, without retaining a second decoded copy.
    The tag is fixed because the document is static package data with no
    per-request or per-viewer content.
    """
    raw = _load_index_bytes()
    return raw, '"' + hashlib.sha256(raw).hexdigest()[:32] + '"'


@lru_cache(maxsize=1)
def _index_gzip() -> bytes:
    """The dashboard pre-compressed once, for clients that accept gzip.

    Compressed with the standard library's ``zlib`` at level 9, whichever
    backend compresses the JSON responses: every dashboard load transfers
    these bytes, and the CPU is paid once per process.

    Both this cache and ``_index_document`` must be cleared by a test that
    swaps out the bundled page.
    """
    return _gzip_static(_index_document()[0])


def schedule_str(job: JobConfig) -> str:
    """Human-readable schedule for the web UI (the original config form).

    The web/prometheus-facing name for :func:`cronstable.job.schedule_string`
    (kept for its established importers); one implementation, so the status
    payload, prometheus and the reporters can never render an object-form
    schedule differently.
    """
    return schedule_string(job)


def _json_response(
    payload: Any,
    *,
    status: int = 200,
    headers: Any | None = None,
) -> web.Response:
    """A JSON ``web.Response``. The endpoint's own Content-Type wins over
    configured ``web.headers`` (the _api_error rule)."""
    if headers is not None:
        headers = _strip_content_type(headers)
    return web.Response(
        body=_json.response_bytes(payload),
        status=status,
        headers=headers,
        content_type="application/json",
    )


#: Job count from which /jobs computes its ETag and body on the executor;
#: below it the thread hop costs more than the encode.
_JOBS_SERIALIZE_OFFLOAD_MIN = 200

#: How long one built /jobs response is shared across pollers. Local
#: changes bust the memo; the TTL only bounds foreign staleness.
_JOBS_RESPONSE_TTL = 1.0

#: Config-source count from which the stat fingerprint runs on the
#: executor (os.stat on a network mount is milliseconds).
_CONFIG_SIGNATURE_OFFLOAD_MIN = 16

#: Resident job count at or above which a reload pauses the garbage collector
#: for the reparse.  See :meth:`Cron._quiet_gc_for_reparse`.
_GC_QUIET_RELOAD_MIN = 5000

#: Job count from which /metrics renders on the executor; the family build
#: stays on the loop (it reads live scheduler state), the render is pure
#: CPU over that snapshot.
_METRICS_OFFLOAD_MIN_JOBS = 250

#: How long one rendered /metrics product is shared across scrapers. Safe:
#: Prometheus timestamps samples at SCRAPE time.
_METRICS_RESPONSE_TTL = 1.0

#: How long one built /fleet product is shared; the payload is peer gossip
#: already up to a poll interval old, so a further second is invisible.
_FLEET_RESPONSE_TTL = 1.0

#: How long one fleet badge verdict is shared across requests. Local
#: changes bust it; the TTL bounds how long an SLA latch can lag.
_FLEET_BADGE_TTL = 1.0

#: Per-node entry count from which the /fleet serialize/hash/gzip run on
#: the executor; the merge stays on the loop (live gossip state).
_FLEET_SERIALIZE_OFFLOAD_MIN = 200

#: How long one built /activity product is shared; changes already bust
#: the memo, so the TTL is a safety net kept uniform with /jobs.
_ACTIVITY_RESPONSE_TTL = 1.0

#: How many ``jobs``-capped /activity products are shared at once, one per
#: ``(jobs, sort)`` pair.  Each dashboard polls one fixed pair, so a few
#: slots serve every viewer; the least recently used pair makes room.
_ACTIVITY_CAPPED_MEMOS = 8

#: The largest ``jobs`` cap whose /activity product takes one of those
#: slots.  A dashboard draws at most 80 rows.  A product's size grows with
#: its cap, so a larger cap is built per request.
_ACTIVITY_CAPPED_MEMO_MAX_JOBS = 256


_ProductT = TypeVar("_ProductT")


class _ResponseMemo(Generic[_ProductT]):
    """State for one memoized endpoint product, and nothing else.

    A plain holder: the policy (TTL, single flight, the generation guard)
    lives in :meth:`Cron._shared_response_product`, the only writer besides
    :meth:`Cron._bust_response_memos` clearing ``cached``.
    """

    __slots__ = ("cached", "inflight", "inflight_gen")

    def __init__(self) -> None:
        # (loop.time stamp, product) of the newest stored build, or None
        self.cached: tuple[float, _ProductT] | None = None
        # the in-flight build's future, for followers to join
        self.inflight: "asyncio.Future[_ProductT | None] | None" = None
        # the _memo_gen the in-flight build registered under; a joiner
        # compares it against the current one before trusting the product
        self.inflight_gen = 0

    def finish(
        self,
        fut: "asyncio.Future[_ProductT | None]",
        product: _ProductT | None,
    ) -> None:
        """Release the single-flight slot and wake this build's followers.

        It deregisters only while the slot is still ours, the same rule
        :meth:`Cron._install_tail_task`'s done-callback follows, so a
        build started after ours (possible once ours has failed) is never
        evicted by our cleanup.
        """
        if self.inflight is fut:
            self.inflight = None
        if not fut.done():
            fut.set_result(product)


def _etag_matches(header: str | None, etag: str) -> bool:
    """Whether an ``If-None-Match`` header carries ``etag``.

    Handles the comma-separated list form, the ``*`` wildcard, and a
    ``W/`` weak-validator prefix a cache may echo (``If-None-Match`` uses
    the weak comparison, so a strong/weak difference on the same opaque
    value still matches).
    """
    if not header:
        return False
    for token in header.split(","):
        token = token.strip()
        if token == "*":
            return True
        if token.startswith("W/"):
            token = token[2:]
        if token == etag:
            return True
    return False


def _accepts_gzip(header: str | None) -> bool:
    """Whether a client's ``Accept-Encoding`` positively allows gzip.

    A bare substring test would also match ``gzip;q=0``, which is the wire
    spelling for "explicitly NOT gzip".
    """
    if not header:
        return False
    for part in header.split(","):
        name, _, params = part.strip().lower().partition(";")
        if name.strip() != "gzip":
            continue
        for param in params.split(";"):
            key, _, value = param.partition("=")
            if key.strip() == "q":
                try:
                    return float(value.strip()) > 0.0
                except ValueError:
                    return True
        return True
    return False


#: Body size at or above which a gzip-capable client gets a compressed
#: response.  Below it the framing overhead is most of the payload.
_GZIP_MIN_BYTES = 1024


def _jobs_response_product(
    payload: list[dict[str, Any]],
    next_fire: dict[str, datetime.datetime],
) -> tuple[str, bytes, bytes | None]:
    """The full /jobs response product: ETag, body, and gzipped body.

    The tag hashes a CANONICAL variant with the volatile relative
    ``scheduled_in`` swapped for its stable absolute next-fire instant, so
    it changes exactly when the displayed data changes, not per countdown
    tick. Free of scheduler state, so it can run on an executor; the swap
    mutates ``payload`` in place, which each build owns exclusively
    (single-flight, or one executor hop).

    Two builds that disagree on the tag degrade a 304 into a 200, never a
    wrong answer. The body carries no per-request secret, so BREACH/CRIME has
    nothing to leak; the If-None-Match check stays in the handler because
    one product is shared across every concurrent poller.
    """
    # the body serializes before the swap below, while the rows still hold
    # the relative values it shows
    body = _json.response_bytes(payload)
    for job in payload:
        job["scheduled_in"] = next_fire.get(job["name"])
    # str() renders the datetimes; determinism is all the tag needs
    raw = json.dumps(payload, separators=(",", ":"), default=str).encode()
    etag = '"' + hashlib.sha256(raw).hexdigest()[:32] + '"'
    if len(body) >= _GZIP_MIN_BYTES:
        return etag, body, _gzip_body(body)
    return etag, body, None


def _conditional_response(
    etag: str | None,
    body: bytes,
    gz: bytes | None,
    *,
    if_none_match: str | None,
    gzip_ok: bool,
    headers: Any | None = None,
) -> web.Response:
    """The ONE conditional-serve tail for the memoized JSON endpoints.

    Strip the operator Content-Type, tag, ``Vary``, the If-None-Match
    compare, then the gzip pick: shared by ``/jobs``, ``/fleet`` and
    everything built on :func:`_cachable_json_response`, so the steps
    cannot drift apart per endpoint.  ``etag=None`` means never tag and
    never 304 (the ``/cluster`` case, whose payload changes every poll).
    """
    hdrs = _strip_content_type(headers)
    # on EVERY representation, compressed or not: a shared cache that
    # missed this would hand a gzipped body to a client that cannot read
    # one.
    hdrs["Vary"] = "Accept-Encoding"
    if etag is not None:
        hdrs["ETag"] = etag
        if _etag_matches(if_none_match, etag):
            return web.Response(status=304, headers=hdrs)
    if gzip_ok and gz is not None:
        hdrs["Content-Encoding"] = "gzip"
        body = gz
    return web.Response(
        body=body,
        status=200,
        headers=hdrs,
        content_type="application/json",
    )


def _cachable_json_response(
    payload: Any,
    *,
    if_none_match: str | None,
    gzip_ok: bool,
    headers: Any | None = None,
    use_etag: bool = True,
) -> web.Response:
    """A :func:`_json_response` that can 304 and gzip, for the poll fan-out.

    Unmemoized sibling of :func:`_cachable_json_product`, feeding the same
    :func:`_conditional_response` tail. ``use_etag=False`` is for a payload
    that legitimately changes every request (``/cluster`` embeds freshly
    sampled CPU/memory), where a tag would never match; such a response
    still negotiates gzip.

    Unlike the memoized product this serves ONE caller, so it builds only
    what that caller takes: no sha256 for an untagged payload, and no gzip
    for a client that did not ask or for a request the tag answers 304.
    The memoized product still builds both eagerly, and must: it is shared
    across pollers with mixed ``Accept-Encoding`` and ``If-None-Match``.
    """
    body = _json.response_bytes(payload)
    etag = (
        '"' + hashlib.sha256(body).hexdigest()[:32] + '"' if use_etag else None
    )
    # decided up front: a 304 carries no body, so compressing one is pure
    # waste on the event loop, and /cluster (use_etag=False) never tagged
    gz = (
        _gzip_body(body)
        if (
            gzip_ok
            and len(body) >= _GZIP_MIN_BYTES
            and not (etag is not None and _etag_matches(if_none_match, etag))
        )
        else None
    )
    return _conditional_response(
        etag,
        body,
        gz,
        if_none_match=if_none_match,
        gzip_ok=gzip_ok,
        headers=headers,
    )


def _cachable_json_product(
    payload: Any,
) -> tuple[str, bytes, bytes | None]:
    """A memoized JSON endpoint's product: ETag, body, and gzipped body.

    Plain sibling of :func:`_jobs_response_product`: the tag hashes the
    body bytes, so a 304 is served only for a byte-identical
    representation. Built once per memo window, however many pollers land.
    """
    body = _json.response_bytes(payload)
    etag = '"' + hashlib.sha256(body).hexdigest()[:32] + '"'
    gz = _gzip_body(body) if len(body) >= _GZIP_MIN_BYTES else None
    return etag, body, gz


def _metrics_response_product(
    render: Callable[..., str],
    families: Any,
    openmetrics: bool,
) -> tuple[bytes, bytes | None]:
    """The full /metrics response product: body bytes and gzipped body.

    Pure over ``families`` (a freshly built list referenced by nobody
    else), so a large job set runs render AND compression in one executor
    hop. Gzip is ``None`` below the floor.
    """
    body = render(families, openmetrics=openmetrics).encode("utf-8")
    return body, _gzip_body(body) if len(body) >= _GZIP_MIN_BYTES else None


# Each frame's bytes up to the encoded line, for every stream name a job
# publishes (RunningJob's output_prefix makes the verify.* pair). A head
# plus the line's JSON string is the same bytes the full dict encodes to.
_SSE_LINE_HEADS = {
    name: b'event: line\ndata: {"stream":"' + name.encode() + b'","line":'
    for name in ("stdout", "stderr", "verify.stdout", "verify.stderr")
}


def _sse_frame(stream_name: str, line: str) -> bytes:
    """One ``event: line`` SSE frame, built in bytes throughout.

    ``trusted=True`` is sound by construction rather than by vouching for
    the job's output: both values are ``str``, and the output decoder
    replaces undecodable bytes, so a line holds no lone surrogate.
    """
    head = _SSE_LINE_HEADS.get(stream_name)
    if head is not None:
        return (
            head
            + _json.dumps_bytes(line.rstrip("\n"), trusted=True)
            + b"}\n\n"
        )
    return (
        b"event: line\ndata: "
        + _json.dumps_bytes(
            {"stream": stream_name, "line": line.rstrip("\n")}, trusted=True
        )
        + b"\n\n"
    )


def _sse_end_frame(started_at: datetime.datetime | None) -> bytes:
    """The ``event: end`` frame of a job log stream: ``started_at`` names
    the run it showed, so a client can tell a later run apart."""
    if started_at is None:
        return b"event: end\ndata: {}\n\n"
    return (
        b"event: end\ndata: "
        + _json.dumps_bytes(
            {"started_at": started_at.isoformat()}, trusted=True
        )
        + b"\n\n"
    )


def naturaltime(seconds: float) -> str:
    # only ever used to describe a future instant ("in N seconds")
    if seconds < 120:
        return "in {} second{}".format(
            int(seconds), "s" if seconds >= 2 else ""
        )
    minutes = seconds / 60
    if minutes < 120:
        return "in {} minute{}".format(
            int(minutes), "s" if minutes >= 2 else ""
        )
    hours = minutes / 60
    if hours < 48:
        return "in {} hour{}".format(int(hours), "s" if hours >= 2 else "")
    days = hours / 24
    return "in {} day{}".format(int(days), "s" if days >= 2 else "")


def get_now(timezone: datetime.tzinfo | None) -> datetime.datetime:
    return datetime.datetime.now(timezone)


async def _noop_state_write() -> None:
    """Placeholder body for a shed durable write (see _track_state_write).

    Returned as an already-scheduled, immediately-completing task so callers
    that chain on the tracked-write result behave identically whether or not
    the real write was tracked.
    """
    return None


def next_sleep_interval(
    subminute: bool = False,
    now: datetime.datetime | None = None,
) -> float:
    """Seconds to sleep until the next scheduling tick.

    Minute mode (``subminute`` False, the default) snaps to the top of the
    next minute.  When any enabled job pins specific
    seconds the scheduler switches to ``subminute`` mode and snaps to the next
    whole-second boundary instead, so a second-level schedule can fire on time.

    ``now`` is the caller's already-read clock instant (aware UTC); when
    omitted the function reads the clock itself.
    """
    if now is None:
        now = get_now(datetime.UTC)
    if subminute:
        target = now.replace(microsecond=0) + datetime.timedelta(seconds=1)
    else:
        target = now.replace(second=0) + WAKEUP_INTERVAL
    return (target - now).total_seconds()


def schedule_slot(
    job: JobConfig, now: datetime.datetime | None = None
) -> datetime.datetime:
    """The scheduling instant to test ``job`` against on this tick.

    Truncated to the job's own resolution: the whole second for a
    second-level job (``has_seconds``), otherwise the top of the minute.
    Used both to decide whether the job is due (:meth:`Cron.job_should_run`)
    and to de-duplicate launches (:meth:`Cron.spawn_jobs`): microseconds are
    always zeroed so two ticks within one slot compare equal and the job
    fires once.

    ``now`` is the pass instant supplied by :meth:`Cron._service_slots` (a
    timezone-aware UTC datetime).  Passing it means the whole pass reads the
    clock ONCE: the same instant decides "due" and is recorded for de-dup, so
    the two cannot straddle a slot boundary and double-launch a single-slot
    job.  It is rendered into the job's own frame first: an explicit timezone
    via ``astimezone``, or ``LOCAL_ZONE`` (the host clock, the scheduler's
    own frame) for a job without one.  ``now`` omitted reads the clock
    fresh per job.
    """
    frame = job.frame
    now = get_now(frame) if now is None else now.astimezone(frame)
    if job.has_seconds:
        return now.replace(microsecond=0)
    return now.replace(second=0, microsecond=0)


#: Built once, on the first web start (see :func:`_access_log_class`).
_ACCESS_LOG_CLASS: type | None = None
#: Built once, on the first held listener (see :func:`_held_site_class`).
_HELD_SITE_CLASS: type | None = None


def _redact_query_token(path_qs: str) -> str:
    """``path_qs`` with any ``token`` query value replaced by ``***``.

    The auth middleware lets the web bearer token ride a ``token`` query
    parameter on the calendar-feed paths alone, because a calendar client
    cannot attach an Authorization header, and the dashboard mints exactly
    that URL for an operator to subscribe with.  aiohttp's access log
    renders ``request.path_qs``, so without this every poll of the feed
    (calendar apps refresh on their own cadence, hourly or faster) would
    write a live token into the log at INFO.
    """
    path, sep, query = path_qs.partition("?")
    if not sep:
        return path_qs
    parts = []
    for item in query.split("&"):
        key, eq, _ = item.partition("=")
        parts.append("token=***" if eq and key == "token" else item)
    return path + sep + "&".join(parts)


class _RedactedRequest:
    """A read-only view of a request with a scrubbed ``path_qs``.

    Everything except ``path_qs`` is forwarded to the real request, so
    aiohttp's other log directives (``%a`` reads ``remote``, ``%{...}i``
    reads ``headers``) see exactly what they always did.  A proxy rather
    than ``BaseRequest.clone``: clone refuses a request whose body has
    been read, and rebuilding a whole request per logged line is far more
    work than swapping one string.
    """

    __slots__ = ("_request", "path_qs")

    def __init__(self, request: Any, path_qs: str) -> None:
        self._request = request
        self.path_qs = path_qs

    def __getattr__(self, name: str) -> Any:
        return getattr(self._request, name)


def _access_log_class() -> type:
    """aiohttp's access logger, with the feed token redacted.

    Built lazily and cached: importing ``aiohttp.web_log`` at module scope
    would defeat the lazy aiohttp door above.

    The hook must be ``log``: overriding ``_format_r`` does not work because
    ``AccessLogger.compile_format`` resolves directives against the base
    class and memoizes them, so a subclass's ``_format_r`` is never called.
    Redacting the request before delegating survives that internal.
    """
    global _ACCESS_LOG_CLASS
    if _ACCESS_LOG_CLASS is None:
        from aiohttp.web_log import AccessLogger

        class _RedactingAccessLogger(AccessLogger):  # type: ignore[misc]
            def log(self, request: Any, response: Any, time: float) -> None:
                path_qs = getattr(request, "path_qs", "")
                if "token=" in path_qs:
                    request = _RedactedRequest(
                        request, _redact_query_token(path_qs)
                    )
                super().log(request, response, time)

        _ACCESS_LOG_CLASS = _RedactingAccessLogger
    return _ACCESS_LOG_CLASS


class _RefusingProtocol(asyncio.Protocol):
    """Closes a connection that arrives while no web runner is up."""

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        transport.close()


class _HeldListeners:
    """Plaintext TCP listeners that stay bound across web app restarts.

    Each one hands new connections to the current runner, so a restart
    never frees the port for another local account to bind and receive
    the clients' bearer tokens.
    """

    def __init__(self, protocol_factory: Callable[[], Any]) -> None:
        self._protocol_factory = protocol_factory
        self._servers: dict[tuple[str, int], asyncio.AbstractServer] = {}
        self._claimed: set[tuple[str, int]] = set()

    async def acquire(
        self, host: str, port: int, backlog: int
    ) -> asyncio.AbstractServer:
        """The listener for ``host:port``, bound on first use."""
        key = (host, port)
        if key in self._claimed:
            raise OSError(errno.EADDRINUSE, "listen address repeated")
        server = self._servers.get(key)
        if server is None:
            server = await asyncio.get_running_loop().create_server(
                self._protocol_factory, host, port, backlog=backlog
            )
            self._servers[key] = server
        self._claimed.add(key)
        return server

    def retain(self, keys: Iterable[tuple[str, int]]) -> None:
        """Close every listener outside ``keys`` and start a new claim set."""
        keep = set(keys)
        for key in [k for k in self._servers if k not in keep]:
            self._servers.pop(key).close()
        self._claimed = set()


def _held_site_class() -> type:
    """An aiohttp site over a :class:`_HeldListeners` listener.

    ``stop`` leaves the listener open for the next runner. Built lazily for
    the reason :func:`_access_log_class` gives.
    """
    global _HELD_SITE_CLASS
    if _HELD_SITE_CLASS is None:

        class _HeldSite(web.BaseSite):  # type: ignore[misc]
            def __init__(
                self,
                runner: web.AppRunner,
                listeners: _HeldListeners,
                host: str,
                port: int,
            ) -> None:
                super().__init__(runner)
                self._listeners = listeners
                self._host = host
                self._port = port

            @property
            def name(self) -> str:
                return "http://" + netutil.netloc(self._host, self._port)

            async def start(self) -> None:
                await super().start()
                self._server = await self._listeners.acquire(
                    self._host, self._port, self._backlog
                )

            async def stop(self) -> None:
                self._server = None
                await super().stop()

        _HELD_SITE_CLASS = _HeldSite
    return _HELD_SITE_CLASS


def _held_listen_keys(listen: Iterable[str]) -> set[tuple[str, int]]:
    """The ``(host, port)`` of each ``http://`` entry in ``listen``."""
    keys = set()
    for url in listen:
        parsed = urlparse(url)
        try:
            port = parsed.port
        except ValueError:
            continue
        if parsed.scheme == "http" and parsed.hostname and port is not None:
            keys.add((parsed.hostname, port))
    return keys


def _listener_url(scheme: str, sockname: Any) -> str:
    """A bound TCP socket's address in the form of a ``web.listen`` entry."""
    return "{}://{}".format(
        scheme, netutil.netloc(str(sockname[0]), int(sockname[1]))
    )


def web_site_from_url(
    runner: web.AppRunner,
    url: str,
    ssl_context: ssl.SSLContext | None = None,
    held: _HeldListeners | None = None,
) -> web.BaseSite:
    """One listener for ``url``, TLS-wrapped when the url says ``https``.

    ``ssl_context`` is built once per app (re)start and shared by every
    ``https://`` entry; it is applied per *site*, not per runner, so a listen
    list mixing ``http://`` and ``https://`` serves the same app plaintext on
    one port and over TLS on another. ``unix://`` listeners are always
    plaintext: they are already confined to the host's filesystem, where the
    socket's own permissions (``web.socketMode``) are the access control.
    With ``held``, an ``http://`` entry serves from that registry's listener.
    """
    parsed = urlparse(url)
    if parsed.scheme in ("http", "https"):
        if parsed.hostname is None or parsed.port is None:
            # raise ValueError (not AssertionError) so a malformed url is
            # treated as a skippable bad-config entry, not an internal bug.
            # An explicit port is required for https too: aiohttp would
            # otherwise silently default a TLS site to 8443, which is not
            # what an operator who typed "https://0.0.0.0" meant.
            logger.warning(
                "Ignoring web listen url %s: %s url needs host and port",
                url,
                parsed.scheme,
            )
            raise ValueError(url)
        if parsed.scheme == "https" and ssl_context is None:
            # Config validation normally catches this (config._validate_web_tls
            # refuses an https listen with no web.tls), so reaching here means
            # the context failed to BUILD. Skip the listener; serving it in
            # cleartext on the port an operator asked to encrypt would be the
            # one failure mode worse than not serving it.
            logger.warning(
                "Ignoring web listen url %s: no usable web.tls material for "
                "an https listener",
                url,
            )
            raise ValueError(url)
        if parsed.scheme == "http" and held is not None:
            site: web.BaseSite = _held_site_class()(
                runner, held, parsed.hostname, parsed.port
            )
            return site
        return web.TCPSite(
            runner,
            parsed.hostname,
            parsed.port,
            ssl_context=ssl_context if parsed.scheme == "https" else None,
        )
    elif parsed.scheme == "unix":
        if not platform.supports_unix_sockets():
            # asyncio's Windows Proactor loop can't serve a unix socket; skip
            # this listener (a skippable bad-config entry) rather than crash.
            logger.warning(
                "Ignoring web listen url %s: unix-socket listeners are not "
                "supported on this platform",
                url,
            )
            raise ValueError(url)
        return web.UnixSite(runner, parsed.path)
    else:
        logger.warning(
            "Ignoring web listen url %s: scheme %r not supported",
            url,
            parsed.scheme,
        )
        raise ValueError(url)


class _StopEvent(asyncio.Event):
    """The run loop's stop flag, mirrored into the loop's wake event.

    Setting this directly (tests do, and so does signal_shutdown) has to
    cut the run loop's sleep short.  Mirroring the set is what lets that
    sleep park on the single wake event rather than race one waiter task
    per source: the loop runs the sleep on every pass, so a second waiter
    is per-pass churn on the idlest path there is.
    """

    def __init__(self, wake: asyncio.Event) -> None:
        super().__init__()
        self._wake = wake

    def set(self) -> None:
        super().set()
        self._wake.set()


def _parse_guarded(
    config_arg: str, guard: Callable[[str], None] | None
) -> tuple[CronstableConfig, frozenset[str]]:
    """Parse ``config_arg`` after the optional ``guard`` accepts it.

    Call :func:`parse_config_with_sources` only if the guard succeeds.
    A guard raises ConfigError to reject the configuration. As with an
    invalid file, this prevents startup or keeps the current jobs on reload.
    """
    if guard is not None:
        guard(config_arg)
    parsed = parse_config_with_sources(config_arg)
    gc.collect()
    return parsed


class Cron:
    def __init__(
        self,
        config_arg: str | None,
        *,
        config_yaml: str | None = None,
        config_guard: Callable[[str], None] | None = None,
    ) -> None:
        began = time.monotonic()
        # Prometheus accumulators (GET /metrics); owned here so counters
        # survive web-app restarts, and created before update_config.
        self.metrics = PrometheusMetrics()
        # whole-node CPU/memory sampler; long-lived so its CPU% counters
        # stay primed. Yields None without psutil.
        self._node_sampler = NodeResourceSampler()
        # list of cron jobs we /want/ to run
        self.cron_jobs: dict[str, JobConfig] = {}
        # orchestration DAGs; empty keeps the classic no-DAG behavior.
        self.cron_dags: dict[str, DagConfig] = {}
        self.pool_config: dict[str, dict[str, int]] = {}
        # Memo caches (these four plus _memo_gen and friends below): pure
        # functions of cron_jobs, computed lazily; ALL must be invalidated
        # at every point cron_jobs is reassigned (reload).
        self._job_set_id_cache: str | None = None
        self._needs_subminute_cache: bool | None = None
        self._job_pos_cache: dict[str, int] | None = None
        self._sla_jobs_cache: list[tuple[str, JobConfig]] | None = None
        # list of cron jobs already running
        # name -> list of RunningJob
        self.running_jobs: dict[str, list[RunningJob]] = defaultdict(list)
        # Instances awaiting reaper registration, keyed by identity so a
        # removal can release a pending instance in constant time.
        self._reaper_pending: dict[int, RunningJob] = {}
        # name -> lock serialising maybe_launch_job per job: the
        # Forbid/Replace gate reads running_jobs several awaits before the
        # launch appends, so unserialized entries could double-launch.
        # Pruned on reload, never while held.
        self._launch_locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        # name -> lock a due retry shares with a launch that carries
        # supplied values (see _retry_launch_lock). Taken before the launch
        # lock, and pruned like it.
        self._retry_launch_locks: dict[str, asyncio.Lock] = defaultdict(
            asyncio.Lock
        )
        # name -> last launched slot, status/introspection only: the
        # forward-only next-fire index is what de-duplicates launches.
        self._last_run_slot: dict[str, datetime.datetime] = {}
        # most recent finished run / bounded history per job (in-memory
        # only); pruned on reload and initialized HERE, before the first
        # update_config() runs _apply_reload.
        self.last_run: dict[str, JobRunInfo] = {}
        self.run_history: dict[str, deque[JobRunInfo]] = defaultdict(
            lambda: deque(maxlen=RUN_HISTORY_LIMIT)
        )
        # bounds concurrently-executing subprocess spawns (job and DAG-task
        # launches share it); see _SPAWN_BURST_LIMIT for the why.
        self._spawn_gate = asyncio.Semaphore(_SPAWN_BURST_LIMIT)
        # Per-endpoint response-product memos; policy lives in
        # _shared_response_product, busting in _bust_response_memos.
        # /metrics keeps one memo per exposition format.
        self._jobs_response_memo: _ResponseMemo[
            tuple[str, bytes, bytes | None]
        ] = _ResponseMemo()
        self._metrics_response_memo: dict[
            bool, "_ResponseMemo[tuple[bytes, bytes | None]]"
        ] = {False: _ResponseMemo(), True: _ResponseMemo()}
        self._fleet_response_memo: _ResponseMemo[
            tuple[str, bytes, bytes | None]
        ] = _ResponseMemo()
        self._activity_response_memo: _ResponseMemo[
            tuple[str, bytes, bytes | None]
        ] = _ResponseMemo()
        # the fleet badge's (message, color), a pass over every job
        self._fleet_badge_memo: _ResponseMemo[tuple[str, str]] = (
            _ResponseMemo()
        )
        # /activity under a `jobs` cap: (jobs, sort) -> memo, least
        # recently used first, and how many requests wait on each pair's
        # product (see _activity_capped_memo).
        self._activity_capped_memos: dict[
            tuple[int, str | None],
            _ResponseMemo[tuple[str, bytes, bytes | None]],
        ] = {}
        self._activity_capped_waiting: dict[tuple[int, str | None], int] = {}
        # the dashboard page's compression while it runs on a worker
        # thread (see _index_gzip_bytes)
        self._index_gzip_pending: "asyncio.Future[bytes] | None" = None
        # The MCP cron_query_metrics snapshot: the same universe /metrics
        # renders, materialised once per window and filtered per call. It
        # lives here rather than on the handler so _bust_response_memos
        # reaches it (that clears .cached outright, which a handler-held
        # slot would miss, serving pre-bust rows out to the TTL).
        self._metric_samples_memo: _ResponseMemo[
            list[tuple[str, str, str]]
        ] = _ResponseMemo()
        # Bumped by every _bust_response_memos call; builds re-check it
        # before storing and joiners before trusting a shared product, so a
        # bust landing DURING a slow build cannot be undone by the pre-bust
        # product arriving late.
        self._memo_gen = 0
        # active runtime pauses by name; the fire path consults ONLY this
        # map (never store I/O there). Rehydrated at boot, refreshed on
        # housekeeping; expired entries ignored by readers. Pruned by
        # _apply_reload, so it must exist before update_config() below.
        self._paused: dict[str, PauseInfo] = {}
        # monotonic count of local pause/resume writes per job: edge-
        # triggered so the refresh can discard a snapshot taken before a
        # local change landed (the write tail alone cannot show one that
        # started and finished inside the read).
        self._pause_gen: dict[str, int] = {}
        # pause records unwritten because the store is down, newest per
        # job, replayed when it returns (_defer_pause_write). Pruned by
        # _apply_reload, so must exist before update_config().
        self._pause_pending_writes: dict[str, dict[str, Any]] = {}
        # name -> (finished_at, outcome) of the newest success/failure, for
        # the onlyIfLastSucceeded gate: run_history is a bounded ring a
        # long pause floods with synthetic "skipped" rows, so the gate
        # cannot rely on it alone. Must exist before update_config().
        self._last_real_outcome: dict[str, tuple[datetime.datetime, str]] = {}
        # name -> (finish key, outcome) of the newest run other than a
        # pause's "skipped" row, for the status badges: a long pause fills
        # run_history with skipped rows. Must exist before update_config().
        self._last_real_run: dict[str, tuple[datetime.datetime, str]] = {}
        # name -> (monotonic deadline, payload): trends cache; busted per
        # job by _record_run so it never outlives a locally finished run.
        self._trends_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        # name -> finished_at of the newest run that
        # JobRunInfo.supersedes_retries counts, for the retry ladder's
        # superseded-by-run guards: a pause-held slot stamps a fresh
        # finished_at on a row where nothing ran, and a run with supplied
        # values is outside the ladder. Must exist before update_config().
        self._last_completed_at: dict[str, datetime.datetime] = {}
        # SLA monitor trackers (_sla_periodic); all pruned by
        # _apply_reload, so all must exist before update_config() below.
        # name -> newest known success (the maxTimeSinceSuccess reference);
        # no entry baselines on _process_start so a stateless boot never
        # pages instantly.
        self._sla_last_success: dict[str, datetime.datetime] = {}
        # name -> the newest scheduling slot recorded while the job was NOT
        # paused (pause-skipped slots are excused from lateAfter).
        self._sla_due: dict[str, datetime.datetime] = {}
        # name -> instant of the newest actual launch; any launch at/after
        # the due slot clears the lateAfter breach condition.
        self._sla_last_start: dict[str, datetime.datetime] = {}
        # name -> when the first run of this daemon began (see
        # _missed_occurrences)
        self._first_start: dict[str, datetime.datetime] = {}
        # name -> the end of the run that a saved retry follows (see
        # _or_retried_run)
        self._retried_run_end: dict[str, str] = {}
        # (name, check) -> instant the breach was first seen: the latch.
        # Present = breached (onLate already fired once); absent = ok.
        # In-memory only, so a restart re-fires a still-breached check once.
        self._sla_state: dict[tuple[str, str], datetime.datetime] = {}
        # the maxTimeSinceSuccess fallback baseline (see _sla_last_success).
        self._process_start = get_now(datetime.UTC)
        # name -> when the job first entered cron_jobs: the staleness
        # reference for a reload-added job, which must age from when it
        # appeared, not a process start it predates.
        self._sla_first_seen: dict[str, datetime.datetime] = {}
        # name -> finished pause windows (disjoint, newest last), credited
        # against maxTimeSinceSuccess so a resumed job gets a full
        # threshold before it can page.
        self._sla_pause_windows: dict[
            str, list[tuple[datetime.datetime, datetime.datetime]]
        ] = {}
        # name -> start of the current DISABLED span; banked as staleness
        # credit on re-enable (via _sla_bank_pause). Node-local.
        self._sla_disabled_since: dict[str, datetime.datetime] = {}
        # Next-fire index: name -> aware-UTC next fire for every enabled
        # CronTab job. _fire_heap is a min-heap over the same data and may
        # hold STALE entries (names reseeded/removed on reload), validated
        # lazily against _next_fire on pop.
        self._next_fire: dict[str, datetime.datetime] = {}
        self._fire_heap: list[tuple[datetime.datetime, str]] = []
        # names already warned about a no-future-occurrence schedule (warn
        # once); pruned on reload so a changed schedule re-warns.
        self._dead_schedules: set[str] = set()
        # wall-clock minute of the last housekeeping pass; gates that work
        # to once per minute even when sub-minute jobs wake the loop.
        self._last_housekeeping_minute: datetime.datetime | None = None
        # Config-reload skip cache: sources, stat fingerprint, and the
        # config produced; reload_config skips the reparse when the
        # fingerprint is unchanged.
        self._config_sources: frozenset[str] = frozenset()
        self._config_sig: tuple | None = None
        self._last_config: CronstableConfig | None = None
        # Counts signal_reload calls, so that reload_config can tell a
        # request made while its parse ran.
        self._reload_requests = 0
        # The count when reload_config last went past its skip: a higher
        # _reload_requests is a request that no parse has answered.
        self._reload_answered = 0
        # The applied config whose resourceLimits the run loop has yet to
        # converge (see _converge_limits). Set in both the config_yaml
        # (test) path below and _apply_reload.
        self._limits_owed: CronstableConfig | None = None
        # Run the Windows service host's ownership check before every
        # file parse, including startup (see _parse_guarded).
        self._config_guard = config_guard
        # the optional `notify:` block; None keeps job-runs-only reporting.
        # Set in both the config_yaml (test) path below and _apply_reload.
        self._notify_config: dict[str, Any] | None = None
        # the `push:` section's running service and its source config,
        # managed by start_stop_push; also published module-globally
        # (push.set_service) for the stateless reporter singletons.
        self._push_service: push.PushService | None = None
        self._applied_push_config: dict[str, Any] | None = None
        # the opt-in Bonjour/mDNS advert; follows the web app's lifecycle.
        self._bonjour = discovery.BonjourAdvertiser()
        # cluster-wide concurrency slots: lease per running slot-gated job,
        # renew task, per-job claim/release lock (an unserialized release
        # racing the next claim could revoke it), and single-flight Replace
        # pursuits. Declared ABOVE the config load: _apply_reload's prune
        # block reads all five.
        self._slot_leases: dict[str, Lease] = {}
        self._slot_renewers: dict[str, asyncio.Task] = {}
        self._slot_locks: dict[str, asyncio.Lock] = {}
        self._slot_pursuits: dict[str, asyncio.Task] = {}
        # the launch each pursuit makes when its slot frees, as
        # maybe_launch_job keywords: the newest one a foreign holder refused
        self._slot_pursuit_launch: dict[str, dict[str, Any]] = {}
        # live users of each job's slot; the lease is released only at
        # zero. A plain running_jobs check would race the window between a
        # claim succeeding and its RunningJob being registered.
        self._slot_refs: dict[str, int] = {}
        # name -> (pid, start time) of a PREVIOUS daemon's run of an
        # @reboot job that is still alive on this host, as found by the
        # boot in-flight reconciliation (which leaves such records open).
        # The boot gate and the deferred-launch paths consult it: a boot
        # run that is literally still running must remain this boot's
        # only copy, whatever the boot marker says (the marker can be
        # missing when the boot instant was unknowable while the process
        # is plainly there). The start time (None when unreadable) pins
        # the pid's identity so a recycled pid never counts. It is 0.0 if
        # only the run's process group is left. Declared above the config
        # load and pruned in _apply_reload with the other per-job maps.
        self._boot_survivors: dict[str, tuple[int, float | None]] = {}
        # jobs whose last run had no supplied values: if that run survived,
        # it stands in for a saved retry
        self._retry_stand_ins: set[str] = set()
        # jobs whose retry state this daemon has restored from the ledger or a
        # pool's queue. For an @reboot job, that attempt is the boot run.
        self._restored_retries: set[str] = set()
        # jobs whose due retry is about to start
        self._launching_retries: set[str] = set()
        # start of each job's interrupted run that has its row in the ledger
        self._reconciled_runs: dict[str, str] = {}
        # instant where the live schedule began, so catch-up counts missed
        # slots up to here, even if its evaluation has to wait. Must exist
        # before update_config().
        self._catchup_reference: datetime.datetime | None = None
        self.config_arg = config_arg
        if config_arg is not None:
            self.update_config()
        if config_yaml is not None:
            # config_yaml is for unit testing
            config = parse_config_string(config_yaml, "")
            validate_pools(config)
            self.pool_config = config.pools
            self.cron_jobs = {job.name: job for job in config.jobs}
            self.cron_dags = {d.name: d for d in config.dags}
            self._notify_config = config.notify_config
            self._limits_owed = config
            self._job_set_id_cache = None
            self._needs_subminute_cache = None
            self._job_pos_cache = None
            self._sla_jobs_cache = None

        self._wait_for_running_jobs_task: asyncio.Task | None = None
        # Every wake source for the run loop's sleep feeds this one
        # event: a shutdown (_stop_event mirrors its own set into it), the
        # DAG scheduler (DagScheduler._wake_loop), and
        # a reload request (signal_reload: SIGHUP, or the Windows
        # service's PARAMCHANGE), which wakes the sleep so the reload
        # happens now rather than at the next housekeeping minute; the
        # reparse itself is forced by voiding _config_sig.
        self._wake_event = asyncio.Event()
        self._stop_event = _StopEvent(self._wake_event)
        self._jobs_running = asyncio.Event()
        self.retry_state: dict[str, JobRetryState] = {}
        # the tasks that are making the launch of a scheduled fire for a
        # job with no pool (see launch_scheduled_job).
        self._fire_tasks: set[asyncio.Task | None] = set()
        # task that is starting a job's process -> set when it has (see
        # _spawn)
        self._spawning: dict[asyncio.Task | None, asyncio.Event] = {}
        self.web_runner: web.AppRunner | None = None
        self.web_config: WebConfig | None = None
        # http:// listeners outlive the runner; see _HeldListeners.
        self._web_held = _HeldListeners(self._web_protocol)
        # (scheme, socket name) per bound TCP listener of the RUNNING web
        # app, in listen order: the Bonjour advert needs a port, scheme and
        # address from ONE listener, unreconstructable after the fact
        # (runner.addresses has no schemes and skips failed binds).
        self._web_tcp_bound: list[tuple[str, Any]] = []
        # Names this process on every web reply, so a pairing client can
        # tell this daemon from another one without presenting its token.
        self._web_instance = secrets.token_urlsafe(16)
        # fingerprint of the web.tls files as the RUNNING listener loaded
        # them (an in-place rotation is otherwise invisible); cleared on
        # every teardown. See _web_tls_files_changed.
        self._web_tls_signature: dict[str, Any] | None = None
        # same idea for the bearer tokens' fromFile sources: the config
        # holds only the PATH, so a secret rewritten in place never trips
        # the web_config inequality gate. See _web_token_files_changed.
        self._web_token_files_signature: dict[str, Any] | None = None
        # the optional MCP config and handler; (re)built inside
        # start_stop_web_app so they track reloads.
        self.mcp_config: MCPConfig | None = None
        self._mcp: Any | None = None
        # live SSE log tails per app generation, ended (via the sentinel)
        # BEFORE aiohttp's shutdown wait: a tail never finishes on its own
        # and would hold up the teardown until that wait times out. None
        # marks an app whose teardown has begun, which refuses new tails.
        self._web_sse_queues: dict[
            Any, dict[asyncio.Queue, JobOutputStream] | None
        ] = {}
        # the tasks that finish the requests of web runners that a reload
        # took down (see _retire_web_runner)
        self._web_drains: set[asyncio.Task] = set()
        # the leadership backend, when a cluster section is configured
        self.cluster_manager: LeadershipBackend | None = None
        # optional election-inert second gossip manager so non-gossip
        # clusters can share fleet data; None when unused (with backend:
        # gossip the election mesh already IS the fleet backend).
        self.observability_mesh: LeadershipBackend | None = None
        # durable state backend when a `state` section is configured; None
        # keeps the classic stateless behavior.
        self.state_backend: StateBackend | None = None
        # every backend that an operation can still wait in
        self._state_backends: weakref.WeakSet[StateBackend] = weakref.WeakSet()
        # in-flight fire-and-forget durable writes, tracked so they are not
        # GC'd mid-flight and can be flushed at shutdown; durability never
        # gates the loop.
        self._pending_state_writes: set[asyncio.Task] = set()
        # in-flight notify fan-outs, fire-and-forget (a slow reporter must
        # never stall the loop); shutdown waits for them, bounded, then
        # cancels them.
        self._notify_tasks: set[asyncio.Task] = set()
        # in-flight cancels of instances a cluster Replace request named;
        # joined (bounded) at shutdown, never cancelled: a cancel cut off
        # mid-kill skips the unconditional group kill.
        self._replace_cancel_tasks: set[asyncio.Task] = set()
        # in-flight completion sequences of finished jobs; drained at
        # shutdown and chained per job via _completion_tail so overlapping
        # instances are handled in finish order.
        self._completion_tasks: set[asyncio.Task] = set()
        self._completion_tail: dict[str, asyncio.Task] = {}
        # onLate reports get their OWN per-job tail: ordered behind
        # _completion_tail but never BECOMING it, or a slow reporter would
        # delay a real run's report and retry arming.
        self._sla_report_tail: dict[str, asyncio.Task] = {}
        # whether the in-memory history has been warmed from the durable ledger
        # yet; rehydration runs once, on the first successful backend start.
        self._state_rehydrated = False
        # how many finished runs to retain per job in the durable ledger; set
        # from state.maxRunsPerJob when the backend starts. <= 0 disables.
        self._state_max_runs = 0
        # whether missed-run catch-up has fully resolved; NOT latched while
        # it cannot actually run yet (backend retrying, no positive cluster
        # owner), or the owed backfill would be forfeited. See _catch_up.
        self._caught_up = False
        # names whose catch-up decision is final, so unresolved jobs
        # elsewhere do not re-process them next pass.
        self._catchup_done: set[str] = set()
        # passes in which a job's catch-up pin could not be read or closed;
        # CATCHUP_PIN_RETRIES of them latch the job with its pin left open
        self._catchup_pin_failures: dict[str, int] = {}
        # loop-clock gate for re-evaluating unresolved catch-up (see
        # CATCHUP_RECHECK_INTERVAL); 0.0 means "evaluate on the next pass".
        self._catchup_next_retry = 0.0
        # in-flight catch-up evaluation; a background task, never inline
        # (a slow mount must degrade catch-up, not delay launches).
        self._catchup_eval_task: asyncio.Task | None = None
        # Resume windows are separate from the fixed startup reference.
        # Keep disjoint gaps separate: merging across ordinary live fires
        # would replay those fires under run-all. Bounded per job.
        self._resume_catchup: dict[str, deque[ResumeCatchup]] = {}
        self._resume_catchup_next_retry = 0.0
        # Startup and resume share the checkpoint stream, so only one
        # backfill per name may own it, including during jitter/draining.
        self._catchup_running: dict[str, asyncio.Task] = {}
        # the watermarks of the backfills whose last run is under way, and
        # that run if it isn't in a pool
        self._catchup_closing: dict[
            str, tuple[str | None, RunningJob | None]
        ] = {}
        # whether the loaded config HAS a state section, so catch-up can
        # tell "no durability configured" (latch and warn) from
        # "configured but not started yet" (retry).
        self._state_configured = False
        # effective state.onStoreUnavailable: "degrade" (gates fail open,
        # writes drop with a warning) or "fail-closed" (durable-truth gates
        # prefer not running); reset when the section is removed.
        self._state_on_unavailable = "degrade"
        # effective state.gcGraceSeconds; <= 0 disables automatic GC.
        self._state_gc_grace = 0.0
        # host tag for host-scoped durable streams; stable across restarts
        # (unlike the backend's per-process instance id) so a restarted
        # daemon reclaims its own records.
        self._state_host = socket.gethostname() or "localhost"
        # loop-clock instant before which the next durable counter snapshot
        # is skipped (see COUNTER_SNAPSHOT_INTERVAL).
        self._counter_snapshot_next = 0.0
        # whether this PROCESS already seeded the Prometheus accumulators
        # from a durable snapshot. Never reset: seeding ADDS into live
        # counters, so a second seed would double-count.
        self._counters_seeded = False
        # loop-clock instants the next manifest write / GC pass are due.
        self._manifest_next = 0.0
        self._gc_next = 0.0
        # loop-clock instants the next paused/ refresh and foreign-retry
        # claim scan are due (single-flight alone is not a cadence).
        self._pause_refresh_next = 0.0
        self._retry_claim_next = 0.0
        # the in-flight GC pass, if any (single-flight; a slow store must
        # not stack passes).
        self._gc_task: asyncio.Task | None = None
        # newest in-flight retry-ladder write per job, so a settle chains
        # after its pending: unordered appends could land inverted and
        # resurrect a consumed retry on the next boot.
        self._retry_write_tail: dict[str, asyncio.Task] = {}
        # the in-flight ``launched`` write per job. It can't wait for a slow
        # earlier write, so it isn't part of that chain.
        self._launched_write: dict[str, asyncio.Task] = {}
        # newest in-flight pause write per job (same ordering rationale);
        # also consulted by the refresh, so a store re-read cannot clobber
        # a local change whose write has not landed yet.
        self._pause_write_tail: dict[str, asyncio.Task] = {}
        # the in-flight housekeeping refresh of the paused/ streams, if any
        # (single-flight; a slow store must not stack refresh passes).
        self._pause_refresh_task: asyncio.Task | None = None
        # the post-boot pass of badge-only last-run scans, if any (see
        # _scan_last_real_runs), and the jobs owed one until a web app
        # serves badges (see _start_last_run_scan).
        self._last_run_scan_task: asyncio.Task | None = None
        self._last_run_scan_owed: list[str] = []
        # same ordering guard for the inflight/ stream: a near-instant
        # run's close could sort BEFORE its open, which the next restart
        # would reconcile as a spurious interrupted run.
        self._inflight_write_tail: dict[str, asyncio.Task] = {}
        # and the same guard for the run LEDGER (runs/<job>, plus the
        # logs/<job> archive its task writes second): two completions of
        # one job close enough to overlap can land filename-inverted and
        # leave the OLDER run newest in the stream, which is what
        # rehydration reads back as `last_run` and what an at-the-bound
        # prune evicts by.
        self._run_write_tail: dict[str, asyncio.Task] = {}
        # the instance that each job's newest open record names, until
        # the reaper records the job's last instance (see _settle_inflight).
        self._inflight_named: dict[str, RunningJob] = {}
        # the jobs with an in-flight record that the store refused, and
        # whether a closed one has to be the newest if no run is left (see
        # _repeat_refused_records).
        self._refused_inflight: dict[str, bool] = {}
        # each job's newest retry record that the store refused
        self._refused_retries: dict[str, dict[str, Any]] = {}
        self._refused_records_task: asyncio.Task | None = None
        # latched when a @reboot marker op times out during startup, so the
        # remaining @reboot jobs apply the policy without more I/O instead
        # of serially stalling the first pass on a hung mount.
        self._reboot_gate_sick = False
        # in-flight catch-up launch tasks, tracked so they are not GC'd and
        # can be cancelled on shutdown.
        self._catchup_tasks: set[asyncio.Task] = set()
        # last job-set id we logged, so reloads only log it again on change
        self._logged_job_set_id: str | None = None
        # whether the loaded config asks us to gate jobs on leader election;
        # tracked separately from cluster_manager so the gate can fail closed
        # even when the manager failed to start.
        self._elect_leader_configured = False
        # last leadership state we logged, so we only log on transition
        self._was_leader = False
        # last quorum-membership state we logged; tracked on every node so a
        # follower losing quorum logs it too (not just the ex-leader)
        self._was_quorate = False
        # last duplicate-nodeName state we logged, so we only log on transition
        self._was_conflict = False
        # last cluster-size-disagreement state we logged (same rationale)
        self._was_size_conflict = False
        # last coordination-policy-divergence state we logged (same rationale)
        self._was_policy_conflict = False
        # @reboot Leader/PreferLeader jobs that could not start at boot because
        # the cluster had not yet elected an owner; run once on convergence.
        # name -> JobConfig; see _process_pending_reboots.
        self._pending_reboot_jobs: dict[str, JobConfig] = {}
        # @reboot runs a pause DEFERRED (never forfeited): the marker stays
        # unwritten so the run is still owed after a same-boot restart;
        # _process_paused_reboots fires it once the pause lifts.
        self._paused_reboot_jobs: set[str] = set()
        # per-PROCESS token stamped into in-flight run records: the state
        # backend's instance id will not do, since a state-section reload
        # rebuilds the backend while this process's runs are still live.
        self._proc_token = os.urandom(6).hex()
        # effective state.slotTtlSeconds while a state section is configured
        self._slot_ttl = 30.0
        # lock-fidelity latch for the slot gate: None until probed, "" when
        # locks behave, else the reason they cannot be trusted. Reset when
        # the backend is rebuilt.
        self._slot_fidelity: str | None = None
        # store_identity of the store holding this process's slot leases, job
        # locks, and workflow runs; kept across a failed restart so a move or
        # section removal during that outage still drops them.
        self._slot_store: tuple[str, str] | None = None
        # jobs whose interrupted run or saved retry the scans at the start
        # couldn't read, as they were defined then
        self._unread_jobs: dict[str, JobConfig] = {}
        # the scan that reads them again and claims the retries of other
        # nodes, if any (single-flight; see _retry_claim_scan).
        self._retry_claim_task: asyncio.Task | None = None
        # the loopback job-state API, built when state.jobApi starts and
        # torn down when the store moves or goes away; None keeps the classic
        # behavior (no endpoint, no injected CRONSTABLE_STATE_* env).
        self._job_api: "JobStateAPI | None" = None
        # the last backend that started, unless the store moved since. After
        # an edit whose backend couldn't start, it serves that API, renews
        # the leases of slots and runs, and takes the last records of a stop.
        self._job_api_backend: StateBackend | None = None
        # job-API analogue of _web_tls_signature (same in-place-rotation
        # rationale); None while there is no listener.
        self._job_api_tls_signature: dict[str, Any] | None = None
        # clear while the API changes its listener; launches wait for it
        self._job_api_ready = asyncio.Event()
        self._job_api_ready.set()
        # the durable DAG orchestrator; inert until `dags:` plus a state
        # backend are configured. Constructed here so every path has it.
        self._dag = DagScheduler(self, began)
        self._pools = PoolScheduler(self)
        # whether the last _sleep_interval() was shortened by a DAG wake;
        # read via _wakes_subminute. False until the first sleep, the safe
        # direction (the startup pass housekeeps unconditionally).
        self._dag_shortens_sleep = False

    async def run(self) -> None:
        self._wait_for_running_jobs_task = asyncio.create_task(
            self._wait_for_running_jobs()
        )

        startup = True
        applied_logging_config: LoggingConfig | None = None
        while not self._stop_event.is_set():
            # Housekeeping runs at most once per wall-clock minute even when
            # a sub-minute schedule ticks faster. In pure minute-tick mode
            # `not _wakes_subminute()` forces it every iteration, so a
            # frozen-clock test still reloads every loop.
            now_minute = get_now(datetime.UTC).replace(second=0, microsecond=0)
            # None when housekeeping is skipped or the reload failed; on
            # failure we keep running the previously loaded jobs.
            config: CronstableConfig | None = None
            if (
                startup
                or not self._wakes_subminute()
                or now_minute != self._last_housekeeping_minute
            ):
                self._last_housekeeping_minute = now_minute
                try:
                    # reload_config reparses OFF the loop; the job set is
                    # applied here BEFORE _service_slots, so the cluster
                    # gate is in place before the first spawn_jobs (a
                    # reload enabling electLeader gates that same tick).
                    config = await self.reload_config()
                    self._log_job_set_id()
                    await self.start_stop_cluster(config.cluster_config)
                    # after start_stop_cluster, so nothing yields between
                    # the job-set change and the election gate; before
                    # _service_slots launches runs
                    await self._converge_limits()
                    # gossip observability overlay; after start_stop_cluster
                    # so the election backend exists first.
                    await self.start_stop_observability(config.cluster_config)
                    await self.start_stop_state(
                        config.state_config, config.push_config
                    )
                    # start_stop_state does this too, but only on a pass
                    # that opens a store. Never raises.
                    await self.start_stop_push(config.push_config)
                except ConfigError as err:
                    logger.error(
                        "Error in configuration file(s), so not updating "
                        "any of the config.:\n%s",
                        str(err),
                    )
                except Exception:  # pragma: nocover
                    logger.exception("please report this as a bug (1)")
                # periodic durable-state chores (manifest, GC, retry
                # claims): cheap due-checks that spawn tracked background
                # tasks. Outside the reload's try, like the pass below: a
                # node that refuses its configuration keeps running the
                # jobs it loaded, and its manifest is how peers know that.
                self._state_periodic()
                self._pause_and_sla_periodic()
                if config is not None:
                    # The web app starts AFTER the cluster, under its OWN
                    # error handling: a shared try would let a web
                    # ConfigError skip start_stop_cluster and fail the
                    # Leader gate OPEN.
                    try:
                        await self.start_stop_web_app(
                            config.web_config, config.mcp_config
                        )
                    except ConfigError as err:
                        logger.error(
                            "Error in the web configuration, so not starting "
                            "the web API:\n%s",
                            str(err),
                        )
                    except Exception:  # pragma: nocover
                        logger.exception("please report this as a bug (4)")
                if (
                    config is not None
                    and config.logging_config is not None
                    and config.logging_config != applied_logging_config
                ):
                    try:
                        logging.config.dictConfig(config.logging_config)
                    except Exception as ex:  # noqa: BLE001 - never fatal
                        logger.error(
                            "Error while configuring logging: %s\n"
                            "Check for correct format at "
                            "https://docs.python.org/3/library/logging.config"
                            ".html#dictionary-schema-details\n%s",
                            ex,
                            config.logging_config,
                        )
                    else:
                        # mark applied only on success, so a fixed-after-
                        # error logging section is picked up on reload.
                        applied_logging_config = config.logging_config
            # Service the due job(s). _service_slots re-reads the clock AFTER
            # the (possibly slow) housekeeping above, so a fire the reload
            # pushed past is still serviced instead of silently dropped.
            await self._service_slots(startup)
            startup = False
            # Sleep until the soonest fire or the next housekeeping minute.
            # wait_for realizes the wall-derived length on the loop's
            # MONOTONIC clock, and next-fire instants are fixed and
            # forward-only, so an NTP step neither stretches the sleep nor
            # re-fires already-fired slots.
            sleep_interval = self._sleep_interval()
            logger.debug("Will sleep for %.1f seconds", sleep_interval)
            await self._sleep_until_wake(sleep_interval)

        logger.info("Shutting down (after currently running jobs finish)...")
        # If an edit's backend couldn't start, the previous one still answers.
        self.state_backend = self.state_backend or self._job_api_backend
        self._lift_rate_limits()
        self._replay_pending_pause_writes()
        # already here, because a stop that signals only the daemon kills it
        # during the drain below if a process runs forever
        self._track_state_write(self._repeat_refused_records())
        await self._stop_retries()
        # Stop the launch-adjacent background work before the drain: a
        # Replace pursuit could otherwise LAUNCH a job mid-shutdown, and
        # the retry claim scan could arm a ladder nobody will run.
        self._cancel_coordination_tasks()
        # Release leadership BEFORE the unbounded running-job drain, or
        # every Leader job cluster-wide would stall until the slowest
        # local job finishes. No retry consults the manager anymore (see
        # _stop_retries). Cost: the new owner may start a still-draining
        # job (same overlap a crash produces).
        if self.cluster_manager is not None:
            logger.info("Stopping cluster manager")
            await self.cluster_manager.stop()
            self.cluster_manager = None
        # the overlay holds no leadership, so order vs the drain does not
        # matter; stop it alongside the election manager.
        if self.observability_mesh is not None:
            logger.info("Stopping cluster observability overlay")
            await self.observability_mesh.stop()
            self.observability_mesh = None
        await self._wait_for_running_jobs_task
        await self._drain_late_launches()
        # drain the reaper-spawned completion tasks so failure/success
        # reports still go out on a graceful stop.
        await self._drain_completions()
        # the drain released every slot (each finish cancels its renewer);
        # belt-and-braces for renewers whose release write raced teardown.
        for task in list(self._slot_renewers.values()):
            task.cancel()
        self._slot_renewers.clear()
        # the drain reaped every replaced instance, so a Replace cancel
        # task has at most its _on_stop tail left; join it, bounded, with
        # the notification of a workflow run that just failed.
        await _wait_up_to(5, self._replace_cancel_tasks | self._notify_tasks)

        # cancel the catch-up evaluation and the notifications still in
        # flight (best-effort; each reporter is time-bounded). They still
        # close their connections. A shell command can outlive the daemon.
        ending = self._catchup_tasks | self._notify_tasks
        for task in ending:
            task.cancel()
        await _wait_up_to(1, ending)

        # again, because the drain restarted the pools' tasks for a failed
        # write
        await self._pools.close()
        # a runner that a reload took down gets no more time than its successor
        for drain in self._web_drains:
            drain.cancel()
        if self.state_backend is not None:
            # one last unthrottled counter snapshot; joins the pending
            # writes and is flushed (bounded) below.
            self._track_state_write(self._persist_counter_snapshot())
            # flush in-flight run-record writes, those that a canceled launch
            # adds, and the notification of a workflow run that a repeated
            # completion ends, bounded so a stuck store cannot hang the exit.
            logger.info(
                "Flushing %d pending state write(s)",
                len(self._pending_state_writes),
            )
            # repeat what the store refused: no heartbeat, workflow pass, or
            # housekeeping pass is left to do it
            self._track_state_write(self._pools.tick())
            self._track_state_write(self._dag._retry_completions(float("inf")))
            self._replay_pending_pause_writes()
            self._track_state_write(self._repeat_refused_records())
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(5):
                    while pending := (
                        self._pending_state_writes | self._notify_tasks
                    ):
                        await asyncio.wait(pending)
            for task in self._notify_tasks:
                task.cancel()
            await _wait_up_to(1, set(self._notify_tasks))
            # release held DAG advance leases while the backend is still
            # up, so a peer adopts the runs at once rather than waiting
            # out a lease TTL; the runs' tasks drained above.
            await self._dag.shutdown()
            # stop the loopback job API while the backend is alive, so it
            # releases held job locks (not pinned for a whole TTL).
            await self._stop_job_api()
            logger.info("Stopping state backend")
            await self.state_backend.stop()
            self.state_backend = None

        await self._node_sampler.stop_history()
        # the mDNS advert must go before the listener it points at.
        await self._bonjour.stop()
        if self.web_runner is not None:
            logger.info("Stopping http server")
            self._web_held.retain(())
            await self.web_runner.cleanup()
        await _wait_up_to(5, self._web_drains)
        # finish the last metrics, then close the pooled statsd UDP
        # endpoints (otherwise reclaimed only at loop GC, with a
        # ResourceWarning). Safe to call twice.
        await statsd.close_endpoints()
        await push.close_report_connector()
        # and stop the Event Log writer threads: the records were queued
        # during _drain_completions, so this drains what the last completion
        # left and stops the threads. Bounded, so a wedged EventLog service
        # cannot hold the exit open. Its joins run on the default executor,
        # which is idle by now because the state backend stopped above.
        await close_event_log_writers()

    def _lift_rate_limits(self) -> None:
        """End ``maxOpsPerSecond``, for the last records of a stop.

        Also in the backends that a reload replaced: a job's command can wait
        there, and a pooled job's end goes to the store that granted its slot.
        """
        for backend in self._state_backends:
            backend.lift_rate_limit()

    async def _stop_retries(self) -> None:
        """Start no more retries.

        With a store, the next daemon goes on with the ladders, so only
        their timers end here (see :meth:`handle_job_failure`). A retry
        whose process can already run goes on, and the exit waits for it
        (see :meth:`_drain_late_launches`).
        """
        for name, state in list(self.retry_state.items()):
            if state.task in self._spawning:
                continue
            if self.state_backend is None:
                await self.cancel_job_retries(name, settle=None)
            elif state.task is not None:
                self._cancel_launch(state.task)

    def _cancel_launch(self, task: asyncio.Task) -> None:
        """Cancel a launch. The exit waits while it saves its retry again
        (see :meth:`_keep_cut_retry`) or gives its cluster slot back."""
        task.cancel()
        self._pending_state_writes.add(task)
        task.add_done_callback(self._pending_state_writes.discard)

    async def _drain_late_launches(self) -> None:
        """Drain the jobs that were still starting when the reaper ended.

        Shutdown can wake an idle reaper while a job is still inside
        start(), before it enters running_jobs. The scheduler has finished
        launching by this point, but other launches may not have.
        """

        async def finish_launches() -> None:
            for started in list(self._spawning.values()):
                await started.wait()
            await self._dag.finish_passes()

        await finish_launches()
        while self.running_jobs or self._spawning:
            await self._wait_for_running_jobs()
            await finish_launches()
        # The last run of these backfills has ended. The next daemon repeats
        # one that failed, because the stop can be the cause. A pool doesn't.
        now = get_now(datetime.UTC)
        for name, (watermark, run) in self._catchup_closing.items():
            if run is not None and run.failed and not run.replaced:
                continue
            job, owed = self.cron_jobs.get(name), []
            if job is not None and not self._runs_on_one_node(job):
                # slots that a suspend skipped or that fell due since the
                # stop; an elected node leaves them to the next one
                gaps = self._resume_catchup.get(name, ())
                owed = [gap.after for gap in gaps]
                due = self._next_fire.get(name)
                if due is not None and due <= now:
                    owed.append(due - datetime.timedelta(microseconds=1))
            self._track_state_write(
                self._keep_catchup_open(name, watermark, min(owed))
                if owed
                else self._checkpoint_catchup(name, "close", watermark)
            )
        # Nothing watches a later launch, so cancel those that catch-up and
        # the pools still prepare. The next daemon makes them.
        for task in list(self._catchup_running.values()):
            self._cancel_launch(task)
        await self._pools.close()
        # a stopping pool launches nothing, but it repeats a failed write
        self._pools.service()

    def _cancel_coordination_tasks(self) -> None:
        """Cancel the launch-adjacent background work: Replace pursuits
        whose process isn't starting yet (see :meth:`_spawn`), the retry
        claim scan and the pause refresh; and the boot's last-run scans,
        which feed only the badges.

        All are scoped to the current state backend; the pause refresh is
        cancelled rather than awaited because it mutates the pause gate map,
        which nothing left in the shutdown path reads. The DAG catch-up ends
        itself on the stop event: a cancel would cut a pass that has claimed
        tasks, and the next daemon would fail them.
        """
        for task in list(self._slot_pursuits.values()):
            if task not in self._spawning:
                task.cancel()
        self._slot_pursuits.clear()
        self._slot_pursuit_launch.clear()
        if self._retry_claim_task is not None:
            self._retry_claim_task.cancel()
            self._retry_claim_task = None
        if self._pause_refresh_task is not None:
            self._pause_refresh_task.cancel()
            self._pause_refresh_task = None
        if self._last_run_scan_task is not None:
            self._last_run_scan_task.cancel()
            self._last_run_scan_task = None
        self._last_run_scan_owed = []

    async def _sleep_until_wake(self, sleep_interval: float) -> None:
        """Park the run loop until the interval elapses or a wake arrives.

        One waiter, not one per source: a shutdown request wakes the
        sleep (tests set ``_stop_event`` directly, and it mirrors itself
        into the wake event), and a reload request
        (:meth:`signal_reload`) wakes it too, so the reload happens now
        rather than up to a housekeeping minute later.  The DAG
        scheduler wakes it as well.  This runs on every pass of the
        loop, idle ones included, so it stays a single Event.wait: racing
        a waiter task per source doubled the cost of an idle pass.
        """
        try:
            await asyncio.wait_for(self._wake_event.wait(), sleep_interval)
        except TimeoutError:
            return
        # Cleared here, not in reload_config: the event only wakes this
        # sleep; the voided _config_sig carries the force-reparse into
        # housekeeping (which the cleared _last_housekeeping_minute
        # guarantees runs next pass).  A shutdown wake leaves the loop at
        # its own _stop_event check, which the clear does not disturb.
        self._wake_event.clear()

    def signal_reload(self, source: str = "SIGHUP") -> None:
        """Request an immediate config reload; ``source`` names the
        requester in the log (SIGHUP, or the Windows service's
        PARAMCHANGE control).

        Safe to call from a loop signal handler: it only sets flags and an
        event. Clearing ``_last_housekeeping_minute`` makes the woken pass
        run housekeeping even when the minute has not turned over, and
        voiding ``_config_sig`` makes that pass reparse even when the stat
        fingerprint is unchanged, because the operator asking for a reload
        knows something the fingerprint can miss (a credential file
        rewritten in place, a coarse-mtime or network filesystem). The
        void survives a failed parse, so the request keeps retrying until
        a parse succeeds and re-records the signature. A configuration
        that came from a pipe or a FIFO gets one read for each request. A
        request made while a parse runs gets a parse of its own (see
        reload_config).
        """
        logger.info("Reload requested (%s); reloading configuration", source)
        self._reload_requests += 1
        self._config_sig = None
        self._last_housekeeping_minute = None
        self._wake_event.set()

    def signal_shutdown(self) -> None:
        logger.debug("Signalling shutdown")
        self._stop_event.set()
        # Wake the job reaper if it is parked on the idle wait below, so it
        # re-evaluates the loop condition and exits promptly instead of after
        # its next poll. Harmless when a job is running (the reaper clears this
        # each busy iteration); the only other setter is a job launch.
        self._jobs_running.set()

    @staticmethod
    def _empty_config() -> CronstableConfig:
        """The config used when no config source is set (config_arg is None).

        Empty job set, no web/cluster/logging, so applying it is a no-op that
        leaves any test-injected cron_jobs (config_yaml) untouched. Kept as a
        factory rather than a constant because JobDefaults({}) is mutable.
        """
        return CronstableConfig(
            jobs=[],
            web_config=None,
            job_defaults=JobDefaults({}),
            logging_config=None,
        )

    def _config_signature(self, files: frozenset[str]) -> tuple:
        """A cheap stat fingerprint of the files a parse read.

        ``(abspath, st_mtime_ns, st_size)`` per file, sorted; a vanished
        file collapses to a sentinel so a deletion still registers. A
        source that is not a regular file (a pipe, a FIFO) records no
        mtime or size, because reading it moves its mtime. A DIRECTORY
        config source folds in its own mtime, so a brand-new entry
        (touching no tracked file) is still noticed.
        """
        parts: list[tuple] = []
        for f in sorted(files):
            try:
                st = os.stat(f)
            except OSError:
                parts.append((f, None, None))
                continue
            if stat.S_ISREG(st.st_mode):
                parts.append((f, st.st_mtime_ns, st.st_size))
            else:
                parts.append((f, 0, 0))
        if self.config_arg is not None and os.path.isdir(self.config_arg):
            try:
                parts.append(("\0dir", os.stat(self.config_arg).st_mtime_ns))
            except OSError:
                parts.append(("\0dir", None))
        return tuple(parts)

    def _quiet_gc_for_reparse(self) -> bool:
        """Whether this reload should run with the collector paused.

        A large reparse is pure allocation, and GC passes during it hold
        the GIL and stall the loop. Gated on job count because
        ``gc.disable()`` is process-global and spans an await a wedged
        mount can stretch; the common deployment never touches it.
        """
        return len(self.cron_jobs) >= _GC_QUIET_RELOAD_MIN

    async def _current_config_signature(
        self, loop: asyncio.AbstractEventLoop
    ) -> tuple:
        """:meth:`_config_signature` of the live sources, off the loop when it
        is big enough to be worth a thread hop.

        The stat probe is a pure function of a frozenset of paths returning an
        immutable tuple, so a worker thread touches nothing shared.  See
        :data:`_CONFIG_SIGNATURE_OFFLOAD_MIN` for why the small case stays
        inline.
        """
        sources = self._config_sources
        if len(sources) < _CONFIG_SIGNATURE_OFFLOAD_MIN:
            return self._config_signature(sources)
        return await loop.run_in_executor(
            None, self._config_signature, sources
        )

    async def _config_drift(
        self,
        loop: asyncio.AbstractEventLoop,
        sig: tuple,
        sources: frozenset[str],
    ) -> tuple[bool, bool]:
        """Whether the fingerprint moved from ``sig``, and whether a config
        directory still lists the entries the parse of ``sources`` read.

        Both probes share one executor hop, from
        :data:`_CONFIG_SIGNATURE_OFFLOAD_MIN` sources.
        """
        tracked = self._config_sources

        def probe() -> tuple[bool, bool]:
            return (
                self._config_signature(tracked) != sig,
                parsed_listing_unchanged(sources),
            )

        if max(len(tracked), len(sources)) < _CONFIG_SIGNATURE_OFFLOAD_MIN:
            return probe()
        return await loop.run_in_executor(None, probe)

    def _record_config(
        self,
        config: CronstableConfig,
        sources: frozenset[str],
        sig: tuple | None = None,
        listed: bool = True,
    ) -> None:
        """Cache a successful parse for the unchanged-config skip.

        ``sig`` must predate the parse, and ``listed`` is then the
        :func:`parsed_listing_unchanged` of ``sources``.  A fingerprint
        taken here is kept only while the sources hold the bytes that were
        parsed.  Either one is void when a config directory lists other
        entries than the parse did, which its mtime does not always show.
        A void fingerprint makes the next pass parse again.
        """
        if sig is None:
            sig = self._config_signature(sources)
            if not parsed_sources_unchanged(sources):
                sig = None
        elif sources != self._config_sources or not listed:
            sig = None
        self._config_sources = sources
        self._config_sig = sig
        self._last_config = config

    def update_config(self) -> CronstableConfig:
        """Reload the config from disk and apply it, synchronously.

        Used at construction (no running loop yet) and by tests; the run
        loop uses :meth:`reload_config` instead. Always parses (no
        unchanged-config skip): it establishes the baseline the skip later
        compares against.
        """
        if self.config_arg is None:
            return self._empty_config()
        try:
            config, sources = _parse_guarded(
                self.config_arg, self._config_guard
            )
        except ConfigError:
            # feeds cronstable_config_last_reload_successful, the standard
            # "config broken on disk" alert signal.
            self.metrics.config_parse(False)
            raise
        result = self._apply_reload(config)
        self._record_config(config, sources)
        return result

    async def reload_config(self) -> CronstableConfig:
        """:meth:`update_config`, but the reparse runs OFF the event loop
        and is skipped when the stat fingerprint is unchanged (downstream
        (re)starts are idempotent on the same config object).

        Applying the result stays on the loop thread via _apply_reload, so
        there is no cross-thread access to ``self``. The caller applies
        this BEFORE servicing due slots.

        A second read of a ``config_arg`` that gives its bytes once (a
        pipe, a FIFO, ``/dev/stdin``) returns no bytes, which parse as an
        empty configuration, or the bytes past the first read.  Such a
        read keeps the loaded configuration.
        """
        if self.config_arg is None:
            return self._empty_config()
        loop = asyncio.get_running_loop()
        # Taken before the parse: an edit that lands while the parse runs
        # differs from this fingerprint on the next pass.
        sig = await self._current_config_signature(loop)
        loaded = self._last_config
        # a signal_reload voids _config_sig, so this skip cannot fire
        # again until a parse succeeds and re-records the signature.
        if loaded is not None and sig == self._config_sig:
            logger.debug("config unchanged on disk; skipping reparse")
            return loaded
        requests = self._reload_requests
        requested = requests != self._reload_answered
        self._reload_answered = requests
        # A read of a pipe or a FIFO waits for a writer, so only a reload
        # request reads one again.  Recording the fingerprint first answers
        # each request, and each change on disk, once.
        waits = False
        if loaded is not None and entry_read_waits(self.config_arg):
            waits = True
            self._config_sig = sig
            if not requested:
                return self._keep_config(
                    loaded,
                    "A configuration source changed. %s is not a regular "
                    "file, so only a reload request reads it again; "
                    "keeping the loaded configuration",
                )
        collecting = gc.isenabled() and self._quiet_gc_for_reparse()
        if collecting:
            gc.disable()
        try:
            config, sources = await loop.run_in_executor(
                None, _parse_guarded, self.config_arg, self._config_guard
            )
        except ConfigError:
            # feeds cronstable_config_last_reload_successful; recorded here
            # on the loop thread (the parse ran in the worker).
            self.metrics.config_parse(False)
            raise
        finally:
            if collecting:
                gc.enable()
        if loaded is not None and parsed_entry_drained(
            sources, self.config_arg
        ):
            if self._reload_requests == requests:
                self._config_sig = sig
            return self._keep_config(
                loaded,
                "Reload read no configuration from %s, which gives its "
                "bytes once; keeping the loaded configuration",
            )
        if waits:
            # as at startup: no second parse can confirm this one
            moved = False
            result = self._apply_reload(config)
            self._record_config(config, sources)
        else:
            # A fingerprint that moved while the parse ran may not match
            # the bytes the parse read.
            moved, listed = await self._config_drift(loop, sig, sources)
            result = self._apply_reload(config)
            self._record_config(config, sources, sig, listed)
        if moved or self._reload_requests != requests:
            # the next pass parses again; a request made since the parse
            # started is answered by that parse
            self._config_sig = None
        return result

    def _keep_config(
        self, loaded: CronstableConfig, message: str
    ) -> CronstableConfig:
        """Answer a reload that read no configuration: warn, and keep
        ``loaded``.  ``message`` takes ``config_arg``."""
        logger.warning(message, self.config_arg)
        # feeds cronstable_config_last_reload_successful
        self.metrics.config_parse(False)
        return loaded

    @staticmethod
    def _eventlog_sources(config: CronstableConfig) -> set[str]:
        """Every ``report.eventlog.source`` an enabled block names.

        Enabled blocks only: ``source`` carries a default into every report
        block of every job and into notify, so collecting them all would
        keep a writer alive for a name nobody asked to write to.
        """
        sources: set[str] = set()
        holders: list[Any] = list(config.jobs)
        for dag_config in config.dags:
            holders.extend(dag_config.task_templates.values())
        blocks: list[dict[str, Any]] = []
        for holder in holders:
            for action in (
                "onFailure",
                "onPermanentFailure",
                "onSuccess",
                "onLate",
            ):
                block = getattr(holder, action, None)
                if isinstance(block, dict):
                    blocks.append(block)
        if config.notify_config is not None:
            blocks.append(config.notify_config)
        for block in blocks:
            eventlog = (block.get("report") or {}).get("eventlog") or {}
            if eventlog.get("enabled"):
                sources.add(eventlog.get("source") or "cronstable")
        return sources

    def _apply_reload(self, config: CronstableConfig) -> CronstableConfig:
        """Swap in a freshly parsed config's job set (event-loop thread only).

        Records the successful reload, installs the new jobs and prunes the
        per-job maps of jobs the reload removed. Kept separate from the parse
        itself so the parse can run in a worker thread (see :meth:`run`) while
        this mutation of shared scheduler state stays on the loop thread.
        """
        self.metrics.config_parse(True)
        old_jobs = self.cron_jobs
        self.cron_jobs = {job.name: job for job in config.jobs}
        # DagScheduler reads this live each pass; in-flight runs of a
        # removed DAG finish and are GC'd.
        self.cron_dags = {d.name: d for d in config.dags}
        self.pool_config = config.pools
        # read live by _dispatch_notify, so a reload takes effect at once.
        self._notify_config = config.notify_config
        # the run loop converges the caps off this thread
        self._limits_owed = config
        # Retire the Event Log writer of a source this config no longer
        # names. A writer is an OS thread plus a registered source handle,
        # keyed on a config STRING rather than on anything that dies by
        # itself, so editing report.eventlog.source and reloading would
        # otherwise leave the old one running for the life of the process.
        retire_event_log_writers(self._eventlog_sources(config))
        # The job set changed: invalidate the memo caches. A failed parse
        # raises before this point, so a bad reload never stales them.
        self._job_set_id_cache = None
        self._needs_subminute_cache = None
        self._job_pos_cache = None
        self._sla_jobs_cache = None
        # Drop metric series for removed jobs. A removed-but-still-running
        # job keeps its accumulator until the run finishes: pruning it
        # mid-run would let the finishing run recreate the series from zero
        # (a phantom counter reset). The per-job maps below prune on the
        # same keep-set through _kept.
        keep = self.cron_jobs.keys() | self.running_jobs.keys()
        self.metrics.prune(keep)
        # Drop last-run slots for removed jobs (churning names must not
        # grow the map); a still-running job keeps its slot until a later
        # reload, matching the metrics prune above.
        self._last_run_slot = _kept(self._last_run_slot, keep)
        # a REMOVED job never runs again under that name, so its trends
        # entry would orphan forever; prune with the other per-job maps.
        self._trends_cache = _kept(self._trends_cache, keep)
        # a removed job's survivor entry must not outlive its job (and a
        # re-added name must not inherit a stale pid).
        self._boot_survivors = _kept(self._boot_survivors, keep)
        self._retry_stand_ins &= keep
        self._restored_retries &= keep
        self._reconciled_runs = _kept(self._reconciled_runs, keep)
        # the job set itself changed: the shared /jobs product is stale
        self._bust_response_memos()
        # Pause state survives a job-config edit (deliberately no digest
        # check, unlike retries: the operator paused the NAME, not one
        # definition of it); only a job the reload removed is pruned.
        self._paused = _kept(self._paused, keep)
        self._pause_gen = _kept(self._pause_gen, keep)
        self._pause_pending_writes = _kept(self._pause_pending_writes, keep)
        # Slot mutex prune is narrower: handing out a second Lock for a
        # slot somebody still holds would defeat the mutual exclusion, so
        # forget a name only when nothing can still take its mutex (no
        # config entry, instance, refcount, lease, renewer, pursuit, holder
        # or waiter).
        slot_live = keep.union(
            self._slot_refs,
            self._slot_leases,
            self._slot_renewers,
            self._slot_pursuits,
        )
        self._slot_locks = {
            name: lock
            for name, lock in self._slot_locks.items()
            if name in slot_live or lock.locked()
        }
        # launch locks: same rule, never drop one somebody holds (a waiter
        # would mint a fresh lock and race the launch it serialises).
        self._launch_locks = defaultdict(
            asyncio.Lock,
            {
                name: lock
                for name, lock in self._launch_locks.items()
                if name in keep or lock.locked()
            },
        )
        self._retry_launch_locks = defaultdict(
            asyncio.Lock,
            {
                name: lock
                for name, lock in self._retry_launch_locks.items()
                if name in keep or lock.locked()
            },
        )
        self._last_real_outcome = _kept(self._last_real_outcome, keep)
        self._last_real_run = _kept(self._last_real_run, keep)
        self._last_completed_at = _kept(self._last_completed_at, keep)
        # SLA trackers survive a job edit (history did not change); only
        # removed jobs are pruned. A check dropped from a surviving job's
        # sla block is cleared by the next _sla_periodic pass instead.
        self._sla_last_success = _kept(self._sla_last_success, keep)
        self._sla_due = _kept(self._sla_due, keep)
        self._sla_last_start = _kept(self._sla_last_start, keep)
        self._first_start = _kept(self._first_start, keep)
        self._retried_run_end = _kept(self._retried_run_end, keep)
        self._sla_state = {
            key: since
            for key, since in self._sla_state.items()
            if key[0] in keep
        }
        self._sla_pause_windows = _kept(self._sla_pause_windows, keep)
        self._sla_disabled_since = _kept(self._sla_disabled_since, keep)
        # first-seen is the one tracker this pass also SEEDS: a just-added
        # job ages into maxTimeSinceSuccess from now, not process start.
        self._sla_first_seen = _kept(self._sla_first_seen, keep)
        seen_at = get_now(datetime.UTC)
        for name in self.cron_jobs:
            self._sla_first_seen.setdefault(name, seen_at)
        # a removed job's last_run/run_history is unreachable (payload
        # builders iterate cron_jobs only), so keeping it is leaked memory.
        self.last_run = _kept(self.last_run, keep)
        for name in [n for n in self.run_history if n not in keep]:
            del self.run_history[name]
        # Re-sync the next-fire index: drop removed jobs, reseed changed
        # schedules, KEEP unchanged ones (a reseed computes a strictly-
        # future fire and could skip one on this reload's minute boundary).
        self._refresh_schedule(get_now(datetime.UTC), old_jobs)
        return config

    async def _converge_limits(self) -> None:
        """Hand the caps of the config applied last to the limits manager.

        Once per applied config, on a worker thread (the Linux setup moves
        processes between cgroups), when a job or DAG task sets
        ``resourceLimits`` or cpu weighting is on and has to turn off.
        Never raises.
        """
        config, self._limits_owed = self._limits_owed, None
        if config is None:
            return
        capped = capped_jobs(config)
        if not capped and not limits.weighting_active():
            return
        try:
            await asyncio.to_thread(limits.get_manager().converge, capped)
        except Exception:  # noqa: BLE001 - never stops a config apply
            logger.warning(
                "could not check whether resource limits can be enforced",
                exc_info=True,
            )

    def job_set_id(self) -> str:
        """Order-independent fingerprint of the currently-loaded job set.

        Same value iff two instances hold the same effective job set; see
        cronstable.fingerprint. Memoized per reload, keeping the deepcopy/
        JSON/SHA-256 work off the scrape/gossip/lease-renew paths.
        """
        cached = self._job_set_id_cache
        if cached is None:
            cached = job_set_id(self.cron_jobs.values())
            self._job_set_id_cache = cached
        return cached

    def _log_job_set_id(self) -> None:
        """Log the job-set id at startup and whenever a reload changes it."""
        current = self.job_set_id()
        if current != self._logged_job_set_id:
            logger.info(
                "Job set id: %s (%d job%s)",
                current,
                len(self.cron_jobs),
                "" if len(self.cron_jobs) == 1 else "s",
            )
            self._logged_job_set_id = current

    async def _web_get_version(self, request: web.Request) -> web.Response:
        # stripped like every other route: the endpoint's own text/plain
        # wins over a web.headers Content-Type in any spelling
        return web.Response(
            text=cronstable.version.version,
            headers=_strip_content_type(self._web_headers()),
        )

    async def _web_job_set_id(self, request: web.Request) -> web.Response:
        job_set = self.job_set_id()
        if _accepts_json(request):
            return _json_response(
                {"job_set_id": job_set, "jobs": len(self.cron_jobs)},
                headers=self._web_headers(),
            )
        # the text branch owns its Content-Type too (_json_response strips
        # on the JSON branch already)
        return web.Response(
            text=job_set, headers=_strip_content_type(self._web_headers())
        )

    def cluster_payload(self) -> dict[str, Any]:
        """This node's cluster/leadership view.

        Behind ``GET /cluster`` and MCP ``cron_get_cluster``.
        ``enabled: false`` when no cluster section is configured.
        """
        if self.cluster_manager is None:
            return {"enabled": False, "peers": []}
        payload = dict(self.cluster_manager.view_dict())
        payload["enabled"] = True
        # lease backends have no fleet view of their own; tell the
        # dashboard whether the observability overlay provides one. The
        # gossip payload stays unchanged (its UI always shows the view).
        if payload.get("backend") != "gossip":
            payload["fleet"] = self.observability_mesh is not None
        # this node's own live CPU/memory, always shown (local and free);
        # peer load rides view_dict's per-peer node_stats.
        payload["node_stats"] = self.node_resource_snapshot()
        return payload

    async def _web_get_cluster(self, request: web.Request) -> web.Response:
        # no ETag: the payload embeds this node's freshly sampled CPU/memory,
        # so a tag would churn every poll and 304 would never fire; gzip is
        # the whole win here (peer summaries compress well).
        return _cachable_json_response(
            self.cluster_payload(),
            if_none_match=None,
            gzip_ok=_accepts_gzip(request.headers.get("Accept-Encoding")),
            headers=self._web_headers(),
            use_etag=False,
        )

    async def _web_get_fleet(self, request: web.Request) -> web.Response:
        """The cluster-wide per-job run view (the dashboard's fleet view).

        Merged entirely from state this node already holds (own snapshot
        plus gossip-piggybacked peer summaries); serving it triggers no
        peer traffic. ``enabled: false`` when no cluster or no channel
        carried summaries; the dashboard then hides the view. Conditional,
        compressed and memoized like the other poll legs.
        """
        return await self._memoized_conditional_response(
            request,
            self._fleet_response_memo,
            _FLEET_RESPONSE_TTL,
            self._build_fleet_product,
        )

    def fleet_payload(self) -> dict[str, Any]:
        """The cluster-wide per-job run view.

        Behind ``GET /fleet`` and MCP ``cron_get_fleet``.
        ``enabled: false`` when there is no cluster, or the backend has no
        node-to-node channel to have carried summaries.
        """
        # the overlay mesh when a lease cluster opted into observability, else
        # the leadership backend (gossip provides the view; lease backends
        # return None -> feature unavailable).
        mgr = self._fleet_backend()
        fleet = mgr.fleet_view() if mgr is not None else None
        if fleet is None:
            return {"enabled": False, "nodes": []}
        return fleet

    async def _build_fleet_product(
        self,
    ) -> tuple[str, bytes, bytes | None]:
        # the merge reads live gossip state so it stays on the loop; the
        # product over the merged dict is pure and offloads for a large
        # fleet (see _FLEET_SERIALIZE_OFFLOAD_MIN).
        payload = self.fleet_payload()
        entries = sum(
            len(node.get("jobs") or {}) for node in payload.get("nodes") or []
        )
        if entries >= _FLEET_SERIALIZE_OFFLOAD_MIN:
            return await asyncio.get_running_loop().run_in_executor(
                None, _cachable_json_product, payload
            )
        return _cachable_json_product(payload)

    async def _web_get_node(self, request: web.Request) -> web.Response:
        """This node's live CPU/memory (the dashboard's node readout).

        Whole-host CPU% and memory plus this daemon's own footprint, sampled
        fresh per request from
        :class:`cronstable.resources.NodeResourceSampler`.
        ``resources`` is ``null`` when sampling is unavailable (psutil could
        not read the host); the dashboard then hides the node meter.
        ``limits`` is the host's resource-limit capability.
        """
        return _json_response(self.node_payload(), headers=self._web_headers())

    def _node_name(self) -> str:
        """The cluster node name when clustered, else the plain hostname the
        durable-state layer already uses as this node's identity."""
        return self._cluster_node_name() or self._state_host

    def _cluster_node_name(self) -> str | None:
        """The running cluster manager's ``nodeName``, or None without one."""
        mgr = self.cluster_manager
        if mgr is not None and getattr(mgr, "node_name", None):
            return mgr.node_name
        return None

    def _node_history_block(self) -> dict[str, Any]:
        """The retained CPU/memory ring as its wire shape.

        ``enabled`` is false (with no points) when the sampler is off
        (``nodeHistory: false``) or psutil is unavailable, so the
        dashboard hides the chart instead of showing an eternally-empty
        one.
        """
        hist = self._node_sampler.history()
        return {
            "enabled": hist is not None,
            "interval": hist["interval"] if hist is not None else None,
            "points": hist["points"] if hist is not None else [],
        }

    def node_payload(self, history: bool = False) -> dict[str, Any]:
        """This node's live CPU/memory (`GET /node`, MCP `cron_get_node`).

        ``resources`` is ``None`` when sampling is unavailable.  ``limits``
        says whether this host can enforce ``resourceLimits`` (a cached,
        read-only probe).  With ``history=True`` a ``history`` block (the
        retained ring the dashboard chart uses) rides along.
        """
        payload: dict[str, Any] = {
            "node_name": self._node_name(),
            "resources": self._node_sampler.snapshot(),
            "limits": limits.get_manager().capability().to_dict(),
        }
        if history:
            payload["history"] = self._node_history_block()
        return payload

    async def _web_node_history(self, request: web.Request) -> web.Response:
        """The node's retained CPU/memory history (the dashboard node chart).

        Oldest-first ``[t, cpu%, mem%]`` points from the background sampler
        (see ``web.nodeHistory``), fetched lazily when the chart is opened
        rather than riding the /node poll.
        """
        return _json_response(
            {"node_name": self._node_name(), **self._node_history_block()},
            headers=self._web_headers(),
        )

    async def _shared_response_product(
        self,
        memo: "_ResponseMemo[_ProductT]",
        ttl: float,
        build: Callable[[], Awaitable[_ProductT]],
    ) -> _ProductT:
        """Serve ``memo``'s product, building (or joining a build) on a miss.

        The ONE memoized-response scaffold (/jobs, /metrics, /fleet,
        /activity, /badge.svg). Single-flight: followers await the
        leader's future, shielded so a hung-up client cannot cancel the
        shared build; a failed build resolves the future to None (never
        set_exception) and the failure propagates only to the builder.

        The generation guard closes the bust races: the leader reads
        _memo_gen BEFORE build() and re-checks before storing; a joiner
        compares the future's recorded generation before trusting the
        product. After a failed or invalidated build the waiter loops and
        exactly one self-promotes. No await sits between the cache check,
        inflight check and registration, so leadership is decided
        atomically on the loop; the store happens before finish(), so
        woken followers find the cache warm.
        """
        loop = asyncio.get_running_loop()
        while True:
            cached = memo.cached
            if cached is not None and loop.time() - cached[0] < ttl:
                return cached[1]
            pending = memo.inflight
            if pending is None:
                break
            pending_gen = memo.inflight_gen
            shared = await asyncio.shield(pending)
            if shared is not None and pending_gen == self._memo_gen:
                return shared
            # the leader failed, or a bust invalidated its product: loop,
            # so exactly one waiter (the first to see the free slot)
            # self-promotes and the rest join its build
        gen = self._memo_gen
        fut: "asyncio.Future[_ProductT | None]" = loop.create_future()
        memo.inflight = fut
        memo.inflight_gen = gen
        try:
            product = await build()
        except BaseException:
            memo.finish(fut, None)
            raise
        if gen == self._memo_gen:
            memo.cached = (loop.time(), product)
        memo.finish(fut, product)
        return product

    async def _memoized_conditional_response(
        self,
        request: web.Request,
        memo: "_ResponseMemo[tuple[str, bytes, bytes | None]]",
        ttl: float,
        build: Callable[[], Awaitable[tuple[str, bytes, bytes | None]]],
    ) -> web.Response:
        """One conditional GET over a shared memoized (etag, body, gz).

        The common tail of the /jobs and /fleet handlers:
        fetch (or join the build of) the shared product, then answer
        304/200 per request. Handlers pass their TTL global per request,
        so a deployment-wide tweak (or a test monkeypatch) takes effect
        on the next poll.
        """
        etag, body, gz = await self._shared_response_product(memo, ttl, build)
        return _conditional_response(
            etag,
            body,
            gz,
            if_none_match=request.headers.get("If-None-Match"),
            gzip_ok=_accepts_gzip(request.headers.get("Accept-Encoding")),
            headers=self._web_headers(),
        )

    async def metric_samples_snapshot(self) -> list[tuple[str, str, str]]:
        """The metric universe as ``(name, label_block, value)`` triples.

        Behind MCP ``cron_query_metrics``, on the same shared-product memo
        ``GET /metrics`` uses and busted by the same local events, so N
        agents polling within a second cost ONE walk of the universe
        rather than N. The per-call ``match``/``limit`` filter runs over
        this snapshot, which keeps filtering per caller while the
        expensive half is shared.
        """
        return await self._shared_response_product(
            self._metric_samples_memo,
            _METRICS_RESPONSE_TTL,
            self._build_metric_samples,
        )

    async def _build_metric_samples(self) -> list[tuple[str, str, str]]:
        # iter_samples reads live scheduler state EAGERLY (the family
        # build, which must stay on the loop) and returns a lazy generator
        # over that freshly built list, which nobody else references. The
        # walk that assembles label blocks and formats values happens
        # during iteration, so list() is exactly the expensive half and is
        # safe to run in a worker thread, at the same gate /metrics uses.
        pending = self.metrics.iter_samples(self)
        if len(self.cron_jobs) >= _METRICS_OFFLOAD_MIN_JOBS:
            return await asyncio.get_running_loop().run_in_executor(
                None, list, pending
            )
        return list(pending)

    async def _metrics_product(
        self, openmetrics: bool
    ) -> tuple[bytes, bytes | None]:
        """One shared ``/metrics`` product (body, gz) per exposition format.

        The TTL global is read at call time, not bound at definition, so a
        deployment-wide tweak (or a test monkeypatch) takes effect on the
        next scrape.
        """
        return await self._shared_response_product(
            self._metrics_response_memo[openmetrics],
            _METRICS_RESPONSE_TTL,
            partial(self._build_metrics_product, openmetrics),
        )

    async def _build_metrics_product(
        self, openmetrics: bool
    ) -> tuple[bytes, bytes | None]:
        # The family build reads live scheduler state, so it stays on the
        # loop; the render and the compression are pure over that
        # freshly-built list, so a large job set does both on the executor
        # (see _METRICS_OFFLOAD_MIN_JOBS), like the calendar builder.
        families = self.metrics.families(self)
        if len(self.cron_jobs) >= _METRICS_OFFLOAD_MIN_JOBS:
            return await asyncio.get_running_loop().run_in_executor(
                None,
                partial(
                    _metrics_response_product,
                    self.metrics.render_prepared,
                    families,
                    openmetrics,
                ),
            )
        return _metrics_response_product(
            self.metrics.render_prepared, families, openmetrics
        )

    async def _web_metrics(self, request: web.Request) -> web.Response:
        accept = request.headers.get("Accept", "")
        openmetrics = "application/openmetrics-text" in accept
        gzip_ok = _accepts_gzip(request.headers.get("Accept-Encoding"))
        # one product is shared across scrapers per exposition format;
        # only the representation pick below is per-request.
        body, gz = await self._metrics_product(openmetrics)
        # the Content-Type is the endpoint's contract (scrapers parse it
        # for the format version), so it wins over web.headers.
        headers = _strip_content_type(self._web_headers())
        headers["Content-Type"] = (
            CONTENT_TYPE_OPENMETRICS if openmetrics else CONTENT_TYPE_TEXT
        )
        # Vary on both: a shared cache must not hand a gzipped body to a
        # client that cannot read one, nor an openmetrics body to a text
        # scraper (the format is negotiated on Accept).
        headers["Vary"] = "Accept, Accept-Encoding"
        if gzip_ok and gz is not None:
            headers["Content-Encoding"] = "gzip"
            body = gz
        return web.Response(body=body, headers=headers)

    def status_payload(self) -> list[dict[str, Any]]:
        """Per-job status rows (running / disabled / scheduled).

        The data behind ``GET /status`` and the MCP ``cron_get_status`` tool.
        """
        # explicit annotation: the rows are mixed-shape.
        out: list[dict[str, Any]] = []
        # one clock read for the whole pass; see _scheduled_in's `now`
        now = get_now(datetime.UTC)
        for name, job in self.cron_jobs.items():
            running = self.running_jobs.get(name, None)
            if running:
                row: dict[str, Any] = {
                    "job": name,
                    "status": "running",
                    "pid": [
                        runjob.proc.pid
                        for runjob in running
                        if runjob.proc is not None
                    ],
                }
                if self._schedule_never_fires(name, job):
                    # a running job with a dead schedule still never fires
                    # again; flag it here exactly as /jobs does, so the two
                    # surfaces agree (the text renderer keeps saying
                    # "running": only the JSON row gains the field).
                    row["never_fires"] = True
                out.append(row)
            elif not job.enabled:
                # disabled jobs never run on schedule; report that honestly
                # instead of an inapplicable "scheduled (in N seconds)".
                out.append({"job": name, "status": "disabled"})
            else:
                crontab: CronTab | str = job.schedule
                scheduled_in = (
                    self._scheduled_in(name, job, False, now)
                    if isinstance(crontab, CronTab)
                    else str(crontab)
                )
                row = {
                    "job": name,
                    "status": "scheduled",
                    "scheduled_in": scheduled_in,
                }
                if isinstance(crontab, CronTab) and scheduled_in is None:
                    # "scheduled" with no instant means NEVER; say so
                    # instead of leaving a null for consumers to guess at
                    row["never_fires"] = True
                out.append(row)
        return out

    async def _web_get_status(self, request: web.Request) -> web.Response:
        out = self.status_payload()
        if _accepts_json(request):
            return _json_response(out, headers=self._web_headers())
        else:
            lines = []
            for jobstat in out:
                if jobstat["status"] == "running":
                    status = "running (pid: {pid})".format(
                        pid=", ".join(str(pid) for pid in jobstat["pid"])
                    )
                elif jobstat["status"] == "disabled":
                    status = "disabled"
                elif jobstat.get("never_fires"):
                    status = "no future runs (check the schedule)"
                else:
                    status = "scheduled ({})".format(
                        (
                            jobstat["scheduled_in"]
                            if isinstance(jobstat["scheduled_in"], str)
                            else naturaltime(jobstat["scheduled_in"])
                        )
                    )
                lines.append(
                    "{name}: {status}".format(
                        name=jobstat["job"], status=status
                    )
                )
            return web.Response(
                text="\n".join(lines),
                # the text branch owns its Content-Type, like every route
                headers=_strip_content_type(self._web_headers()),
            )

    def summary_payload(self) -> dict[str, Any]:
        """A single batched fleet overview (behind ``GET /summary``).

        Job counts, soonest upcoming fire, node identity and cluster role
        in one call, derived from the same live scheduler state /jobs and
        /status read, so the surfaces cannot disagree.
        """
        now = get_now(datetime.UTC)
        total = enabled = running = paused = failing = never_fires = 0
        soonest_name: str | None = None
        soonest_in: float | None = None
        for name, job in self.cron_jobs.items():
            total += 1
            is_running = bool(self.running_jobs.get(name))
            if is_running:
                running += 1
            if job.enabled:
                enabled += 1
            pause = self._pause_active(name, now)
            if pause is not None:
                paused += 1
            last = self.last_run.get(name)
            # "failing" is a last-outcome verdict (matching the dashboard's
            # failing-count badge), not a count of jobs mid-retry.
            if last is not None and last.outcome == "failure":
                failing += 1
            scheduled_in = self._scheduled_in(name, job, is_running, now)
            # a dead schedule's None means never, distinct from the
            # running/disabled Nones. For a non-running job scheduled_in
            # answers (as _job_to_dict derives it); a running job needs
            # the direct probe.
            if is_running:
                if self._schedule_never_fires(name, job):
                    never_fires += 1
            elif (
                job.enabled
                and isinstance(job.schedule, CronTab)
                and scheduled_in is None
            ):
                never_fires += 1
            if scheduled_in is not None and pause is not None:
                # a fire the pause window covers is skipped at the gate, so
                # it must not be reported as the fleet's next fire; a fire
                # past the pause's `until` still counts.
                fire_at = now + datetime.timedelta(seconds=scheduled_in)
                if fire_at < pause.until:
                    scheduled_in = None
            if scheduled_in is not None and (
                soonest_in is None or scheduled_in < soonest_in
            ):
                soonest_in = scheduled_in
                soonest_name = name
        mgr = self.cluster_manager
        node_name = self._node_name()
        next_fire: dict[str, Any] | None = None
        if soonest_name is not None and soonest_in is not None:
            when = self._next_fire.get(soonest_name)
            next_fire = {
                "job": soonest_name,
                "in": soonest_in,
                # from the next-fire index; derived from the countdown in
                # the pre-seed startup window so it is never null.
                "at": (
                    when.isoformat()
                    if when is not None
                    else (
                        now + datetime.timedelta(seconds=soonest_in)
                    ).isoformat()
                ),
            }
        summary: dict[str, Any] = {
            "version": cronstable.version.version,
            "node_name": node_name,
            "generated_at": now.isoformat(),
            "jobs": {
                "total": total,
                "enabled": enabled,
                "disabled": total - enabled,
                "running": running,
                "paused": paused,
                "failing": failing,
                "never_fires": never_fires,
            },
            "next_fire": next_fire,
        }
        if self.cron_dags:
            summary["dags"] = {"total": len(self.cron_dags)}
        if mgr is not None:
            summary["cluster"] = {
                "enabled": True,
                "distribution": mgr.distribution,
                "quorate": mgr.is_quorate(),
                "is_leader": mgr.is_leader(),
                "leader": mgr.leader_name(),
            }
        else:
            summary["cluster"] = {"enabled": False}
        return summary

    async def _web_get_summary(self, request: web.Request) -> web.Response:
        return _json_response(
            self.summary_payload(),
            headers=self._web_headers(),
        )

    async def _web_whoami(self, request: web.Request) -> web.Response:
        """Describe the bearer token that authenticated this request.

        Label and scopes of the matched token (filed by the auth
        middleware), so the dashboard can warn when its pairing QR would
        hand a phone a token that passes every route's check, and a
        companion app can show what it is allowed to do. With no auth
        middleware installed there is no token to describe:
        ``authenticated`` is false and every scope is effectively
        granted. A request served through
        web.anonymousScopes is also unauthenticated, but reports the
        granted scope set under the reserved label ``anonymous`` with
        ``allScopes`` false, the discriminator clients key on. Every
        shape carries ``pairLinkBase``, the pairing QR's deep-link base,
        and ``sealableSuites``, the suites this daemon can seal alerts
        to (the app picks its pairing suite from that list). Every shape
        also carries ``instance``, and every shape but the anonymous one
        carries ``listeners``. A terminal pairing client reads both to
        check whether another address reaches this daemon. ``badges``
        tells the dashboards whether to offer the copy-badge commands.
        """
        matched = request.get(WEB_TOKEN_REQUEST_KEY)
        # The anonymous grant that serves this request, when no token does.
        anon = request.get(WEB_ANON_REQUEST_KEY) if matched is None else None
        if anon is not None:
            payload: dict[str, Any] = {
                "authenticated": False,
                "label": "anonymous",
                "scopes": sorted(anon),
                "allScopes": frozenset(anon) == _WEB_ALL_SCOPES,
            }
        elif matched is None:
            payload = {
                "authenticated": False,
                "label": None,
                "scopes": sorted(_WEB_ALL_SCOPES),
                "allScopes": True,
            }
        else:
            payload = {
                "authenticated": True,
                "label": matched.label,
                "scopes": sorted(matched.scopes),
                "allScopes": matched.scopes == _WEB_ALL_SCOPES,
            }
        payload["pairLinkBase"] = self._web_pair_link_base()
        payload["sealableSuites"] = await push.sealable_suites_async()
        payload["instance"] = self._web_instance
        payload["badges"] = self._web_badges_payload(request)
        if anon is None:
            # The bind addresses describe the host's network, so an
            # anonymous caller does not get them.
            payload["listeners"] = [
                _listener_url(scheme, sockname)
                for scheme, sockname in self._web_tcp_bound
            ]
        return _json_response(payload, headers=self._web_headers())

    def _web_badges_payload(
        self, request: web.Request
    ) -> dict[str, bool] | None:
        """/whoami's ``badges``, or ``None`` while the badge routes are off.

        ``public`` is web.badges.public: the badge routes skip the token,
        and pages on other origins can load them (see _badge_response).
        ``dashboard`` is whether the daemon serves the page that badge
        Markdown links to.
        """
        settings = self._web_app_settings(request)
        if settings.badges is None:
            return None
        return {"public": settings.badges["public"], "dashboard": settings.ui}

    def _web_app_settings(self, request: web.Request) -> WebAppSettings:
        """The settings of the web app that serves ``request``.

        A reload hands new connections to the new app before it latches
        web_config, so these come off the app: the badge headers and
        /whoami then match the routes and auth gate serving the request.
        A stand-in request, or an app built elsewhere, reads web_config.
        """
        from cronstable._webkeys import WEB_APP_SETTINGS, WebAppSettings

        app = getattr(request, "app", None)
        settings = None if app is None else app.get(WEB_APP_SETTINGS)
        if settings is None:
            settings = WebAppSettings.resolve(self.web_config or {})
        return settings

    async def _web_stamp_instance(
        self, request: web.Request, response: web.StreamResponse
    ) -> None:
        """Name this process on a reply, including a 401."""
        response.headers[pairlink.INSTANCE_HEADER] = self._web_instance

    def _web_pair_link_base(self) -> str:
        """Origin of push.relay.url plus /pair; the hosted fallback while
        no push section is applied. Credentials embedded in the relay URL
        are dropped: the base goes into a user-visible QR link."""
        applied = self._applied_push_config
        url = applied["relay"]["url"] if applied else ""
        parts = urlparse(url)
        if not parts.scheme or not parts.netloc:
            return WEB_PAIR_LINK_FALLBACK
        return "{}://{}/pair".format(
            parts.scheme, parts.netloc.rsplit("@", 1)[-1]
        )

    def _push_service_required(self) -> "push.PushService":
        """The running push service, or the 404 the route contract says.

        The /push/devices routes are registered unconditionally (so a
        reload that adds the section needs no web-app restart); until a
        `push:` section is applied they answer 404 with a reason.
        """
        service = self._push_service
        if service is None:
            raise _api_error(
                web.HTTPNotFound,
                (
                    "push notifications are not configured on this "
                    "server (missing "
                    "`push:` section)"
                ),
            )
        return service

    @staticmethod
    def _push_store_unavailable(
        exc: "push.PushError", doing: str
    ) -> web.HTTPException:
        """The 503 for registry-store trouble, detail kept to the log.

        Store PushError messages name absolute paths and quote backend
        text; echoing them would publish the filesystem layout to any
        view-scoped caller. Build the body from what the caller already
        knows, never from the exception (the _timezone_error move).
        """
        logger.warning("push: %s failed: %s", doing, exc)
        return _api_error(
            web.HTTPServiceUnavailable,
            "the device registry's store is unavailable; "
            "the reason is in the cronstable log",
        )

    async def _web_push_devices(self, request: web.Request) -> web.Response:
        service = self._push_service_required()
        try:
            # force=True: a listing is the operator checking their
            # pairings; it must reflect the store, not a 60s mirror.
            await service.refresh(force=True)
        except push.PushError as exc:
            raise self._push_store_unavailable(
                exc, "listing paired devices"
            ) from None
        return _json_response(
            {"devices": service.devices_payload()},
            headers=self._web_headers(),
        )

    async def _web_push_pair(self, request: web.Request) -> web.Response:
        service = self._push_service_required()
        # the shared reader, like every other body-taking route: a bare
        # request.json() catch missed the non-ValueError decode failures
        # (a bogus charset= raises LookupError), which escaped the JSON
        # error envelope as aiohttp's plain-text 500.
        body = await self._web_json_body(request)
        try:
            fields = push.validate_pairing(body)
        except push.PairingError as exc:
            # PairingError marks a message that is safe to echo, unlike
            # the store's PushErrors either side of it: every message
            # validate_pairing can raise is a statically authored sentence
            # about the caller's own body. No path, no errno, no library
            # text; its PyNaCl brushes keep their detail in the log and
            # raise a fixed string.
            raise _api_error(web.HTTPBadRequest, exc.message) from None
        matched = request.get(WEB_TOKEN_REQUEST_KEY)
        try:
            record, created = await service.pair(
                fields, matched.label if matched is not None else None
            )
        except push.PushError as exc:
            raise self._push_store_unavailable(
                exc, "pairing a device"
            ) from None
        logger.info(
            "push: device %r (%s) %s by %s",
            record["name"],
            record["id"],
            "paired" if created else "re-paired",
            matched.label if matched is not None else "unauthenticated",
        )
        return _json_response(
            {"device": push.public_device(record), "created": created},
            status=201 if created else 200,
            headers=self._web_headers(),
        )

    async def _web_push_revoke(self, request: web.Request) -> web.Response:
        service = self._push_service_required()
        device_id = request.match_info["id"]
        try:
            removed = await service.revoke(device_id)
        except push.PushError as exc:
            raise self._push_store_unavailable(
                exc, "revoking a device"
            ) from None
        if not removed:
            raise _api_error(
                web.HTTPNotFound,
                "no paired device with id {!r}".format(device_id),
            )
        logger.info("push: device %s revoked", device_id)
        return _json_response(
            {"revoked": device_id},
            headers=self._web_headers(),
        )

    async def _web_push_test(self, request: web.Request) -> web.Response:
        """Round-trip one test alert through the relay to one device.

        200 with the relay outcome on success; 502 when sealing or the
        relay failed (the outcome body says which), so "my phone is
        silent" is debuggable from the dashboard instead of the logs.
        """
        service = self._push_service_required()
        device_id = request.match_info["id"]
        try:
            await service.refresh(force=True)
        except push.PushError as exc:
            raise self._push_store_unavailable(
                exc, "refreshing the registry for a test alert"
            ) from None
        device = service.get_device(device_id)
        if device is None:
            raise _api_error(
                web.HTTPNotFound,
                "no paired device with id {!r}".format(device_id),
            )
        outcome = await service.send_test(device)
        return _json_response(
            outcome,
            status=502 if outcome.get("error") else 200,
            headers=self._web_headers(),
        )

    async def start_stop_push(
        self, push_config: dict[str, Any] | None
    ) -> None:
        """Converge the push service onto ``push_config``, never raising.

        Runs every housekeeping pass after start_stop_state, and inside it
        when a store opens. Never raising keeps a push failure out of
        run()'s reload handling, which would report it as a bug.
        ``Exception``, not ``BaseException``: a cancelled pass must still
        cancel.
        """
        try:
            await self._converge_push(push_config)
        except Exception:
            logger.exception(
                "push: could not converge the push service; leaving it as "
                "it was and continuing the housekeeping pass"
            )

    async def _converge_push(self, push_config: dict[str, Any] | None) -> None:
        """The convergence itself; see :meth:`start_stop_push`."""
        if push_config == self._applied_push_config and (
            push_config is None
        ) == (self._push_service is None):
            return
        if push_config is None:
            if self._push_service is not None:
                logger.info("push: section removed; stopping the service")
            self._push_service = None
            self._applied_push_config = None
            push.set_service(None)
            return
        devices_file = push_config.get("devicesFile")
        if devices_file:
            store: Any = push.FileDeviceStore(devices_file)
        else:
            # a callable, not a reference: the state backend is torn
            # down/rebuilt on reload and the store must track it live.
            store = push.StateDeviceStore(lambda: self.state_backend)
        service = push.PushService(
            relay_url=push_config["relay"]["url"],
            relay_timeout=push_config["relay"]["timeout"],
            store=store,
            host=report_hostname(),
            # a callable for the same reason: a reload rebuilds the
            # cluster manager and keeps this service, and the flap ids
            # follow the node name of whichever manager is running.
            node=self._cluster_node_name,
        )
        if self._push_service is not None:
            service.inherit(self._push_service)
        if self._push_service is None or self._applied_push_config is not None:
            # After a reopen, the next alert reads the registry instead: one
            # that hangs must not stall the scheduler.
            await service.start()
        self._push_service = service
        # A deep copy, never the caller's dict: the convergence guard
        # above compares by equality, and holding an alias would make a
        # config edit that mutates the same dict in place compare equal
        # to itself forever (the mergedicts/DEFAULT_CONFIG sharing trap);
        # a changed push: section would then never be re-applied.
        self._applied_push_config = copy.deepcopy(push_config)
        push.set_service(service)
        logger.info("push: service running (registry %s)", store.describe())

    @staticmethod
    def _zone_from_name(tz_name: str | None) -> datetime.tzinfo:
        """A ``?tz=`` query value as a tzinfo (UTC when absent).

        Raises ValueError for an unknown name; the handlers turn that
        into a 400. The rule is :func:`cronstable.croninfo.zone_from_name`,
        which ``cronstable explain`` reads too.
        """
        return zone_from_name(tz_name)

    @staticmethod
    def _timezone_error(tz_name: str | None) -> str | None:
        """The 400 message for a bad ``?tz=`` value, or None when valid.

        Built from the requested name, never the caught exception (whose
        text can carry a server-side ZoneInfo filesystem path). Mirrors
        :meth:`_zone_from_name` so the two agree on unknown names.
        """
        if not tz_name:
            return None
        try:
            ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, ValueError, KeyError, OSError):
            return "unknown timezone: {}".format(tz_name)
        return None

    @staticmethod
    def _period_error(period: str) -> str | None:
        """The 400 message for an unsupported ``?period=`` value, or
        ``None`` when it is valid.

        Mirrors :func:`suggest_slot`'s own check so ``/schedule/suggest``
        can answer 400 from the request value without stringifying the
        builder's exception.
        """
        if period not in ("hourly", "daily"):
            return "period must be 'hourly' or 'daily', got {!r}".format(
                period
            )
        return None

    @staticmethod
    def _invalid_timestamp_message(text: str) -> str:
        """The 400 message for an unparseable ``?at=`` value.

        Built from the requested value (its :func:`repr` plus the accepted
        forms), so ``/schedule/why`` can answer 400 from the request string
        without stringifying the parse exception.  Shared with
        :meth:`_parse_probe_timestamp` so the raised and the handler-built
        text never diverge.
        """
        return (
            "invalid timestamp {!r}: pass ISO 8601, e.g. "
            "2026-07-14T09:00, 2026-07-14T09:00:00+02:00 or "
            "2026-07-14T09:00:00Z".format((text or "").strip())
        )

    @staticmethod
    def _parse_probe_timestamp(text: str) -> datetime.datetime:
        """An ``at=`` timestamp as a datetime (aware when it has an offset).

        Accepts ISO 8601 as :func:`datetime.datetime.fromisoformat` does,
        plus a lowercase trailing ``z``, which that parser rejects.  Raises
        ValueError, with the accepted forms in the message, for anything
        else; the handlers turn that into a 400.
        """
        raw = (text or "").strip()
        iso = raw
        if iso.endswith("z"):
            iso = iso[:-1] + "Z"
        try:
            return datetime.datetime.fromisoformat(iso)
        except ValueError:
            raise ValueError(Cron._invalid_timestamp_message(raw)) from None

    def schedule_preview_payload(
        self,
        expr: str,
        tz_name: str | None = None,
        count: int = PREVIEW_COUNT_DEFAULT,
        seed: str | None = None,
    ) -> dict[str, Any]:
        """Parse, describe, preview and lint one schedule expression.

        Behind ``GET /schedule/preview`` and the MCP schedule tools. The
        payload is :func:`cronstable.croninfo.schedule_preview`, which
        reads nothing from the daemon, so ``cronstable explain`` returns
        the same one with no daemon running. Raises ValueError for an
        unknown timezone.
        """
        return schedule_preview(expr, tz_name, count, seed)

    async def _web_schedule_preview(
        self, request: web.Request
    ) -> web.Response:
        """Decode an arbitrary expression for the dashboards' sandboxes."""
        headers = self._web_headers()
        expr = request.query.get("expr", "")
        if not expr.strip():
            return _json_response(
                {"error": "missing ?expr= query parameter"},
                status=400,
                headers=headers,
            )
        tz = request.query.get("tz") or None
        # validate the one input that would raise; expression parse errors
        # come back as payload data (valid=False), so no exception text
        # ever reaches the response body.
        tz_error = self._timezone_error(tz)
        if tz_error is not None:
            return _json_response(
                {"error": tz_error}, status=400, headers=headers
            )
        count = self._web_int_query(
            request,
            "limit",
            default=PREVIEW_COUNT_DEFAULT,
            lo=1,
            hi=PREVIEW_COUNT_MAX,
            alias="count",
        )
        payload = self.schedule_preview_payload(
            expr, tz, count, request.query.get("seed")
        )
        return _json_response(payload, headers=headers)

    def _job_or_dag_schedule(self, name: str) -> JobConfig | None:
        """The named job, or a DAG's synthetic ``dag:<name>`` schedule job.

        DAG schedule jobs launch real work on real instants, so "why did
        this not run?" is as answerable for them as for any job; they are
        just not in ``cron_jobs``.
        """
        job = self.cron_jobs.get(name)
        if job is not None:
            return job
        for dag in self.cron_dags.values():
            sched = dag.schedule_job
            if sched is not None and sched.name == name:
                return sched
        return None

    def schedule_why_payload(
        self, name: str, at: str
    ) -> dict[str, Any] | None:
        """Why a job's schedule did (not) select a timestamp
        (``GET /schedule/why``, MCP ``cron_why_no_run``).

        Decomposes the engine's own match test via why_no_run in the job's
        OWN resolved timezone (aware ``at`` converts, naive reads as wall
        time there), plus job-level facts and the nearest real fire on
        each side. None for an unknown job; ValueError for a bad
        timestamp.
        """
        job = self._job_or_dag_schedule(name)
        if job is None:
            return None
        # a schedule match says nothing about whether the fire would LAUNCH:
        # an active pause skips it, so the answer must carry that fact.
        pause = self._pause_active(name)
        pause_note: dict[str, str] | None = None
        if pause is not None:
            message = "job is paused until {} (by {})".format(
                pause.until.isoformat(), pause.by
            )
            if pause.note:
                message += ": " + pause.note
            pause_note = {
                "code": "paused",
                "level": "note",
                "message": message,
            }
        zone = job.frame
        payload: dict[str, Any] = {
            "job": name,
            "enabled": job.enabled,
            "timezone": (
                str(job.timezone) if job.timezone is not None else "local"
            ),
            "at": at,
        }
        if not isinstance(job.schedule, CronTab):
            # "@reboot": no timetable exists for any timestamp to match.
            payload.update(
                {
                    "expression": str(job.schedule),
                    "reboot": True,
                    "description": describe_cron(str(job.schedule)),
                    "matches": False,
                    "checks": [],
                    "failed": [],
                    "notes": [
                        {
                            "code": "reboot",
                            "level": "note",
                            "message": (
                                "@reboot runs when cronstable starts, "
                                "rather than at a scheduled "
                                "time. No timestamp can match this schedule"
                            ),
                        }
                    ],
                    "previous_fire": None,
                    "next_fire": None,
                }
            )
            if pause_note is not None:
                payload["notes"].append(pause_note)
            return payload
        tab = job.schedule
        probe = self._parse_probe_timestamp(at)
        if probe.tzinfo is not None:
            aware = probe.astimezone(zone)
            civil = aware.replace(tzinfo=None)
        else:
            civil = probe
            # fold=0, the engine's own rule for resolving a wall time.
            aware = probe.replace(tzinfo=zone)
        payload.update(
            {
                "expression": str(tab),
                "reboot": False,
                "description": describe_cron(
                    str(tab), hash_key=job.name, tab=tab
                ),
                "at_in_zone": aware.isoformat(),
            }
        )
        if tab.resolved_differs:
            payload["resolved"] = tab.resolved_source
        payload.update(why_no_run(tab, civil, timezone=zone))
        next_fire = next(iter(tab.occurrences(aware)), None)
        prev_delta = tab.prev(now=aware)
        previous_fire = None
        if prev_delta is not None:
            fire_utc = aware.astimezone(datetime.UTC) - datetime.timedelta(
                seconds=prev_delta
            )
            # fires are whole seconds; round away float/microsecond residue
            # from the elapsed-seconds reconstruction.
            if fire_utc.microsecond >= 500000:
                fire_utc += datetime.timedelta(seconds=1)
            previous_fire = (
                fire_utc.replace(microsecond=0).astimezone(zone).isoformat()
            )
        payload["previous_fire"] = previous_fire
        payload["next_fire"] = (
            next_fire.isoformat() if next_fire is not None else None
        )
        if pause_note is not None:
            payload.setdefault("notes", []).append(pause_note)
        return payload

    async def _web_schedule_why(self, request: web.Request) -> web.Response:
        """Explain one job's schedule against one timestamp."""
        headers = self._web_headers()
        name = request.query.get("job", "").strip()
        at = request.query.get("at", "").strip()
        if not name or not at:
            return _json_response(
                {"error": "missing ?job= or ?at= query parameter"},
                status=400,
                headers=headers,
            )
        try:
            payload = self.schedule_why_payload(name, at)
        except ValueError:
            # The only ValueError here is the unparseable ``at=`` timestamp;
            # answer 400 from the requested value, not the exception text
            # (kept inside the try so an unknown job still 404s below).
            return _json_response(
                {"error": self._invalid_timestamp_message(at)},
                status=400,
                headers=headers,
            )
        if payload is None:
            # the lookup is _job_or_dag_schedule, so a DAG's synthetic
            # dag:<name> schedule job is a legitimate 200 here; say what
            # was actually searched. No headers, matching the action
            # routes' 404s (see _action_http_error: web.headers ride a 409
            # body, not a 404). The 400s above take them because they are
            # handler-built payloads, not aiohttp error responses.
            raise _api_error(
                web.HTTPNotFound,
                ("no job or workflow schedule named {!r}").format(name),
            )
        return _json_response(payload, headers=headers)

    def _schedule_entries(self) -> list[ScheduleEntry]:
        """The analyzable fleet: every enabled, cron-scheduled job.

        DAG schedules ride along as their synthetic ``dag:<name>`` job
        (they launch real work on real instants, so they belong in the
        collision picture).  @reboot jobs and disabled jobs are excluded:
        neither fires on a schedule, so neither can collide.
        """
        entries = [
            ScheduleEntry(name, job.schedule, job.timezone)
            for name, job in self.cron_jobs.items()
            if job.enabled and isinstance(job.schedule, CronTab)
        ]
        for dag in self.cron_dags.values():
            sched = dag.schedule_job
            if (
                sched is not None
                and sched.enabled
                and isinstance(sched.schedule, CronTab)
            ):
                entries.append(
                    ScheduleEntry(sched.name, sched.schedule, sched.timezone)
                )
        return entries

    def schedule_pressure_payload(
        self,
        hours: int = PRESSURE_DEFAULT_HOURS,
        tz_name: str | None = None,
        entries: list[ScheduleEntry] | None = None,
    ) -> dict[str, Any]:
        """The fleet collision heatmap (``GET /schedule/pressure``).

        Every enabled schedule's fires over the next ``hours``, bucketed
        into the hour-by-minute grid by :func:`schedule_pressure`, plus
        how many jobs were excluded as disabled or @reboot.  Raises
        ValueError for an unknown timezone name.  ``entries`` is an
        optional pre-built fleet snapshot (see
        :meth:`schedule_pressure_payload_async`); when None it is built
        here.
        """
        if entries is None:
            entries = self._schedule_entries()
        payload = schedule_pressure(
            entries,
            hours=hours,
            tz=self._zone_from_name(tz_name),
        )
        # a plain-list snapshot: this builder can run on an executor thread
        # (see the async wrapper), so do not iterate the live mapping from
        # off the loop.
        jobs = list(self.cron_jobs.values())
        payload["excluded"] = {
            "disabled": sum(1 for job in jobs if not job.enabled),
            "reboot": sum(
                1
                for job in jobs
                if job.enabled and not isinstance(job.schedule, CronTab)
            ),
        }
        return payload

    def schedule_duplicates_payload(
        self, entries: list[ScheduleEntry] | None = None
    ) -> dict[str, Any]:
        """Semantically identical schedules (``GET /schedule/duplicates``).

        Groups via the engine's own equality (``*/5`` == ``0-59/5``), so
        the answer can never disagree with how the scheduler itself
        compares schedules across reloads.  ``entries`` is an optional
        pre-built fleet snapshot (see
        :meth:`schedule_duplicates_payload_async`); when None it is
        built here.
        """
        if entries is None:
            entries = self._schedule_entries()
        return {
            "jobs": len(entries),
            "groups": duplicate_schedules(entries),
        }

    def schedule_suggest_payload(
        self,
        period: str = "hourly",
        tz_name: str | None = None,
        entries: list[ScheduleEntry] | None = None,
    ) -> dict[str, Any]:
        """The least-loaded slot for a new job (``GET /schedule/suggest``).

        Raises ValueError for an unknown period or timezone name.
        ``entries`` is an optional pre-built fleet snapshot (see
        :meth:`schedule_suggest_payload_async`); when None it is built
        here.
        """
        if entries is None:
            entries = self._schedule_entries()
        return suggest_slot(
            entries,
            period=period,
            tz=self._zone_from_name(tz_name),
        )

    # The three builders above are pure CPU that can take seconds at fleet
    # scale. The wrappers below snapshot entries on the loop, then walk on
    # the executor; web handlers AND MCP tools go through them, so the
    # offload lives in one place. ValueError propagates unchanged.

    async def _schedule_payload_offload(
        self, build: Callable[..., dict[str, Any]], **kwargs: Any
    ) -> dict[str, Any]:
        entries = self._schedule_entries()
        return await asyncio.get_running_loop().run_in_executor(
            None, partial(build, entries=entries, **kwargs)
        )

    async def schedule_pressure_payload_async(
        self,
        hours: int = PRESSURE_DEFAULT_HOURS,
        tz_name: str | None = None,
    ) -> dict[str, Any]:
        """Executor-offloaded :meth:`schedule_pressure_payload`."""
        return await self._schedule_payload_offload(
            self.schedule_pressure_payload, hours=hours, tz_name=tz_name
        )

    async def schedule_duplicates_payload_async(self) -> dict[str, Any]:
        """Executor-offloaded :meth:`schedule_duplicates_payload`."""
        return await self._schedule_payload_offload(
            self.schedule_duplicates_payload
        )

    async def schedule_suggest_payload_async(
        self, period: str = "hourly", tz_name: str | None = None
    ) -> dict[str, Any]:
        """Executor-offloaded :meth:`schedule_suggest_payload`."""
        return await self._schedule_payload_offload(
            self.schedule_suggest_payload, period=period, tz_name=tz_name
        )

    async def _web_schedule_pressure(
        self, request: web.Request
    ) -> web.Response:
        headers = self._web_headers()
        hours = self._web_int_query(
            request,
            "hours",
            default=PRESSURE_DEFAULT_HOURS,
            lo=1,
            hi=PRESSURE_MAX_HOURS,
        )
        tz = request.query.get("tz") or None
        # Validate up front and answer 400 from the requested name, so the
        # builder's exception text never reaches the response body.
        tz_error = self._timezone_error(tz)
        if tz_error is not None:
            return _json_response(
                {"error": tz_error}, status=400, headers=headers
            )
        payload = await self.schedule_pressure_payload_async(hours, tz)
        return _json_response(payload, headers=headers)

    async def _web_schedule_duplicates(
        self, request: web.Request
    ) -> web.Response:
        return _json_response(
            await self.schedule_duplicates_payload_async(),
            headers=self._web_headers(),
        )

    async def _web_schedule_suggest(
        self, request: web.Request
    ) -> web.Response:
        headers = self._web_headers()
        period = request.query.get("period") or "hourly"
        tz = request.query.get("tz") or None
        # Validate both user inputs and answer 400 from the requested values,
        # so no builder exception text reaches the response body.  Timezone
        # first: the builder resolves the zone (a call argument) before the
        # period check runs, so a bad zone wins when both are wrong.
        tz_error = self._timezone_error(tz)
        if tz_error is not None:
            return _json_response(
                {"error": tz_error}, status=400, headers=headers
            )
        period_error = self._period_error(period)
        if period_error is not None:
            return _json_response(
                {"error": period_error}, status=400, headers=headers
            )
        payload = await self.schedule_suggest_payload_async(period, tz)
        return _json_response(payload, headers=headers)

    def _avg_duration(self, name: str) -> float | None:
        """Mean runtime in seconds over retained history, or ``None``.

        The dashboard's own definition (:func:`_run_stats`'s
        ``avg_duration``: ``sum`` over ``len`` of the rows with a
        duration), so the .ics feed's event lengths match the run drawer.
        Folded here directly: _run_stats computes 15 other fields the
        feed never reads, and the fleet feed calls this once per job.
        """
        durations = [
            duration
            for duration in (
                r.duration for r in self.run_history.get(name) or ()
            )
            if duration is not None
        ]
        return sum(durations) / len(durations) if durations else None

    def _calendar_entries(
        self, name: str | None = None
    ) -> list[CalendarEntry] | None:
        """The calendar renderer's rows: the fleet, or one job when ``name``.

        ``None`` for an unknown job; a known job with no timetable or a
        fleet of none is an empty list. Both feeds apply the
        _schedule_entries filter (enabled, cron-scheduled), so they cannot
        disagree; the per-job feed applies it to the one job in hand
        rather than to a fleet snapshot. Reads live state, so it runs on
        the loop; the render walks the immutable result on an executor.
        """
        if name is None:
            schedule_entries = sorted(
                self._schedule_entries(), key=lambda entry: entry.name
            )
        else:
            sched = self._job_or_dag_schedule(name)
            if sched is None:
                return None
            schedule_entries = (
                [ScheduleEntry(name, sched.schedule, sched.timezone)]
                if sched.enabled and isinstance(sched.schedule, CronTab)
                else []
            )
        return [
            CalendarEntry(
                entry.name,
                entry.tab,
                entry.timezone,
                self._avg_duration(entry.name),
            )
            for entry in schedule_entries
        ]

    def calendar_payload(
        self,
        name: str | None = None,
        days: int = 14,
        per_job: int = 100,
        start: datetime.datetime | None = None,
        now: datetime.datetime | None = None,
        entries: list[CalendarEntry] | None = None,
    ) -> str | None:
        """The iCalendar feed text: the fleet, or one job when ``name``.

        One VEVENT per upcoming fire over ``[start, start+days)``, from
        the same occurrence walk the scheduler runs. ``None`` for an
        unknown job; no timetable renders as a valid empty calendar.
        ``start``/``now`` pin the window and DTSTAMP for tests; ``entries``
        is an optional pre-built snapshot.
        """
        if entries is None:
            entries = self._calendar_entries(name)
        if entries is None:
            return None
        calname = (
            "cronstable" if name is None else "cronstable: {}".format(name)
        )
        if start is None:
            start = get_now(datetime.UTC)
        return render_calendar(
            entries,
            start=start,
            days=days,
            per_job_cap=per_job,
            calname=calname,
            now=now,
            prodid_version=cronstable.version.version,
        )

    async def _web_calendar_response(
        self, name: str | None, request: web.Request
    ) -> web.Response:
        days = self._web_int_query(request, "days", default=14, lo=1, hi=60)
        per_job = self._web_int_query(
            request, "limit", default=100, lo=1, hi=1000, alias="per_job"
        )
        # Snapshot live state on the event loop, then render in a worker.
        entries = self._calendar_entries(name)
        if entries is None:
            raise _api_error(
                web.HTTPNotFound,
                ("no job or workflow schedule named {!r}").format(name),
            )
        text = await asyncio.get_running_loop().run_in_executor(
            None,
            partial(
                self.calendar_payload, name, days, per_job, entries=entries
            ),
        )
        # the feed's own Content-Type wins, in any spelling: see
        # _strip_content_type
        headers = _strip_content_type(self._web_headers())
        headers["Content-Disposition"] = 'inline; filename="cronstable.ics"'
        return web.Response(
            text=text,
            content_type="text/calendar",
            charset="utf-8",
            headers=headers,
        )

    async def _web_calendar(self, request: web.Request) -> web.Response:
        """The fleet-wide iCal feed (``GET /calendar.ics``)."""
        return await self._web_calendar_response(None, request)

    async def _web_job_calendar(self, request: web.Request) -> web.Response:
        """One job's iCal feed (``GET /jobs/{name}/calendar.ics``)."""
        return await self._web_calendar_response(
            request.match_info["name"], request
        )

    def _badge_verdict(
        self, name: str, job: JobConfig, now: datetime.datetime
    ) -> str:
        """The word a job's status badge shows (see badge.job_verdict).

        Reads the state behind the dashboard's status column and OVERDUE
        chip, except that a run in progress, or a slot a pause held back,
        leaves the badge on the last run's result.
        """
        return job_verdict(
            enabled=job.enabled,
            paused=self._pause_active(name, now) is not None,
            outcome=self._last_run_outcome(name),
            # a latch counts only while its check is configured, as in
            # the payload's sla.state
            overdue=job.has_sla
            and any(
                (name, check) in self._sla_state
                for check, key in SLA_CHECK_KEYS.items()
                if job.sla.get(key) is not None
            ),
            running=bool(self._row_instances(name)),
        )

    def _last_run_outcome(self, name: str) -> str | None:
        """The outcome of ``name``'s last run, or ``None`` if it never ran.

        Passes over the synthetic rows of slots a pause held back.
        """
        real = self._last_real_run.get(name)
        return None if real is None else real[1]

    def _badge_response(
        self, request: web.Request, label: str, message: str, color: str
    ) -> web.Response:
        """A status badge, with the request's ``label`` and ``style``.

        The image is tagged with a hash of its bytes and marked
        ``no-cache``, so a cache (such as the image proxy GitHub puts in
        front of README images) checks with this daemon before it reuses
        a stored copy, and gets a ``304`` while the badge is unchanged.
        """
        override = request.query.get("label")
        if override is not None:
            error = label_error(override)
            if error is not None:
                return _json_response(
                    {"error": error}, status=400, headers=self._web_headers()
                )
            label = override
        style = request.query.get("style") or BADGE_STYLES[0]
        if style not in BADGE_STYLES:
            return _json_response(
                {
                    "error": "style must be one of: {}".format(
                        ", ".join(BADGE_STYLES)
                    )
                },
                status=400,
                headers=self._web_headers(),
            )
        body = render_badge(label, message, color, style).encode("utf-8")
        badges = self._web_app_settings(request).badges
        defaults = (
            WEB_PUBLIC_BADGE_SECURITY_HEADERS
            if badges is not None and badges["public"]
            else WEB_BADGE_SECURITY_HEADERS
        )
        # the image's own Content-Type, validator, and cache policy win, in
        # any spelling: see _strip_headers
        headers = _strip_headers(
            self._security_headers(defaults),
            "content-type",
            "etag",
            "cache-control",
        )
        etag = '"' + hashlib.sha256(body).hexdigest()[:32] + '"'
        headers["ETag"] = etag
        headers["Cache-Control"] = "no-cache"
        if _etag_matches(request.headers.get("If-None-Match"), etag):
            return web.Response(status=304, headers=headers)
        return web.Response(
            body=body,
            content_type="image/svg+xml",
            charset="utf-8",
            headers=headers,
        )

    async def _web_job_badge(self, request: web.Request) -> web.Response:
        """One job's status badge (``GET /jobs/{name}/badge.svg``)."""
        name = request.match_info["name"]
        job = self.cron_jobs.get(name)
        if job is None:
            raise _api_error(
                web.HTTPNotFound, "job {!r} not found".format(name)
            )
        verdict = self._badge_verdict(name, job, get_now(datetime.UTC))
        return self._badge_response(
            request, name, verdict, VERDICT_COLORS[verdict]
        )

    async def _web_fleet_badge(self, request: web.Request) -> web.Response:
        """The fleet's status badge (``GET /badge.svg``)."""
        message, color = await self._shared_response_product(
            self._fleet_badge_memo,
            _FLEET_BADGE_TTL,
            self._build_fleet_badge_verdict,
        )
        return self._badge_response(request, "cronstable", message, color)

    async def _build_fleet_badge_verdict(self) -> tuple[str, str]:
        # one instant for the whole pass, as jobs_payload reads it
        now = get_now(datetime.UTC)
        return fleet_message(
            self._badge_verdict(name, job, now)
            for name, job in self.cron_jobs.items()
        )

    async def start_job(
        self,
        name: str,
        params: Any = None,
        *,
        scopes: Collection[str] | None = None,
        triggered_by: str | None = None,
    ) -> dict[str, Any]:
        """Launch a job now (`POST /jobs/{name}/start`, MCP `cron_run_job`).

        Raises :class:`ApiActionError` for an unknown (404) or disabled (409)
        job; otherwise honors the job's concurrencyPolicy exactly as the
        scheduler would, and raises the reason when that starts nothing
        (409, or 503 for a cluster slot store that does not answer).  A
        PAUSED job may still be started manually: a pause skips scheduled
        fires only, and the operator asking by hand is the operator
        overriding their own pause (unlike `enabled: false`, which is config
        the API must not silently override).

        ``params`` supplies values for the run parameters the job declares,
        and ``scopes`` are the scopes of the caller's token (see
        :func:`cronstable.params.for_run`). The values are checked before
        anything else happens, and refused values raise
        :class:`~cronstable.params.ParamError` and start nothing. A start
        that supplies values is one attempt: it stays outside the job's
        retry ladder, whose retries run with the defaults like the
        scheduled runs they repeat. ``triggered_by`` is the label of
        whoever asked for the start. A start that supplies values logs it
        beside the parameter names and records it on the run.

        Returns ``queued``, the pool queue ID or ``None`` for a job that
        is not pooled, and ``params``, the values the run takes or
        ``None`` for a job that declares none. ``pending`` is present, and
        true, when the run waits to start: under concurrencyPolicy: Replace
        another node holds the job's cluster concurrency slot, and the
        run starts when that node yields (see _pursue_replace_slot).
        """
        try:
            job = self.cron_jobs[name]
        except KeyError as ex:
            raise ApiActionError(
                "job {!r} not found".format(name), status=404
            ) from ex
        if not job.enabled:
            # a disabled job behaves "as if it isn't there"; refuse to launch
            # it manually rather than silently overriding the config.
            raise ApiActionError(
                "job {!r} is disabled".format(name), status=409
            )
        resolved = run_params.for_run(
            getattr(job, "params", ()), params, "job {!r}".format(name), scopes
        )
        # a start with no values runs as a scheduled run would, so only
        # supplied values travel with the launch, and the label with them
        chosen = resolved if params else None
        by = triggered_by if chosen is not None else None

        def accepted(how: str) -> None:
            if chosen is not None:
                # names only: a value never reaches the log
                logger.info(
                    "Job %s: manual start %s with parameters %s%s",
                    name,
                    how,
                    ", ".join(sorted(params)),
                    "" if by is None else " by " + by,
                )

        # A manual start of a job still pending as a deferred @reboot
        # one-shot IS its boot run: retire the pending entry and record the
        # run with the cluster, or _process_pending_reboots would run the
        # one-shot a second time (possibly on another node). Recording
        # BEFORE spawning mirrors the deferred-launch path's at-most-once
        # ordering. The pop precedes the await, so a scheduler pass or a
        # second manual start during the push finds no entry.
        if self._pending_reboot_jobs.pop(name, None) is not None:
            logger.info(
                "cluster: manual start of deferred @reboot job %s counts "
                "as its boot run; retiring the pending entry",
                name,
            )
            mgr = self.cluster_manager
            if mgr is not None:
                await mgr.mark_reboot_ran(name)
        # Same for a boot run a pause deferred: the manual start IS it, so
        # record the boot marker (the deferral left it unwritten) or the
        # pause lifting would run the one-shot a second time.
        if name in self._paused_reboot_jobs:
            self._paused_reboot_jobs.discard(name)
            logger.info(
                "manual start of @reboot job %s counts as the boot run its "
                "pause deferred",
                name,
            )
            if self._state_configured:
                # the manual run, not any survivor, claims boot-run
                # status: drop the survivor entry so the gate reaches its
                # marker write (the survivor skip records nothing).
                self._boot_survivors.pop(name, None)
                await self._reboot_boot_gate(job)
        if getattr(job, "pool", None) is not None:
            try:
                entry = await self._pools.enqueue_job(
                    job, manual=True, params=chosen, triggered_by=by
                )
                accepted("queued")
                return {"queued": str(entry["id"]), "params": resolved}
            except POOL_UNAVAILABLE as ex:
                raise ApiActionError(
                    "pool state is unavailable", status=503
                ) from ex
            except PoolError as ex:
                raise ApiActionError(str(ex), status=409) from ex
        launch = _launch_request(chosen is None, chosen, by)
        refusals: list[tuple[int, str]] = []
        launched = await self.maybe_launch_job(
            job, refusals=refusals, **launch
        )
        if not launched and refusals:
            status, reason = refusals[0]
            raise ApiActionError(reason, status=status)
        if launched is None:
            raise ApiActionError(
                "job {!r} was not started: the state store cannot answer "
                "for its cluster concurrency slot, and onStoreUnavailable "
                "is fail-closed".format(name),
                status=503,
            )
        started: dict[str, Any] = {"queued": None, "params": resolved}
        if not launched:
            # Replace across the cluster starts nothing yet: the job's
            # slot pursuit holds this launch until the other node yields.
            # Any other refusal is the policy's. The launch path does not
            # yield between the claim that hands the launch over and this
            # read, so the launch found here is this request's.
            if self._slot_pursuit_launch.get(name) != launch:
                raise ApiActionError(
                    "job {!r} was not started: its concurrencyPolicy ({}) "
                    "admitted no new run".format(name, job.concurrencyPolicy),
                    status=409,
                )
            started["pending"] = True
        accepted("accepted" if "pending" in started else "launched")
        return started

    async def cancel_job_by_name(self, name: str) -> int:
        """Cancel a job's running instances; return the number asked to stop.

        Behind ``POST /jobs/{name}/cancel`` and MCP ``cron_cancel_job``.
        Raises :class:`ApiActionError` for an unknown (404) or not-running
        (409) job.
        """
        if name not in self.cron_jobs:
            raise ApiActionError("job {!r} not found".format(name), status=404)
        running = self._live_instances(name)
        if not running:
            # nothing to cancel: report a conflict rather than a silent no-op
            # so the caller can tell the user the job was not running.
            raise ApiActionError(
                "job {!r} is not running".format(name), status=409
            )
        for runjob in running:
            # mark before cancelling so the reaper records this as a deliberate
            # "cancelled" run rather than a job failure (no report, no retry).
            runjob.cancelled = True
            self._renew_inflight(runjob)
        # cancel instances concurrently: a job with several running instances
        # then costs at most one killTimeout, not one per instance.
        await asyncio.gather(*(rj.cancel() for rj in running))
        return len(running)

    def _set_pause(self, name: str, info: PauseInfo) -> None:
        """Install a pause window; the ONE writer that adds to ``_paused``.

        Every install (except ``_apply_reload``'s bulk prune and the ctor)
        funnels through here so the memo bust can never be forgotten: the
        pause must render on the next poll instead of aging out by TTL,
        the same discipline dagrun's ``_mutate`` applies to its summary
        memo.  The source-shape test pins the funnel.
        """
        self._paused[name] = info
        self._bust_response_memos()

    def _clear_pause(self, name: str) -> PauseInfo | None:
        """Drop a pause window; the ONE writer that removes from ``_paused``.

        The removing half of :meth:`_set_pause`, under the same funnel
        discipline and the same source-shape pin.
        """
        # busts only when a window was actually dropped: popping an absent
        # entry changes no payload
        was = self._paused.pop(name, None)
        if was is not None:
            self._bust_response_memos()
        return was

    async def pause_job_by_name(
        self,
        name: str,
        *,
        duration: int | None = None,
        until: datetime.datetime | None = None,
        note: str = "",
        by: str = "api",
        channel: str = "api",
    ) -> dict[str, Any]:
        """Pause a job's scheduled fires (`POST /jobs/{name}/pause`).

        The single pause path (web, MCP, tests). While paused, due fires
        are skipped (synthetic "skipped" rows keep the catch-up watermark
        advancing), retries defer, and catch-up owes nothing; manual
        start/cancel and running instances are unaffected. One of
        ``duration`` or ``until``; neither means PAUSE_DEFAULT_SECONDS.
        Pausing a paused job overwrites the window. Raises ApiActionError
        404/400.
        """
        if name not in self.cron_jobs:
            raise ApiActionError("job {!r} not found".format(name), status=404)
        now = get_now(datetime.UTC)
        if duration is not None and until is not None:
            raise ApiActionError(
                "give durationSeconds or until, not both", status=400
            )
        if until is None:
            seconds = PAUSE_DEFAULT_SECONDS if duration is None else duration
            if not 1 <= seconds <= PAUSE_MAX_SECONDS:
                raise ApiActionError(
                    "durationSeconds must be between 1 and {}".format(
                        PAUSE_MAX_SECONDS
                    ),
                    status=400,
                )
            until = now + datetime.timedelta(seconds=seconds)
        else:
            if until.tzinfo is None:
                until = until.replace(tzinfo=datetime.UTC)
            if until <= now:
                raise ApiActionError("until is in the past", status=400)
            if (until - now).total_seconds() > PAUSE_MAX_SECONDS:
                raise ApiActionError(
                    "until is more than {} seconds away".format(
                        PAUSE_MAX_SECONDS
                    ),
                    status=400,
                )
        if len(note) > PAUSE_NOTE_MAX:
            raise ApiActionError(
                "note is longer than {} characters".format(PAUSE_NOTE_MAX),
                status=400,
            )
        if len(by) > PAUSE_BY_MAX:
            raise ApiActionError(
                "by is longer than {} characters".format(PAUSE_BY_MAX),
                status=400,
            )
        info = PauseInfo(
            since=now, until=until, note=note, by=by, channel=channel
        )
        replaced = self._paused.get(name)
        if replaced is not None:
            # pausing a paused job overwrites the window: close the old one
            # out at `now` so the time it already held is still credited, and
            # so the stretch the two windows share is not credited twice.
            self._sla_bank_pause(name, replaced, now)
        self._set_pause(name, info)
        # the job is excused from here on: drop any breach it latched while it
        # was still being evaluated, so the late gauge, the /jobs sla block and
        # the OVERDUE chip clear on this response rather than a minute later.
        self._sla_clear_latches(name)
        self.metrics.job_pause_state(name, True)
        self._persist_pause(name, info)
        logger.info(
            "Job %s paused until %s by %s (%s)%s",
            name,
            until.isoformat(),
            by,
            channel,
            ": " + note if note else "",
        )
        return info.to_dict()

    async def resume_job_by_name(
        self, name: str, *, by: str = "api", channel: str = "api"
    ) -> None:
        """Resume a paused job (`POST /jobs/{name}/resume`).

        A no-op for a job that is not paused, EXCEPT that the durable
        "resumed" record is appended regardless when a store is configured:
        a peer's pause this node has not refreshed into memory yet must
        still be revoked, or the fleet would keep skipping a job the
        operator just resumed.  Raises :class:`ApiActionError` for an
        unknown job (404).
        """
        if name not in self.cron_jobs:
            raise ApiActionError("job {!r} not found".format(name), status=404)
        was = self._clear_pause(name)
        self.metrics.job_pause_state(name, False)
        self._persist_resume(name, by, channel)
        if was is not None:
            self._sla_bank_pause(name, was, get_now(datetime.UTC))
            logger.info("Job %s resumed by %s (%s)", name, by, channel)

    def _pause_active(
        self,
        name: str,
        now: datetime.datetime | None = None,
    ) -> PauseInfo | None:
        """The job's live pause window, or ``None``; expiry enforced HERE.

        The one pause read every consumer goes through: expiry is judged
        against ``now`` (a looping caller's pass instant, defaulting to a
        fresh clock read), so within one pass an expired window reads as
        absent everywhere at once. The stale entry is swept by housekeeping;
        only memory is consulted, never store I/O on a scheduling path.
        """
        info = self._paused.get(name)
        if info is None:
            return None
        if now is None:
            now = get_now(datetime.UTC)
        if info.until <= now:
            return None
        return info

    def _pause_and_sla_periodic(self) -> None:
        """Per-minute pause and SLA housekeeping, guarded on its own.

        Deliberately NOT inside run()'s reload try/except: both passes
        need nothing the reload produces, and sharing that block would let
        an unparseable config silently stop the late-run monitor (the
        exact failure SLA exists to report) and strand expired pauses.
        """
        try:
            # pause expiry sweep + cross-node pause propagation; the sweep is
            # stateless, the durable refresh spawns a tracked task only when a
            # backend is up.
            self._pause_periodic()
            # per-job SLA checks: purely in-memory, so they run with or
            # without a state backend (hence a sibling of _state_periodic,
            # not part of it).
            self._sla_periodic()
        except Exception:  # pragma: nocover
            logger.exception("please report this as a bug (5)")

    def _pause_periodic(self) -> None:
        """Sweep expired pauses; refresh pause state from a shared store.

        The sweep is purely in-memory (expiry is already enforced at every
        read); the durable refresh re-reads the ``paused/`` streams as a
        tracked task so peers converge within about a minute. Buffered
        records are replayed BEFORE the refresh is spawned: the write tail
        is installed synchronously, so the same pass's refresh sees the
        write in flight and leaves the job's memory alone.
        """
        now = get_now(datetime.UTC)
        for name, info in list(self._paused.items()):
            if info.until <= now:
                self._clear_pause(name)
                self._sla_bank_pause(name, info, info.until)
                self.metrics.job_pause_state(name, False)
                logger.info(
                    "Job %s: pause expired at %s; scheduled runs resume",
                    name,
                    info.until.isoformat(),
                )
        if self.state_backend is None:
            return
        self._replay_pending_pause_writes()
        loop_now = asyncio.get_running_loop().time()
        if loop_now >= self._pause_refresh_next and (
            self._pause_refresh_task is None or self._pause_refresh_task.done()
        ):
            self._pause_refresh_next = loop_now + PAUSE_REFRESH_INTERVAL
            self._pause_refresh_task = self._track_state_write(
                self._refresh_pauses_from_store()
            )

    async def _refresh_pauses_from_store(self) -> None:
        """Converge the in-memory pause map on the durable ``paused/`` streams.

        Cross-node propagation and the boot rehydrate: newest record per
        stream wins. A job with its own write in flight, or whose write
        generation moved mid-read, is skipped: memory is newer than the
        store for it. On any store trouble the LAST KNOWN in-memory state
        is kept (under both onStoreUnavailable policies): a pause is a
        convenience, not a correctness fence, and must never block firing.
        One unreadable stream keeps only that job's state; only a failed
        enumeration ends the pass.
        """
        backend = self.state_backend
        if backend is None:
            return
        try:
            streams = await asyncio.wait_for(
                backend.list_stream_names(PAUSE_STREAM_PREFIX),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - keep last known state
            logger.warning(
                "state: cannot refresh pause state (keeping the last known "
                "in-memory state): %s",
                ex,
            )
            return
        now = get_now(datetime.UTC)
        for stream in streams:
            name = stream[len(PAUSE_STREAM_PREFIX) :]
            if name not in self.cron_jobs:
                continue  # a removed job's stream; GC's business
            tail = self._pause_write_tail.get(name)
            if tail is not None and not tail.done():
                continue  # our own newer write has not landed yet
            if name in self._pause_pending_writes:
                # a buffered record (store down, or an append that failed)
                # means memory is newer than the stream for this job and the
                # write is still owed: applying the record it supersedes
                # would silently revoke the operator's pause or resume.
                continue
            gen = self._pause_gen.get(name, 0)
            try:
                recs = await asyncio.wait_for(
                    backend.list_records(stream, limit=1, newest_first=True),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception as ex:  # noqa: BLE001 - keep last known state
                logger.warning(
                    "state: cannot refresh pause state for %s (keeping the "
                    "last known in-memory state): %s",
                    name,
                    ex,
                )
                # this job only: one unreadable stream must not starve
                # every job after it (the order is stable, so it would be
                # the same jobs every pass).
                continue
            if name not in self.cron_jobs:
                # a reload removed the job mid-read. The generation guard
                # below does not cover this (_apply_reload prunes
                # _pause_gen, so both generations read 0); installing here
                # would leave a permanent stale _paused entry and recreate
                # the pruned metric series, and no later sweep cleans up.
                continue
            if self._pause_gen.get(name, 0) != gen:
                # a local pause/resume landed while we were reading: memory
                # is newer than the snapshot in hand. Re-checking the write
                # tail is NOT enough, since a write that also completed
                # inside that window has already deleted its tail entry.
                continue
            info = self._pause_info_from_record(recs[0] if recs else None)
            if info is not None and info.until > now:
                known = self._paused.get(name)
                if known is not None and known.until != info.until:
                    # a different window replaces the known one: bank what
                    # the old one already held (see _sla_bank_pause).
                    self._sla_bank_pause(name, known, now)
                self._set_pause(name, info)
                self.metrics.job_pause_state(name, True)
                if known is None or known.until != info.until:
                    logger.info(
                        "Job %s: paused until %s via the shared state store",
                        name,
                        info.until.isoformat(),
                    )
            else:
                was = self._clear_pause(name)
                if was is not None:
                    self._sla_bank_pause(name, was, now)
                    self.metrics.job_pause_state(name, False)
                    logger.info(
                        "Job %s: resumed via the shared state store", name
                    )

    @staticmethod
    def _pause_info_from_record(
        rec: dict[str, Any] | None,
    ) -> PauseInfo | None:
        """Rebuild a :class:`PauseInfo` from a durable ``paused`` record.

        ``None`` for anything else on top of the stream (a ``resumed``
        record, a foreign/corrupt record, an empty stream): the caller
        treats those identically as "not paused".  Expiry is NOT judged
        here; the caller compares ``until`` against its own clock.
        """
        if not rec or rec.get("kind") != "paused":
            return None
        until = _parse_iso_utc(rec.get("until"))
        if until is None:
            return None
        since = _parse_iso_utc(rec.get("since"))
        note = rec.get("note")
        by = rec.get("by")
        channel = rec.get("channel")
        return PauseInfo(
            since=since if since is not None else until,
            until=until,
            note=note if isinstance(note, str) else "",
            by=by if isinstance(by, str) else "",
            channel=channel if isinstance(channel, str) else "",
        )

    def _sla_periodic(self) -> None:
        """Evaluate the per-job SLA checks; latch, meter and report breaches.

        Purely in-memory, so it runs with no state backend (hence NOT part
        of _state_periodic). A disabled, paused, or not-owned job is
        excused: its latches are DROPPED, and a still-breaching job
        re-latches and pages once when eligible again. The (job, check)
        latch drives transitions: ok to breached fires onLate ONCE;
        breached to ok clears and logs, no report. Reporters are queued,
        never awaited on the scheduler loop.
        """
        if not self._any_sla() and not self._sla_state:
            # nothing declares an sla and nothing is latched: the walk
            # below would be a no-op, so skip it. The reload that adds an
            # sla block clears _sla_jobs_cache, so the next pass walks.
            return
        now = get_now(datetime.UTC)
        if self._sla_state:
            # A latch of a job with no sla block (or one a reload blanked)
            # must not stay stuck at breached; the walk below visits SLA
            # jobs only, so such latches are found from the latch map.
            jobs = self.cron_jobs
            for latched in {name for name, _check in self._sla_state}:
                holder = jobs.get(latched)
                if holder is not None and not holder.has_sla:
                    self._sla_clear_latches(latched)
        for name, job in self._sla_jobs():
            if not job.enabled or self._pause_active(name, now) is not None:
                # excused: a pre-pause/disable breach would otherwise pin
                # the gauge, sla block and OVERDUE chip for the window.
                self._sla_clear_latches(name)
                if not job.enabled:
                    # roll the staleness baseline forward so re-enabling
                    # gives a full threshold (never-succeeded arm); a job
                    # that HAS succeeded gets its span banked below.
                    self._sla_first_seen[name] = now
                    self._sla_disabled_since.setdefault(name, now)
                continue
            # Just left a disabled span: bank it as a staleness credit like
            # a lifted pause, once, at the transition, BEFORE the cluster
            # gate so every node records the credit.
            disabled_since = self._sla_disabled_since.pop(name, None)
            if disabled_since is not None:
                self._sla_bank_pause(
                    name,
                    PauseInfo(
                        since=disabled_since,
                        until=now,
                        note="",
                        by="",
                        channel="",
                    ),
                    now,
                )
            if not self._cluster_allows(job):
                # not this node's job right now: same latch drop, and drop
                # the lateAfter reference too. A slot recorded while this
                # node owned the job would page the moment ownership came
                # back, for a slot the owner of the day ran on time.
                self._sla_clear_latches(name)
                self._sla_due.pop(name, None)
                continue
            observations = self._sla_observations(name, job, now)
            for check, (threshold, observed, breached) in observations.items():
                since = self._sla_state.get((name, check))
                # restated every pass (an idempotent dict write) so the
                # late series exists at 0, and the breach counter is
                # zero-filled, from the first evaluation: increase() then
                # has a baseline sample before the first breach.
                self.metrics.job_sla_late(name, check, breached)
                if breached and since is None:
                    self._sla_state[(name, check)] = now
                    self.metrics.job_sla_breach(name, check)
                    logger.warning(
                        "Job %s: SLA check %s breached: observed %.0fs "
                        "exceeds the threshold of %ss",
                        name,
                        check,
                        observed,
                        threshold,
                    )
                    self._queue_sla_report(job, check, threshold, observed)
                elif not breached and since is not None:
                    del self._sla_state[(name, check)]
                    logger.info(
                        "Job %s: SLA check %s recovered (observed %.0fs is "
                        "back within the threshold of %ss)",
                        name,
                        check,
                        observed,
                        threshold,
                    )
            # a reload can drop ONE check while keeping the sla block: clear
            # its stale latch the same way. Walks the fixed SLA_CHECKS set,
            # not the whole latch map, to stay O(checks) per job.
            for check in SLA_CHECKS:
                if check in observations:
                    continue
                if self._sla_state.pop((name, check), None) is not None:
                    self.metrics.job_sla_late(name, check, False)

    def _sla_clear_latches(self, name: str) -> None:
        """Drop every breach latch of ``name`` and clear its late gauge.

        Walks the fixed :data:`SLA_CHECKS` set rather than scanning the whole
        (name, check) latch map for this name's half, so clearing one job's
        latches stays O(checks) even when many other jobs are latched.
        """
        if not self._sla_state:
            return
        for check in SLA_CHECKS:
            if self._sla_state.pop((name, check), None) is not None:
                self.metrics.job_sla_late(name, check, False)

    def _sla_peer_owns_slot(self, name: str) -> None:
        """Excuse this node's lateAfter slot: a peer holds the run.

        A slot denied by a LIVE foreign holder was never this node's to
        launch; dropping the reference stops every race loser paging. The
        fail-closed denial (store did not answer) deliberately keeps the
        reference: no peer is known to have run it, so a breach is real.
        """
        self._sla_due.pop(name, None)

    def _sla_stale_reference(self, name: str) -> datetime.datetime:
        """The instant maxTimeSinceSuccess measures the job's staleness from.

        The job's newest known success, fed by :meth:`_record_run` and
        warmed from the durable ledger at rehydrate.  With none on record
        (a stateless daemon, or a job that has never succeeded) it falls
        back to when the job was first seen, so a fresh boot and a job a
        reload just added both age into the breach instead of paging
        instantly.  Process start is the last resort, for a name that
        somehow predates the first-seen map.
        """
        reference = self._sla_last_success.get(name)
        if reference is not None:
            return reference
        return self._sla_first_seen.get(name, self._process_start)

    def _sla_bank_pause(
        self, name: str, was: PauseInfo, ended_at: datetime.datetime
    ) -> None:
        """Bank a pause window that just ended, for the staleness credit.

        Called wherever a window leaves ``self._paused``. Spans are kept
        sorted and disjoint (insert + coalesce), so a shared stretch is
        never credited twice and an out-of-order window still merges
        whole. Windows the staleness reference has passed are dropped, and
        the rest capped: dropping the OLDEST understates the credit, which
        fails toward paging.
        """
        if ended_at > was.until:
            ended_at = was.until
        if ended_at <= was.since:
            return
        raw = sorted(
            self._sla_pause_windows.get(name, []) + [(was.since, ended_at)]
        )
        merged: list[tuple[datetime.datetime, datetime.datetime]] = []
        for start, end in raw:
            if merged and start <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(merged[-1][1], end))
            else:
                merged.append((start, end))
        reference = self._sla_stale_reference(name)
        merged = [span for span in merged if span[1] > reference]
        del merged[:-SLA_PAUSE_SPANS_MAX]
        if merged:
            self._sla_pause_windows[name] = merged
        else:
            self._sla_pause_windows.pop(name, None)

    def _sla_paused_seconds(
        self, name: str, reference: datetime.datetime, now: datetime.datetime
    ) -> float:
        """Seconds of ``[reference, now]`` the job spent deliberately paused.

        Credited against maxTimeSinceSuccess so a held job gets a full
        threshold once the pause lifts, rather than paging unattended the
        instant it does.  The banked windows are disjoint
        (:meth:`_sla_bank_pause`) and clamped to the measured interval
        here, so no window counts twice and none counts before the
        reference the check is measuring from.
        """
        spans = self._sla_pause_windows.get(name)
        if not spans:
            return 0.0
        credit = 0.0
        for start, end in spans:
            overlap = (min(now, end) - max(reference, start)).total_seconds()
            if overlap > 0:
                credit += overlap
        return credit

    def _sla_observations(
        self, name: str, job: JobConfig, now: datetime.datetime
    ) -> dict[str, tuple[int, float, bool]]:
        """The job's configured SLA checks, freshly measured against ``now``.

        check label -> (threshold_seconds, observed_seconds, breached),
        one entry per non-null sla key, in the config block's order.
        Shared by the monitor (which latches on it) and the /jobs payload
        (which reports live observed values for latched checks), so both
        surfaces measure the same way.
        """
        out: dict[str, tuple[int, float, bool]] = {}
        threshold = job.sla.get("maxTimeSinceSuccessSeconds")
        if threshold is not None:
            reference = self._sla_stale_reference(name)
            # time the operator deliberately held the job is not staleness:
            # excluding it gives a resumed job a full threshold before it can
            # page, the same excusal lateAfter already gets in _launch_plan.
            observed = (now - reference).total_seconds() - (
                self._sla_paused_seconds(name, reference, now)
            )
            out[SLA_CHECK_STALE] = (threshold, observed, observed > threshold)
        threshold = job.sla.get("lateAfterSeconds")
        if threshold is not None:
            due = self._sla_due.get(name)
            if due is None:
                # no unexcused slot recorded yet this process: nothing to
                # be late FOR (also the restart baseline).
                out[SLA_CHECK_LATE] = (threshold, 0.0, False)
            else:
                started = self._sla_last_start.get(name)
                observed = (now - due).total_seconds()
                out[SLA_CHECK_LATE] = (
                    threshold,
                    observed,
                    observed > threshold
                    and (started is None or started < due)
                    # an instance is still running, so the slot the
                    # concurrency policy dropped is not an unserved slot:
                    # an overrun is maxRuntime's to report, once. Read with
                    # .get(): running_jobs is a defaultdict, and a bare
                    # subscript here would mint a phantom key.
                    and not self.running_jobs.get(name),
                )
        threshold = job.sla.get("maxRuntimeSeconds")
        if threshold is not None:
            observed = 0.0
            for runjob in self.running_jobs.get(name) or []:
                # started_at is the run's aware-UTC launch instant (the
                # same field the /jobs/{name}/resources payload reports);
                # never killed here, the check only observes.
                if runjob.started_at is None:
                    continue
                running_for = (now - runjob.started_at).total_seconds()
                if running_for > observed:
                    observed = running_for
            out[SLA_CHECK_RUNTIME] = (
                threshold,
                observed,
                observed > threshold,
            )
        return out

    def _install_tail_task(
        self,
        tail: dict[str, asyncio.Task],
        name: str,
        body: Callable[[], Coroutine[Any, Any, Any]],
        *,
        spawn: Callable[[Coroutine[Any, Any, Any]], asyncio.Task],
        after: Iterable[asyncio.Task | None] | None = None,
        bug_log: str | None = None,
    ) -> asyncio.Task:
        """Spawn ``body()`` behind ``name``'s current tail and become the tail.

        The ONE implementation of the per-name chained-tail idiom (the
        completion, SLA-report, inflight, retry-write and pause-write
        paths).  Predecessors are awaited for ordering only (``asyncio.wait``,
        so their errors stay their own); ``after`` overrides the default
        single-predecessor list for a chain that must order behind another
        chain too.  ``spawn`` turns the ordered coroutine into the tracked
        task.  The done-callback drops the registration only while it is
        still this task's, so a successor installed meanwhile is never
        clobbered.

        ``body`` MUST be a factory, not a coroutine, called inside the
        ordered wrapper: the wrapper is what :meth:`_track_state_write`
        closes when it sheds a write under overload, and a coroutine built
        eagerly by the caller would then never be awaited nor closed (a
        ``RuntimeWarning`` per shed write, an error under ``-W error``).

        ``bug_log`` (a format string taking ``name``) logs-and-swallows
        the body's unexpected exceptions instead of losing them to the
        task object; cancellation always propagates.
        """
        earlier = list(after) if after is not None else [tail.get(name)]

        async def _ordered() -> Any:
            for prev in earlier:
                if prev is not None and not prev.done():
                    await asyncio.wait({prev})
            if bug_log is None:
                return await body()
            try:
                await body()
            except Exception:  # pragma: no cover - defensive
                logger.exception(bug_log, name)

        task = spawn(_ordered())
        tail[name] = task

        def _clear(done: asyncio.Task) -> None:
            if tail.get(name) is done:
                del tail[name]

        task.add_done_callback(_clear)
        return task

    def _spawn_completion(
        self, coro: Coroutine[Any, Any, None]
    ) -> asyncio.Task:
        """A task in ``_completion_tasks``, so shutdown drains it
        (:meth:`_drain_completions`)."""
        task = asyncio.create_task(coro)
        self._completion_tasks.add(task)
        task.add_done_callback(self._completion_tasks.discard)
        return task

    def _queue_sla_report(
        self, job: JobConfig, check: str, threshold: int, observed: float
    ) -> None:
        """Dispatch one onLate report as a tracked, per-job-chained task.

        Reporters can take tens of seconds and never run inline on the
        loop. The report orders behind ``_completion_tail`` but installs
        into its OWN ``_sla_report_tail``: a monitor report must never sit
        in FRONT of a real run's report+retry-arm sequence (maxRuntime
        breaches mid-run, making that the ordinary case). Membership in
        ``_completion_tasks`` still means shutdown drains it.
        """
        name = job.name
        last_success = self._sla_last_success.get(name)
        ctx = SlaBreachContext(
            job,
            check=check,
            threshold_seconds=threshold,
            observed_seconds=observed,
            last_success_at=(
                last_success.isoformat() if last_success is not None else None
            ),
        )
        report_config = job.onLate["report"]

        self._install_tail_task(
            self._sla_report_tail,
            name,
            lambda: report_sla_breach(ctx, report_config),
            spawn=self._spawn_completion,
            after=[
                self._completion_tail.get(name),
                self._sla_report_tail.get(name),
            ],
            bug_log="Unexpected error reporting the SLA breach of job %s; "
            "please report this as a bug (7)",
        )

    @_maps_action_errors
    async def _web_start_job(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        # The body is optional, and a JSON object when present.
        payload = await self._web_json_body(request)
        self._web_known_fields(payload, "start", "params", request=request)
        matched = request.get(WEB_TOKEN_REQUEST_KEY)
        try:
            started = await self.start_job(
                name,
                payload.get("params"),
                scopes=self._web_scopes(request),
                triggered_by=None if matched is None else matched.label,
            )
        except ParamError as ex:
            return self._web_param_error(request, ex)
        # the values the run takes, for a job that declares parameters
        values = (
            {} if started["params"] is None else {"params": started["params"]}
        )
        if started["queued"] is not None:
            return _json_response(
                {
                    "queued": name,
                    "queueId": started["queued"],
                    "pool": self.cron_jobs[name].pool,
                    **values,
                },
                status=202,
                headers=self._web_headers(),
            )
        # a minimal JSON ack in the MCP cron_run_job shape; this route once
        # returned an empty 200 while every sibling action returned JSON.
        body: dict[str, Any] = {"started": name, **values}
        if started.get("pending"):
            # accepted, and waiting for another node to yield the job's
            # cluster concurrency slot (see start_job)
            body["pending"] = True
        return _json_response(body, headers=self._web_headers())

    @_maps_action_errors
    async def _web_cancel_job(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        count = await self.cancel_job_by_name(name)
        # the MCP cron_cancel_job shape, instances included
        return _json_response(
            {"cancelled": name, "instances": count},
            headers=self._web_headers(),
        )

    async def _web_shutdown(self, request: web.Request) -> web.Response:
        """Gracefully stop this daemon (`POST /shutdown`).

        The same drain Ctrl-C / SIGTERM trigger: stop scheduling new runs,
        wait for the running jobs, stop the web app, exit. This is the one
        graceful stop that needs no console or signal delivery, which is
        what a service wrapper or supervisor drives, and on Windows the
        only graceful stop reachable from outside the daemon's own console.

        Refused (403) unless the request was authenticated by a configured
        bearer token: on an unauthenticated listener this endpoint would
        otherwise hand every process that can reach it a stop switch for
        the scheduler, a step beyond what the other control routes can do.
        In a cluster this stops only the node addressed.
        """
        matched = request.get(WEB_TOKEN_REQUEST_KEY)
        if matched is None:
            raise _api_error(
                web.HTTPForbidden,
                "POST /shutdown requires bearer-token authentication: "
                "configure web.authToken (or a web.authTokens entry whose "
                "scopes include `control`) and present it on this request",
                headers=self._web_headers(),
            )
        logger.info(
            "shutdown requested via POST /shutdown (token %r)", matched.label
        )
        self.signal_shutdown()
        return _json_response(
            {"shuttingDown": True},
            headers=self._web_headers(),
        )

    @_maps_action_errors
    async def _web_pause_job(self, request: web.Request) -> web.Response:
        body = await self._web_json_body(request)
        duration = body.get("durationSeconds")
        # bool is an int subclass; `true` must not read as one second.
        if duration is not None and (
            not isinstance(duration, int) or isinstance(duration, bool)
        ):
            raise _api_error(
                web.HTTPBadRequest, "durationSeconds must be an integer"
            )
        until_raw = body.get("until")
        until = None
        if until_raw is not None:
            if not isinstance(until_raw, str):
                raise _api_error(
                    web.HTTPBadRequest,
                    "until must be an ISO-8601 timestamp string",
                )
            until = _parse_iso_utc(until_raw)
            if until is None:
                raise _api_error(
                    web.HTTPBadRequest,
                    "until is not a valid ISO-8601 timestamp",
                )
        note = body.get("note")
        if note is not None and not isinstance(note, str):
            raise _api_error(web.HTTPBadRequest, "note must be a string")
        by = body.get("by")
        if by is not None and not isinstance(by, str):
            raise _api_error(web.HTTPBadRequest, "by must be a string")
        paused = await self.pause_job_by_name(
            request.match_info["name"],
            duration=duration,
            until=until,
            note=note or "",
            by=by or "api",
            channel="api",
        )
        return _json_response({"paused": paused}, headers=self._web_headers())

    @_maps_action_errors
    async def _web_resume_job(self, request: web.Request) -> web.Response:
        body = await self._web_json_body(request)
        by = body.get("by")
        if by is not None and not isinstance(by, str):
            raise _api_error(web.HTTPBadRequest, "by must be a string")
        await self.resume_job_by_name(
            request.match_info["name"], by=by or "api", channel="api"
        )
        return _json_response({"paused": None}, headers=self._web_headers())

    def _action_http_error(self, ex: "ApiActionError") -> web.HTTPException:
        # web.headers ride the 409 conflict bodies of the start/cancel
        # routes, but not their 404 (unknown job).
        headers = self._web_headers() if ex.status == 409 else None
        return _http_for_action_error(ex, headers)

    def _security_headers(
        self, defaults: dict[str, str] = WEB_SECURITY_HEADERS
    ) -> dict[str, str]:
        """Security headers for a document this origin serves.

        ``defaults`` (the dashboard page's CSP, anti-clickjacking, and
        nosniff headers, unless a caller passes its own) with the operator's
        ``web.headers`` merged on top. An operator header replaces the
        default of the same name in any spelling, so a deliberately relaxed
        CSP or framing policy wins.
        """
        custom = self._web_headers()
        if not custom:
            return dict(defaults)
        headers = _strip_headers(defaults, *(key.lower() for key in custom))
        headers.update(custom)
        return headers

    async def _web_index(self, request: web.Request) -> web.Response:
        raw, etag = _index_document()
        # the page's own content type, encoding, validator, and cache
        # headers win, in any spelling: see _strip_headers
        headers = _strip_headers(
            self._security_headers(),
            "content-type",
            "content-encoding",
            "etag",
            "cache-control",
            "vary",
        )
        # a validator a cache or proxy can revalidate against; stable for the
        # life of the process, since the document is package data.
        headers["ETag"] = etag
        headers["Cache-Control"] = "no-cache"
        # the body varies with Accept-Encoding, so a shared cache must key on
        # it. Set after the operator's header merge (like GET /jobs) because
        # this is a correctness requirement, not a preference.
        headers["Vary"] = "Accept-Encoding"
        if _etag_matches(request.headers.get("If-None-Match"), etag):
            # the document is immutable for the process lifetime, so a repeat
            # load revalidates into an empty 304 and the page is not resent.
            return web.Response(status=304, headers=headers)
        if _accepts_gzip(request.headers.get("Accept-Encoding")):
            headers["Content-Encoding"] = "gzip"
            body = await self._index_gzip_bytes()
        else:
            body = raw
        return web.Response(
            body=body,
            content_type="text/html",
            charset="utf-8",
            headers=headers,
        )

    async def _index_gzip_bytes(self) -> bytes:
        """The compressed dashboard page (see :func:`_index_gzip`).

        The first call compresses it on a worker thread, because that
        takes milliseconds of CPU and the scheduler runs on this loop.
        The calls that arrive before it finishes wait for that one
        compression, and a caller that is cancelled leaves it running.
        """
        if _index_gzip.cache_info().currsize:
            return _index_gzip()
        pending = self._index_gzip_pending
        if pending is None:
            pending = asyncio.get_running_loop().run_in_executor(
                None, _index_gzip
            )
            self._index_gzip_pending = pending
            pending.add_done_callback(self._index_gzip_settled)
        return await asyncio.shield(pending)

    def _index_gzip_settled(self, _pending: "asyncio.Future[bytes]") -> None:
        # the next request answers from the cache, or compresses again
        # after a failure
        self._index_gzip_pending = None

    def _scheduled_in(
        self,
        name: str,
        job: JobConfig,
        running: bool,
        now: datetime.datetime | None = None,
    ) -> float | None:
        """Seconds until the job's next scheduled run.

        ``None`` when not applicable: disabled, currently running, a
        one-off ``@reboot`` schedule, or a schedule with no future
        occurrence.  Steady state reads the loop's own next-fire index (the
        same source prometheus.py's next-run gauge reads) rather than
        re-walking the crontab; the engine search survives only as the
        fallback for the startup window before the index is seeded.

        ``now`` (aware UTC) lets a caller looping over the whole job set
        read the clock ONCE for the pass, which also makes the snapshot
        internally consistent: every countdown measured from one instant.
        """
        if not job.enabled or running:
            return None
        crontab: CronTab | str = job.schedule
        if not isinstance(crontab, CronTab):
            return None
        when = self._next_fire.get(name)
        if when is not None:
            # clamped at zero: a job due this very instant reads as
            # marginally past until the pass advances it beyond its slot
            if now is None:
                now = get_now(datetime.UTC)
            return max(0.0, (when - now).total_seconds())
        if name in self._dead_schedules:
            # no future occurrence; the engine's answer would be None too,
            # found only after walking the remaining horizon
            return None
        seconds: float | None = job.next_delay(get_now(datetime.UTC))
        return seconds

    def _schedule_never_fires(self, name: str, job: JobConfig) -> bool:
        """True when an enabled cron job's schedule has no future instant.

        Holds for running jobs too (a running job with a dead schedule
        still never fires again).  Shared by the /jobs and /status
        payloads so the two surfaces cannot drift.  Steady state is two
        set probes (the next-fire index and the dead-schedules latch); the
        full engine search survives only as the unseeded-startup fallback.
        """
        if not (job.enabled and isinstance(job.schedule, CronTab)):
            return False
        if name in self._next_fire:
            return False
        if name in self._dead_schedules:
            return True
        return job.next_delay(get_now(datetime.UTC)) is None

    def fleet_job_summaries(self) -> dict[str, Any]:
        """Compact per-job snapshot gossiped to peers for the fleet view.

        Piggybacked on every ``/peer`` response. Deliberately lean (it
        travels in a byte-capped gossip payload): no command line, no
        fail_reason, no history; those stay on the owning node's API.
        """
        out: dict[str, Any] = {}
        # one clock read for the whole pass; see _scheduled_in's `now`
        now = get_now(datetime.UTC)
        for name, job in self.cron_jobs.items():
            running = bool(self.running_jobs.get(name))
            last = self.last_run.get(name)
            out[name] = {
                "running": running,
                "enabled": job.enabled,
                "scheduled_in": self._scheduled_in(name, job, running, now),
                "last": (
                    None
                    if last is None
                    else {
                        "outcome": last.outcome,
                        "finished_at": last.finished_at.isoformat(),
                        "duration": last.duration,
                        "exit_code": last.exit_code,
                    }
                ),
            }
        return out

    def _row_instances(self, name: str) -> list[RunningJob]:
        """The instances behind a job row's ``running`` and ``pids``.

        One that has ended counts until the reaper records it.  A caller
        that selects jobs before it builds their rows reads this list too
        (MCP ``cron_list_jobs``), so its selection matches the rows.
        """
        return self.running_jobs.get(name) or []

    def _job_to_dict(
        self,
        name: str,
        job: JobConfig,
        now: datetime.datetime | None = None,
    ) -> dict[str, Any]:
        # one instant for the whole payload (a looping caller's pass instant,
        # or a fresh read): scheduled_in, pause expiry and SLA observations
        # agree about the time.
        if now is None:
            now = get_now(datetime.UTC)
        running = self._row_instances(name)
        # next scheduled run, in seconds; None when not applicable (disabled,
        # currently running, or a one-off @reboot schedule).
        scheduled_in = self._scheduled_in(name, job, bool(running), now)
        # a dead schedule's None means NEVER, distinct from the running/
        # disabled Nones. For a non-running job _scheduled_in already
        # answered; only a running job needs the direct probe.
        if running:
            never_fires = self._schedule_never_fires(name, job)
        else:
            never_fires = (
                job.enabled
                and isinstance(job.schedule, CronTab)
                and scheduled_in is None
            )

        last = self.last_run.get(name)
        last_run = last.to_dict() if last is not None else None

        history = self.run_history.get(name)
        # compact, oldest-first tail of recent runs for the inline sparkline:
        # only outcome + duration are needed there, so the per-poll payload
        # stays small. Full per-run detail comes from /jobs/{name}/runs.
        # A positional cut of the ring, deliberately not a finish-time fold
        # (see _run_finish_key); `last_run` above is the one that folds.
        recent = (
            [
                {"outcome": r.outcome, "duration": r.duration}
                for r in itertools.islice(
                    history, max(0, len(history) - JOBS_INLINE_HISTORY), None
                )
            ]
            if history
            else []
        )

        result: dict[str, Any] = {
            "name": name,
            "enabled": job.enabled,
            # pure functions of the config, precomputed on the JobConfig at
            # build time (see JobConfig._precompute_payload_views).
            "schedule": job.schedule_display,
            "command": job.command_display,
            "captureStdout": job.captureStdout,
            "captureStderr": job.captureStderr,
            # the schedule's reference frame, so the dashboard can compute and
            # label upcoming run times (utc=True is the default; timezone, when
            # set, is an IANA name like "America/Los_Angeles").
            "utc": job.utc,
            "timezone": (
                str(job.timezone) if job.timezone is not None else None
            ),
            "running": bool(running),
            # guarded: most jobs are idle, and on 3.11 even an empty
            # comprehension is a function call
            "pids": (
                [
                    runjob.proc.pid
                    for runjob in running
                    if runjob.proc is not None
                ]
                if running
                else []
            ),
            "scheduled_in": scheduled_in,
            "never_fires": never_fires,
            # advisory lint from config load (see JobConfig), so the
            # dashboards can badge footguns without re-deriving them
            "schedule_findings": job.schedule_findings_json,
            "last_run": last_run,
            "history": recent,
            # the active pause window, or null. Always present (unlike the
            # conditional blocks below) so the dashboards can bind to it
            # without probing: paused is first-class job state, not an
            # optional feature's extra.
            "paused": (
                pause.to_dict()
                if (pause := self._pause_active(name, now)) is not None
                else None
            ),
        }
        if job.verify is not None:
            result["verification"] = {
                "configured": True,
                "running": (
                    any(
                        r.verification
                        and r.verification.get("outcome") == "running"
                        for r in running
                    )
                    if running
                    else False
                ),
            }
        if job.pool is not None:
            result["pool"] = {
                "name": job.pool,
                "slots": job.poolSlots,
                "priority": job.queuePriority,
            }
        if job.params:
            # the declaration a client builds its start form from, present
            # only on a job that declares parameters
            result["params"] = run_params.declaration(job.params)
        if job.schedule_resolved_or_none is not None:
            # the H hash form: also ship the plain-dialect spelling it
            # resolved to, so the dashboards display the H the user wrote
            # while their client-side engines (which know no H) compute
            # previews from this. Omitted for every other schedule, which is
            # why the precomputed attribute is None-or-string rather than a
            # bool plus a lookup.
            result["schedule_resolved"] = job.schedule_resolved_or_none
        # live CPU/memory of the currently-running instances (monitorResources
        # jobs only). Summed across instances so a job running N copies shows
        # its aggregate footprint; omitted entirely when nothing is monitored
        # or no sample has landed yet, so an unmonitored job's payload is
        # unchanged.
        if running:
            live_snaps = [
                snap
                for runjob in running
                if (snap := runjob.live_resources()) is not None
            ]
            if live_snaps:
                result["running_resources"] = {
                    "cpu_percent": sum(s["cpu_percent"] for s in live_snaps),
                    "cpu_seconds": sum(s["cpu_seconds"] for s in live_snaps),
                    "rss_bytes": sum(s["rss_bytes"] for s in live_snaps),
                    "instances": len(live_snaps),
                }
        # armed retry ladder: attempt/backoff for the dashboard chip.
        # Gated on count > 0: the ladder is created eagerly at launch with
        # count 0, so presence alone would flag healthy jobs.
        retry_state = self.retry_state.get(name)
        if (
            retry_state is not None
            and not retry_state.cancelled
            and retry_state.count > 0
        ):
            retry_cfg = job.onFailure.get("retry", {}) if job.onFailure else {}
            max_retries = retry_cfg.get("maximumRetries")
            result["retry"] = {
                "attempt": retry_state.count,
                # -1 means unlimited; surface as null (no ceiling to render).
                "maxAttempts": None if max_retries == -1 else max_retries,
                "nextRetryAt": (
                    retry_state.next_retry_at.isoformat()
                    if retry_state.next_retry_at is not None
                    else None
                ),
                "delaySeconds": retry_state.scheduled_delay,
            }
        # per-job SLA introspection, only when a check is configured:
        # thresholds, latched verdict, and live breach detail (observed is
        # re-measured at payload time, not the minute-old latch snapshot).
        # has_sla is precomputed, keeping the allocation off no-SLA jobs.
        if job.has_sla:
            thresholds = job.sla_thresholds
            observations = self._sla_observations(name, job, now)
            breaches = []
            for check, (
                threshold,
                observed,
                _breached,
            ) in observations.items():
                since = self._sla_state.get((name, check))
                if since is None:
                    continue
                breaches.append(
                    {
                        "check": check,
                        "since": since.isoformat(),
                        "observed_seconds": observed,
                        "threshold_seconds": threshold,
                    }
                )
            result["sla"] = {
                "thresholds": thresholds,
                "state": "late" if breaches else "ok",
                "breaches": breaches,
            }
        # a deferred @reboot one-shot still awaiting its boot run (the cluster
        # had not elected an owner at boot, or a pause is holding it): lets
        # the dashboard distinguish "pending boot run" from "already ran".
        if (
            name in self._pending_reboot_jobs
            or name in self._paused_reboot_jobs
        ):
            result["rebootPending"] = True
        # cluster-wide concurrency slot (concurrencyScope: cluster): whether
        # THIS node holds the job's slot lease and how many live instances
        # reference it. Only emitted for cluster-scoped jobs.
        if job.concurrencyScope == "cluster":
            # _slot_leases/_slot_refs are keyed by plain JOB name (only the
            # on-disk lease/stream name carries the "slots/" prefix; see
            # _slot_name and _claim_cluster_slot).
            lease = self._slot_leases.get(name)
            result["concurrencyScope"] = "cluster"
            result["slot"] = {
                "held": lease is not None,
                "holder": lease.holder if lease is not None else None,
                "refs": self._slot_refs.get(name, 0),
            }
        # only relevant when leader election is on, so omit it otherwise to
        # keep the per-poll payload lean for the common single-instance case.
        if self._elect_leader_configured:
            result["clusterPolicy"] = job.clusterPolicy
            # Under spread distribution each leader-gated job has its own
            # owner, so surface it for the dashboard (None = no quorum)
            # and EveryNode has no single owner.
            mgr = self.cluster_manager
            if (
                mgr is not None
                and mgr.distribution == "spread"
                and job.clusterPolicy != "EveryNode"
            ):
                result["clusterOwner"] = (
                    mgr.available_job_owner(job.name)
                    if job.clusterPolicy == "PreferLeader"
                    else mgr.job_owner(job.name)
                )
        # the job's scheduling priority, and only when it asks for one, so
        # the polled payload is unchanged for everything else (the same
        # omit-when-default rule as the blocks above).
        if job.priority != platform.DEFAULT_PRIORITY:
            result["priority"] = job.priority
        # the configured caps, only for a job that sets resourceLimits
        if job.limits_payload is not None:
            result["limits"] = job.limits_payload
        return result

    def jobs_payload(self) -> list[dict[str, Any]]:
        """Full per-job dicts for ``GET /jobs``."""
        # one clock read for the whole pass; see _scheduled_in's `now`
        now = get_now(datetime.UTC)
        return [
            self._job_to_dict(name, job, now)
            for name, job in self.cron_jobs.items()
        ]

    def jobs_payload_for(self, names: Iterable[str]) -> list[dict[str, Any]]:
        """The :meth:`jobs_payload` dicts of ``names``, in the given order.

        For a caller that serves part of the job set: MCP
        ``cron_list_jobs`` builds one page.  Every name must be a
        configured job.
        """
        # one clock read for the whole pass; see _scheduled_in's `now`
        now = get_now(datetime.UTC)
        jobs = self.cron_jobs
        return [self._job_to_dict(name, jobs[name], now) for name in names]

    def job_detail_payload(self, name: str) -> dict[str, Any] | None:
        """One job's full dict, or ``None`` when there is no such job."""
        job = self.cron_jobs.get(name)
        if job is None:
            return None
        return self._job_to_dict(name, job)

    async def _web_list_jobs(self, request: web.Request) -> web.Response:
        # One product (payload build + ETag + body + gzip) is shared across
        # every poller for _JOBS_RESPONSE_TTL, busted by the local events
        # that change the payload (_bust_response_memos). Only the
        # If-None-Match compare and the representation pick are per-request.
        return await self._memoized_conditional_response(
            request,
            self._jobs_response_memo,
            _JOBS_RESPONSE_TTL,
            self._build_jobs_product,
        )

    async def _build_jobs_product(
        self,
    ) -> tuple[str, bytes, bytes | None]:
        # Build on the loop (it reads live scheduler state), then hash +
        # serialize off it for a large fleet.  The tag is keyed on the
        # ABSOLUTE next-fire, not the relative scheduled_in, so it stays
        # put while the countdown ticks and moves when a fire lands.
        payload = self.jobs_payload()
        await self._attach_job_queues(payload)
        # A plain snapshot of the index, NOT a per-job isoformat sweep:
        # the instants change at most once per job per fire. The
        # canonical dump renders them itself, inside the executor.
        # Snapshotted rather than passed by reference so the product
        # stays free of scheduler state in the executor branch.
        next_fire = dict(self._next_fire)
        if len(payload) >= _JOBS_SERIALIZE_OFFLOAD_MIN:
            return await asyncio.get_running_loop().run_in_executor(
                None, _jobs_response_product, payload, next_fire
            )
        return _jobs_response_product(payload, next_fire)

    async def _attach_job_queues(self, jobs):
        if not self.pool_config:
            return
        try:
            pools = {p["name"]: p for p in await self._pools.snapshot()}
        except (PoolError, *POOL_UNAVAILABLE):
            for job in jobs:
                if "pool" in job:
                    job["pool"]["queueUnavailable"] = True
            return
        # Keep each pool's queue order, but scan its entries only once even
        # when hundreds of jobs share the pool.
        queued = defaultdict(list)
        for name, pool in pools.items():
            for entry in pool.get("entries", []):
                if entry["state"] == "queued" and not entry.get("task"):
                    queued[name, entry.get("job")].append(entry)
        for job in jobs:
            if "pool" in job:
                job["pool"]["queued"] = queued.get(
                    (job["pool"]["name"], job["name"]), []
                )

    def _bust_response_memos(self) -> None:
        """Drop the shared endpoint products so a local change renders now.

        Called from exactly the local events that change the payloads (run
        recorded, launch, pause set/cleared, reload); everything else ages
        out by TTL. Every memo busts together: they render the same local
        facts and must not disagree. The generation bump stops a build that
        STARTED pre-bust from re-populating the slot late (see
        _shared_response_product).
        """
        self._memo_gen += 1
        self._jobs_response_memo.cached = None
        for memo in self._metrics_response_memo.values():
            memo.cached = None
        self._fleet_response_memo.cached = None
        self._fleet_badge_memo.cached = None
        self._activity_response_memo.cached = None
        for capped in self._activity_capped_memos.values():
            capped.cached = None
        self._metric_samples_memo.cached = None

    async def _web_get_job(self, request: web.Request) -> web.Response:
        """One job's full detail dict (``GET /jobs/{name}``).

        The identical per-job shape _job_to_dict builds for /jobs, so a
        client can refresh one job without pulling the fleet. 404 for an
        unknown job.
        """
        name = request.match_info["name"]
        payload = self.job_detail_payload(name)
        if payload is None:
            raise _api_error(
                web.HTTPNotFound, "job {!r} not found".format(name)
            )
        await self._attach_job_queues([payload])
        return _json_response(payload, headers=self._web_headers())

    # --- DAG introspection + control --------------------------------------

    def _web_headers(self) -> Any:
        """The operator-configured ``web.headers`` map (or ``None``).

        The ONE spelling of this lookup: every handler reads it through
        here, so a future policy change edits one method, not every route.
        """
        assert self.web_config is not None
        return self.web_config.get("headers", None)

    async def dags_payload(self) -> list[dict[str, Any]]:
        """Configured DAGs + tasks (`GET /dags`, MCP `cron_list_dags`)."""
        dags = await self._dag.list_dags()
        # graft the human-readable schedule string here (schedule_str lives in
        # this module; dagrun cannot import it without a cycle).
        for entry in dags:
            cfg = self.cron_dags.get(entry["name"])
            if cfg is not None and cfg.schedule_job is not None:
                entry["schedule"] = schedule_str(cfg.schedule_job)
        return dags

    async def _web_list_dags(self, request: web.Request) -> web.Response:
        # Between run advances this body is byte-stable (static graphs plus
        # the memoized rollup), and it is the third leg of the dashboard's
        # per-poll fan-out: the conditional path lets an unchanged poll cost
        # a 304 instead of re-shipping every dag's task graph, and a changed
        # one ship gzipped.
        return _cachable_json_response(
            await self.dags_payload(),
            if_none_match=request.headers.get("If-None-Match"),
            gzip_ok=_accepts_gzip(request.headers.get("Accept-Encoding")),
            headers=self._web_headers(),
        )

    def _dag_run_lookup_reason(
        self, name: str, run_key: str | None = None
    ) -> str:
        """Why a DAG run lookup came back empty.

        ``DagRunStore`` answers a plain ``None`` whether the DAG is unknown
        or no ``state:`` store is configured at all (``backend is None or
        dag_name not in self._dags()``, dagrun.py), so reporting "dag not
        found" for both would tell an operator with no ``state:`` section
        that every DAG they configured does not exist.  Run documents only
        live in a durable store, so say that instead.
        """
        if self.state_backend is None:
            return "workflow run history requires a configured `state:` store"
        if run_key is not None and name in self.cron_dags:
            return ("workflow {!r} has no run {!r}").format(name, run_key)
        return ("workflow {!r} not found").format(name)

    async def _web_dag_runs(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        limit = self._web_int_query(request, "limit", default=50, lo=1, hi=500)
        runs = await self._dag.list_runs(name, limit=limit)
        if runs is None:
            raise _api_error(
                web.HTTPNotFound, self._dag_run_lookup_reason(name)
            )
        # the subject rides under "name" too, the key the job runs payload
        # uses, so generic clients can read both runs endpoints one way
        return _json_response(
            {"dag": name, "name": name, "runs": runs},
            headers=self._web_headers(),
        )

    async def _web_dag_run(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        run_key = request.match_info["run_key"]
        body = await self._dag.get_run(name, run_key)
        if body is None:
            raise _api_error(
                web.HTTPNotFound,
                self._dag_run_lookup_reason(name, run_key),
            )
        return _json_response(body, headers=self._web_headers())

    async def _web_dag_xcom(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        run_key = request.match_info["run_key"]
        result = await self._dag.xcom_for_run(name, run_key)
        if result is None:
            raise _api_error(
                web.HTTPNotFound,
                self._dag_run_lookup_reason(name, run_key),
            )
        return _json_response(result, headers=self._web_headers())

    # --- durable state inspector -------------------------------------------

    async def _web_state(self, request: web.Request) -> web.Response:
        return _json_response(
            await self.state_payload(),
            headers=self._web_headers(),
        )

    async def state_payload(self) -> dict[str, Any]:
        """Store health + topology for the state inspector, metadata only.

        Per-prefix stream/document counts, capped scope lists, and active
        leases, never a record payload or a KV value.  Also carries THIS
        node's live retry ladder and held concurrency slots (straight from
        memory).  ``enabled: false`` when no state backend is configured.
        Behind ``GET /state`` and MCP ``cron_inspect_state``.
        """
        backend = self.state_backend
        if backend is None:
            return {"enabled": False}
        try:
            inv = await asyncio.wait_for(
                backend.inventory(), timeout=STATE_OP_TIMEOUT
            )
        except Exception as ex:  # noqa: BLE001 - degrade to health only
            logger.warning("state: inventory failed (%s)", ex)
            inv = {
                "view": backend.view_dict(),
                "stats": backend.stats(),
                "enumerable": False,
                "records": {},
                "documents": {},
                "leases": [],
                "quarantine": 0,
            }
        inv["enabled"] = True
        # this node's freshest HA state, straight from memory (no store read).
        inv["node"] = {
            "host": self._state_host,
            "retries": [
                {
                    "job": name,
                    "attempt": st.count,
                    "nextRetryAt": (
                        st.next_retry_at.isoformat()
                        if st.next_retry_at is not None
                        else None
                    ),
                    "delaySeconds": st.scheduled_delay,
                }
                for name, st in self.retry_state.items()
                if not st.cancelled and st.count > 0
            ],
            "slots": [
                {
                    "slot": slot_name,
                    "holder": lease.holder,
                    "fence": lease.fence,
                    "expiresAt": lease.expires_at,
                    "refs": self._slot_refs.get(slot_name, 0),
                }
                for slot_name, lease in self._slot_leases.items()
            ],
        }
        return inv

    async def state_documents_payload(self, ns: str) -> dict[str, Any]:
        """Documents of one KV/cursor/idempotency namespace, redacted.

        KV values are stripped to a ``valueSize``/``valueType`` summary
        (a KV value is job data); cursor watermarks and idempotency claim
        metadata are returned verbatim (no user secret there).  Behind
        ``GET /state/documents`` and MCP ``cron_inspect_state``.  Raises
        :class:`ApiActionError` when there is no store or ``ns`` is not an
        inspectable namespace.
        """
        backend = self.state_backend
        if backend is None:
            raise ApiActionError("state store is not configured", status=404)
        if not ns.startswith(("kv/", "cursor/", "idem/")):
            raise ApiActionError(
                "ns must be a kv/, cursor/ or idem/ namespace", status=400
            )
        try:
            docs = await asyncio.wait_for(
                backend.list_documents(ns), timeout=STATE_OP_TIMEOUT
            )
        except Exception:  # noqa: BLE001 - degrade to empty
            docs = []
        # KV values are stripped to a size/type summary (a KV value is
        # arbitrary job-authored data that may be sensitive). Cursor
        # watermarks are returned verbatim ON PURPOSE: they are small
        # progress markers (a timestamp / offset / id), the operator opted
        # into seeing them, and hiding them would gut the cursor panel.
        # Idempotency docs carry only key/claimedAt/expiresAt (no value).
        redact_values = ns.startswith("kv/")
        out = []
        for doc in docs:
            if redact_values and "value" in doc:
                value = doc.get("value")
                summary = {k: v for k, v in doc.items() if k != "value"}
                try:
                    summary["valueSize"] = len(
                        json.dumps(value).encode("utf-8")
                    )
                except (TypeError, ValueError):
                    summary["valueSize"] = None
                summary["valueType"] = type(value).__name__
                out.append(summary)
            else:
                out.append(doc)
        return {"namespace": ns, "documents": out}

    @_maps_action_errors
    async def _web_state_documents(self, request: web.Request) -> web.Response:
        payload = await self.state_documents_payload(
            request.query.get("ns", "")
        )
        return _json_response(payload, headers=self._web_headers())

    async def state_records_payload(
        self, stream: str, limit: int = 100
    ) -> dict[str, Any]:
        """Newest records of one stream, each its full stored body.

        A ``runs/`` record carries what ``GET /jobs/{name}/runs`` and
        ``GET /jobs/{name}/resources`` already serve to the ``view`` scope.
        Archived-output (``logs/``) streams are refused: they carry raw job
        output, which this surface never returns.  Behind
        ``GET /state/records`` and MCP ``cron_inspect_state``.  Raises
        :class:`ApiActionError` for a missing store, empty stream, or a log
        stream.
        """
        backend = self.state_backend
        if backend is None:
            raise ApiActionError("state store is not configured", status=404)
        if not stream:
            raise ApiActionError("a stream is required", status=400)
        if stream.startswith("logs/") or stream == "logs":
            # archived job output: raw content, excluded on purpose.
            raise ApiActionError(
                "log streams carry raw output and are not inspectable",
                status=403,
            )
        try:
            recs = await asyncio.wait_for(
                backend.list_records(stream, limit=limit, newest_first=True),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception:  # noqa: BLE001 - degrade to empty
            recs = []
        return {"stream": stream, "records": recs}

    @_maps_action_errors
    async def _web_state_records(self, request: web.Request) -> web.Response:
        limit = self._web_int_query(
            request, "limit", default=100, lo=1, hi=500
        )
        payload = await self.state_records_payload(
            request.query.get("stream", ""), limit=limit
        )
        return _json_response(payload, headers=self._web_headers())

    @staticmethod
    def _web_scopes(request: web.Request) -> frozenset[str] | None:
        """The scopes of the token that authenticated ``request``.

        ``None`` on a listener with no token configured, which accepts
        every action.
        """
        matched = request.get(WEB_TOKEN_REQUEST_KEY)
        return None if matched is None else matched.scopes

    @staticmethod
    def _web_known_fields(
        payload: dict[str, Any],
        action: str,
        *known: str,
        request: web.Request | None = None,
    ) -> None:
        """Refuse a body that holds a field ``action`` does not take.

        A misspelled ``params`` would otherwise be dropped, and the run
        would start with the defaults. The log line for the refusal names
        ``request`` (see _refused_body).
        """
        unknown = sorted(set(payload) - set(known))
        if unknown:
            raise _refused_body(
                request,
                "unknown {} field {}; the body accepts {}".format(
                    action,
                    ", ".join(json.dumps(key)[:80] for key in unknown[:5]),
                    ", ".join(known),
                ),
            )

    def _web_param_error(
        self,
        request: web.Request,
        ex: ParamError,
        action: str = "supply run parameters",
    ) -> web.Response:
        """Answer refused parameters.

        Raises the ``403`` for a token that may not choose values, and the
        ``403`` names the ``action`` that needs the scope. Otherwise returns
        the ``400``: the error envelope plus ``paramErrors``, the reason for
        each offending name.
        """
        matched = request.get(WEB_TOKEN_REQUEST_KEY)
        if isinstance(ex, ParamScopeError) and matched is not None:
            raise _api_error(
                web.HTTPForbidden,
                "token {!r} does not grant the {!r} permission required to "
                "{}".format(matched.label, WEB_PARAMS_SCOPE, action),
            ) from ex
        return _json_response(
            {"error": ex.message, "paramErrors": ex.errors},
            status=400,
            headers=self._web_headers(),
        )

    async def _web_dag_trigger(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        payload = await self._web_json_body(request)
        self._web_known_fields(
            payload,
            "trigger",
            "params",
            "logicalDate",
            "requestId",
            request=request,
        )
        matched = request.get(WEB_TOKEN_REQUEST_KEY)
        try:
            result = await self._dag.trigger(
                name,
                params=payload.get("params"),
                logical_date=payload.get("logicalDate"),
                request_id=payload.get("requestId"),
                triggered_by=None if matched is None else matched.label,
                scopes=self._web_scopes(request),
            )
        except ParamError as ex:
            return self._web_param_error(request, ex)
        except TriggerInputError as ex:
            raise _api_error(web.HTTPBadRequest, ex.message) from ex
        except TriggerConflict as ex:
            raise _api_error(web.HTTPConflict, ex.message) from ex
        if result is None:
            raise _api_error(
                web.HTTPNotFound, ("workflow {!r} not found").format(name)
            )
        return _json_response(
            {"dag": name, "name": name, **result},
            headers=self._web_headers(),
        )

    async def _web_pools(self, request: web.Request) -> web.Response:
        try:
            payload = await self._pools.snapshot()
        except (PoolError, *POOL_UNAVAILABLE) as ex:
            raise _api_error(
                web.HTTPServiceUnavailable, "pool state is unavailable"
            ) from ex
        return _json_response(payload, headers=self._web_headers())

    async def _web_pool_cancel(self, request: web.Request) -> web.Response:
        try:
            payload = await self._pools.cancel(
                request.match_info["name"], request.match_info["key"]
            )
        except POOL_UNAVAILABLE as ex:
            raise _api_error(
                web.HTTPServiceUnavailable, "pool state is unavailable"
            ) from ex
        except PoolError as ex:
            raise _api_error(web.HTTPConflict, ex.message) from ex
        return _json_response(
            {"id": payload["id"], "state": payload["state"]},
            headers=self._web_headers(),
        )

    async def _web_dag_recover(self, request: web.Request) -> web.Response:
        payload = await self._web_json_body(request)
        mode = payload.get("mode", "failed")
        tasks = payload.get("tasks", [])
        dry_run = payload.get("dryRun", True)
        allow_change = payload.get("allowConfigChange", False)
        token = payload.get("planToken")
        if (
            not isinstance(mode, str)
            or not isinstance(tasks, list)
            or len(tasks) > RECOVERY_TASKS_MAX
            or any(not isinstance(t, str) for t in tasks)
            or not isinstance(dry_run, bool)
            or not isinstance(allow_change, bool)
            or (
                not dry_run
                and (
                    not isinstance(token, str)
                    or len(token) != PLAN_TOKEN_LENGTH
                )
            )
        ):
            raise _api_error(web.HTTPBadRequest, "invalid recovery request")
        try:
            result = await self._dag.recover(
                request.match_info["name"],
                request.match_info["run_key"],
                mode=mode,
                tasks=tasks,
                plan_token=None if dry_run else token,
                allow_config_change=allow_change,
                scopes=self._web_scopes(request),
            )
        except ParamError as ex:
            return self._web_param_error(request, ex, _WEB_RECOVERY_ACTION)
        except _RECOVERY_UNAVAILABLE as ex:
            raise _api_error(
                web.HTTPServiceUnavailable, "recovery state is unavailable"
            ) from ex
        except RecoveryError as ex:
            raise _api_error(web.HTTPConflict, ex.message) from ex
        return _json_response(result, headers=self._web_headers())

    async def _web_dag_recover_range(
        self, request: web.Request
    ) -> web.Response:
        payload = await self._web_json_body(request)
        start, end = payload.get("from"), payload.get("to")
        dry_run = payload.get("dryRun", True)
        allow_change = payload.get("allowConfigChange", False)
        token = payload.get("planToken")
        if (
            not isinstance(start, str)
            or not isinstance(end, str)
            or payload.get("mode", "failed") != "failed"
            or payload.get("tasks", []) != []
            or not isinstance(dry_run, bool)
            or not isinstance(allow_change, bool)
            or (
                not dry_run
                and (
                    not isinstance(token, str)
                    or len(token) != PLAN_TOKEN_LENGTH
                )
            )
        ):
            raise _api_error(
                web.HTTPBadRequest, "invalid recovery date range request"
            )
        try:
            result = await self._dag.recover_range(
                request.match_info["name"],
                start,
                end,
                plan_token=None if dry_run else token,
                allow_config_change=allow_change,
                scopes=self._web_scopes(request),
            )
        except ParamError as ex:
            return self._web_param_error(request, ex, _WEB_RECOVERY_ACTION)
        except _RECOVERY_UNAVAILABLE as ex:
            raise _api_error(
                web.HTTPServiceUnavailable, "recovery state is unavailable"
            ) from ex
        except RecoveryError as ex:
            raise _api_error(web.HTTPConflict, ex.message) from ex
        return _json_response(result, headers=self._web_headers())

    async def _web_dag_backfill(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        payload = await self._web_json_body(request)
        # A dropped `params` would create every run with the defaults, and
        # those dates then keep them. The check runs ahead of the dates, so
        # the refusal names a misspelled `from` or `to`.
        self._web_known_fields(
            payload, "backfill", "from", "to", "params", request=request
        )
        start = payload.get("from")
        end = payload.get("to")
        if not isinstance(start, str) or not isinstance(end, str):
            raise _api_error(
                web.HTTPBadRequest,
                "backfill needs string `from` and `to` ISO dates",
            )
        matched = request.get(WEB_TOKEN_REQUEST_KEY)
        try:
            result = await self._dag.backfill(
                name,
                start,
                end,
                params=payload.get("params"),
                triggered_by=None if matched is None else matched.label,
                scopes=self._web_scopes(request),
            )
        except ParamError as ex:
            return self._web_param_error(request, ex)
        except _BACKFILL_UNAVAILABLE as ex:
            raise _api_error(
                web.HTTPServiceUnavailable, "backfill state is unavailable"
            ) from ex
        if not result.get("ok"):
            raise _api_error(web.HTTPBadRequest, str(result.get("reason")))
        return _json_response(result, headers=self._web_headers())

    async def _web_dag_decision(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        run_key = request.match_info["run_key"]
        taskkey = request.match_info["taskkey"]
        payload = await self._web_json_body(request)
        decision = payload.get("decision")
        if decision not in ("approve", "reject"):
            raise _api_error(
                web.HTTPBadRequest,
                "decision must be 'approve' or 'reject'",
            )
        by = str(payload.get("by") or "api")
        result = await self._dag.approve(
            name, run_key, taskkey, approved=(decision == "approve"), by=by
        )
        if not result.get("ok"):
            raise _api_error(web.HTTPConflict, str(result.get("reason")))
        return _json_response(result, headers=self._web_headers())

    @staticmethod
    def _web_int_query(
        request: web.Request,
        name: str,
        *,
        default: int,
        lo: int,
        hi: int,
        alias: str | None = None,
    ) -> int:
        """A clamped integer query param; falls back to ``default`` on a
        missing or unparseable value (a bad query is never a 400 here).

        ``alias`` is a legacy spelling read only when ``name`` is absent;
        every capped listing reads ``limit`` first.
        """
        raw = request.query.get(name)
        if raw is None and alias is not None:
            raw = request.query.get(alias)
        if raw is None:
            return default
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return default
        return max(lo, min(hi, value))

    @staticmethod
    async def _web_json_body(request: web.Request) -> dict[str, Any]:
        """The JSON object in the body of ``request``, or ``{}`` for no body.

        A body that is empty or holds only whitespace counts as no body. A
        chunked request with no content reads as ``can_read_body`` until
        its last chunk arrives, so the text that was read decides.
        """
        if not request.can_read_body:
            return {}
        try:
            body = await request.json()
        except Exception as ex:  # noqa: BLE001 - a malformed body is a 400
            # ``doc`` is the body text that the decoder was given
            if isinstance(ex, json.JSONDecodeError) and not ex.doc.strip():
                return {}
            raise _refused_body(
                request, "request body is not valid JSON"
            ) from ex
        if not isinstance(body, dict):
            raise _refused_body(request, "request body must be a JSON object")
        return body

    def job_runs_payload(self, name: str) -> dict[str, Any] | None:
        """Retained run history + stats for one job, or ``None`` if unknown.

        Behind ``GET /jobs/{name}/runs`` and MCP ``cron_list_runs``.

        The listing is the retained ring in the order this node observed
        it (see :func:`_run_finish_key` for why the display tails stay
        positional); the ``stats`` block's ``last_*`` fields inside it do
        fold by finish time.
        """
        if name not in self.cron_jobs:
            return None
        runs = list(self.run_history.get(name) or [])
        return {
            "name": name,
            "runs": [r.to_dict() for r in runs],  # oldest first
            "stats": _run_stats(runs),
        }

    async def _web_job_runs(self, request: web.Request) -> web.Response:
        name = request.match_info["name"]
        payload = self.job_runs_payload(name)
        if payload is None:
            raise _api_error(
                web.HTTPNotFound, "job {!r} not found".format(name)
            )
        # the same clamped `limit` the DAG runs route (and the MCP
        # cron_list_runs twin) applies; the retained history is bounded by
        # RUN_HISTORY_LIMIT, so the default serves it whole.
        limit = self._web_int_query(
            request,
            "limit",
            default=RUN_HISTORY_LIMIT,
            lo=1,
            hi=RUN_HISTORY_LIMIT,
        )
        if len(payload["runs"]) > limit:
            payload["runs"] = payload["runs"][-limit:]  # newest retained
        return _json_response(payload, headers=self._web_headers())

    def _activity_snapshot(
        self, names: Iterable[str] | None = None
    ) -> dict[str, list[JobRunInfo]]:
        """Per-job pointer copies of the run histories, for ``/activity``.

        List copies of the deques, taken on the loop: an executor thread
        must never iterate a live history deque (a reaper append mid-walk
        raises "deque mutated during iteration").  Every configured job is
        present (``[]`` for one with no history) so a client can tell "no
        runs" from "unknown job".  ``names`` narrows the snapshot to those
        jobs, in that order.
        """
        return {
            # .get, never a subscript: run_history is a defaultdict and a
            # read must not grow it one empty deque per never-run job
            name: list(self.run_history.get(name) or ())
            for name in (self.cron_jobs if names is None else names)
        }

    def _activity_job_names(
        self, jobs: int | None, sort: str | None = None
    ) -> list[str] | None:
        """The jobs a ``jobs``-capped ``/activity`` response carries.

        The first ``jobs`` names in configuration order (the order
        ``GET /jobs`` lists them), or in ascending name order under
        ``sort="name"``.  ``None`` when there is no cap or the cap covers
        every job: that response is the default one.
        """
        if jobs is None or jobs >= len(self.cron_jobs):
            return None
        if sort == "name":
            # the smallest names in ascending order, without sorting the
            # whole fleet for a short head
            return heapq.nsmallest(jobs, self.cron_jobs)
        return list(itertools.islice(self.cron_jobs, jobs))

    def activity_payload(
        self,
        limit: int = RUN_HISTORY_LIMIT,
        names: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        """Every job's retained runs, cut down to what the heatmap plots.

        Behind ``GET /activity``: ``jobs`` maps each job name to its
        newest ``limit`` retained runs oldest first, each row exactly
        ``{started_at, finished_at, outcome}``.  The default serves the
        whole retained window for every job; ``names`` serves those jobs
        only (see :meth:`_activity_job_names`).
        """
        return _activity_jobs(self._activity_snapshot(names), limit)

    async def _web_get_activity(self, request: web.Request) -> web.Response:
        """Batched recent run outcomes for every job (the heatmap's feed).

        Serves in one response what would otherwise be a
        ``GET /jobs/{name}/runs`` per job per refresh, reduced to the three
        fields the overlay plots, on the same memo, ETag and gzip scaffold
        as the other poll legs, busted by the same local events.

        ``jobs`` caps how many jobs the response carries and ``sort``
        picks which (see :meth:`_activity_job_names`): a dashboard draws
        a bounded number of rows, and the full feed grows with the fleet.
        """
        headers = self._web_headers()
        # Validated whether or not a `jobs` cap rides along, and answered
        # from the requested value like /schedule/suggest's `period`.
        sort = request.query.get("sort") or None
        if sort not in (None, "name"):
            return _json_response(
                {"error": "sort must be 'name', got {!r}".format(sort)},
                status=400,
                headers=headers,
            )
        # the same clamped `limit` (rows per job, newest retained) the
        # other capped listings take
        limit = self._web_int_query(
            request,
            "limit",
            default=RUN_HISTORY_LIMIT,
            lo=1,
            hi=RUN_HISTORY_LIMIT,
        )
        # the cap as the client sent it, or None without one
        cap = (
            self._web_int_query(
                request, "jobs", default=0, lo=1, hi=sys.maxsize
            )
            or None
        )
        etag, body, gz = await self._activity_product(limit, cap, sort)
        return _conditional_response(
            etag,
            body,
            gz,
            if_none_match=request.headers.get("If-None-Match"),
            gzip_ok=_accepts_gzip(request.headers.get("Accept-Encoding")),
            headers=headers,
        )

    async def _activity_product(
        self, limit: int, cap: int | None, sort: str | None
    ) -> tuple[str, bytes, bytes | None]:
        """The ``/activity`` product for a request's ``limit``, ``jobs``
        cap and ``sort``.

        The whole retained window is memo-shared: the default response
        (every job) in one slot, and a cap that leaves jobs out in the slot
        of its ``(jobs, sort)`` pair (see :meth:`_activity_capped_memo`).
        A narrower ``limit`` is built per request, because a memo would
        need a slot per distinct value.  So is a cap above
        :data:`_ACTIVITY_CAPPED_MEMO_MAX_JOBS`, whose product can be as
        large as the default one.
        """
        while True:
            # None for a cap that covers every job: that response is the
            # default one.
            jobs = (
                cap if cap is not None and cap < len(self.cron_jobs) else None
            )
            # the size of the job set that this pass's own build read
            built: list[int] = []

            async def build(
                jobs: int | None = jobs,
                built: list[int] = built,
            ) -> tuple[str, bytes, bytes | None]:
                built.append(len(self.cron_jobs))
                # the build selects the jobs, so a request served from the
                # shared product selects none
                return await self._build_activity_product(
                    limit, self._activity_job_names(jobs, sort)
                )

            if limit != RUN_HISTORY_LIMIT or (
                jobs is not None and jobs > _ACTIVITY_CAPPED_MEMO_MAX_JOBS
            ):
                return await build()
            if jobs is None:
                product = await self._shared_response_product(
                    self._activity_response_memo,
                    _ACTIVITY_RESPONSE_TTL,
                    build,
                )
            else:
                memo = self._activity_capped_memo(jobs, sort)
                try:
                    product = await self._shared_response_product(
                        memo, _ACTIVITY_RESPONSE_TTL, build
                    )
                finally:
                    self._activity_release_memo(jobs, sort)
            # The default product carries every job of the set it was
            # built from, which a reload can replace while the request
            # waits.  A product that this pass did not build comes from
            # the current set, because every reload voids the memo and
            # the builds in flight.  The request starts over when its cap
            # leaves out a job of the current set or of the set its own
            # build read.
            if (
                jobs is not None
                or cap is None
                or (
                    cap >= len(self.cron_jobs)
                    and (not built or cap >= built[0])
                )
            ):
                return product

    def _activity_capped_memo(
        self, jobs: int, sort: str | None
    ) -> "_ResponseMemo[tuple[str, bytes, bytes | None]]":
        """The memo of the ``jobs``-capped ``/activity`` product for a pair,
        for a request that waits on it.

        At most :data:`_ACTIVITY_CAPPED_MEMOS` pairs hold a slot, and the
        least recently used ones make room.  A pair keeps its slot while a
        request waits on its product, so every request for the pair joins
        one build, including the build that follows one that failed.  The
        caller hands the pair back with :meth:`_activity_release_memo`,
        and the pairs then go back to the bound.  A pair that loses its
        slot is built again on its next request.
        """
        memos = self._activity_capped_memos
        pair = (jobs, sort)
        memo = memos.pop(pair, None)
        if memo is None:
            memo = _ResponseMemo()
        memos[pair] = memo  # most recently used last
        waiting = self._activity_capped_waiting
        waiting[pair] = waiting.get(pair, 0) + 1
        self._activity_trim_memos()
        return memo

    def _activity_release_memo(self, jobs: int, sort: str | None) -> None:
        """End one request's wait on a pair's product (see
        :meth:`_activity_capped_memo`)."""
        waiting = self._activity_capped_waiting
        pair = (jobs, sort)
        if waiting[pair] > 1:
            waiting[pair] -= 1
        else:
            del waiting[pair]
        self._activity_trim_memos()

    def _activity_trim_memos(self) -> None:
        """Drop the least recently used pairs above the slot count that no
        request waits on."""
        memos = self._activity_capped_memos
        surplus = len(memos) - _ACTIVITY_CAPPED_MEMOS
        if surplus > 0:
            waiting = self._activity_capped_waiting
            idle = [pair for pair in memos if pair not in waiting]
            for pair in idle[:surplus]:
                del memos[pair]

    async def _build_activity_product(
        self,
        limit: int = RUN_HISTORY_LIMIT,
        names: list[str] | None = None,
    ) -> tuple[str, bytes, bytes | None]:
        # Past the /jobs offload gate, the row projection (jobs x runs of
        # dict builds and isoformat calls, the expensive half at fleet
        # scale) rides the SAME executor hop as the serialize/hash/gzip,
        # over a loop-taken snapshot (see _activity_snapshot for why); the
        # rows' three plotted fields are frozen at construction, so the
        # worker reads immutable data.  Below the gate the whole build is
        # cheaper than the thread hop.  The gate counts the jobs this
        # product carries: every job, or the ``names`` of a capped one.
        carried = len(self.cron_jobs) if names is None else len(names)
        if carried >= _JOBS_SERIALIZE_OFFLOAD_MIN:
            histories = self._activity_snapshot(names)
            return await asyncio.get_running_loop().run_in_executor(
                None,
                lambda: _cachable_json_product(
                    _activity_jobs(histories, limit)
                ),
            )
        return _cachable_json_product(self.activity_payload(limit, names))

    async def _web_job_resources(self, request: web.Request) -> web.Response:
        """Chart-grade CPU/RSS series for one job (monitorResources jobs).

        Fetched lazily when the dashboard opens the chart, never on the
        poll loop. ``live`` is the run-so-far series per running instance;
        ``runs`` the recent finished runs that were monitored or capped.
        Both empty, and ``monitored`` false, for a job that opted into
        neither.
        """
        name = request.match_info["name"]
        max_runs = self._web_int_query(
            request,
            "limit",
            default=20,
            lo=0,
            hi=RUN_HISTORY_LIMIT,
            alias="runs",
        )
        payload = self.job_resources_payload(name, max_runs)
        if payload is None:
            raise _api_error(
                web.HTTPNotFound, "job {!r} not found".format(name)
            )
        return _json_response(payload, headers=self._web_headers())

    def job_resources_payload(
        self, name: str, max_runs: int
    ) -> dict[str, Any] | None:
        """CPU/RSS series for a job's live + recent runs, or ``None``.

        Behind ``GET /jobs/{name}/resources`` and MCP
        ``cron_get_job_resources``.  ``max_runs`` caps the recorded-run tail,
        which holds the runs with a ``resources`` or a ``limits`` record.
        ``limits`` is the job's configured caps, or ``None``.
        """
        job = self.cron_jobs.get(name)
        if job is None:
            return None
        live = []
        for runjob in self.running_jobs.get(name) or []:
            series = runjob.live_resource_series()
            snap = runjob.live_resources()
            if series is None and snap is None:
                continue  # unmonitored / not yet sampled
            live.append(
                {
                    "started_at": (
                        runjob.started_at.isoformat()
                        if runjob.started_at is not None
                        else None
                    ),
                    "pid": (
                        runjob.proc.pid if runjob.proc is not None else None
                    ),
                    "current": snap,
                    "series": series or [],
                }
            )
        history = list(self.run_history.get(name) or [])
        # capped runs stay in without monitoring, so their limits show
        recorded = [
            r
            for r in history
            if r.resource_usage is not None or r.limits is not None
        ]
        # a positional tail of the ring, like the other chart feeds and
        # unlike the stats block's last_* fields (see _run_finish_key)
        runs = [
            r.to_dict(include_series=True)
            for r in recorded[len(recorded) - max_runs :]
        ]
        return {
            "name": name,
            "monitored": bool(job.monitorResources),
            "interval": job.monitorResourcesInterval,
            "limits": job.limits_payload,
            "live": live,
            "runs": runs,
        }

    async def _web_job_trends(self, request: web.Request) -> web.Response:
        """SLA trend aggregates over the durable run ledger.

        The long-horizon sibling of ``/jobs/{name}/runs``: the same stats
        shape (:func:`_run_stats`), computed per :data:`TREND_WINDOWS`
        window (plus ``all``) over the ledger, which survives restarts and
        (on a shared mount) merges every node's runs.  Bounded by the
        store's ``maxRunsPerJob`` retention.  Degrades to the in-memory
        history (``source: memory``) without a healthy backend, so the
        endpoint always answers.
        """
        name = request.match_info["name"]
        payload = await self.job_trends_payload(name)
        if payload is None:
            # job_trends_payload returns None only for an unknown job; a
            # store that cannot answer degrades to `source: memory`.
            raise _api_error(
                web.HTTPNotFound, "job {!r} not found".format(name)
            )
        return _json_response(payload, headers=self._web_headers())

    async def job_trends_payload(self, name: str) -> dict[str, Any] | None:
        """SLA trend aggregates over the durable run ledger, or ``None``.

        Behind ``GET /jobs/{name}/trends`` and MCP ``cron_get_job_trends``
        (both routes share this method, so the executor offload below lives
        in exactly one place).  Only the backend read is awaited on the
        loop; the record parse and window aggregation (up to
        :data:`TREND_SCAN_LIMIT` records, pure CPU) run on the default
        executor over immutable snapshots, like the schedule
        pressure/suggest/calendar builders, so a dashboard poll cannot
        stall job dispatch.
        """
        if name not in self.cron_jobs:
            return None
        loop = asyncio.get_running_loop()
        cached = self._trends_cache.get(name)
        if cached is not None and loop.time() < cached[0]:
            # a recent poll already read and aggregated this job's ledger;
            # serve that within the TTL instead of re-scanning up to
            # TREND_SCAN_LIMIT records again (see JOB_TRENDS_CACHE_TTL).
            return cached[1]
        recs: list[dict[str, Any]] | None = None
        backend = self.state_backend
        if backend is not None:
            try:
                # newest-first with a cap: an unbounded-retention stream
                # must not hold a backend worker slot for a whole scan on
                # every dashboard poll.
                recs = await asyncio.wait_for(
                    backend.list_records(
                        self._run_stream(name),
                        limit=TREND_SCAN_LIMIT,
                        newest_first=True,
                    ),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception as ex:  # noqa: BLE001 - degrade, never 500
                logger.warning(
                    "state: cannot read the run ledger for trends on %s "
                    "(%s); serving the in-memory history",
                    name,
                    ex,
                )
        # The in-memory fallback reads live state, so its snapshot is taken
        # on the loop; the ledger snapshot above is already ours alone.  The
        # builder then touches nothing but its arguments.
        fallback = (
            list(self.run_history.get(name) or []) if recs is None else None
        )
        payload = await loop.run_in_executor(
            None, partial(self._job_trends_build, name, recs, fallback)
        )
        self._trends_cache[name] = (
            loop.time() + JOB_TRENDS_CACHE_TTL,
            payload,
        )
        return payload

    def _job_trends_build(
        self,
        name: str,
        recs: list[dict[str, Any]] | None,
        fallback: list[JobRunInfo] | None,
    ) -> dict[str, Any]:
        """Parse and aggregate for :meth:`job_trends_payload` (executor side).

        Pure CPU over snapshots captured on the loop: ``recs`` is the
        newest-first ledger listing when the backend read succeeded,
        otherwise ``fallback`` is the in-memory history copy.
        """
        if recs is not None:
            source = "durable"
            infos: list[JobRunInfo] = []
            # oldest first, matching the in-memory fallback's orientation
            # below: _run_stats is order-independent, so this is what
            # the window bucketing's "same relative order" property and
            # _run_stats' equal-instant tiebreak read, not a correctness
            # requirement of the "last" fields.
            recs.reverse()
            # one shared, already-closed output stream for every rehydrated
            # record: the trends aggregation never reads output, so the
            # per-record buffer allocation would be pure waste at
            # TREND_SCAN_LIMIT scale.
            empty = JobOutputStream()
            empty.closed = True
            for rec in recs:
                restored = _job_run_info_from_dict(rec, output=empty)
                if restored is not None:
                    infos.append(restored)
        else:
            source = "memory"
            infos = fallback or []
        now = get_now(datetime.UTC)
        # One pass instead of one filter pass per window: each info's age is
        # computed once and the info appended to every window it fits, which
        # reproduces the per-window filters exactly (same members, same
        # relative order).  Bucketing rather than a bisect slice because the
        # listing's append order is not provably finished_at order: run
        # records persist fire-and-forget, a shared mount interleaves other
        # nodes' appends, and a crash-reconciled record carries a past
        # interruption instant but lands in the stream at boot.
        window_runs: dict[str, list[JobRunInfo]] = {
            label: [] for label, _ in TREND_WINDOWS
        }
        for info in infos:
            age = (now - info.finished_at).total_seconds()
            for label, seconds in TREND_WINDOWS:
                if age <= seconds:
                    window_runs[label].append(info)
        windows = {
            label: _run_stats(runs) for label, runs in window_runs.items()
        }
        windows["all"] = _run_stats(infos)
        return {
            "name": name,
            "source": source,
            "generated_at": now.isoformat(),
            "windows": windows,
        }

    def _job_tail_run(self, name: str) -> "RunningJob | JobRunInfo | None":
        # the most recent running instance, else the last finished run,
        # else nothing captured yet.
        running = self.running_jobs.get(name) or []
        if running:
            return running[-1]
        return self.last_run.get(name)

    def _dag_task_run(
        self, dag_name: str, run_key: str, taskkey: str
    ) -> "RunningJob | None":
        """The running instance of a DAG task, or ``None``.

        A DAG task runs as a :class:`RunningJob` under the template name
        ``<dag>.<task_id>`` (its instances share that key), so locate the one
        whose ``dag_ref`` matches this run + instance key.  Only a *currently
        running* instance is reachable: a finished DAG task's output is not
        retained under the template name (its completion routes to the DAG
        driver, not the per-job last_run), so this returns ``None`` once the
        task is done.
        """
        # the base task id: a mapped instance key is ``id#<index>``.
        task_id = taskkey.split("#", 1)[0]
        template_name = "{}.{}".format(dag_name, task_id)
        for running in self.running_jobs.get(template_name, []) or []:
            dref = getattr(running, "dag_ref", None)
            if (
                dref is not None
                and dref.run_key == run_key
                and dref.taskkey == taskkey
            ):
                return running
        return None

    def _dag_task_output(
        self, dag_name: str, run_key: str, taskkey: str
    ) -> JobOutputStream | None:
        """The live output stream of a DAG task instance, or ``None``."""
        running = self._dag_task_run(dag_name, run_key, taskkey)
        return running.output if running is not None else None

    def _web_protocol(self) -> asyncio.BaseProtocol:
        """The current runner's protocol for a held listener's connection."""
        runner = self.web_runner
        server = runner.server if runner is not None else None
        if server is None:
            return _RefusingProtocol()
        return server()

    async def _web_on_shutdown(self, app: web.Application) -> None:
        """End every live SSE tail so the web app can tear down promptly.

        Runs BEFORE aiohttp waits for the requests in progress: a tail
        handler never returns on its own, so an open tail would use up that
        wait. The queue sentinel reuses the end-of-output path. Tails of a
        newer app generation keep running.
        """
        tails = self._web_sse_queues.get(app) or {}
        self._web_sse_queues[app] = None
        for queue, output in list(tails.items()):
            # The queue of a reader that fell behind can be full, and later
            # lines would push the sentinel out again.
            output.unsubscribe(queue)
            JobOutputStream._offer(queue, None)
            if not output.closed:
                del tails[queue]  # tells _pump_output that the run goes on

    async def _web_on_cleanup(self, app: web.Application) -> None:
        self._web_sse_queues.pop(app, None)

    def _sse_headers(self) -> dict[str, str]:
        # Like /metrics, the stream framing is this endpoint's contract: an
        # operator-configured Content-Type, cache policy, or proxy buffering
        # override in web.headers would silently break every live tail, so
        # the protocol headers win, in any spelling: see _strip_headers.
        headers = _strip_headers(
            self._web_headers(),
            "content-type",
            "cache-control",
            "x-accel-buffering",
        )
        headers["Content-Type"] = "text/event-stream"
        headers["Cache-Control"] = "no-cache"
        # tell reverse proxies (nginx) not to buffer the event stream
        headers["X-Accel-Buffering"] = "no"
        return headers

    async def _pump_output(
        self,
        request: web.Request,
        resp: web.StreamResponse,
        output: JobOutputStream,
        run: "RunningJob | JobRunInfo | None" = None,
    ) -> None:
        """Replay the retained buffer then live-tail an output stream over SSE.

        Shared by the job- and DAG-task log endpoints.  The response must
        already be prepared.  The end frame after the output ends carries
        ``run``'s start time.  A teardown that cuts a job's log off sends
        none, so the client connects again.
        """
        # Subscribe first, then snapshot the buffer: there is no await between
        # the two, so no line can slip through the gap. The snapshot holds
        # everything captured before now; the queue receives only lines
        # published after: together, no duplicates and no gaps.
        queue = output.subscribe()
        # Registered (no await since the drain check) so a teardown can end
        # this tail; a tail arriving after the broadcast must not enter a
        # loop nothing would ever wake again (see _web_on_shutdown).
        tails = self._web_sse_queues.setdefault(request.app, {})
        if tails is None:
            output.unsubscribe(queue)
            if run is None:
                await resp.write(_sse_end_frame(None))
            return
        tails[queue] = output
        try:
            # One write for the whole retained buffer, not one per line: a tab
            # opening on a chatty job replays up to LIVE_LOG_LIMIT lines, and
            # each awaited write is a coroutine step plus a transport write
            # (and potentially its own small TCP segment).
            # the ring is appended on the loop thread only and the join
            # is synchronous, so no copy is needed
            replay = b"".join(
                _sse_frame(stream_name, line)
                for stream_name, line in output.lines
            )
            if replay:
                await resp.write(replay)
            ended = False
            while not ended:
                try:
                    item = await asyncio.wait_for(queue.get(), timeout=15)
                except TimeoutError:
                    # SSE comment as keep-alive (also detects disconnects)
                    await resp.write(b": ping\n\n")
                    continue
                if item is None:  # end-of-output sentinel
                    break
                # Drain the burst behind the first line before writing: a
                # chatty job publishes lines faster than one wait_for +
                # write round trip each, and per-line delivery costs a
                # timer task, frame build and transport write PER LINE PER
                # SUBSCRIBER on the scheduler's loop. One joined write per
                # drained burst mirrors the replay path above.
                frames = [_sse_frame(item[0], item[1])]
                while True:
                    try:
                        nxt = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    if nxt is None:  # sentinel inside the burst
                        ended = True
                        break
                    frames.append(_sse_frame(nxt[0], nxt[1]))
                await resp.write(b"".join(frames))
            if run is not None and queue not in tails:
                return  # a teardown cut the log off, and the run goes on
            await resp.write(
                _sse_end_frame(run.started_at if run is not None else None)
            )
        except (ConnectionResetError, asyncio.CancelledError):
            # client navigated away / closed the tab: nothing to do
            pass
        finally:
            tails.pop(queue, None)
            output.unsubscribe(queue)

    @staticmethod
    def _tail_payload(
        output: JobOutputStream | None,
        tail: int,
        cursor: int | None,
    ) -> dict[str, Any]:
        """Poll-friendly snapshot of a retained output buffer.

        The non-streaming counterpart of :meth:`_pump_output`, backing the MCP
        log-tail tools (a client polls with the returned ``cursor`` to fetch
        only newly appended lines).  Without a ``cursor`` returns the last
        ``tail`` lines; with one, the lines after it (capped at ``tail``).

        ``cursor`` is an absolute line number in the run's output (the
        stream's ``published`` count), not a slot in the bounded ring, so it
        keeps advancing after the ring fills.  ``skipped`` counts the lines
        after the cursor that the ring dropped before this poll.  A cursor
        past everything the stream has published came from another run, or
        from a run whose stream is gone (an ended DAG task, or a run
        rehydrated after a restart): ``reset`` is set and the page starts at
        the oldest retained line.
        """
        # `lines` aliases the live ring: safe only on the event loop, where
        # the len and the islice run with nothing rotating between them
        lines = output.lines if output is not None else ()
        end = output.published if output is not None else 0
        # the absolute number of the oldest retained line
        first = end - len(lines)
        skipped = 0
        reset = False
        if cursor is None:
            start = max(first, end - tail)
        elif cursor > end:
            start, reset = first, True
        else:
            cursor = max(cursor, 0)
            start = max(cursor, first)
            skipped = start - cursor
        stop = min(start + max(tail, 0), end)
        # older retained lines exist above what we returned (only
        # meaningful on a cursor-less "give me the tail" call).
        truncated = cursor is None and start > first
        page = (
            itertools.islice(lines, start - first, stop - first)
            if stop > start
            else ()
        )
        return {
            "lines": [
                {"stream": stream, "line": line} for stream, line in page
            ],
            "cursor": max(start, stop),
            "truncated": truncated,
            "skipped": skipped,
            "reset": reset,
        }

    @staticmethod
    def _started_iso(run: Any) -> str | None:
        started = getattr(run, "started_at", None)
        return started.isoformat() if started is not None else None

    def job_logs_tail_payload(
        self, name: str, tail: int = 100, cursor: int | None = None
    ) -> dict[str, Any] | None:
        """Last retained log lines of a job, or ``None`` if unknown.

        Behind MCP ``cron_tail_job_logs``, the poll/cursor projection of the
        SSE stream at ``GET /jobs/{name}/logs``.  ``started_at`` names the
        run the lines belong to, so a poller can see the page switch to
        another run, newer or older.
        """
        if name not in self.cron_jobs:
            return None
        run = self._job_tail_run(name)
        output = run.output if run is not None else None
        payload = self._tail_payload(output, tail, cursor)
        payload["name"] = name
        payload["running"] = bool(self.running_jobs.get(name))
        payload["started_at"] = self._started_iso(run)
        return payload

    def dag_task_logs_tail_payload(
        self,
        dag: str,
        run_key: str,
        taskkey: str,
        tail: int = 100,
        cursor: int | None = None,
    ) -> dict[str, Any] | None:
        """Last retained log lines of a running DAG task instance, or ``None``.

        Behind MCP ``cron_tail_dag_task_logs``.  Only a currently-running
        instance has a reachable buffer (a finished task's output is not
        retained under the template name), so ``lines`` is empty and
        ``running`` false after it ends.  ``started_at`` is when that running
        instance started.
        """
        if dag not in self.cron_dags:
            return None
        running = self._dag_task_run(dag, run_key, taskkey)
        output = running.output if running is not None else None
        payload = self._tail_payload(output, tail, cursor)
        payload["dag"] = dag
        payload["run_key"] = run_key
        payload["taskkey"] = taskkey
        payload["running"] = running is not None
        payload["started_at"] = self._started_iso(running)
        return payload

    async def _web_job_logs(self, request: web.Request) -> web.StreamResponse:
        name = request.match_info["name"]
        if name not in self.cron_jobs:
            # raised before prepare() below, so nothing has been written
            # and an error response is still legal on this SSE route.
            raise _api_error(
                web.HTTPNotFound, "job {!r} not found".format(name)
            )

        resp = web.StreamResponse(headers=self._sse_headers())
        await resp.prepare(request)

        run = self._job_tail_run(name)
        output = run.output if run is not None else None
        if output is None:
            await resp.write(b'event: end\ndata: {"reason": "no-output"}\n\n')
            return resp
        await self._pump_output(request, resp, output, run)
        return resp

    async def _web_dag_task_logs(
        self, request: web.Request
    ) -> web.StreamResponse:
        """Live-tail a DAG task instance's stdout/stderr over SSE.

        Serves the LIVE output of a currently-running task instance (a
        finished instance's buffer is not retained); the dashboard shows
        "no live output" otherwise.
        """
        name = request.match_info["name"]
        run_key = request.match_info["run_key"]
        taskkey = request.match_info["taskkey"]
        if name not in self.cron_dags:
            # before prepare(), as in _web_job_logs above.
            raise _api_error(
                web.HTTPNotFound, ("workflow {!r} not found").format(name)
            )

        resp = web.StreamResponse(headers=self._sse_headers())
        await resp.prepare(request)

        output = self._dag_task_output(name, run_key, taskkey)
        if output is None:
            await resp.write(b'event: end\ndata: {"reason": "no-output"}\n\n')
            return resp
        await self._pump_output(request, resp, output)
        return resp

    def _web_restart_reason(
        self,
        web_config: WebConfig | None,
        mcp_config: MCPConfig | None,
    ) -> str | None:
        """Why the running web app must be torn down, or None to keep it.

        The same reason-string triage :meth:`start_stop_cluster` uses, for the
        same reasons: three distinguishable causes, one of which (a
        certificate rotation) is gated on the new material actually loading.
        """
        if web_config is None or web_config != self.web_config:
            reason = "configuration changed"
        # an mcp-only change (e.g. readOnly flipped, a toolset added) must
        # also restart the app: the /mcp route set is fixed at build time,
        # so it only picks up config through a fresh routes list.
        elif mcp_config != self.mcp_config:
            reason = "mcp configuration changed"
        # an in-place certificate rotation leaves the config bytes identical
        # but the on-disk material new; without this the listener keeps
        # serving the old certificate until it expires.
        elif self._web_tls_files_changed():
            reason = "TLS certificate files changed"
        # an in-place rewrite of a bearer token's fromFile source likewise
        # leaves the config bytes identical; without this the running app
        # keeps the token table it resolved at build, so a rotated secret
        # never takes effect and a revoked one keeps authenticating.
        elif self._web_token_files_changed():
            reason = "web token files changed"
        else:
            return None
        if web_config is not None and not tlsutil.listener_tls_loadable(
            web_config.get("tls")
        ):
            # An https:// listener closes before its replacement binds the
            # same port, so only proceed once the NEW material loads: a
            # half-written rotation would otherwise tear down a working
            # listener and fail to rebuild.
            logger.warning(
                "web: new TLS material is not yet loadable (a "
                "partial/half-written rotation, or a config edit racing "
                "one?); keeping the running listener and retrying next reload"
            )
            return None
        if web_config is not None and not self._web_tokens_resolvable(
            web_config
        ):
            # The same rule for the token table: tearing the listener
            # down for tokens that cannot resolve (a half-written
            # rotation, an emptied file) would leave nothing serving.
            logger.warning(
                "web: a bearer token source is not resolvable (a "
                "half-written rotation, or a config edit racing one?); "
                "keeping the running listener and retrying next reload"
            )
            return None
        return reason

    def _build_web_tls(
        self, web_tls: dict[str, Any] | None
    ) -> "tuple[ssl.SSLContext | None, dict[str, Any] | None, bool]":
        """``(context, file signature, failed)`` for a listener about to start.

        On failure the caller must NOT fall back to a plaintext listener and
        must NOT latch ``web_config``: leaving it unchanged is exactly what
        makes the next reload retry, instead of concluding "nothing changed"
        and never trying again.
        """
        # Callers gate on tlsutil.listener_tls_configured, so cert and key
        # are present here; the parameter admits None only so the guarded
        # call site type-checks.
        assert web_tls is not None
        # Snapshot the files BEFORE loading them: a rotation landing in the
        # gap then compares unequal on the next reload, which is a spurious
        # restart rather than a missed one. (cluster.py latches AFTER its
        # load; this order is the safer one.)
        signature = tlsutil.tls_file_signature(
            web_tls, tlsutil.LISTENER_TLS_KEYS
        )
        try:
            context = tlsutil.build_listener_ssl_context(
                web_tls["cert"],
                web_tls["key"],
                client_ca=web_tls.get("clientCa"),
                label="web",
            )
        except (OSError, ssl.SSLError) as ex:
            logger.error(
                "web: TLS material is not loadable, so the web API is not "
                "starting (retrying on the next config reload): %s",
                ex,
            )
            return None, None, True
        return context, signature, False

    async def _web_retiring_runner(
        self,
        web_config: WebConfig | None,
        mcp_config: MCPConfig | None,
    ) -> web.AppRunner | None:
        """The running runner a due restart replaces, or None.

        A restart retires the runner only after its replacement is built,
        so a failed build keeps it serving. When ``web_config`` no longer
        listens, this stops the runner instead.
        """
        if self.web_runner is None:
            return None
        reason = self._web_restart_reason(web_config, mcp_config)
        if reason is None:
            return None
        if web_config is not None and web_config["listen"]:
            logger.info("web: %s, restarting http server", reason)
            return self.web_runner
        logger.info("web: %s, stopping http server", reason)
        await self._retire_web_runner(self.web_runner)
        self._web_held.retain(())
        self.web_runner = None
        self._web_tcp_bound = []
        self._web_tls_signature = None
        self._web_token_files_signature = None
        return None

    async def _retire_web_runner(
        self, runner: web.AppRunner, grace: float = 0.25
    ) -> None:
        """Take ``runner`` down after a reload.

        Its listeners close here, so that the next runner can bind, except
        for those in ``_web_held``. A task finishes its requests, because the
        scheduler waits for this method and a request can take as long as a
        job's ``killTimeout``. A request is lost unless it arrives in full
        within ``grace`` seconds.
        """
        # asyncio sets a connection up a loop turn after it accepts it, and
        # leaves the client waiting if the listener closes in between. A
        # timer wakes this task after a turn's setups, sleep(0) before them.
        await asyncio.sleep(0.001)
        for site in runner.sites:
            await site.stop()
        drain = asyncio.create_task(self._drain_web_runner(runner, grace))
        self._web_drains.add(drain)
        drain.add_done_callback(self._web_drains.discard)

    @staticmethod
    async def _drain_web_runner(runner: web.AppRunner, grace: float) -> None:
        """Give ``runner``'s requests two minutes, then clean it up.

        A stop cancels this, which leaves them the runner's own timeout.
        """
        server = runner.server
        assert server is not None
        try:
            # a connection that was just accepted still sends its request
            await asyncio.sleep(grace)
            server.pre_shutdown()
            await runner.shutdown()
            await server.shutdown(60)
        finally:
            await runner.cleanup()

    async def start_stop_web_app(
        self,
        web_config: WebConfig | None,
        mcp_config: MCPConfig | None = None,
    ):
        retiring = await self._web_retiring_runner(web_config, mcp_config)

        # Build the listener's TLS context ONCE per (re)start, before anything
        # is bound, so a context failure never leaves a half-built runner.
        # Guarded on a start actually being about to happen: a healthy running
        # listener must not re-read and re-parse the PEMs every housekeeping
        # tick.
        start_wanted = bool(
            web_config is not None
            and web_config["listen"]
            and (self.web_runner is None or retiring is not None)
        )
        web_tls = web_config.get("tls") if web_config is not None else None
        # listener_tls_configured, not a bare truthiness test on the dict: a
        # `tls:` block whose values are blank parses to a truthy dict of
        # Nones, and building a context from that would raise a TypeError
        # rather than the OSError the failure path expects. Such a block also
        # cannot coexist with an https:// listener (config validation refuses
        # that pair), so skipping it here serves the plaintext listeners the
        # config actually asks for.
        tls_context, tls_signature, tls_failed = (
            self._build_web_tls(web_tls)
            if start_wanted and tlsutil.listener_tls_configured(web_tls)
            else (None, None, False)
        )

        # `web_config is not None` is implied by start_wanted; it is repeated
        # so the narrowing survives for the whole start branch below.
        if start_wanted and not tls_failed and web_config is not None:
            from cronstable._webkeys import WEB_APP_SETTINGS, WebAppSettings

            # one answer for the routes, the auth gate, and the handlers
            # (see _web_app_settings)
            settings = WebAppSettings.resolve(web_config)
            ui_enabled = settings.ui
            metrics_config = resolve_metrics_config(web_config)
            badges_config = settings.badges
            # Envelope first, so it is outermost and wraps the errors the
            # origin/auth middlewares below raise as well as the router's
            # own 404/405 (see _error_envelope_middleware, which carries its
            # own new-style marker).
            middlewares = [_error_envelope_middleware]
            # Cross-site request defense for the mutating endpoints, ALWAYS
            # installed: with authToken unset this is the only thing between
            # a localhost-bound daemon and any web page the operator visits
            # (see _make_origin_middleware). Outermost, so a foreign page is
            # refused before auth or handlers run. An operator who explicitly
            # published the API cross-origin via a wildcard
            # Access-Control-Allow-Origin response header keeps that (loudly);
            # a specific ACAO origin is folded into the allow-list so a
            # deliberate cross-origin dashboard passes the check.
            allowed_origins = set(web_config.get("allowedOrigins") or [])
            custom_headers = web_config.get("headers") or {}
            acao = next(
                (
                    value
                    for key, value in custom_headers.items()
                    if key.lower() == "access-control-allow-origin"
                ),
                None,
            )
            if acao == "*":
                logger.warning(
                    "web: headers set Access-Control-Allow-Origin: '*'; "
                    "honouring it and NOT enforcing the cross-site Origin "
                    "check on mutating endpoints"
                )
            else:
                if acao:
                    allowed_origins.add(acao)
                middlewares.append(
                    self._make_origin_middleware(frozenset(allowed_origins))
                )
            # Snapshot the token files BEFORE resolving them (the
            # _build_web_tls order): a rotation landing in the gap then
            # compares unequal on the next reload, a spurious restart
            # rather than a missed one.
            token_files_signature = self._web_token_file_signature(web_config)
            token_table = self._resolve_web_tokens(web_config)
            if token_table is not None:
                anonymous_scopes = frozenset(
                    web_config.get("anonymousScopes") or ()
                )
                # the log line stays honest: an operator grepping startup
                # logs must see any anonymous grant.
                logger.info(
                    "web: requiring bearer-token authentication "
                    "(%d token%s%s)",
                    len(token_table),
                    "" if len(token_table) == 1 else "s",
                    (
                        "; anonymous requests granted scopes: "
                        + ", ".join(sorted(anonymous_scopes))
                        if anonymous_scopes
                        else ""
                    ),
                )
                middlewares.append(
                    self._make_auth_middleware(
                        token_table,
                        _web_public_paths(ui_enabled, metrics_config),
                        anonymous_scopes=anonymous_scopes,
                        public_routes=_web_public_routes(badges_config),
                    )
                )
            _gzip.use_for_aiohttp()
            app = web.Application(middlewares=middlewares)
            app[WEB_APP_SETTINGS] = settings
            # The on_shutdown hook ends this generation's tails at its
            # teardown (see _web_on_shutdown for why cleanup would
            # otherwise stall), and on_cleanup forgets the generation.
            app.on_shutdown.append(self._web_on_shutdown)
            app.on_cleanup.append(self._web_on_cleanup)
            app.on_response_prepare.append(self._web_stamp_instance)
            # The MCP server (POST /mcp) rides these same listeners and the
            # auth middleware above: /mcp is NEVER added to `public`, so it
            # inherits the bearer-token gate. Built here (not in __init__) so a
            # reload rebuilds it against the current config. The fail-closed
            # no-token-on-a-routable-listener check ran at parse time
            # (config._validate_mcp_config); this only wires it up.
            self._mcp = None
            if mcp_config is not None and mcp_config.get("enabled"):
                from cronstable.mcp import MCPHandler

                self._mcp = MCPHandler(self, mcp_config)
                logger.info("mcp: serving the MCP endpoint at POST /mcp")
            if metrics_config is not None:
                # buckets apply from here on; a changed bucket set restarts
                # the histograms (an ordinary counter reset to Prometheus).
                self.metrics.set_duration_buckets(
                    metrics_config["durationBuckets"]
                )
            # Routes come from the declarative WEB_ROUTES table (the spec's
            # single source of truth; see its comment), in table order, with
            # the conditional groups skipped when their feature is off.
            routes = []
            for method, path, handler_name, gate in WEB_ROUTES:
                if gate == "mcp":
                    if self._mcp is None:
                        continue
                    handler = getattr(self._mcp, handler_name)
                else:
                    if gate == "metrics" and metrics_config is None:
                        continue
                    if gate == "ui" and not ui_enabled:
                        continue
                    if gate == "badges" and badges_config is None:
                        continue
                    handler = getattr(self, handler_name)
                routes.append(web.route(method, path, handler))
            app.add_routes(routes)
            runner = web.AppRunner(
                app,
                access_log_class=_access_log_class(),
                shutdown_timeout=netutil.SHUTDOWN_TIMEOUT,
            )
            await runner.setup()
            # The held listeners pass new connections to this runner from
            # here on; the retiring one drains only its own.
            self.web_runner = runner
            if retiring is not None:
                await self._retire_web_runner(retiring)
            # https:// and unix:// sites bind afresh below, so a held
            # listener the new config drops must release its port first.
            self._web_held.retain(_held_listen_keys(web_config["listen"]))
            socket_mode = web_config.get("socketMode")
            self._web_tcp_bound = []
            bound_any = False
            for addr in web_config["listen"]:
                # everything `addresses` gains from start() below belongs
                # to this entry (see _record_bound_listeners)
                bound_before = len(runner.addresses)
                try:
                    site = web_site_from_url(
                        runner, addr, tls_context, held=self._web_held
                    )
                    await site.start()
                except (ValueError, OSError) as ex:
                    # bad scheme/url (ValueError) or bind failure (OSError):
                    # skip this address rather than aborting the whole config
                    # update or reporting it as an internal bug.
                    logger.warning("web: could not listen on %s: %s", addr, ex)
                    continue
                bound_any = True
                self._record_bound_listeners(
                    urlparse(addr).scheme, bound_before
                )
                logger.info("web: started listening on %s", addr)
                if socket_mode:
                    self._apply_socket_mode(addr, socket_mode)
            if not bound_any:
                # Every listen entry failed to bind (a predecessor still
                # draining its jobs and holding the port is the classic).
                # Tear the runner back down and do NOT latch web_config: the
                # same rule _build_web_tls documents, an unchanged latch is
                # what makes the next housekeeping pass retry the bind
                # instead of concluding "nothing changed" and leaving the
                # dashboard, /metrics and /mcp down for the daemon's life.
                logger.error(
                    "web: no listen address could be bound, so the web API "
                    "is not up; retrying on the next housekeeping pass"
                )
                self._web_held.retain(())
                await runner.cleanup()
                self.web_runner = None
                self._mcp = None
                self._web_tcp_bound = []
                self._web_tls_signature = None
                self._web_token_files_signature = None
            else:
                self.web_config = web_config
                self.mcp_config = mcp_config
                self._web_tls_signature = tls_signature
                self._web_token_files_signature = token_files_signature

        # Node history sampling follows the web API's lifecycle: the ring
        # only feeds the dashboard's node chart, so it runs whenever the web
        # app does (subject to web.nodeHistory) and stops with it. Both
        # branches are idempotent: start_history no-ops when the running
        # task already matches the config, stop_history when there is none.
        history_config = (
            resolve_node_history_config(web_config)
            if web_config is not None and self.web_runner is not None
            else None
        )
        if history_config is not None:
            self._node_sampler.start_history(
                interval=history_config["interval"],
                points=history_config["points"],
            )
        else:
            await self._node_sampler.stop_history()

        # The Bonjour advert follows the web app's lifecycle exactly like
        # the node-history sampler: advertise while (and only while) a TCP
        # listener is actually bound, so the advertised port is the real
        # one even for an ephemeral `:0` listen. Converge is cheap (a
        # signature compare) and never raises.
        await self._bonjour.start_stop(self._bonjour_advert(web_config))
        self._start_last_run_scan()

    def _record_bound_listeners(self, scheme: str, bound_before: int) -> None:
        """File the sockets one just-started site added to the runner.

        Everything ``runner.addresses`` gained past ``bound_before``
        belongs to that site, and its start is the only moment its
        scheme and its bound sockets are both in hand (a hostname bind
        can add several).
        """
        assert self.web_runner is not None
        for sockname in self.web_runner.addresses[bound_before:]:
            # TCP sites report (host, port[, flowinfo, scope]); unix
            # sockets report their path string.
            if isinstance(sockname, (tuple, list)):
                self._web_tcp_bound.append((scheme, sockname))

    def _bonjour_advert(
        self, web_config: WebConfig | None
    ) -> dict[str, Any] | None:
        """The `_cronstable._tcp` advert the current web state calls for.

        None whenever there is nothing (or no wish) to advertise: the
        advert is off, the web app is not running, or no bound listener
        is dialable from another machine (see
        :meth:`_advertisable_listener`, which logs why).
        """
        if web_config is None or self.web_runner is None:
            return None
        bonjour = resolve_bonjour_config(web_config)
        if bonjour is None:
            return None
        chosen = self._advertisable_listener()
        if chosen is None:
            return None
        scheme, port, address = chosen
        advert: dict[str, Any] = {
            "name": bonjour.get("name") or report_hostname(),
            "port": port,
            "properties": {
                "v": cronstable.version.version,
                "scheme": scheme,
            },
        }
        if address is not None:
            advert["address"] = address
        return advert

    def _advertisable_listener(
        self,
    ) -> tuple[str, int, str | None] | None:
        """The one (scheme, port, address) worth advertising, or None.

        All three must describe the SAME listener: the advert exists to
        be dialed by another machine, and mixing one listener's port with
        another's scheme or address names an endpoint nothing serves.
        Selection: the first bound https
        listener a LAN peer can reach, else the first such http one.
        A loopback-bound listener is never advertised (its port is
        unreachable from any other machine), and a listener bound to
        an IPv6 address is skipped because the advert's A record is
        IPv4-only. That includes ``::``, whose socket takes no IPv4
        connection.

        The address element is the listener's own IP for a specific
        IPv4 bind (the outbound-route probe could name a different
        interface than the one the socket lives on) and None for a
        wildcard bind, where the advertiser probes the primary address.
        """
        candidates: list[tuple[str, int, str | None]] = []
        skipped_v6 = False
        for scheme, sockname in self._web_tcp_bound:
            host, port = str(sockname[0]), int(sockname[1])
            bound = netutil.ip_literal(host)
            if bound is None or bound.is_loopback:
                continue
            if bound.version == 6:
                skipped_v6 = True
            elif bound.is_unspecified:
                candidates.append((scheme, port, None))
            else:
                candidates.append((scheme, port, host))
        if not candidates:
            if skipped_v6:
                logger.warning(
                    "bonjour: the only LAN-reachable web listeners are "
                    "bound to IPv6 addresses and the advert's "
                    "address record is IPv4-only; skipping the advert"
                )
            else:
                logger.warning(
                    "bonjour: no LAN-reachable TCP web listener to "
                    "advertise (loopback and unix listeners cannot be "
                    "dialed from another machine); skipping the advert"
                )
            return None
        for candidate in candidates:
            if candidate[0] == "https":
                return candidate
        return candidates[0]

    @staticmethod
    def _election_relevant(cluster_config: ClusterConfig) -> dict[str, Any]:
        """The cluster config minus its observability-only keys.

        ``shareNodeStats`` and ``observabilityMesh`` are election-inert;
        restarting the manager on a difference in them would drop the
        leadership lease and pause Leader jobs fleet-wide for an edit that
        changes nothing about election, so the restart comparison strips
        them from both sides.
        """
        return {
            key: value
            for key, value in cluster_config.items()
            if key not in ("shareNodeStats", "observabilityMesh")
        }

    @staticmethod
    def _backend_start_errors() -> tuple[type[Exception], ...]:
        """The operational failures a gossip/lease backend start may raise.

        The one swallow list for start_stop_cluster and
        start_stop_observability, so the two cannot drift.
        ``aiohttp.ClientError`` / ``TimeoutError`` cover a lease
        backend that cannot reach or authenticate to its store at start(),
        an operational misconfiguration to log, not the generic "report a
        bug" path (a ClientResponseError on a rejected token is not
        OSError). Built per call, never a module constant: naming
        ``aiohttp.ClientError`` at module scope would open the lazy
        aiohttp door on import (see :class:`_AiohttpDoor`).
        """
        return (
            OSError,
            ssl.SSLError,
            ValueError,
            ConfigError,
            aiohttp.ClientError,
            TimeoutError,
        )

    async def start_stop_cluster(
        self, cluster_config: ClusterConfig | None
    ) -> None:
        # Track the election intent up front so the leader gate can fail closed
        # even if the manager (below) is absent or fails to start.
        self._elect_leader_configured = bool(
            cluster_config and cluster_config.get("electLeader")
        )
        # Restart the manager only on a cluster-section change or an
        # in-place TLS cert rotation (config bytes identical, on-disk
        # material new); without the latter the cluster keeps serving the
        # old cert until it expires and loses quorum fleet-wide.
        mgr = self.cluster_manager
        if mgr is not None:
            # observability-only edits never require an election restart
            # (see _election_relevant); the overlay lifecycle picks them up.
            if cluster_config is None or self._election_relevant(
                cluster_config
            ) != self._election_relevant(mgr.config):
                reason = "configuration changed"
            elif mgr.tls_files_changed():
                reason = "TLS certificate files changed"
            else:
                reason = None
            if (
                reason == "TLS certificate files changed"
                and not mgr.tls_files_loadable()
            ):
                # Validate the NEW material BEFORE tearing the old manager
                # down: rotations are not atomic across the files, and
                # stop-then-fail-to-rebuild would wedge Leader/PreferLeader
                # closed for up to a reload. Only this reason is gated; a
                # genuine configuration change tears down regardless.
                logger.warning(
                    "cluster: TLS certificate files changed but the new "
                    "material is not yet loadable (a partial/half-written "
                    "rotation?); keeping the running manager and retrying "
                    "next reload"
                )
                reason = None
            # local import so cluster.py stays out of the import graph
            # until a running manager is actually being reconfigured.
            from cronstable.cluster import gossip_tls_loadable

            if (
                reason == "configuration changed"
                and cluster_config is not None
                and not gossip_tls_loadable(cluster_config)
            ):
                # a config change racing a cert rotation: dry-run the NEW
                # config's gossip TLS first; a stale-but-functional cluster
                # beats no manager. Non-gossip/tls-less configs always pass.
                logger.warning(
                    "cluster: configuration changed but the new TLS material "
                    "is not yet loadable (a config edit racing a cert "
                    "rotation?); keeping the running manager and retrying "
                    "next reload"
                )
                reason = None
            if reason is not None:
                logger.info("cluster: %s, stopping", reason)
                # Record losing leadership/quorum HERE if we held it: the
                # flag resets below would otherwise suppress the transition
                # log, leaving the ex-leader silent about why it stopped
                # Leader jobs.
                node = self._node_name()
                if self._was_leader:
                    # a real leadership loss (the rebuilt manager re-elects
                    # from scratch), so it counts as a transition too
                    self.metrics.cluster_leader_transition()
                    logger.info(
                        "cluster: this node lost scheduled-job leadership "
                        "(leadership manager stopped for reload)"
                    )
                    self._dispatch_notify(
                        "leader_change",
                        success=False,
                        name=node,
                        subject="node {} lost scheduled-job leadership".format(
                            node
                        ),
                        message=(
                            "This node is no longer the scheduled-job leader "
                            "(leadership manager stopped for a config reload)."
                        ),
                        role="follower",
                        is_leader=False,
                        leader=None,
                    )
                if self._was_quorate:
                    self.metrics.cluster_quorum_transition()
                    logger.info(
                        "cluster: this node left quorum (leadership manager "
                        "stopped for reload); Leader jobs cannot run until it "
                        "is rebuilt"
                    )
                    self._dispatch_notify(
                        "quorum_loss",
                        success=False,
                        name=node,
                        subject="node {} left quorum".format(node),
                        message=(
                            "This node left quorum (leadership manager "
                            "stopped for a config reload); Leader jobs "
                            "cannot run until it is rebuilt."
                        ),
                        quorate=False,
                    )
                await mgr.stop()
                self.cluster_manager = None
                # the transition flags track the OLD manager's last-logged
                # state; reset so the replacement logs a clean transition.
                self._was_leader = False
                self._was_quorate = False
                self._was_conflict = False
                self._was_size_conflict = False
                self._was_policy_conflict = False
        if cluster_config is not None and self.cluster_manager is not None:
            # a KEPT manager latched the share flag at its last call;
            # re-reconcile unconditionally or a shareNodeStats toggle would
            # never reach a running gossip mesh. No-op on lease backends.
            self.cluster_manager.set_node_stats_provider(
                self.node_resource_snapshot,
                share=bool(cluster_config.get("shareNodeStats"))
                and cluster_config.get("observabilityMesh") is None,
            )
        if cluster_config is not None and self.cluster_manager is None:
            # Emit non-fatal advisories here (only when a manager is actually
            # (re)started) rather than at parse time, which runs every reload
            # and would repeat the same warning every minute.
            for warning in cluster_config_warnings(cluster_config):
                logger.warning("%s", warning)
            try:
                # Construct INSIDE the try: __init__/start can raise on
                # operational misconfiguration (TLS files, listen parse,
                # bind, lease-store credentials). All are logged and run
                # through, not bugs, so they must not escape to the run
                # loop's "please report this as a bug" handler.
                manager = make_backend(cluster_config, self.job_set_id)
                # Install the summaries provider BEFORE start(): peers may
                # poll us during start()'s first round and their first
                # absorbed snapshot should carry our jobs.
                manager.set_job_summaries_provider(self.fleet_job_summaries)
                # Always install the node-stats provider (local readouts
                # are free); `share` gates gossiping it to peers, on only
                # for observability with backend: gossip (the lease+overlay
                # case installs on the overlay instead). No-op on lease
                # backends.
                manager.set_node_stats_provider(
                    self.node_resource_snapshot,
                    share=bool(cluster_config.get("shareNodeStats"))
                    and cluster_config.get("observabilityMesh") is None,
                )
                await manager.start()
            except self._backend_start_errors() as ex:
                # bad cert/credential files / bad listen address / port already
                # in use / unreachable setup: log and keep running jobs rather
                # than aborting the reload. (A backend cleans up its own
                # half-started state on failure.)
                logger.error("cluster: failed to start: %s", ex)
                return
            self.cluster_manager = manager

    def node_resource_snapshot(self) -> dict[str, Any] | None:
        """This node's live CPU/memory for gossip and GET /node.

        The callable installed as the gossip node-stats provider; also used by
        the /node endpoint. Best-effort: returns None when psutil is
        unavailable.
        """
        return self._node_sampler.snapshot()

    def _fleet_backend(self) -> LeadershipBackend | None:
        """The backend that answers the fleet view / carries fleet gossip.

        The observability overlay mesh when one is running (a lease cluster
        that opted into ``cluster.observability``), else the leadership backend
        itself, which provides the fleet view directly under ``backend:
        gossip`` and returns ``None`` for the lease backends (no fleet).
        """
        return (
            self.observability_mesh
            if self.observability_mesh is not None
            else self.cluster_manager
        )

    async def start_stop_observability(
        self, cluster_config: ClusterConfig | None
    ) -> None:
        """(Re)build the gossip observability overlay to match the config.

        A SECOND, election-inert gossip manager a lease cluster stands up
        purely to exchange fleet data; None in the resolved
        ``observabilityMesh`` config means no overlay is wanted. Mirrors
        start_stop_cluster's rebuild logic but simpler (no leadership to
        log); a start failure is logged and swallowed so a misconfigured
        overlay never stops jobs.
        """
        mesh_config = (
            cluster_config.get("observabilityMesh")
            if cluster_config is not None
            else None
        )
        mesh = self.observability_mesh
        if mesh is not None:
            if mesh_config is None or mesh_config != mesh.config:
                reason = "configuration changed"
            elif mesh.tls_files_changed():
                reason = "TLS certificate files changed"
            else:
                reason = None
            # make-before-break is infeasible for gossip (same listen port), so
            # a cert rotation only tears down once the NEW material loads;
            # otherwise keep the running overlay serving the valid old cert.
            if reason is not None and mesh_config is not None:
                from cronstable.cluster import gossip_tls_loadable

                if not gossip_tls_loadable(mesh_config):
                    logger.warning(
                        "cluster.observability: new TLS material is not yet "
                        "loadable (a partial rotation?); keeping the running "
                        "overlay and retrying next reload"
                    )
                    reason = None
            if reason is not None:
                logger.info("cluster.observability: %s, stopping", reason)
                await mesh.stop()
                self.observability_mesh = None
        if mesh_config is not None and self.observability_mesh is not None:
            # The overlay was KEPT across this reload, and shareNodeStats
            # lives on the CLUSTER config, not the resolved mesh config the
            # keep/rebuild comparison sees, so a toggle always lands here:
            # re-reconcile unconditionally (the same rationale as the
            # election-mesh case above). Same share expression as the build
            # path below.
            self.observability_mesh.set_node_stats_provider(
                self.node_resource_snapshot,
                share=bool(
                    cluster_config is not None
                    and cluster_config.get("shareNodeStats")
                ),
            )
        if mesh_config is not None and self.observability_mesh is None:
            try:
                mgr = make_backend(mesh_config, self.job_set_id)
                # fleet providers BEFORE start(): its first poll round may race
                # peers polling us back, and their first absorbed snapshot
                # should already carry our jobs + load, not an empty block.
                mgr.set_job_summaries_provider(self.fleet_job_summaries)
                # always install (so the overlay's own /fleet self readout
                # shows this node's load); share gates gossiping it to peers.
                mgr.set_node_stats_provider(
                    self.node_resource_snapshot,
                    share=bool(
                        cluster_config is not None
                        and cluster_config.get("shareNodeStats")
                    ),
                )
                await mgr.start()
            except self._backend_start_errors() as ex:
                # same swallow-and-keep-running contract as the election
                # backend: a bad overlay cert/listen/peer must not stop jobs.
                logger.error("cluster.observability: failed to start: %s", ex)
                return
            self.observability_mesh = mgr

    def _drop_store_slots(self) -> None:
        """Forget the slot leases, renewers and Replace pursuits of a store
        this process is leaving; one warning per live cluster-scoped run
        whose fence stays behind.
        """
        for name in self._slot_leases:
            if self.running_jobs.get(name):
                logger.warning(
                    "Job %s: its cluster concurrency slot stays in the "
                    "previous state store while the run continues here; "
                    "a peer may launch it once that lease expires",
                    name,
                )
        for task in list(self._slot_renewers.values()):
            task.cancel()
        self._slot_renewers.clear()
        self._slot_leases.clear()
        for task in list(self._slot_pursuits.values()):
            task.cancel()
        self._slot_pursuits.clear()
        self._slot_pursuit_launch.clear()

    async def start_stop_state(
        self,
        state_config: StateConfig | None,
        push_config: dict[str, Any] | None = None,
    ) -> None:
        """(Re)build the durable state backend to match the config.

        Rebuilt only when the ``state`` section is added, removed or
        changed (an ordinary job edit does not disturb it). A start
        failure is logged and swallowed, so misconfigured durability never
        stops in-memory job running. An in-place rotation of the job API's
        TLS cert restarts just that listener (see
        _maybe_restart_job_api_for_tls).

        ``push_config`` starts push ahead of the rehydrate, which can raise
        alerts: it fails workflow runs that a crash interrupted and launches
        overdue retries.
        """
        self._state_configured = state_config is not None
        if state_config is not None:
            self._state_on_unavailable = str(
                state_config.get("onStoreUnavailable") or "degrade"
            )
            self._state_gc_grace = float(
                state_config.get("gcGraceSeconds") or 0
            )
            self._slot_ttl = float(state_config.get("slotTtlSeconds") or 30)
        else:
            self._state_on_unavailable = "degrade"
            self._state_gc_grace = 0.0
            self._slot_ttl = 30.0
        backend = self.state_backend
        # The held slot leases live in one store (store_identity): a
        # same-store rebuild keeps them, their renewers and any Replace
        # pursuit (the renewer re-reads self.state_backend every period);
        # a move leaves them behind to lapse by TTL, and the next launch
        # claims in the new store. The remembered identity is the
        # reference rather than the live backend: a failed same-store
        # restart keeps the leases for the retry, and a move or removal
        # during that outage still drops them. The same goes for the
        # workflow runs, their schedules, and the passes under way.
        store = (
            store_identity(state_config) if state_config is not None else None
        )
        if self._slot_store is not None and store != self._slot_store:
            self._drop_store_slots()
            self._dag.forget()
            self._slot_store = None
        if backend is not None and (
            state_config is None or state_config != backend.config
        ):
            logger.info("state: configuration changed, stopping")
            # The pause refresh reads the OLD store through a backend
            # binding it captured before the swap: left to finish, it
            # re-installs that store's pauses on top of whatever the new
            # store's rehydrate resolves, and the new rehydrate cannot undo
            # that (it walks only the NEW store's streams). Cancel it
            # BEFORE the first await of this teardown, which is the only
            # point the race is closed.
            if self._pause_refresh_task is not None:
                self._pause_refresh_task.cancel()
                self._pause_refresh_task = None
            # the boot's last-run scans read the old store too
            if self._last_run_scan_task is not None:
                self._last_run_scan_task.cancel()
                self._last_run_scan_task = None
            self._last_run_scan_owed = []
            await backend.stop()
            # after an edit that keeps the store, this backend serves it
            # until the new one has started
            if self._slot_store is None:
                self.state_backend = None
            # a replacement backend (different path/namespace) serves a
            # different store: let it warm the dashboard history for jobs
            # that have none in memory yet, instead of serving the old
            # store's history forever.
            self._state_rehydrated = False
            # the lock-fidelity verdict is re-probed per backend generation
            self._slot_fidelity = None
            # The @reboot gate's "store timed out, stop probing" latch is a
            # per-store health verdict just like the lock-fidelity one above:
            # a replacement store earns fresh probes, it does not inherit the
            # dead store's degraded no-dedupe mode for the life of the
            # process.
            self._reboot_gate_sick = False
            if self._retry_claim_task is not None:
                self._retry_claim_task.cancel()
                self._retry_claim_task = None
        elif backend is not None and state_config is not None:
            # config byte-identical, so the teardown above did not fire: the
            # store backend stays, but the job API's TLS certificate may have
            # rotated in place under it. Cheap stat-compare once per pass.
            await self._maybe_restart_job_api_for_tls(state_config)
        if self._slot_store is None:
            # The store moved or went away. The tokens of the running jobs
            # end with it, and their locks lapse there.
            self._job_api_backend = None
            await self._retire_job_api_listener()
            await self._stop_job_api()
        if state_config is not None and (
            self.state_backend is None
            or state_config != self.state_backend.config
        ):
            if self._slot_store is not None or self._dag._startup_failed:
                # a workflow that this edit adds or changes can fall due
                # before the new backend serves it
                self._dag._begin_startup()
            if self._job_api is not None:
                # its listener and limits don't wait for the store
                await self._start_job_api(state_config)
            try:
                # Construct INSIDE the try (dir creation + write probe can
                # raise OSError). BOUNDED: a hard-hung mount blocks the
                # probe uninterruptibly, and an unbounded await would stall
                # run() before it ever schedules a job; timing out degrades
                # to the in-memory path and retries next pass.
                backend = make_state_backend(state_config, self.job_set_id)
                await asyncio.wait_for(
                    backend.start(), timeout=STATE_OP_TIMEOUT
                )
            except (TimeoutError, OSError, ConfigError) as ex:
                # an operational misconfiguration (unwritable path, bad mount)
                # to log and keep running through, not the run loop's generic
                # "report a bug" path.
                logger.error(
                    "state: failed to start: %s",
                    str(ex) or type(ex).__name__,
                )
                self.state_backend = None
                return
            self.state_backend = self._job_api_backend = backend
            for replaced in self._state_backends:
                # a workflow pass, for example, goes on with it
                replaced.share_rate_limit(backend)
            self._state_backends.add(backend)
            self._slot_store = store
            self._state_max_runs = state_config.get("maxRunsPerJob", 0)
            if self._state_max_runs == 1:
                # Once per backend start, never per append, and never
                # silently: the daemon is not honouring the number the
                # operator typed. Deliberately NOT gated on the resolved
                # topology. `shared` is the case this protects, but
                # `topology: auto` probes to single-node on Windows (the
                # shared-mount probe cannot answer there), so a topology
                # gate would be dead on the platform the setting bites
                # hardest on; and a retention of 1 is a poor setting on
                # one node anyway, since the prune is amortised every
                # _PRUNE_EVERY_APPENDS appends and the stream oscillates
                # between 1 and 8 records regardless.
                logger.warning(
                    "state: maxRunsPerJob is 1; retaining 2 run records "
                    "per job instead. The ledger prune keeps the newest "
                    "records by write order, so a retention of 1 leaves "
                    "no room for a pair that landed inverted (a peer node "
                    "sharing the mount) and the newer run would be the one "
                    "deleted."
                )
            # a fresh backend generation re-anchors the periodic chores:
            # record this node's manifest immediately (the GC anchor), and
            # let the first GC pass run on the next housekeeping tick;
            # gcGraceSeconds is what protects young state, not a delay here.
            self._manifest_next = 0.0
            self._gc_next = 0.0
            # ...and re-anchor the two store sweeps so a store that just came
            # up (or was swapped) converges on the next housekeeping pass
            # rather than waiting out the interval the dead one started.
            self._pause_refresh_next = 0.0
            self._retry_claim_next = 0.0
            # land any pause/resume taken while the store was down BEFORE
            # the rehydrate below re-reads the paused/ streams, so it cannot
            # revert those jobs to the records they supersede.
            self._replay_pending_pause_writes()
            # The device registry may ride this store, so push starts after
            # the open, and a running service is replaced to read it afresh.
            if push_config is not None:
                self._applied_push_config = None
                await self.start_stop_push(push_config)
            # expose this backend to job commands over a loopback
            # endpoint (opt-out via state.jobApi.enabled). A start failure is
            # logged and swallowed: the scheduler's own durable features do
            # not depend on it. It starts before the rehydrate, which can
            # launch workflow tasks and overdue retries.
            if self._job_api is None:
                await self._start_job_api(state_config)
            # warm the in-memory history from the ledger the first time a
            # backend comes up, so a restart's dashboard/status is populated at
            # once instead of blank until each job next runs.
            await self._rehydrate_from_state()

    async def _start_job_api(
        self, state_config: StateConfig, *, rebind: bool = False
    ) -> None:
        """Make the loopback job-state API fit the config.

        The running jobs keep their locks. The API gets a new listener if
        its address or certificate changed, or with ``rebind``.
        """
        job_api_cfg = dict(state_config.get("jobApi") or {})
        api = self._job_api
        if api is not None and api.configure(job_api_cfg) and not rebind:
            await self._maybe_restart_job_api_for_tls(state_config)
            return
        if not job_api_cfg.get("enabled", True):
            await self._retire_job_api_listener()
            return
        # lazy import (like state_admin and the lease backends): the module
        # never enters the graph unless a job API is actually configured.
        from cronstable.jobapi import JobStateAPI

        # Snapshot the TLS files BEFORE api.start() loads them, mirroring
        # _build_web_tls: a rotation landing in the gap then compares unequal
        # on the next pass, which is a spurious restart (the safe direction),
        # not a missed one. None for a plaintext endpoint (no cert/key), which
        # therefore never triggers a rotation restart.
        job_api_tls = job_api_cfg.get("tls")
        tls_signature: dict[str, Any] | None = None
        if tlsutil.listener_tls_configured(job_api_tls):
            # listener_tls_configured is truthy only when cert and key are
            # present, so the block is non-None here; the assert is only so
            # the call type-checks (it is not a TypeGuard).
            assert job_api_tls is not None
            tls_signature = tlsutil.tls_file_signature(
                job_api_tls, tlsutil.JOB_API_TLS_KEYS
            )
        if api is None:
            api = JobStateAPI(
                lambda: self._job_api_backend,
                base_holder=self._slot_holder(),
                config=job_api_cfg,
            )
        self._job_api_ready.clear()
        try:
            await self._retire_job_api_listener()
            await asyncio.wait_for(api.start(), timeout=STATE_OP_TIMEOUT)
        except (TimeoutError, OSError, ValueError) as ex:
            # ValueError: a `listen` host that idna refuses, such as a..b,
            # or a host or TLS path that a system call can't take
            logger.error(
                "state: job API failed to start (jobs will run without the "
                "loopback state endpoint): %s",
                str(ex) or type(ex).__name__,
            )
            return
        finally:
            self._job_api_ready.set()
        self._job_api = api
        self._job_api_tls_signature = tls_signature

    async def _retire_job_api_listener(self) -> None:
        """Take the job API's listener down after a reload."""
        if self._job_api is None:
            return
        self._job_api_tls_signature = None
        runner = self._job_api.detach_runner()
        if runner is not None:
            # a job can be in the middle of a large upload
            await self._retire_web_runner(runner, grace=10)

    async def _stop_job_api(self) -> None:
        api = self._job_api
        if api is None:
            return
        self._job_api = None
        self._job_api_tls_signature = None
        try:
            await asyncio.wait_for(api.stop(), timeout=STATE_OP_TIMEOUT)
        except (TimeoutError, OSError) as ex:
            logger.warning("state: job API did not stop cleanly: %s", ex)

    def _job_api_tls_files_changed(self, tls: dict[str, Any] | None) -> bool:
        """Whether the running job API's TLS files differ from what it loaded.

        The only thing that makes an in-place cert rotation of this
        listener visible (the state config is byte-identical across one).
        Only cert/key are watched: the ``ca`` is handed to jobs as a path
        and read fresh by each. None signature (plaintext endpoint) never
        restarts on this.
        """
        if self._job_api_tls_signature is None or not tls:
            return False
        return (
            tlsutil.tls_file_signature(tls, tlsutil.JOB_API_TLS_KEYS)
            != self._job_api_tls_signature
        )

    async def _maybe_restart_job_api_for_tls(
        self, state_config: StateConfig
    ) -> None:
        """Restart the job API listener if its TLS cert/key changed.

        Called on every reload; only the listener is rebuilt, the
        backend and its leases are untouched. Gated on the new material
        actually loading: a half-written rotation would tear a
        working endpoint down and fail to rebuild it. The rebind itself is
        not pre-validated (make-before-break is infeasible on one port); a
        failed rebind leaves the endpoint down until the state config next
        changes.
        """
        tls = (state_config.get("jobApi") or {}).get("tls")
        if self._job_api is None or not self._job_api_tls_files_changed(tls):
            return
        if not tlsutil.listener_tls_loadable(tls):
            logger.warning(
                "state: new job API TLS material is not yet loadable (a "
                "partial/half-written rotation, or a config edit racing "
                "one?); keeping the running endpoint and retrying next reload"
            )
            return
        logger.info(
            "state: job API TLS certificate files changed, restarting the "
            "loopback state endpoint"
        )
        await self._start_job_api(state_config, rebind=True)

    def _track_state_write(
        self, coro: Coroutine[Any, Any, Any]
    ) -> asyncio.Task:
        """Run a durable-state write as a tracked fire-and-forget task.

        The single idiom for every durable write: tracked so it is not
        GC'd mid-flight and the shutdown flush can bound-wait it; never
        awaited on a scheduling path. The coroutine logs its own failures.

        Past MAX_PENDING_STATE_WRITES the new write is shed: its coroutine
        closed, the drop counted, and a resolved placeholder returned so
        callers that chain on the result keep working. Safe because every
        state write is best-effort; the alternative is unbounded growth.
        """
        if len(self._pending_state_writes) >= MAX_PENDING_STATE_WRITES:
            coro.close()
            self.metrics.state_write_dropped("overflow")
            task = asyncio.create_task(_noop_state_write())
        else:
            task = asyncio.create_task(coro)
        self._pending_state_writes.add(task)
        task.add_done_callback(self._pending_state_writes.discard)
        return task

    def _dispatch_notify(
        self,
        event: str,
        *,
        success: bool,
        name: str,
        subject: str,
        message: str,
        **fields: Any,
    ) -> None:
        """Fire the ``notify:`` reporters for a daemon/orchestration event.

        Synchronous and callable from any loop: the fan-out runs as a
        tracked fire-and-forget task so a slow reporter never stalls the
        caller. No-op when notify: is unconfigured or the event is off
        its allow-list.
        """
        cfg = self._notify_config
        if cfg is None:
            return
        allowed = cfg.get("events")
        if allowed is not None and event not in allowed:
            return
        ctx = NotifyEventContext(
            event=event,
            success=success,
            name=name,
            subject=subject,
            message=message,
            fields=fields,
        )
        task = asyncio.create_task(report_event(ctx, cfg["report"]))
        self._notify_tasks.add(task)
        task.add_done_callback(self._notify_tasks.discard)

    def _state_periodic(self) -> None:
        """Kick off the periodic durable-state chores that are due.

        Called from every housekeeping pass and guarded on its own, like
        _pause_and_sla_periodic. Deliberately NOT inside run()'s reload
        try/except: a node that refuses its configuration keeps running
        the jobs it loaded, and its manifest is how peers know that (the
        GC keep-set, the DAG fleet warning). Spawns tracked background
        tasks. No-op without a running backend.
        """
        if self.state_backend is None:
            return
        try:
            now = asyncio.get_running_loop().time()
            if now >= self._manifest_next:
                self._manifest_next = now + STATE_MANIFEST_INTERVAL
                self._track_state_write(self._persist_manifest())
            if (
                self._state_gc_grace > 0
                and now >= self._gc_next
                and (self._gc_task is None or self._gc_task.done())
            ):
                self._gc_next = now + STATE_GC_INTERVAL
                self._gc_task = self._track_state_write(
                    self._collect_state_garbage()
                )
            if (self._refused_inflight or self._refused_retries) and (
                self._refused_records_task is None
                or self._refused_records_task.done()
            ):
                self._refused_records_task = self._track_state_write(
                    self._repeat_refused_records()
                )
            if (
                now >= self._retry_claim_next
                and (self._unread_jobs or self._retry_resume_active())
                and (
                    self._retry_claim_task is None
                    or self._retry_claim_task.done()
                )
            ):
                # cross-node retry resume: scan for claimable foreign
                # ladders about once a minute (the housekeeping cadence),
                # after the jobs that the start couldn't read.
                self._retry_claim_next = now + RETRY_CLAIM_INTERVAL
                self._retry_claim_task = self._track_state_write(
                    self._retry_claim_scan()
                )
        except Exception:  # pragma: nocover
            logger.exception("please report this as a bug (9)")

    def _manifest_stream(self) -> str:
        return MANIFEST_STREAM_PREFIX + self._state_host

    def _artifact_scope_names(self) -> set[str]:
        """Every artifact scope this config can write beyond its job names.

        Advertised in the manifest and folded into the GC keep map so a
        scope stays alive while any node's config still names it.
        """
        from cronstable.jobstate import GLOBAL_SCOPE

        scopes: set[str] = {GLOBAL_SCOPE}
        for job in self.cron_jobs.values():
            scopes.update(job.stateAllowedScopes)
        for dagcfg in self.cron_dags.values():
            for template in dagcfg.task_templates.values():
                scopes.update(template.stateAllowedScopes)
        return scopes

    async def _persist_manifest(self) -> None:
        """Record this node's loaded job set to its OWN manifest stream.

        GC anchor: a job's streams are garbage only when NO recent
        manifest from any host references its name. Per-host streams keep
        each host's count-based prune independent of the rest of the
        fleet.
        """
        backend = self.state_backend
        if backend is None:
            return
        record = {
            "jobSetId": self.job_set_id(),
            "host": self._state_host,
            "jobs": sorted(self.cron_jobs),
            # Load-bearing for GC: while any recent manifest lacks these
            # keys, artifact streams and removed dags' runs stay unmanaged
            # (see _collect_state_garbage).
            "scopes": sorted(self._artifact_scope_names()),
            "dags": sorted(self.cron_dags),
            # The highest run engine level this build advances; peers read
            # it for the DAG fleet warning (see _peer_dag_engines).
            "dagEngine": cronstable.dag.ENGINE_LEVEL,
            "at": get_now(datetime.UTC).isoformat(),
        }
        stream = self._manifest_stream()
        try:
            await backend.append_record(
                stream, record, prune_keep=MANIFEST_STREAM_KEEP
            )
        except Exception as ex:  # noqa: BLE001 - best-effort; log, survive
            self.metrics.state_write_dropped("manifest")
            logger.warning("state: failed to record the job manifest: %s", ex)

    async def _peer_dag_engines(
        self, started: dict[str, float]
    ) -> dict[str, int] | None:
        """The run engine level of each other host that shows a sign of life.

        A host is live for ``MANIFEST_LIVE_SECONDS`` after its newest
        manifest or the newest DAG task it started, whichever is later
        (``started``: host to epoch seconds, from
        ``DagScheduler._task_starts``). Its level is the one its newest
        manifest advertises. A manifest with no ``dagEngine`` key is at the
        base level, and so is a host with no manifest stream: a build above
        the base level records a manifest for as long as it runs. ``None``
        when the store cannot answer, which includes a live host whose
        manifest may exist and was not read.
        """
        backend = self.state_backend
        if backend is None:
            return None
        own = self._manifest_stream()
        base = cronstable.dag.BASE_ENGINE_LEVEL
        levels: dict[str, int] = {}
        seen = dict(started)
        try:
            streams, complete = await asyncio.wait_for(
                backend.list_stream_names_audit(MANIFEST_STREAM_PREFIX),
                timeout=STATE_OP_TIMEOUT,
            )
            if not streams and not complete:
                # the store could not list the streams, which says
                # nothing about who is live
                logger.debug("state: cannot list the peer manifest streams")
                return None
            # hosts that started a task sort first, so the cap leaves idle
            # hosts unread before working ones
            names = sorted(
                (stream for stream in streams if stream != own),
                key=lambda stream: (
                    stream[len(MANIFEST_STREAM_PREFIX) :] not in started,
                    stream,
                ),
            )[:MANIFEST_HOSTS_CAP]
            # a batch at a time, so a large fleet costs a few store round
            # trips and a hung mount about one STATE_OP_TIMEOUT per batch
            for start in range(0, len(names), _REHYDRATE_CONCURRENCY):
                batch = names[start : start + _REHYDRATE_CONCURRENCY]
                newest = await asyncio.gather(
                    *(
                        asyncio.wait_for(
                            backend.list_records(
                                stream, limit=1, newest_first=True
                            ),
                            timeout=STATE_OP_TIMEOUT,
                        )
                        for stream in batch
                    )
                )
                for stream, records in zip(batch, newest, strict=True):
                    if not records:
                        continue
                    record = records[0]
                    at = _parse_iso_utc(record.get("at"))
                    if at is None:
                        continue
                    host = record.get("host")
                    if not isinstance(host, str) or not host:
                        host = stream[len(MANIFEST_STREAM_PREFIX) :]
                    level = record.get("dagEngine", base)
                    levels[host] = level if type(level) is int else base
                    seen[host] = max(seen.get(host, 0.0), at.timestamp())
        except Exception as ex:  # noqa: BLE001 - advisory; retried later
            logger.debug("state: cannot read the peer manifests: %s", ex)
            return None
        seen.pop(self._state_host, None)  # this node's own task starts
        horizon = get_now(datetime.UTC).timestamp() - MANIFEST_LIVE_SECONDS
        listed = set(streams)
        peers: dict[str, int] = {}
        for host, last in seen.items():
            if last < horizon:
                continue
            if host in levels:
                peers[host] = levels[host]
            elif complete and MANIFEST_STREAM_PREFIX + host not in listed:
                peers[host] = base  # it has no manifest stream
            else:
                # its manifest may exist unread: in a stream the listing
                # could not name, past the cap, or with no record this
                # read could date. The base level would be a guess, and a
                # wrong one tells the operator to upgrade an upgraded host.
                logger.debug(
                    "state: cannot read the manifest of live host %s", host
                )
                return None
        return peers

    async def _live_pause_keep(
        self, backend: StateBackend, names: set[str], now: datetime.datetime
    ) -> set[str]:
        """The pause-stream keep-set: kept jobs that hold a LIVE pause.

        Drops only names whose newest paused/<job> record is a resume,
        expired, or foreign; collection stays grace-gated on the record's
        own age, which covers the fresh-peer-write race. Fail-safe: any
        doubt keeps the name, so GC never eats a live pause.
        """
        keep = set(names)
        try:
            streams = await asyncio.wait_for(
                backend.list_stream_names(PAUSE_STREAM_PREFIX),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - keep everything on any doubt
            logger.warning(
                "state: not reclaiming dead pause streams this GC pass: "
                "cannot enumerate them (%s)",
                ex,
            )
            return keep
        for stream in streams:
            name = stream[len(PAUSE_STREAM_PREFIX) :]
            if name not in keep:
                continue  # a removed job's stream: already collected by name
            if name in self._paused:
                # paused on THIS node: keep without a read; the pause write
                # may still be in flight with the prior resume as the
                # newest durable record.
                continue
            try:
                recs = await asyncio.wait_for(
                    backend.list_records(stream, limit=1, newest_first=True),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception as ex:  # noqa: BLE001 - keep this one on doubt
                logger.warning(
                    "state: keeping the pause stream of %s this GC pass "
                    "(cannot read it): %s",
                    name,
                    ex,
                )
                continue
            info = self._pause_info_from_record(recs[0] if recs else None)
            if info is None or info.until <= now:
                # resumed / expired / foreign: no live pause to protect.
                keep.discard(name)
        return keep

    async def _collect_state_garbage(self) -> None:
        """One automatic garbage-collection pass (see state.gcGraceSeconds).

        Keep-set = recent manifests from every host plus this node's own
        loaded config, so GC cannot eat live jobs even when a manifest
        stream is unreadable. Also manages artifact streams and removed
        dags' runs (_gc_dag_state) and sweeps orphan blobs. Every failure
        degrades to "collect nothing this pass".
        """
        backend = self.state_backend
        grace = self._state_gc_grace
        if backend is None or grace <= 0:
            return
        try:
            stream_names = await asyncio.wait_for(
                backend.list_stream_names(MANIFEST_STREAM_PREFIX),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: skipping garbage collection: cannot enumerate the "
                "manifest streams (%s)",
                ex,
            )
            return
        # this node's own stream must always be included even if the
        # enumeration above raced its very first write.
        stream_names = sorted(set(stream_names) | {self._manifest_stream()})
        if len(stream_names) > MANIFEST_HOSTS_CAP:
            logger.warning(
                "state: %d manifest streams found, reading only the first "
                "%d this pass (a churning fleet with never-reused host "
                "identities?); the rest are considered this GC pass only "
                "once a run drops the count back under the cap",
                len(stream_names),
                MANIFEST_HOSTS_CAP,
            )
            stream_names = stream_names[:MANIFEST_HOSTS_CAP]
        manifests: list[dict[str, Any]] = []
        try:
            for name in stream_names:
                manifests.extend(
                    await asyncio.wait_for(
                        backend.list_records(
                            name,
                            limit=MANIFEST_STREAM_KEEP,
                            newest_first=True,
                        ),
                        timeout=STATE_OP_TIMEOUT,
                    )
                )
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: skipping garbage collection: cannot read the "
                "manifest streams (%s)",
                ex,
            )
            return
        now = get_now(datetime.UTC)
        # Prove absence before deleting: unless manifest history spans a
        # full grace window, a job could be missing simply because nobody
        # recorded manifests yet; defer rather than collect.
        oldest: datetime.datetime | None = None
        for rec in manifests:
            at = _parse_iso_utc(rec.get("at"))
            if at is not None and (oldest is None or at < oldest):
                oldest = at
        if oldest is None or (now - oldest).total_seconds() < grace:
            logger.info(
                "state: garbage collection deferred: the manifest history "
                "does not yet span gcGraceSeconds, so absence cannot be "
                "proven"
            )
            return
        names = set(self.cron_jobs)
        hosts = {self._state_host}
        live_dags = set(self.cron_dags)
        art_scopes = self._artifact_scope_names()
        keep, recent = build_gc_keep_set(
            manifests, now, grace, names, hosts, art_scopes, live_dags
        )
        scopes_covered = _manifests_cover_scopes(recent)
        # Keep pause streams only for jobs holding a LIVE pause; dead
        # paused/<job> streams age out like any other (fail-safe, see
        # _live_pause_keep).
        keep[PAUSE_STREAM_PREFIX] = await self._live_pause_keep(
            backend, names, now
        )
        if scopes_covered:
            # only under this guard: live_dags is complete only once every
            # recent manifest advertises its dags; a partial view would
            # collect a live checkpoint and re-run fenced work.
            keep[DAG_CATCHUP_STREAM_PREFIX] = live_dags
            # folds artifacts/<scope> into keep and collects removed dags'
            # run documents.
            await self._gc_dag_state(
                backend, keep, art_scopes, live_dags, grace
            )
        else:
            logger.info(
                "state: leaving artifact streams, dag catch-up checkpoints "
                "and dag-run documents unmanaged this GC pass: a recent "
                "manifest does not advertise its scopes/dags (a node "
                "predating them, or the first grace window after upgrading)"
            )
        from cronstable.dag import DAG_LEASE_PREFIX

        try:
            # bounded: a wedged worker thread must not leave _gc_task
            # pending forever (single-flight would then disable auto GC).
            result = await asyncio.wait_for(
                backend.collect_garbage(
                    keep=keep,
                    grace=grace,
                    # only the per-run advance leases are reclaimable: every
                    # other lease's fence can outlive the grace window inside
                    # persisted slot cancel records (see the backend's GC
                    # docstring).
                    ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,),
                ),
                timeout=STATE_GC_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning("state: garbage collection failed: %s", ex)
            return
        if result.get("streams_removed") or result.get("tmp_removed"):
            logger.info(
                "state: garbage collected %s stream(s) (%s record(s)), "
                "%s temp file(s), %s quarantined record(s)",
                result.get("streams_removed", 0),
                result.get("records_removed", 0),
                result.get("tmp_removed", 0),
                result.get("quarantine_removed", 0),
            )
        # only after a successful collect pass: the records deleted above
        # (and the XCom streams dagrun's retention pruned since the last
        # pass) are what release their blobs for the sweep.
        await self._sweep_orphan_artifact_blobs(backend, grace)

    async def _gc_dag_state(
        self,
        backend: StateBackend,
        keep: dict[str, set[str]],
        art_scopes: set[str],
        live_dags: set[str],
        grace: float,
    ) -> None:
        """Extend one GC pass over artifact streams and dag run documents.

        Hands removed dags to DagScheduler.gc_removed_dags, then keys
        ``artifacts/`` retention on the live scopes (job names, shared
        scopes, XCom scopes of run documents still on disk). Any doubt
        leaves artifact streams unmanaged this pass.
        """
        from cronstable.dag import DAG_RUN_NS_PREFIX, xcom_scope
        from cronstable.jobstate import ARTIFACT_STREAM_PREFIX

        try:
            namespaces, complete = await asyncio.wait_for(
                backend.list_document_namespaces(DAG_RUN_NS_PREFIX),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: leaving artifact streams unmanaged this GC pass: "
                "cannot enumerate the dag-run namespaces (%s)",
                ex,
            )
            return
        if not complete:
            logger.warning(
                "state: leaving artifact streams unmanaged this GC pass: a "
                "dag-run namespace exists whose name cannot be recovered, "
                "so its runs' XCom scopes cannot be protected"
            )
            return
        removed_dags = {
            ns[len(DAG_RUN_NS_PREFIX) :] for ns in namespaces
        } - live_dags
        if removed_dags:
            await self._dag.gc_removed_dags(backend, removed_dags, grace)
        try:
            for ns in namespaces:
                dag_name = ns[len(DAG_RUN_NS_PREFIX) :]
                docs = await asyncio.wait_for(
                    backend.list_documents(ns),
                    timeout=STATE_OP_TIMEOUT,
                )
                for body in docs:
                    run_id = body.get("runId")
                    if run_id:
                        art_scopes.add(xcom_scope(dag_name, str(run_id)))
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: leaving artifact streams unmanaged this GC pass: "
                "cannot read the dag-run documents (%s)",
                ex,
            )
            return
        keep[ARTIFACT_STREAM_PREFIX] = art_scopes

    async def _sweep_orphan_artifact_blobs(
        self, backend: StateBackend, grace: float
    ) -> None:
        """Reclaim artifact/XCom payload blobs no surviving record names.

        Biased to KEEP on every doubt: skipped when any artifact stream is
        unenumerable or any record unreadable, and the backend's age guard
        keeps blobs younger than grace (payload landed, record not yet
        appended).
        """
        from cronstable.jobstate import (
            ARTIFACT_STREAM_PREFIX,
            referenced_blob_digests,
        )

        try:
            stream_names, complete = await asyncio.wait_for(
                backend.list_stream_names_audit(ARTIFACT_STREAM_PREFIX),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: skipping the orphan-blob sweep: cannot enumerate "
                "the artifact streams (%s)",
                ex,
            )
            return
        if not complete:
            logger.warning(
                "state: skipping the orphan-blob sweep: an artifact stream "
                "exists whose records cannot be enumerated, so its blob "
                "references cannot be ruled out"
            )
            return
        scopes = [name[len(ARTIFACT_STREAM_PREFIX) :] for name in stream_names]
        try:
            referenced = await asyncio.wait_for(
                referenced_blob_digests(backend, scopes, strict=True),
                timeout=STATE_GC_TIMEOUT,
            )
            removed = await asyncio.wait_for(
                backend.sweep_orphan_blobs(referenced, grace),
                timeout=STATE_GC_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: skipping the orphan-blob sweep: an artifact record "
                "could not be read, so its blob reference cannot be ruled "
                "out (%s)",
                ex,
            )
            return
        if removed:
            logger.info("state: swept %d orphaned artifact blob(s)", removed)

    @staticmethod
    def _resolve_web_secret(spec: dict, what: str) -> str:
        """Resolve one ``{value|fromFile|fromEnvVar}`` bearer secret.

        Fails closed: a configured source that resolves empty raises
        ConfigError rather than leaving the web API unauthenticated.
        ``what`` names the config key for the error message.
        """
        if spec.get("value"):
            token = str(spec["value"])
        elif spec.get("fromFile"):
            try:
                # utf-8-sig for the reason config._resolve_secret gives: a
                # locale-default read decodes the ANSI code page on Windows,
                # and a BOM survives .strip(), so a BOM'd ASCII token passes
                # the non-empty check below and then 401s every request that
                # sends the token the operator actually wrote.
                with open(
                    spec["fromFile"], "rt", encoding="utf-8-sig"
                ) as token_file:
                    token = token_file.read().strip()
            # UnicodeDecodeError too: a binary token file raises it from
            # read(), and only ConfigError gets the clean "not starting
            # the web API" handling in run(). Mirrors config._resolve_secret.
            except (OSError, UnicodeDecodeError) as ex:
                raise ConfigError(
                    "{}.fromFile could not be read: {}".format(what, ex)
                ) from ex
        elif spec.get("fromEnvVar"):
            token = os.environ.get(spec["fromEnvVar"], "")
        else:
            token = ""
        if not token:
            raise ConfigError(
                "{} is configured but resolved to an empty token; refusing "
                "to start the web API without authentication".format(what)
            )
        return token

    @staticmethod
    def _resolve_web_token(web_config: WebConfig) -> str | None:
        # The scalar web.authToken: an all-scopes token, or None when not
        # configured. _resolve_web_tokens builds on it.
        auth = web_config.get("authToken")
        if not auth:
            return None
        return Cron._resolve_web_secret(auth, "web.authToken")

    @staticmethod
    def _resolve_web_tokens(
        web_config: WebConfig,
    ) -> "list[_WebToken] | None":
        """Resolve every configured web bearer token into a lookup table.

        Scalar authToken becomes an all-scopes token; each authTokens
        entry a scoped one. Returns None when neither is configured (the
        sentinel for "no auth middleware"). Fails closed on empty sources
        and on two tokens sharing one secret: matching is by secret, so
        only one entry's scopes could apply.
        """
        tokens: list[_WebToken] = []
        scalar = Cron._resolve_web_token(web_config)
        if scalar is not None:
            tokens.append(
                _WebToken(scalar.encode("utf-8"), _WEB_ALL_SCOPES, "authToken")
            )
        for index, entry in enumerate(web_config.get("authTokens") or []):
            what = "web.authTokens[{}]".format(index)
            secret = Cron._resolve_web_secret(entry, what)
            scopes = _effective_web_scopes(entry.get("scopes") or [])
            label = entry.get("label") or what
            tokens.append(_WebToken(secret.encode("utf-8"), scopes, label))
        seen: dict[bytes, str] = {}
        for token in tokens:
            first = seen.get(token.token_bytes)
            if first is not None:
                # names only, never the secret
                raise ConfigError(
                    "web token {!r} resolves to the same secret as {!r}; "
                    "duplicate secrets are refused because requests match "
                    "tokens by secret, so only one entry's scopes could "
                    "apply".format(token.label, first)
                )
            seen[token.token_bytes] = token.label
        return tokens or None

    @staticmethod
    def _make_auth_middleware(
        tokens,
        public_paths: "frozenset[str]" = frozenset(),
        anonymous_scopes: "frozenset[str]" = frozenset(),
        public_routes: "frozenset[str]" = frozenset(),
    ):
        # A bare string is a single all-scopes token (callers/tests rely
        # on this). public_paths holds literal paths ("/"); public_routes
        # holds canonical route paths ("/jobs/{name}/badge.svg"), each
        # covering every path its route matches.
        if isinstance(tokens, str):
            tokens = [
                _WebToken(tokens.encode("utf-8"), _WEB_ALL_SCOPES, "authToken")
            ]
        token_table = list(tokens)

        @web.middleware
        async def auth_middleware(request, handler):
            if public_paths and request.path in public_paths:
                return await handler(request)
            if public_routes and _route_canonical(request) in public_routes:
                return await handler(request)
            # CORS preflights pass without a token: the Fetch standard
            # strips credentials from them, and a preflight response
            # carries only CORS policy. Matched by the defining header,
            # not by path, so a bare OPTIONS probe stays a 401.
            if (
                request.method == "OPTIONS"
                and "Access-Control-Request-Method" in request.headers
            ):
                return await handler(request)
            header = request.headers.get("Authorization", "")
            # The anonymous grant (web.anonymousScopes) is strictly for
            # requests presenting no credential of any kind: no
            # Authorization header and no `token` query parameter. A
            # presented-but-unknown token still 401s below rather than
            # degrading to anonymous, so 401 keeps meaning "credentials
            # were presented and are invalid". `?token=` counts as a
            # credential on every path, including the ones that would
            # ignore it, so that a caller whose stale token is refused
            # elsewhere finds it refused here too. The branch runs before
            # any compare_digest, which keeps the constant-time table
            # scan separate from the anonymous decision.
            if (
                anonymous_scopes
                and not header
                and not request.query.get("token", "")
            ):
                resource = getattr(request.match_info.route, "resource", None)
                canonical = getattr(resource, "canonical", None)
                required = _required_web_scope(request)
                if (
                    required in anonymous_scopes
                    and canonical not in _WEB_ANONYMOUS_EXCLUDED
                ):
                    request[WEB_ANON_REQUEST_KEY] = anonymous_scopes
                    return await handler(request)
                if canonical in _WEB_ANONYMOUS_EXCLUDED:
                    raise _api_error(
                        web.HTTPForbidden,
                        "{} requires a bearer token with the {!r} "
                        "permission".format(
                            _WEB_ANONYMOUS_EXCLUDED[canonical], required
                        ),
                    )
                raise _api_error(
                    web.HTTPForbidden,
                    (
                        "anonymous access grants only {} permission; "
                        "this action requires "
                        "{!r}. Provide a bearer token with that permission"
                    ).format(
                        " and ".join(
                            repr(s) for s in sorted(anonymous_scopes)
                        ),
                        required,
                    ),
                )
            scheme, _, presented = header.partition(" ")
            # RFC 7235: the auth scheme is case-insensitive (Bearer/bearer).
            # Compare only the token, in constant time, to avoid leaking it via
            # timing (the scheme is not secret).
            if scheme.lower() != "bearer":
                # Calendar clients cannot attach a bearer header, so only
                # the calendar-feed paths accept the token as a `token`
                # query parameter (access log redacts it, see
                # _access_log_class). Matched precisely so no future route
                # gains URL-token auth by accident.
                if request.path.endswith("/calendar.ics"):
                    presented = request.query.get("token", "")
                else:
                    # Deliberately reasonless, and the ONE class the
                    # bare-raise guard allowlists (see
                    # tests/_helpers.py:bare_http_raises). A 401 that
                    # distinguished "no header" from "wrong scheme"
                    # from "unknown token" would confirm to an
                    # unauthenticated caller which half of a guess was
                    # right, turning the endpoint into an oracle it can
                    # enumerate against. The envelope backstop still gives
                    # the body its JSON shape, so a client parses this
                    # failure like every other one; only the reason is
                    # withheld. The same rule holds at the three sites in
                    # JobStateAPI._run (jobapi.py).
                    raise web.HTTPUnauthorized(headers=_WWW_AUTHENTICATE)
            if not presented:
                # reasonless by design: see the 401 note above.
                raise web.HTTPUnauthorized(headers=_WWW_AUTHENTICATE)
            try:
                # compare as bytes: compare_digest raises TypeError on any
                # non-ASCII str (turning a garbage token into a 500, not a
                # 401), and a header that cannot even encode (surrogates
                # from raw header bytes) can never match a real token.
                presented_bytes = presented.encode("utf-8")
            except UnicodeEncodeError:
                # reasonless by design: see the 401 note above.
                raise web.HTTPUnauthorized(headers=_WWW_AUTHENTICATE) from None
            # Match against every configured token in constant time, with no
            # early return, so timing does not reveal which token (if any)
            # matched. A 401 means no token matched; authorization (scope)
            # is a separate, later check.
            matched: _WebToken | None = None
            for entry in token_table:
                if hmac.compare_digest(presented_bytes, entry.token_bytes):
                    matched = entry
            if matched is None:
                # reasonless by design: see the 401 note above.
                raise web.HTTPUnauthorized(headers=_WWW_AUTHENTICATE)
            # Full-scope tokens skip the per-route scope lookup. A scoped
            # token lacking the route's required scope is 403, distinct
            # from the 401 for an unrecognised token.
            if matched.scopes != _WEB_ALL_SCOPES:
                required = _required_web_scope(request)
                if required not in matched.scopes:
                    raise _api_error(
                        web.HTTPForbidden,
                        (
                            "token {!r} does not grant the {!r} "
                            "permission required for this "
                            "action"
                        ).format(matched.label, required),
                    )
            request[WEB_TOKEN_REQUEST_KEY] = matched
            return await handler(request)

        return auth_middleware

    @staticmethod
    def _make_origin_middleware(allowed_origins: "frozenset[str]"):
        """Refuse cross-site browser requests to the mutating endpoints.

        CSRF/DNS-rebinding gate: the POST control routes are CORS "simple
        requests" (no preflight), so without this any web page could fire
        them at a localhost-bound daemon. Safe methods, exempt paths
        (/mcp 403s foreign Origins itself), and Origin-less clients pass;
        an Origin matching this daemon's authority or web.allowedOrigins
        passes; anything else is 403. Residual: a rebinding page served on
        the daemon's OWN port passes the equality test; web.authToken
        closes that, except for the read-only routes a web.anonymousScopes
        grant deliberately serves credential-less.
        """

        @web.middleware
        async def origin_middleware(request, handler):
            if request.method in WEB_SAFE_METHODS:
                return await handler(request)
            if request.path in WEB_ORIGIN_EXEMPT_PATHS:
                return await handler(request)
            origin = request.headers.get("Origin")
            if origin is None:
                return await handler(request)
            if origin in allowed_origins or _origin_matches_host(
                origin, request.host
            ):
                return await handler(request)
            raise _api_error(
                web.HTTPForbidden,
                "Origin not allowed: cross-site requests to the "
                "cronstable control API are refused; add the origin to "
                "web.allowedOrigins if it is trusted",
            )

        return origin_middleware

    def _web_tls_files_changed(self) -> bool:
        """Whether the running listener's TLS files differ from what it loaded.

        The only thing that makes an in-place cert rotation visible:
        config bytes are identical across one, so the web_config
        inequality gate never fires. Gated on _web_tls_signature because
        a teardown leaves web_config stale while clearing the signature.
        """
        if self.web_config is None or self._web_tls_signature is None:
            return False
        tls = self.web_config.get("tls")
        if not tls:
            return False
        return (
            tlsutil.tls_file_signature(tls, tlsutil.LISTENER_TLS_KEYS)
            != self._web_tls_signature
        )

    @staticmethod
    def _web_token_file_signature(web_config: WebConfig) -> dict[str, Any]:
        """On-disk fingerprint of every bearer token ``fromFile`` source.

        The token-table analogue of :func:`tlsutil.tls_file_signature`:
        the secrets live outside the config bytes, so this mapping
        changing across reloads is what makes an in-place rotation or
        revocation visible.
        """
        out: dict[str, Any] = {}
        specs: list[Any] = [web_config.get("authToken")]
        specs.extend(web_config.get("authTokens") or ())
        for index, spec in enumerate(specs):
            path = spec.get("fromFile") if isinstance(spec, dict) else None
            if path:
                out["{}:{}".format(index, path)] = tlsutil.file_signature(path)
        return out

    def _web_token_files_changed(self) -> bool:
        """Whether a token's fromFile source differs from what the app built.

        Gated on the build-time signature because a teardown leaves
        web_config stale while clearing it (the _web_tls_files_changed
        rule).
        """
        if self.web_config is None or self._web_token_files_signature is None:
            return False
        return (
            self._web_token_file_signature(self.web_config)
            != self._web_token_files_signature
        )

    @staticmethod
    def _web_tokens_resolvable(web_config: WebConfig) -> bool:
        """Whether every configured bearer token source resolves right now."""
        try:
            Cron._resolve_web_tokens(web_config)
        except ConfigError:
            return False
        return True

    @staticmethod
    def _apply_socket_mode(addr: str, socket_mode: str) -> None:
        parsed = urlparse(addr)
        if parsed.scheme != "unix":
            return
        try:
            os.chmod(parsed.path, int(socket_mode, 8))
        except (OSError, ValueError) as ex:
            logger.warning(
                "web: could not set socketMode %r on %s: %s",
                socket_mode,
                parsed.path,
                ex,
            )

    def _needs_subminute(self) -> bool:
        """Whether any enabled job fires at second granularity.

        Gates run()'s once-per-minute housekeeping. Memoized on
        _needs_subminute_cache: a pure function of the job set; every
        site that reassigns cron_jobs clears the cache.
        """
        cached = self._needs_subminute_cache
        if cached is None:
            cached = any(
                job.has_seconds
                for job in self.cron_jobs.values()
                if job.enabled
            )
            self._needs_subminute_cache = cached
        return cached

    def _wakes_subminute(self) -> bool:
        """Whether this loop is waking more often than once a minute.

        The predicate run()'s housekeeping gate wants: covers both the
        cron job set and a DAG-shortened sleep, preserving the "at most
        once per wall-clock minute" contract _pause_periodic and
        _sla_periodic are documented on.
        """
        return self._needs_subminute() or self._dag_shortens_sleep

    def _job_pos(self) -> dict[str, int]:
        """Job name -> its position in the loaded config.

        Memoized on _job_pos_cache with the same lifecycle as the other
        job-set memos; _spawn_due_jobs uses it for launch-plan order.
        """
        cached = self._job_pos_cache
        if cached is None:
            cached = {name: i for i, name in enumerate(self.cron_jobs)}
            self._job_pos_cache = cached
        return cached

    def _sla_jobs(self) -> list[tuple[str, JobConfig]]:
        """The ``(name, job)`` pairs of every loaded job with an ``sla`` block.

        Memoized like _job_pos, so the SLA pass walks only the jobs it
        evaluates.
        """
        cached = self._sla_jobs_cache
        if cached is None:
            cached = [
                (name, job)
                for name, job in self.cron_jobs.items()
                if job.has_sla
            ]
            self._sla_jobs_cache = cached
        return cached

    def _any_sla(self) -> bool:
        """Whether any loaded job carries an ``sla`` block."""
        return bool(self._sla_jobs())

    # ---- next-fire index: each enabled CronTab job's next fire (aware
    # UTC) lives in _next_fire, mirrored into the _fire_heap min-heap; the
    # loop sleeps until the soonest entry and touches only due jobs.
    # Firing compares the clock against fixed forward-only instants, which
    # makes the cadence immune to clock steps (see run()).

    def _compute_next_fire(
        self, job: JobConfig, after: datetime.datetime
    ) -> datetime.datetime | None:
        """The aware-UTC instant ``job`` next fires strictly after ``after``.

        Resolved in the job's frame (:attr:`JobConfig.frame`): its zone,
        or the host clock, whose fixed-offset shortcut
        (:meth:`CronTab.next_local`) applies wherever the host offset is
        provably constant across the answer. None when the schedule has
        no further occurrence.
        """
        delay = job.next_delay(after)
        if delay is None:
            return None
        return after + datetime.timedelta(seconds=delay)

    def _set_next_fire(self, name: str, when: datetime.datetime) -> None:
        """Record ``name``'s next fire and mirror it into the heap."""
        self._next_fire[name] = when
        heapq.heappush(self._fire_heap, (when, name))

    def _ensure_seeded(self, now: datetime.datetime) -> None:
        """Seed the index for any enabled CronTab job missing from it.

        Seeds strictly-future (the next boundary after ``now``), so a job just
        added on a reload (or every job at start-up) skips the in-progress
        slot rather than firing once for the partial period already under way.

        The fires are collected and mirrored into the heap in one go: a
        bulk seed (boot, or a reload that adds more jobs than the index
        holds) pays one O(n) heapify rather than a push per job, and the
        pop order is the same either way (entries are unique by name).
        """
        if self._catchup_reference is None:
            self._catchup_reference = now
        next_fire = self._next_fire
        dead = self._dead_schedules
        fresh: list[tuple[datetime.datetime, str]] = []
        for name, job in self.cron_jobs.items():
            if name in next_fire:
                continue
            if job.enabled and isinstance(job.schedule, CronTab):
                nxt = self._compute_next_fire(job, now)
                if nxt is not None:
                    next_fire[name] = nxt
                    fresh.append((nxt, name))
                    dead.discard(name)
                elif name not in dead:
                    # without this, a schedule with no future occurrence
                    # (Feb 30, a past year) would just never enter the fire
                    # index and vanish without a trace
                    dead.add(name)
                    logger.warning(
                        (
                            "job %r: schedule %r has no future runs; "
                            "update the schedule or "
                            "disable the job (status: never_fires)"
                        ),
                        name,
                        schedule_str(job),
                    )
        if not fresh:
            return
        heap = self._fire_heap
        if len(fresh) > len(heap):
            heap.extend(fresh)
            heapq.heapify(heap)
        else:
            for entry in fresh:
                heapq.heappush(heap, entry)

    @staticmethod
    def _same_schedule(a: JobConfig, b: JobConfig) -> bool:
        """Whether two job configs fire on the same wall-clock instants.

        Compares the schedule and the RESOLVED timezone by canonical
        string (so utc and ZoneInfo("UTC") compare equal). The raw
        ``utc`` field is deliberately NOT compared: the resolved timezone
        carries it, and comparing it would only cause spurious reseeds.
        """
        return a.schedule == b.schedule and (
            a.timezone is b.timezone or str(a.timezone) == str(b.timezone)
        )

    def _refresh_schedule(
        self, now: datetime.datetime, old_jobs: dict[str, JobConfig]
    ) -> None:
        """Reconcile the next-fire index with a reloaded job set.

        Keeps the existing next-fire for unchanged schedules (so a reload
        never skips a fire on its own minute boundary), drops
        gone/disabled/changed jobs, then reseeds anything missing. Stale
        heap entries are discarded lazily on pop (_due_names).
        """
        for name in list(self._next_fire):
            job = self.cron_jobs.get(name)
            old = old_jobs.get(name)
            if (
                job is None
                or not job.enabled
                or not isinstance(job.schedule, CronTab)
                or old is None
                or not self._same_schedule(old, job)
            ):
                del self._next_fire[name]
        # keep the never-fires warning latch only for jobs whose schedule
        # survived the reload unchanged; anything removed or edited gets a
        # fresh chance to warn (or to seed) in _ensure_seeded below
        self._dead_schedules = {
            name
            for name in self._dead_schedules
            if name in self.cron_jobs
            and (old := old_jobs.get(name)) is not None
            and self._same_schedule(old, self.cron_jobs[name])
        }
        self._ensure_seeded(now)
        # Compact when stale tuples outnumber live ones: stale entries are
        # only discarded at the TOP, so long-horizon schedules and
        # frequently reminted names accumulate them across reloads.
        if len(self._fire_heap) > 2 * len(self._next_fire):
            self._fire_heap = [
                (when, name) for name, when in self._next_fire.items()
            ]
            heapq.heapify(self._fire_heap)

    def _peek_soonest_fire(self) -> datetime.datetime | None:
        """The soonest valid next-fire instant, or ``None`` if nothing is
        scheduled.  Discards stale heap entries from the top as it goes."""
        heap = self._fire_heap
        while heap:
            when, name = heap[0]
            if self._next_fire.get(name) == when:
                return when
            heapq.heappop(heap)  # stale: superseded or removed
        return None

    def _sleep_interval(self) -> float:
        """Seconds to sleep until the next wake.

        The soonest job's next fire, capped by the next housekeeping
        boundary. Never negative. The cap goes through
        next_sleep_interval so tests can patch that one function.
        """
        # one clock read serves the housekeeping snap and the soonest-fire
        # delta below
        now = get_now(datetime.UTC)
        housekeeping = next_sleep_interval(False, now)
        # Wake sooner when a DAG poke/retry/run is due, floored at
        # MIN_TICK_SLEEP (an already-due hint stays due until its pass
        # rewrites the entry; unfloored it would spin the loop). Whether
        # the DAG shortened the sleep is recorded for run()'s housekeeping
        # gate (see _wakes_subminute).
        self._dag_shortens_sleep = False
        dag_wake = self._dag.next_wake_delay()
        if dag_wake is not None:
            dag_wake = max(MIN_TICK_SLEEP, dag_wake)
            if dag_wake < housekeeping:
                housekeeping = dag_wake
                self._dag_shortens_sleep = True
        soonest = self._peek_soonest_fire()
        if soonest is None:
            return housekeeping
        delta = (soonest - now).total_seconds()
        return max(0.0, min(housekeeping, delta))

    def _due_names(self, now: datetime.datetime) -> list[str]:
        """Names of every job whose next fire is at or before ``now``.

        Pops matching heap entries (stale ones discarded, duplicates
        returned once); the popped names' next-fire entries are left for
        _advance to read the fired slot and push the replacement.
        """
        heap = self._fire_heap
        due: list[str] = []
        seen: set[str] = set()
        while heap:
            when, name = heap[0]
            if when > now:
                break
            heapq.heappop(heap)
            if name in seen:
                continue
            if self._next_fire.get(name) == when:
                due.append(name)
                seen.add(name)
        return due

    def _advance(
        self,
        job: JobConfig,
        fire_slot: datetime.datetime,
        now: datetime.datetime,
    ) -> tuple[list[datetime.datetime], datetime.datetime | None]:
        """The slots a due job launches this pass, plus its new next-fire.

        Within CATCHUP_LIMIT of ``now``, walk occurrence by occurrence
        (bounded) so a job overrun by a slow pass is not dropped. A
        larger gap is a stall/suspend/clock jump and is handled WITHOUT
        walking the window (unbounded for a per-second job): fire the
        current slot only if now itself matches, then resync to the next
        occurrence after now. Stateful onMissed recovery runs separately
        against the skipped window, never on the scheduling path.
        """
        if now - fire_slot >= CATCHUP_LIMIT:
            # Resume at the current slot, firing only if it matches, and
            # resync to the first occurrence after now (no enumeration).
            crontab = job.schedule
            assert isinstance(crontab, CronTab)
            now_slot = schedule_slot(job, now)
            current_slot = now_slot.astimezone(datetime.UTC)
            pause = self._pause_active(job.name, now)
            # An active pause excuses its portion of the gap immediately.
            # Keep only pre-pause backlog, so a later manual resume cannot
            # make those held slots owed by clearing the durable pause.
            before = min(current_slot, pause.since) if pause else current_slot
            recover = (
                self._state_configured
                and job.onMissed != "skip"
                and job.enabled
                and fire_slot < before
            )
            if recover:
                windows = self._resume_catchup.setdefault(
                    job.name, deque(maxlen=MAX_CATCHUP_OCCURRENCES)
                )
                if len(windows) == windows.maxlen:
                    logger.warning(
                        "catch-up: too many pending resume windows for %s; "
                        "dropping the oldest window",
                        job.name,
                    )
                windows.append(
                    ResumeCatchup(
                        fire_slot - datetime.timedelta(microseconds=1),
                        before,
                        now,
                    )
                )
            logger.warning(
                "job %s: the scheduler fell behind by %.0fs (a slow pass, "
                "stall, suspend, or clock change); resuming at the current "
                "slot%s",
                job.name,
                (now - fire_slot).total_seconds(),
                "; queued onMissed recovery for skipped slots"
                if recover
                else " instead of replaying the interval",
            )
            # Record the fired slot as aware UTC, matching the normal
            # branch. schedule_slot renders now into the job's OWN frame
            # (what crontab.test matches); astimezone(utc) maps it back.
            fires = (
                [now_slot.astimezone(datetime.UTC)]
                if crontab.test(now_slot)
                else []
            )
            return fires, self._compute_next_fire(job, now)
        fires = [fire_slot]
        nxt = self._compute_next_fire(job, fire_slot)
        while nxt is not None and nxt <= now:
            fires.append(nxt)
            nxt = self._compute_next_fire(job, nxt)
        return fires, nxt

    @staticmethod
    def _catchup_offset(name: str, jitter: int) -> float:
        """Deterministic per-job start offset in ``[0, jitter)`` seconds.

        Derived from the job name (crc32) so the spread is stable across boots
        and across the fleet, and needs no RNG.  ``0.0`` when jitter is off.
        """
        if jitter <= 0:
            return 0.0
        return (zlib.crc32(name.encode("utf-8")) % (jitter * 1000)) / 1000.0

    @staticmethod
    def _catchup_stream(name: str) -> str:
        """The durable checkpoint stream for a job's catch-up cycles."""
        return CATCHUP_STREAM_PREFIX + name

    async def _pending_catchup_watermark(self, name: str) -> str | None:
        """The watermark of an unfinished backfill cycle, if one is open.

        An ``open`` without a following ``close`` means a previous
        backfill never completed; catch-up resumes from ITS watermark,
        not the run ledger's (later runs advanced the derived watermark
        past the unreplayed slots).
        """
        backend = self.state_backend
        if backend is None:
            return None
        recs = await asyncio.wait_for(
            backend.list_records(
                self._catchup_stream(name), limit=1, newest_first=True
            ),
            timeout=STATE_OP_TIMEOUT,
        )
        if recs and recs[0].get("kind") == "open":
            watermark = recs[0].get("watermark")
            if isinstance(watermark, str):
                return watermark
        return None

    async def _backfilled_by_peer(self, job: JobConfig) -> bool:
        """Whether another node made ``job``'s missed runs since this start."""
        if self.state_backend is None or not self._runs_on_one_node(job):
            return False

        def closed(row: dict[str, Any]) -> bool:
            at = _parse_iso_utc(row.get("at"))
            return (
                row.get("kind") == "close"
                and at is not None
                and at > self._process_start
            )

        # a pause can have pinned a newer record (see _evaluate_catch_up)
        return bool(
            await asyncio.wait_for(
                self.state_backend.list_records(
                    self._catchup_stream(job.name),
                    newest_first=True,
                    predicate=closed,
                    max_matches=1,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        )

    async def _pause_excusal_window(
        self, name: str
    ) -> tuple[datetime.datetime | None, datetime.datetime] | None:
        """The newest durable pause window ``(since, until)``, for catch-up.

        Slots inside a pause window while the daemon was DOWN are not
        owed. A window, NOT a floor: backlog from before ``since`` is
        still owed once the pause lifts. Read from the store, not
        self._paused: an EXPIRED pause is absent from memory yet still
        excuses its window. A missing ``since`` excuses everything up to
        ``until``. Degrades to no window on store trouble (pause is a
        convenience, not a correctness fence).
        """
        backend = self.state_backend
        if backend is None:
            return None
        try:
            recs = await asyncio.wait_for(
                backend.list_records(
                    self._pause_stream(name), limit=1, newest_first=True
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - degrade to no window
            logger.warning(
                "catch-up: cannot read the %s pause stream (%s); assuming "
                "no pause window",
                name,
                ex,
            )
            return None
        if recs and recs[0].get("kind") == "paused":
            until = _parse_iso_utc(recs[0].get("until"))
            if until is not None:
                return _parse_iso_utc(recs[0].get("since")), until
        return None

    async def _checkpoint_catchup(
        self, name: str, kind: str, watermark: str | None
    ) -> bool:
        """Append an ``open``/``close`` catch-up checkpoint (best-effort).

        A failure never blocks the backfill (costs crash-resume fidelity
        only). At-least-once: a timed-out ``open`` write can land AFTER
        the cycle's ``close`` and sort newer; the next restart then
        replays a completed cycle. Bounded replay, never a loss.
        Returns whether the record landed.
        """
        backend = self.state_backend
        if backend is None:
            return False
        record = {
            "kind": kind,
            "watermark": watermark or "",
            "at": get_now(datetime.UTC).isoformat(),
        }
        stream = self._catchup_stream(name)
        try:
            await asyncio.wait_for(
                backend.append_record(
                    stream, record, prune_keep=CATCHUP_STREAM_KEEP
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - checkpoint is best-effort
            self.metrics.state_write_dropped("checkpoint")
            logger.warning(
                "catch-up: could not checkpoint %r for %s (%s); a restart "
                "mid-backfill may not resume it",
                kind,
                name,
                ex,
            )
            return False
        return True

    async def _keep_catchup_open(
        self, name: str, watermark: str | None, owed: datetime.datetime
    ) -> None:
        """Leave the slots from ``owed`` on to the next daemon.

        One that shares the store can have started already. It then runs
        them itself, and the newest checkpoint is its own. If the store
        doesn't answer, the whole backfill stays open.
        """
        with contextlib.suppress(Exception):
            if await self._pending_catchup_watermark(name) == watermark:
                await self._checkpoint_catchup(name, "open", owed.isoformat())

    async def _close_catchup_pin(
        self, name: str, watermark: str | None, pinned: bool
    ) -> bool:
        """Close ``name``'s open catch-up cycle when ``pinned``.

        Nothing owed must still close a pause pin (or a dropped backfill's
        ``open``): left newest in the stream, the next boot hoists back
        to its watermark and replays the ordinary runs since. ``pinned``
        is :meth:`_missed_occurrences`' reading of the stream, so a plain
        boot appends nothing and re-reads nothing. False: the close was
        dropped; defer, never latch.
        """
        if not pinned:
            return True
        return await self._checkpoint_catchup(name, "close", watermark)

    def _catchup_pin_deferred(self, name: str) -> bool:
        """Whether a failed pin read or close defers ``name`` to the next
        pass (True) or, after :data:`CATCHUP_PIN_RETRIES` such passes,
        latches it with the pin left open (False, with a warning)."""
        failures = self._catchup_pin_failures.get(name, 0) + 1
        if failures < CATCHUP_PIN_RETRIES:
            self._catchup_pin_failures[name] = failures
            return True
        self._catchup_pin_failures.pop(name, None)
        logger.warning(
            "catch-up: the checkpoint of %s could not be read or closed in "
            "%d passes; leaving it as it is (the next boot may hoist its "
            "watermark back to it)",
            name,
            failures,
        )
        return False

    async def _pinned_catchup_names(self) -> set[str] | None:
        """Jobs with a catch-up checkpoint stream in the store, from one
        listing; None when the listing cannot be trusted, so the caller
        asks each stream instead."""
        backend = self.state_backend
        if backend is None:
            return None
        try:
            names, complete = await asyncio.wait_for(
                backend.list_stream_names_audit(CATCHUP_STREAM_PREFIX),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception:  # noqa: BLE001 - the per-job read decides
            return None
        if not complete:
            return None
        prefix = len(CATCHUP_STREAM_PREFIX)
        return {name[prefix:] for name in names}

    async def _retire_catchup_pin(
        self, name: str, pinned: set[str] | None
    ) -> bool:
        """Close the open checkpoint of a job nothing will backfill.

        ``pinned`` is :meth:`_pinned_catchup_names`; a job outside it has
        no stream to read. False: the pin could not be read or closed;
        defer, never latch.
        """
        if pinned is not None and name not in pinned:
            return True
        try:
            pending = await self._pending_catchup_watermark(name)
        except Exception as ex:  # noqa: BLE001 - defer, never latch
            logger.warning(
                "catch-up: cannot read the checkpoint of %s (%s); will retry",
                name,
                ex,
            )
            return False
        if pending is None:
            return True
        return await self._checkpoint_catchup(name, "close", pending)

    async def _missed_occurrences(
        self,
        job: JobConfig,
        now: datetime.datetime,
        *,
        resume: ResumeCatchup | None = None,
    ) -> tuple[int, str | None, bool]:
        """How many catch-up launches ``job`` is owed, and from where.

        Steps the schedule forward (DST-safe) from the durable last-run
        watermark, hoisted back to an open checkpoint's older watermark,
        bounded by startingDeadlineSeconds and MAX_CATCHUP_OCCURRENCES.
        Occurrences inside a durable pause window are stepped over.
        Returns (0, ...) when nothing was missed or a startup job never
        ran under this store; (1, ...) for run-once; the bounded count for
        run-all. Second element is the reference watermark for the
        cycle's checkpoint; third, whether an open checkpoint is pinned.
        Store errors propagate: callers treat them
        as "cannot evaluate yet", never "nothing owed".
        """
        watermark = await asyncio.wait_for(
            self.durable_last_run_at(job.name), timeout=STATE_OP_TIMEOUT
        )
        after = _parse_iso_utc(watermark)
        first = self._first_start.get(job.name)
        if (
            resume is None
            and job.onMissed == "run-all"
            and (first is not None or self._runs_on_one_node(job))
            and not await self._backfilled_by_peer(job)
        ):
            # Neither this daemon's own runs nor a peer's runs of later slots
            # make up for the missed ones.
            live = self._compute_next_fire(job, now)
            watermark = await self._last_run_before(
                job.name, min(filter(None, (first, live)), default=now)
            )
            after = _parse_iso_utc(watermark)
        pending = await self._pending_catchup_watermark(job.name)
        pinned = pending is not None
        pending_dt = _parse_iso_utc(pending)
        if resume is not None:
            # The forward-only index proves these slots were skipped,
            # even on a job's first run. Ordinary completions after resume
            # must not erase them or add older, deliberately dropped slots.
            after, watermark = resume.after, resume.after.isoformat()
        if (
            pending_dt is not None
            and (after is None or pending_dt < after)
            # A late run that has ended makes up for no slot after it.
            and not await self._pools.late_run_ended(job, pending)
        ):
            after, watermark = pending_dt, pending
        if self._resume_satisfied(
            job, resume.after if resume else self._process_start
        ):
            return 0, watermark, pinned
        if after is None:
            if job.pool is not None:  # restarts a queued first run's timeout
                await self._pools.scheduled_slots(job)
            return 0, None, pinned
        # Slots inside a (possibly expired) pause window are never owed,
        # and ONLY those: the window is skipped while walking, never used
        # as a floor on `after` (see _pause_excusal_window).
        window = await self._pause_excusal_window(job.name)
        if window is not None and after is not None and resume is None:
            # Belt and braces beside the open-checkpoint pin in
            # _evaluate_catch_up: an unpinned pause can have walked
            # durable_last_run_at past the pre-pause backlog via held-slot
            # skip rows. Fall back to the skip-blind
            # durable_last_completed_at if OLDER; the `real < after` guard
            # keeps the checkpoint hoist winning when both apply.
            real = _parse_iso_utc(
                await asyncio.wait_for(
                    self.durable_last_completed_at(
                        job.name, include_supplied=True
                    ),
                    timeout=STATE_OP_TIMEOUT,
                )
            )
            if real is not None and real < after:
                after, watermark = real, real.isoformat()
        deadline = job.startingDeadlineSeconds
        if deadline:
            cutoff = now - datetime.timedelta(seconds=deadline)
            if cutoff > after:
                after = cutoff  # only the recent window (bounds run-all)
        queued: set[str] = set()
        if job.pool is not None and resume is None:
            queued, waiting = await self._pools.scheduled_slots(job)
            if waiting and job.onMissed == "run-once":
                return 0, watermark, pinned  # it is the one late run
        count = 0
        nxt = self._compute_next_fire(job, after)
        while (
            nxt is not None
            and nxt <= now
            and (resume is None or nxt < resume.before)
        ):
            if window is not None and _in_pause_window(nxt, window):
                # Jump the cursor to the window's end rather than stepping
                # each excused slot. One microsecond back so a slot landing
                # exactly on `until` (outside the half-open window) is not
                # stepped past. Only one window ever; drop once crossed.
                nxt = self._compute_next_fire(
                    job, window[1] - datetime.timedelta(microseconds=1)
                )
                window = None
                continue
            if nxt.isoformat() in queued:
                nxt = self._compute_next_fire(job, nxt)
                continue
            count += 1
            if job.onMissed == "run-once":
                return 1, watermark, pinned  # missed slots coalesce into one
            # run-all: count each missed occurrence, hard-capped.
            if count >= MAX_CATCHUP_OCCURRENCES:
                logger.warning(
                    "catch-up: %s missed at least %d runs; replaying %d and "
                    "dropping the rest (set startingDeadlineSeconds to bound "
                    "the window, or use onMissed: run-once)",
                    job.name,
                    MAX_CATCHUP_OCCURRENCES,
                    MAX_CATCHUP_OCCURRENCES,
                )
                break
            nxt = self._compute_next_fire(job, nxt)
        return count, watermark, pinned

    async def _last_run_before(
        self, name: str, first: datetime.datetime
    ) -> str | None:
        """The latest end of the runs that began before ``first``.

        Records are in the order in which the runs ended, or nearly so.
        """
        assert self.state_backend is not None

        def before(row: dict[str, Any]) -> bool:
            finished = _parse_iso_utc(row.get("finished_at"))
            if finished is None:
                return False
            # a peer's run can begin before ``first`` and end after it
            began = _parse_iso_utc(row.get("started_at")) or finished
            return began < first

        rows = await asyncio.wait_for(
            self.state_backend.list_records(
                self._run_stream(name),
                newest_first=True,
                strict=True,
                predicate=before,
                max_matches=10,
            ),
            timeout=STATE_OP_TIMEOUT,
        )
        return self._or_retried_run(
            name, max((row["finished_at"] for row in rows), default=None)
        )

    def _or_retried_run(self, name: str, ended: str | None) -> str | None:
        """``ended``, or the later end of the run that a saved retry follows.

        A stop on a slow store can save the retry and lose that run's record.
        """
        return max(
            filter(None, (ended, self._retried_run_end.get(name))),
            default=None,
        )

    def _resume_satisfied(
        self, job: JobConfig, after: datetime.datetime | None
    ) -> bool:
        """An attempt after the gap satisfies run-once, even on failure."""
        started = self._sla_last_start.get(job.name)
        return (
            after is not None
            and job.onMissed == "run-once"
            and started is not None
            and started > after
        )

    async def _catch_up(self, now: datetime.datetime) -> None:
        """Replay (or coalesce) runs missed while down, on start-up.

        Stateful-only (needs a durable watermark); no-op without a
        ``state`` section. Owner-gated and spread over
        catchupJitterSeconds. Resolution is NOT latched while it cannot
        happen yet (backend not started, no positive owner, live pause):
        pending jobs are re-evaluated every CATCHUP_RECHECK_INTERVAL;
        latching would forfeit the owed backfill. Final per-job decisions
        are remembered in _catchup_done. Every evaluation is anchored to
        the instant where the live schedule began: the scheduler kept
        firing statelessly while the backend was down, so a later "now"
        would replay runs that actually ran.
        """
        if self._caught_up:
            return
        if asyncio.get_running_loop().time() < self._catchup_next_retry:
            return
        now = self._catchup_reference = min(
            now, self._catchup_reference or now
        )
        if not self._state_configured:
            wants = [
                j for j in self.cron_jobs.values() if j.onMissed != "skip"
            ]
            if wants:
                logger.warning(
                    "onMissed catch-up is set on %d job(s) but needs a "
                    "`state` backend for the last-run watermark; skipping",
                    len(wants),
                )
            inert = [j for j in self.cron_jobs.values() if j.archiveOutput]
            if inert:
                logger.warning(
                    "archiveOutput is set on %d job(s) but archives nothing "
                    "without a `state` backend",
                    len(inert),
                )
            gated = [
                j for j in self.cron_jobs.values() if j.onlyIfLastSucceeded
            ]
            if gated:
                logger.info(
                    "onlyIfLastSucceeded is set on %d job(s) with no `state` "
                    "backend: the gate works from in-memory history only and "
                    "resets on restart",
                    len(gated),
                )
            self._caught_up = True
            return
        unresolved = False
        if self.state_backend is None:
            # configured but not (yet) running (a bad mount at boot that
            # start_stop_state keeps retrying): keep the whole evaluation
            # pending rather than forfeiting the backfill.
            unresolved = True
        else:
            try:
                unresolved = await self._evaluate_catch_up(now)
            except Exception:  # noqa: BLE001 - defer, never surface: this
                # runs as a detached task, so an escaped exception would be
                # an unretrieved-task warning and a silently dead catch-up.
                logger.exception(
                    "catch-up: unexpected error evaluating; will retry"
                )
                unresolved = True
        if unresolved:
            self._catchup_next_retry = (
                asyncio.get_running_loop().time() + CATCHUP_RECHECK_INTERVAL
            )
        else:
            self._caught_up = True
            self._catchup_done.clear()

    async def _evaluate_catch_up(
        self,
        now: datetime.datetime,
        *,
        only: str | None = None,
        resume: ResumeCatchup | None = None,
    ) -> bool:
        """One catch-up evaluation pass; returns whether jobs stay pending."""
        unresolved = False
        done = self._catchup_done if resume is None else set()
        # the stream listing serves only the retire branch below, and only
        # on the first pass that reaches it: list on demand, once per pass
        listing: list[set[str] | None] = []

        async def pinned_names() -> set[str] | None:
            if not listing:
                listing.append(await self._pinned_catchup_names())
            return listing[0]

        names = list(self.cron_jobs) if only is None else [only]
        for name in names:
            job = self.cron_jobs.get(name)
            if job is None or name in done:
                continue
            running = self._catchup_running.get(name)
            if running is not None and not running.done():
                unresolved = True
                continue
            if (
                job.onMissed == "skip"
                or not job.enabled
                or not isinstance(job.schedule, CronTab)
            ):
                # nothing will ever backfill this job, so a pin it carries
                # (paused at a boot before its config changed) closes
                # here; left open, the first boot after the change is
                # undone would hoist the watermark back to it
                if await self._retire_catchup_pin(
                    name, await pinned_names()
                ) or not self._catchup_pin_deferred(name):
                    done.add(name)
                    self._catchup_pin_failures.pop(name, None)
                else:
                    unresolved = True
                continue
            if self._pause_active(name) is not None:
                # No backfill while paused, but a pause excuses only its
                # own window: defer, never latch, or the pre-pause backlog
                # is forfeited. Pin the pre-pause watermark first: held
                # slots write synthetic "skipped" rows that advance
                # durable_last_run_at through the window, so an open
                # checkpoint fixes the watermark at the last real run
                # (durable_last_completed_at is skip-blind) and survives a
                # manual resume or mid-pause restart. The is-None guard
                # keeps the recheck loop from re-pinning.
                try:
                    if await self._pending_catchup_watermark(name) is None:
                        real = await asyncio.wait_for(
                            self.durable_last_completed_at(
                                name, include_supplied=True
                            ),
                            timeout=STATE_OP_TIMEOUT,
                        )
                        if resume is not None:
                            real = resume.after.isoformat()
                        if real is not None:
                            await self._checkpoint_catchup(name, "open", real)
                except Exception as ex:  # noqa: BLE001 - defer, never latch
                    logger.warning(
                        "catch-up: cannot pin the pre-pause watermark for %s "
                        "(%s); will retry",
                        name,
                        ex,
                    )
                logger.debug(
                    "catch-up: %s is paused; deferring its evaluation until "
                    "the pause lifts",
                    name,
                )
                unresolved = True
                continue
            # Gate before the durable read: no store I/O for a job this
            # node may not run.
            if not self._cluster_allows(job):
                if self._cluster_owner_moved(job):
                    # positive confirmation another node owns it: its
                    # owner sees the same ledger and does the backfill.
                    logger.info(
                        "catch-up: %s is owned by another node; leaving "
                        "any backfill to its owner",
                        name,
                    )
                    done.add(name)
                else:
                    # transient denial (no owner elected yet, no quorum,
                    # conflict): nobody would backfill if we latched now.
                    unresolved = True
                continue
            try:
                count, watermark, pinned = await (
                    self._missed_occurrences(job, now)
                    if resume is None
                    else self._missed_occurrences(job, now, resume=resume)
                )
            except Exception as ex:  # noqa: BLE001 - defer, never crash
                logger.warning(
                    "catch-up: cannot read the %s watermark (%s); will retry",
                    name,
                    ex,
                )
                unresolved = True
                continue
            if count <= 0:
                if await self._close_catchup_pin(
                    name, watermark, pinned
                ) or not self._catchup_pin_deferred(name):
                    done.add(name)
                    self._catchup_pin_failures.pop(name, None)
                else:
                    unresolved = True
                continue
            # Checkpoint the intent BEFORE scheduling: a crash/restart
            # mid-jitter or mid-backfill then resumes from `watermark`
            # instead of losing the owed slots to the advancing ledger.
            await self._checkpoint_catchup(name, "open", watermark)
            offset = self._catchup_offset(name, job.catchupJitterSeconds)
            backfill = (
                self._run_catch_up(job, count, offset, now)
                if resume is None
                else self._run_catch_up(job, count, offset, now, resume=resume)
            )
            task = asyncio.create_task(backfill)
            self._catchup_running[name] = task
            self._catchup_tasks.add(task)
            task.add_done_callback(self._catchup_tasks.discard)
            task.add_done_callback(partial(self._catchup_finished, name))
            done.add(name)
        return unresolved

    def _catchup_finished(self, name: str, task: asyncio.Task) -> None:
        if self._catchup_running.get(name) is task:
            self._catchup_running.pop(name, None)

    async def _run_catch_up(
        self,
        job: JobConfig,
        count: int,
        offset: float,
        now: datetime.datetime,
        *,
        resume: ResumeCatchup | None = None,
    ) -> None:
        """Launch a job's catch-up runs, after its jitter offset.

        Sleeps out the jitter (interruptibly), then REVALIDATES what the
        sleep may have invalidated: reload (the live definition is
        launched), moved ownership (the new owner resumes from the open
        checkpoint), changed owed count. Launches are SERIALIZED so
        Forbid cannot swallow owed runs and run-all cannot stampede.
        Uses maybe_launch_job with with_retries=False: a backfill must
        not arm retries nor capture a live retry ladder armed by a
        concurrent scheduled fire. Each finished run advances the
        watermark; the checkpoint closes when the backfill completes.
        """
        try:
            if offset > 0:
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=offset
                    )
                except TimeoutError:
                    pass  # normal: the jitter elapsed without a shutdown
            if self._stop_event.is_set():
                return
            current = self.cron_jobs.get(job.name)
            if (
                current is None
                or current.onMissed == "skip"
                or not current.enabled
                or not isinstance(current.schedule, CronTab)
            ):
                logger.info(
                    "catch-up: %s was removed or disabled during its jitter "
                    "window; dropping the backfill",
                    job.name,
                )
                return
            job = current  # the live definition, not the boot-time capture
            if not self._cluster_allows(job):
                logger.info(
                    "catch-up: ownership of %s moved during its jitter "
                    "window; leaving the backfill to the new owner",
                    job.name,
                )
                return
            # Recompute against the ORIGINAL pass instant: a fresh `now`
            # would stretch the window over slots the live scheduler
            # already fired during the jitter and replay them.
            try:
                count, watermark, _pinned = await (
                    self._missed_occurrences(job, now)
                    if resume is None
                    else self._missed_occurrences(job, now, resume=resume)
                )
            except Exception as ex:  # noqa: BLE001 - drop, resume on restart
                logger.warning(
                    "catch-up: cannot re-read the %s watermark after its "
                    "jitter (%s); dropping the backfill (the open checkpoint "
                    "resumes it on the next restart)",
                    job.name,
                    ex,
                )
                return
            if count <= 0:
                # someone else (another node, or ordinary runs) already
                # covered it: close the cycle so restarts stop resuming it.
                await self._checkpoint_catchup(job.name, "close", watermark)
                return
            logger.info(
                "catch-up: replaying %d missed run(s) for %s", count, job.name
            )
            # Only Forbid must wait for TOTAL idleness. For Allow/Replace
            # the wait is anti-stampede pacing, so it is bounded; an
            # always-overlapping job would otherwise starve the backfill
            # forever and leave its checkpoint open.
            max_wait: float | None = (
                None
                if job.concurrencyPolicy == "Forbid"
                else CATCHUP_IDLE_WAIT_LIMIT
            )
            for index in range(count):
                if not await self._wait_job_idle(job.name, max_wait=max_wait):
                    return  # shutdown while draining
                # Revalidate EVERY iteration, not just after the jitter: a
                # serialized run-all backfill spans count x run-duration,
                # plenty of time for a reload to remove/disable the job or
                # for ownership to move; launching on after either would
                # run a dead definition or double-run against the new owner
                # (which resumes from the still-open checkpoint).
                live = self.cron_jobs.get(job.name)
                if (
                    live is None
                    or live.onMissed == "skip"
                    or not live.enabled
                    or not isinstance(live.schedule, CronTab)
                ):
                    logger.info(
                        "catch-up: %s was removed or disabled mid-backfill; "
                        "dropping the remaining runs",
                        job.name,
                    )
                    return
                job = live
                if self._resume_satisfied(
                    job, resume.after if resume else self._process_start
                ):
                    break  # an ordinary start satisfied the coalesced run
                if not self._cluster_allows(job):
                    logger.info(
                        "catch-up: ownership of %s moved mid-backfill; "
                        "leaving the remainder to the new owner",
                        job.name,
                    )
                    return
                if self._pause_active(job.name) is not None:
                    # dropping WITHOUT closing the checkpoint: slots owed
                    # from before the pause stay resumable after it expires
                    # (the pause window excuses only its own slots).
                    logger.info(
                        "catch-up: %s was paused mid-backfill; dropping "
                        "the remaining runs",
                        job.name,
                    )
                    return
                if job.pool is not None:
                    entry = await self._pools.enqueue_job(
                        job,
                        with_retries=False,
                        key=self._pools.catchup_key(job, watermark, index),
                        resume=True,
                        catchup_after=resume.after if resume else None,
                    )
                    if not await self._pools.wait_finished(
                        job.pool, entry["id"]
                    ):
                        ticket = self._pools.held.get((job.pool, entry["id"]))
                        if ticket and ticket.running and index == count - 1:
                            # _drain_late_launches closes it
                            self._catchup_closing[job.name] = watermark, None
                        return  # keep the checkpoint open for unfinished work
                else:
                    await (
                        self.maybe_launch_job(job, with_retries=False)
                        if resume is None
                        else self.maybe_launch_job(
                            job, with_retries=False, catchup_after=resume.after
                        )
                    )
            # drain the final launch so its run record lands before the
            # checkpoint closes (a crash in between merely replays: the
            # checkpoint is at-least-once by design).
            runs = self.running_jobs.get(job.name)
            if runs or job.pool is not None:  # else it was refused
                run = runs[-1] if runs and job.pool is None else None
                self._catchup_closing[job.name] = watermark, run
            if not await self._wait_job_idle(job.name, max_wait=max_wait):
                return  # _drain_late_launches closes it
            await self._checkpoint_catchup(job.name, "close", watermark)
            self._catchup_closing.pop(job.name, None)
        except Exception:  # noqa: BLE001 - a backfill must never kill the loop
            logger.exception(
                "catch-up: unexpected error backfilling %s", job.name
            )

    async def _wait_job_idle(
        self, name: str, *, max_wait: float | None = None
    ) -> bool:
        """Wait until no instance of ``name`` is running or about to start
        (backfill pacing).

        Otherwise, Forbid could refuse the backfill's run or a due retry
        (see :meth:`_retry_launch_lock`), and that run would be lost.  Allow
        could start both at once, and under Replace, one could end the other.

        False when shutdown was signalled while waiting; True means "go
        ahead" (idle, or max_wait elapsed for the non-Forbid policies
        where the wait is pacing, not correctness).
        """
        waited = 0.0
        while (
            self._has_unrecorded_instance(name)
            or self._launch_locks[name].locked()
            or self._retry_launch_locks[name].locked()
            or name in self._launching_retries
        ):
            if max_wait is not None and waited >= max_wait:
                return not self._stop_event.is_set()
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=0.5)
            except TimeoutError:
                waited += 0.5
                continue
            return False
        return not self._stop_event.is_set()

    async def _service_catch_up(self, now: datetime.datetime) -> None:
        """Evaluate startup and queued resume windows off the live path."""
        await self._catch_up(now)
        if not self._resume_catchup:
            return
        if not self._state_configured:
            self._resume_catchup.clear()
            return
        loop = asyncio.get_running_loop()
        if loop.time() < self._resume_catchup_next_retry:
            return
        if self.state_backend is not None:
            for name, windows in list(self._resume_catchup.items()):
                if name not in self.cron_jobs:
                    self._resume_catchup.pop(name, None)
                    continue
                # An unresolved startup evaluation still owns this name.
                if not self._caught_up and name not in self._catchup_done:
                    continue
                window = windows[0]
                try:
                    pending = await self._evaluate_catch_up(
                        window.observed, only=name, resume=window
                    )
                except Exception:  # noqa: BLE001 - defer, never lose a gap
                    logger.exception(
                        "catch-up: unexpected error evaluating resume for %s; "
                        "will retry",
                        name,
                    )
                    continue
                if not pending:
                    # A slow evaluation may span another suspend. Remove
                    # only the window evaluated, never a newly queued gap.
                    if windows and windows[0] is window:
                        windows.popleft()
                    if not windows:
                        self._resume_catchup.pop(name, None)
        if self._resume_catchup:
            self._resume_catchup_next_retry = (
                loop.time() + CATCHUP_RECHECK_INTERVAL
            )

    async def _service_slots(self, startup: bool) -> None:
        """Service the jobs due on this pass.

        Reads the clock once, AFTER any slow housekeeping, so a fire the
        reload pushed past is still serviced. The start-up pass seeds
        the next-fire index strictly-future and runs catch-up.
        """
        now = get_now(datetime.UTC)
        if startup:
            self._ensure_seeded(now)
        await self.spawn_jobs(startup, now)
        # Every pass, not just start-up: _catch_up latches itself once
        # resolved but must retry when backend/cluster were not ready at
        # boot. Spawned, not awaited: a slow-but-alive mount must not
        # stall this pass. Tracked so shutdown cancels a straggler.
        if (not self._caught_up or self._resume_catchup) and (
            self._catchup_eval_task is None or self._catchup_eval_task.done()
        ):
            task = asyncio.create_task(self._service_catch_up(now))
            self._catchup_eval_task = task
            self._catchup_tasks.add(task)
            task.add_done_callback(self._catchup_tasks.discard)
        # DAG scheduler: single-flight and self-gated, so a pass with no
        # DAG work due is a couple of cheap in-memory checks.
        self._dag.service()
        self._pools.service()

    async def spawn_jobs(
        self, startup: bool, now: datetime.datetime | None = None
    ) -> None:
        """Launch the jobs due on this pass.

        At start-up only ``@reboot`` jobs are due (CronTab jobs are
        seeded strictly-future). Normal passes pull due jobs from the
        next-fire index, each advanced with bounded catch-up, so a job
        fires at most once per slot. ``now`` may be omitted by a direct
        caller for a fresh read.
        """
        if now is None:
            now = get_now(datetime.UTC)
        self._log_cluster_role()
        if startup:
            await self._spawn_reboot_jobs()
        else:
            await self._spawn_due_jobs(now)
        await self._process_pending_reboots()
        await self._process_paused_reboots()

    async def _spawn_reboot_jobs(self) -> None:
        """Launch ``@reboot`` jobs at start-up, in config order.

        Leader/PreferLeader @reboot jobs under election are deferred
        until an owner is elected (running now would skip forever or run
        on every node); EveryNode is not deferred. A PAUSED @reboot job
        is also deferred rather than handed to the launcher, whose pause
        gate would skip it after the boot marker was already burnt: a
        pause defers the boot run, it does not forfeit it.
        """
        to_launch: list[JobConfig] = []
        for job in self.cron_jobs.values():
            # job_should_run(startup=True) is True only for an enabled @reboot
            # job, so everything below concerns @reboot one-shots.
            if not self.job_should_run(True, job, None):
                continue
            if self._is_deferrable_reboot(job):
                self._pending_reboot_jobs[job.name] = job
                logger.info(
                    "cluster: deferring @reboot job %s until the cluster "
                    "elects an owner",
                    job.name,
                )
                continue
            if self._cluster_allows(job):
                if self._pause_active(job.name) is not None:
                    self._defer_paused_reboot(job.name)
                    continue
                to_launch.append(job)
        # Deferred Leader/PreferLeader jobs never reach here; their dedupe
        # is the cluster's reboot_ran path.
        await self._launch_boot_gated(to_launch)

    async def _launch_boot_gated(self, to_launch: list[JobConfig]) -> None:
        """Launch @reboot jobs behind the state-backed boot dedupe.

        A daemon restart within one OS boot must not re-run boot
        one-shots (standalone / EveryNode); stateless installs launch
        ungated.
        """
        if to_launch and self._state_configured:
            gated = []
            for job in to_launch:
                if await self._reboot_boot_gate(job):
                    gated.append(job)
            to_launch = []
            for job in gated:
                if job.name not in self._restored_retries:
                    to_launch.append(job)
                    continue
                # it can have started, and ended, while the gates waited
                logger.info(
                    "Job %s (@reboot): its retry counts as the boot run",
                    job.name,
                )
        await self._launch_concurrently(to_launch)

    def _defer_paused_reboot(self, name: str) -> None:
        """Hold a paused @reboot job's boot run until the pause lifts."""
        if name in self._paused_reboot_jobs:
            return
        self._paused_reboot_jobs.add(name)
        pause = self._pause_active(name)
        logger.info(
            "Job %s (@reboot) is paused%s; its boot run is deferred, not "
            "lost: no boot marker is recorded, so it runs once the pause "
            "lifts (or after a restart, still once per OS boot)",
            name,
            (
                " until {}".format(pause.until.isoformat())
                if pause is not None
                else ""
            ),
        )

    async def _process_paused_reboots(self) -> None:
        """Run a paused @reboot job's deferred boot run once the pause lifts.

        Called every scheduling pass. The boot marker is written HERE by
        _reboot_boot_gate, so the deferred run stays once per OS boot.
        Retirement mirrors _process_pending_reboots: a transiently absent
        name stays owed; a name reused for a non-@reboot job is dropped.
        """
        if not self._paused_reboot_jobs:
            return
        to_launch: list[JobConfig] = []
        for name in list(self._paused_reboot_jobs):
            job = self.cron_jobs.get(name)
            if job is None:
                continue  # transiently absent -> still owed, re-check later
            if (
                not isinstance(job.schedule, str)
                or job.schedule != "@reboot"
                or not job.enabled
            ):
                self._paused_reboot_jobs.discard(name)
                continue
            if self._pause_active(name) is not None:
                continue
            if not self._cluster_allows(job):
                continue  # ownership moved: keep it owed, as the gated path
            self._paused_reboot_jobs.discard(name)
            logger.info(
                "Job %s (@reboot): its pause lifted; running the boot run "
                "it deferred",
                name,
            )
            to_launch.append(job)
        await self._launch_boot_gated(to_launch)

    async def _spawn_due_jobs(self, now: datetime.datetime) -> None:
        """Launch the jobs whose next fire has arrived, in config order.

        Due jobs come from the next-fire index; each is advanced past its fired
        slot (with bounded catch-up) BEFORE any launch awaits, so the index is
        already current if the launches yield.
        """
        due = self._due_names(now)
        if not due:
            return
        # Build the launch plan in config order via the memoized position
        # index (keeps the pass O(due), not O(all jobs)). A name the index
        # holds but the config no longer does is skipped.
        pos = self._job_pos()
        ordered = [name for name in due if name in pos]
        ordered.sort(key=pos.__getitem__)
        plan: list[tuple[JobConfig, list[datetime.datetime]]] = []
        for name in ordered:
            job = self.cron_jobs[name]
            fires, new_next = self._advance(job, self._next_fire[name], now)
            if new_next is not None:
                self._set_next_fire(name, new_next)
            else:
                # no further occurrence: drop from the index and latch
                # _dead_schedules (what _scheduled_in and
                # _schedule_never_fires consult) so status polls do not
                # re-walk the schedule horizon.
                self._next_fire.pop(name, None)
                if name not in self._dead_schedules:
                    self._dead_schedules.add(name)
                    logger.warning(
                        (
                            "job %r: schedule %r has no remaining runs;"
                            " update the schedule or"
                            " disable the job (status: never_fires)"
                        ),
                        name,
                        schedule_str(job),
                    )
            plan.append((job, fires))
        await self._launch_plan(plan)

    async def _launch_plan(
        self, plan: list[tuple[JobConfig, list[datetime.datetime]]]
    ) -> None:
        """Launch a due-job plan.

        One round per catch-up depth: within a round due jobs launch
        concurrently in config order; a single job's own catch-up replays
        run in successive rounds so its concurrencyPolicy still applies
        between them.
        """
        rounds = max((len(fires) for _, fires in plan), default=0)
        for r in range(rounds):
            to_launch: list[JobConfig] = []
            for job, fires in plan:
                if r >= len(fires):
                    continue
                # record the slot this fire is for (status/introspection),
                # recorded whether or not this node runs it.
                self._last_run_slot[job.name] = fires[r]
                if self._cluster_allows(job):
                    # lateAfter reference, recorded INSIDE the ownership
                    # gate: only the node that would run the slot owes it
                    # (a follower recording slots would page a false
                    # breach on failover). A pause-skipped slot is excused.
                    if self._pause_active(job.name) is None:
                        self._sla_due[job.name] = fires[r]
                    to_launch.append(job)
            await self._launch_concurrently(to_launch)

    async def _launch_concurrently(self, to_launch: list[JobConfig]) -> None:
        """Launch every job in ``to_launch`` concurrently, in config order.

        Gathering collapses N spawns to about one spawn-time; launches
        are independent (each touches only its own name's entries).
        """
        if len(to_launch) == 1:
            await self.launch_scheduled_job(to_launch[0])
        elif to_launch:
            await asyncio.gather(
                *(self.launch_scheduled_job(job) for job in to_launch)
            )

    def _is_deferrable_reboot(self, job: JobConfig) -> bool:
        """Whether ``job`` is an @reboot job whose start must wait for the
        cluster to elect an owner (a ``Leader``/``PreferLeader`` job under
        ``electLeader``)."""
        return (
            self._elect_leader_configured
            and isinstance(job.schedule, str)
            and job.schedule == "@reboot"
            and job.clusterPolicy in ("Leader", "PreferLeader")
        )

    def _same_boot(self, rec: dict[str, Any]) -> bool:
        """Whether a boot-marker record was written during THIS OS boot.

        Prefers the exact per-boot UUID (Linux); falls back to comparing
        derived boot times within :data:`BOOT_TIME_TOLERANCE` (the
        derivation rides the wall clock, so NTP steps shift it slightly).
        ``False`` when neither side can be identified: an unprovable "same
        boot" must run the job (today's behavior) rather than eat it.
        """
        boot_id = platform.os_boot_id()
        rec_id = rec.get("bootId")
        if boot_id is not None and isinstance(rec_id, str) and rec_id:
            return rec_id == boot_id
        boot_time = platform.os_boot_time()
        rec_time = rec.get("bootTime")
        if boot_time is not None and isinstance(rec_time, (int, float)):
            return abs(float(rec_time) - boot_time) <= BOOT_TIME_TOLERANCE
        return False

    async def _reboot_marker_covers(self, job: JobConfig) -> bool:
        """Whether the durable marker shows ``job``'s boot run already
        happened on THIS host during THIS OS boot, for THIS job definition.

        Raises whatever the store read raises (bounded); callers map that
        to their own policy.  A marker for a different definition (digest)
        answers ``False``: a redefined @reboot job runs again, mirroring
        the cluster reboot_ran path's job-set scoping.
        """
        backend = self.state_backend
        if backend is None:
            return False
        recs = await asyncio.wait_for(
            backend.list_records(
                self._reboot_stream(job.name),
                limit=REBOOT_STREAM_KEEP,
                newest_first=True,
            ),
            timeout=STATE_OP_TIMEOUT,
        )
        for rec in recs:
            if rec.get("host") != self._state_host:
                continue
            # newest marker from this host decides; older ones are moot.
            if rec.get("jobDigest") != job_digest_cached(job):
                return False
            return self._same_boot(rec)
        return False

    def _boot_survivor_running(self, name: str) -> int | None:
        """The still-live pid of a previous daemon's run of ``name``.

        Re-validates the reconciliation's finding at consult time: the
        pid must still exist AND still carry the start time captured when
        it was recorded, so a pid the OS recycled (this consult can come
        long after boot, such as when a pause lifts or a deferred launch
        runs) never counts. Where only the process group was left, that
        group must still run. A dead or recycled survivor is forgotten,
        leaving the caller's own dedupe to decide as if it had never
        survived.
        """
        survivor = self._boot_survivors.get(name)
        if survivor is None:
            return None
        pid, started = survivor
        if platform.pid_alive(pid):
            if started is None or platform.process_start_time(pid) == started:
                return pid
        elif started == 0.0 and platform.process_group_exists(pid):
            return pid
        self._boot_survivors.pop(name, None)
        return None

    def _survivor_holds_boot_run(self, name: str) -> bool:
        """Whether a surviving run makes launching ``name`` a double.

        True skips the launch: the survivor stays this boot's only copy,
        whatever the boot marker says (the marker can be absent while
        the process is plainly there when the boot instant was
        unknowable). The skip leaves the marker stream as it was: if the
        survivor dies and a later daemon start finds neither marker nor
        survivor, re-running errs the documented at-least-once way.
        """
        survivor = self._boot_survivor_running(name)
        if survivor is None:
            return False
        logger.info(
            "Job %s (@reboot): a previous daemon's run (pid %d) is still "
            "running; it counts as the boot run and the launch is skipped",
            name,
            survivor,
        )
        return True

    async def _reboot_boot_gate(self, job: JobConfig) -> bool:
        """Record-then-run boot dedupe for a non-deferred @reboot job.

        True -> launch, with the marker recorded FIRST so a crash between
        record and spawn errs toward not re-running (at-most-once).
        False -> skip: the marker proves this boot ran, or the store is
        unavailable under fail-closed. The default degrade policy runs
        the job on store trouble (at-least-once). A store TIMEOUT latches
        _reboot_gate_sick so the remaining @reboot jobs apply the policy
        without serially stalling on a hung mount.
        """
        if self._survivor_holds_boot_run(job.name):
            return False
        backend = self.state_backend
        fail_closed = self._state_on_unavailable == "fail-closed"
        if backend is None or self._reboot_gate_sick:
            if fail_closed:
                logger.warning(
                    "Job %s (@reboot) skipped: the state store is "
                    "unavailable and onStoreUnavailable is fail-closed",
                    job.name,
                )
                return False
            if self._reboot_gate_sick:
                logger.warning(
                    "state: store unhealthy; running @reboot job %s "
                    "without boot-marker dedupe",
                    job.name,
                )
            return True
        try:
            covered = await self._reboot_marker_covers(job)
        except Exception as ex:  # noqa: BLE001 - policy decides below
            if isinstance(ex, TimeoutError):
                self._reboot_gate_sick = True
            if fail_closed:
                logger.warning(
                    "Job %s (@reboot) skipped: cannot read its boot marker "
                    "(%s) and onStoreUnavailable is fail-closed",
                    job.name,
                    ex,
                )
                return False
            logger.warning(
                "state: cannot read the @reboot marker for %s (%s); "
                "running it (may repeat a boot run)",
                job.name,
                ex,
            )
            covered = False
        if covered:
            logger.info(
                "Job %s (@reboot) already ran during this OS boot; "
                "skipping (state-backed dedupe)",
                job.name,
            )
            return False
        record = {
            "host": self._state_host,
            "bootId": platform.os_boot_id(),
            "bootTime": platform.os_boot_time(),
            "jobDigest": job_digest_cached(job),
            "at": get_now(datetime.UTC).isoformat(),
        }
        stream = self._reboot_stream(job.name)
        try:
            # prune_keep rides the append's worker call, applied only
            # after the append LANDED, so a prune failure can never
            # re-decide the launch.
            await asyncio.wait_for(
                backend.append_record(
                    stream, record, prune_keep=REBOOT_STREAM_KEEP
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - policy decides below
            self.metrics.state_write_dropped("reboot-marker")
            if isinstance(ex, TimeoutError):
                self._reboot_gate_sick = True
                if fail_closed:
                    # A timed-out append is NOT a failed append: the
                    # worker thread can still land the marker later, and
                    # skipping now would lose the boot run for this whole
                    # boot. Re-check once: marker visible -> launch;
                    # still absent -> skip under the policy.
                    try:
                        if await self._reboot_marker_covers(job):
                            return True
                    except Exception:  # noqa: BLE001 - stays unknown
                        pass
            if fail_closed:
                logger.warning(
                    "Job %s (@reboot) skipped: cannot record its boot "
                    "marker (%s) and onStoreUnavailable is fail-closed "
                    "(if the write lands late, this boot's run is lost)",
                    job.name,
                    ex,
                )
                return False
            logger.warning(
                "state: cannot record the @reboot marker for %s (%s); "
                "running it anyway (may re-run after a daemon restart)",
                job.name,
                ex,
            )
            return True
        # the marker landed: the boot run is committed to happen.
        return True

    async def _process_pending_reboots(self) -> None:
        """Run each deferred @reboot job once the cluster has elected an owner.

        A pending job retires when this node runs it as the elected owner,
        when reboot_ran gossip positively confirms it ran elsewhere, when a
        manual start runs it, or when the job is disabled or its name is
        reused for a job that is not a deferrable @reboot. Never dropped
        because another node merely LOOKS like the owner (never-lose). A
        name transiently absent from cron_jobs stays pending; the launch is
        gated on presence and on still being a deferrable @reboot, and
        always runs the CURRENT cron_jobs[name].
        A PAUSED job keeps its entry untouched on every branch: a pause
        defers the boot run, so neither the mark_reboot_ran token nor the
        entry is spent on a run the pause gate would skip.
        """
        if not self._pending_reboot_jobs:
            return
        if not self._elect_leader_configured:
            await self._process_pending_reboots_unelected()
            return
        mgr = self.cluster_manager
        if mgr is None:
            await self._process_pending_reboots_no_manager()
            return
        for name in list(self._pending_reboot_jobs):
            if name not in self._pending_reboot_jobs:
                # a manual start retired it during an earlier await
                continue
            if name not in self.cron_jobs:
                # transiently absent mid-reload: keep pending (never-lose);
                # the launch below is gated on presence, so a genuinely
                # removed job never runs.
                continue
            job = self.cron_jobs[name]
            if not self._is_deferrable_reboot(job) or not job.enabled:
                # reused for a non-deferrable job, or disabled: retire the
                # stale entry without running it.
                self._pending_reboot_jobs.pop(name, None)
                continue
            try:
                already_ran = mgr.reboot_ran(name)
            except Exception:
                # A backend read must not escape: this runs OUTSIDE run()'s
                # try/except, so a raise would kill the scheduler. Treat as
                # "not known to have run", keep pending (never-lose).
                logger.exception(
                    "cluster: error checking whether @reboot job %s already "
                    "ran; keeping it pending",
                    name,
                )
                continue
            if already_ran:
                # positive confirmation -> retire without re-running.
                if self._pending_reboot_jobs.pop(name, None) is not None:
                    logger.info(
                        "cluster: deferred @reboot job %s already ran in the "
                        "cluster; standing down here",
                        name,
                    )
                continue
            if self._pause_active(name) is not None:
                # a pause DEFERS the boot run: keep pending; do not burn
                # the once-per-boot token on a run the pause gate skips.
                continue
            # Gate on the SAME boolean owner check as a scheduled job
            # (_cluster_allows), not a name comparison: leader_name()
            # reports a display identity that may differ from node_name,
            # so comparing names could make the holder fail to recognize
            # itself and never run the one-shot on any node.
            if self._cluster_allows(job):
                if self._pending_reboot_jobs.pop(name, None) is None:
                    continue
                if self._survivor_holds_boot_run(name):
                    # the surviving run IS the boot run: record it as ran
                    # so the cluster stands down, and skip the relaunch.
                    await mgr.mark_reboot_ran(name)
                    continue
                logger.info(
                    "cluster: running deferred @reboot job %s (this node is "
                    "the elected owner)",
                    name,
                )
                # Record intent-to-run BEFORE spawning: worst case is a
                # recorded-but-not-run one-shot (at-most-once preserved),
                # not a double-run after failover.
                await mgr.mark_reboot_ran(name)
                await self.launch_scheduled_job(job)
            # else: another node owns it or the cluster has not converged
            # -> keep pending. Never drop a one-shot on another node's
            # behalf.

    async def _process_pending_reboots_unelected(self) -> None:
        """The no-election arm of :meth:`_process_pending_reboots`.

        Election removed on reload: gating is gone, so run the CURRENT
        job for any present name still defining an @reboot one-shot;
        absent names stay pending (never-lose), reused names retire
        without running.
        """
        for name in list(self._pending_reboot_jobs):
            if name not in self._pending_reboot_jobs:
                continue
            job = self.cron_jobs.get(name)
            if job is None:
                continue  # transiently absent -> keep pending, re-check
            if self._pause_active(name) is not None:
                # a pause DEFERS the boot run: keep it pending rather
                # than retiring it unrun, and re-check next wakeup.
                continue
            if self._pending_reboot_jobs.pop(name, None) is None:
                continue
            # a disabled job retires without running, mirroring
            # job_should_run; enabled is checked last so a name reused
            # for a non-@reboot job short-circuits on the schedule
            # check.
            if (
                isinstance(job.schedule, str)
                and job.schedule == "@reboot"
                and job.enabled
            ):
                if self._survivor_holds_boot_run(name):
                    continue
                await self.launch_scheduled_job(job)

    async def _process_pending_reboots_no_manager(self) -> None:
        """The election-wanted-but-no-manager arm of
        :meth:`_process_pending_reboots`.

        Leader one-shots stay fail-closed (pending). PreferLeader is
        NEVER-SKIP: it must run even with the store unreachable
        (accepting a possible double-run), the same asymmetry
        _cluster_allows applies to scheduled PreferLeader jobs in this
        mgr-is-None case.
        """
        for name in list(self._pending_reboot_jobs):
            if name not in self._pending_reboot_jobs:
                continue
            if name not in self.cron_jobs:
                continue  # transiently absent -> keep pending (never-lose)
            job = self.cron_jobs[name]
            if not self._is_deferrable_reboot(job) or not job.enabled:
                # reused or disabled -> retire without running.
                self._pending_reboot_jobs.pop(name, None)
                continue
            if self._pause_active(name) is not None:
                continue  # deferred by the pause; still owed
            if job.clusterPolicy == "PreferLeader":
                if self._pending_reboot_jobs.pop(name, None) is None:
                    continue
                if self._survivor_holds_boot_run(name):
                    continue
                logger.info(
                    "cluster: running deferred @reboot PreferLeader job "
                    "%s (no leadership manager; never-skip semantics)",
                    name,
                )
                await self.launch_scheduled_job(job)
            # Leader one-shots: keep pending, fail closed, re-check next
            # wakeup once a manager is available.

    def _runs_on_one_node(self, job: JobConfig) -> bool:
        """Whether the nodes elect one that runs ``job`` for all of them."""
        return (
            self._elect_leader_configured and job.clusterPolicy != "EveryNode"
        )

    def _cluster_allows(self, job: JobConfig) -> bool:
        """Whether this node may run *scheduled* ``job`` this cycle.

        Always true without electLeader. EveryNode runs everywhere;
        Leader runs only on the quorum-gated elected owner (at-most-once,
        skips without quorum); PreferLeader runs on the reachable
        agreeing owner ignoring quorum (never skips, may double-run
        across a partition). Under distribution: spread the owner is
        per-job rendezvous-hashed. With no manager running, Leader fails
        CLOSED and PreferLeader runs anyway. Manual triggers are
        deliberately NOT gated; retries re-check this gate in
        schedule_retry_job (see _cluster_owner_moved). A detected
        conflict (has_conflict: duplicate nodeName, differing N, or
        differing coordination policy) also fails Leader closed;
        PreferLeader keeps running.
        """
        if not self._elect_leader_configured:
            return True
        if job.clusterPolicy == "EveryNode":
            return True
        mgr = self.cluster_manager
        if mgr is None:
            # Election is configured but no manager is running (it failed to
            # start, or a reload tore the old one down and the rebuild raised).
            # That is precisely the "store/quorum unreachable" condition, so
            # honor each policy's contract: Leader fails CLOSED
            # (at-most-once), but PreferLeader is never-skip; it must run
            # anyway (accepting a possible double-run) rather than be silently
            # skipped on every replica, which for a fleet-wide start failure
            # would drop the job to at-most-ZERO, defeating the whole point of
            # PreferLeader.
            return bool(job.clusterPolicy == "PreferLeader")
        try:
            if mgr.distribution == "spread":
                if job.clusterPolicy == "PreferLeader":
                    return mgr.is_available_job_owner(job.name)
                if mgr.has_conflict():
                    return False  # "Leader": fail closed on duplicate nodeName
                return mgr.is_job_owner(job.name)  # "Leader"
            if job.clusterPolicy == "PreferLeader":
                return mgr.is_available_leader()
            if mgr.has_conflict():
                return False  # "Leader": fail closed on a duplicate nodeName
            return mgr.is_leader()  # "Leader"
        except Exception:
            # A backend read should never raise, but a bug in one (a bad gossip
            # payload reaching election, a KeyError in rendezvous hashing) must
            # not escape: spawn_jobs runs OUTSIDE the run loop's try/except, so
            # an exception here would kill the whole scheduler, including the
            # EveryNode jobs meant to survive a broken manager. Fail closed
            # (skip this leader-gated job) and keep scheduling.
            logger.exception(
                "cluster: error evaluating the leader gate for job %s; "
                "failing closed (skipping it this cycle)",
                job.name,
            )
            return False

    def _log_cluster_role(self) -> None:
        """Log this node's run-eligibility transitions (once per change).

        Quorum membership is logged in both modes, so any node, leader or
        follower, records losing (and regaining) quorum, the gate that
        decides whether the cluster can run leader-gated work at all.
        Single-leader mode additionally logs this node acquiring or losing the
        one scheduled-job leadership.
        """
        if not self._elect_leader_configured:
            return
        # Runs OUTSIDE run()'s try/except, so a backend-read exception
        # here would kill the scheduler. It only logs, so swallow errors
        # and keep scheduling.
        try:
            self._emit_cluster_role_logs()
        except Exception:
            logger.exception(
                "cluster: error while logging cluster role; continuing"
            )

    def _emit_cluster_role_logs(self) -> None:
        mgr = self.cluster_manager
        if mgr is not None:
            # Duplicate nodeName pauses Leader jobs cluster-wide; log the
            # edge (and recovery) once per transition.
            conflict = mgr.conflict_names()
            if bool(conflict) != self._was_conflict:
                if conflict:
                    logger.error(
                        "cluster: duplicate nodeName detected (%s) -- Leader "
                        "jobs will stand down until every node has a unique "
                        "cluster.nodeName",
                        ", ".join(conflict),
                    )
                else:
                    logger.info(
                        "cluster: nodeName conflict resolved; Leader jobs may "
                        "run again"
                    )
                self._was_conflict = bool(conflict)
            # A cluster-size disagreement breaks the quorum proof the same
            # way; log it just as loudly.
            size_conflict = mgr.conflicting_sizes()
            if bool(size_conflict) != self._was_size_conflict:
                if size_conflict:
                    logger.error(
                        "cluster: cluster-size disagreement -- reachable "
                        "peers declare %s but we declare %d; Leader jobs will "
                        "stand down until every reachable peer's "
                        "cluster.peers agrees on the member set (a node "
                        "leaving the cluster counts until it is stopped or "
                        "removed from every peer list)",
                        ", ".join(str(s) for s in size_conflict),
                        mgr.cluster_size(),
                    )
                else:
                    logger.info(
                        "cluster: cluster-size disagreement resolved; Leader "
                        "jobs may run again"
                    )
                self._was_size_conflict = bool(size_conflict)
            # A coordination-policy divergence also fails the Leader gate
            # closed but would otherwise leave nothing in the log; surface
            # it just as loudly, once per change.
            policy_conflict = mgr.conflicting_policies()
            if bool(policy_conflict) != self._was_policy_conflict:
                if policy_conflict:
                    logger.error(
                        "cluster: coordination-policy divergence -- reachable "
                        "peers declare %s; Leader jobs will stand down until "
                        "every node's cluster.distribution and "
                        "cluster.electLeader agree",
                        "; ".join(policy_conflict),
                    )
                else:
                    logger.info(
                        "cluster: coordination-policy divergence resolved; "
                        "Leader jobs may run again"
                    )
                self._was_policy_conflict = bool(policy_conflict)
        # Quorum membership is logged on EVERY node: without this a
        # follower logs nothing on quorum loss (only the ex-leader's
        # is_leader() flips in single-leader mode).
        spread = mgr is not None and mgr.distribution == "spread"
        quorate = mgr is not None and mgr.is_quorate()
        if quorate != self._was_quorate:
            self.metrics.cluster_quorum_transition()
            if spread and quorate:
                logger.info(
                    "cluster: this node joined quorum; "
                    "per-job ownership active"
                )
            elif spread:
                logger.info(
                    "cluster: this node left quorum; per-job ownership "
                    "suspended"
                )
            elif quorate:
                logger.info("cluster: this node joined quorum")
            else:
                logger.info(
                    "cluster: this node left quorum; no majority reachable, "
                    "so Leader jobs cannot run until one is"
                )
            if not quorate and self._notify_config is not None:
                # quorum loss is alert-worthy (regain is logged, not
                # paged). Guarded so an unconfigured daemon builds no
                # payload.
                node = self._node_name()
                self._dispatch_notify(
                    "quorum_loss",
                    success=False,
                    name=node,
                    subject="node {} left quorum".format(node),
                    message=(
                        "No majority reachable; Leader jobs cannot run on "
                        "this node until quorum is restored."
                    ),
                    quorate=False,
                )
            self._was_quorate = quorate
        if spread:
            return  # no single leader in spread mode
        leader = mgr is not None and mgr.is_leader()
        if leader != self._was_leader:
            self.metrics.cluster_leader_transition()
            logger.info(
                "cluster: this node %s scheduled-job leadership",
                "acquired" if leader else "lost",
            )
            # Guarded so an unconfigured daemon builds no payload.
            if self._notify_config is not None:
                node = self._node_name()
                self._dispatch_notify(
                    "leader_change",
                    success=False,
                    name=node,
                    subject="node {} {} scheduled-job leadership".format(
                        node, "acquired" if leader else "lost"
                    ),
                    message=(
                        "This node is now the scheduled-job leader."
                        if leader
                        else "This node is no longer the scheduled-job leader."
                    ),
                    role="leader" if leader else "follower",
                    is_leader=leader,
                    leader=mgr.leader_name() if mgr is not None else None,
                )
            self._was_leader = leader

    @staticmethod
    def job_should_run(
        startup: bool,
        job: JobConfig,
        slot: datetime.datetime | None = None,
    ) -> bool:
        if not job.enabled:
            logger.debug(
                "Job %s (%s) is disabled in the config",
                job.name,
                job.schedule_unparsed,
            )
            return False
        if startup:
            if isinstance(job.schedule, str) and job.schedule == "@reboot":
                logger.debug(
                    "Job %s (%s) is scheduled for startup (@reboot)",
                    job.name,
                    job.schedule_unparsed,
                )
                return True
            else:
                return False
        if isinstance(job.schedule, CronTab):
            crontab: CronTab = job.schedule
            # schedule_slot truncates to the job's resolution. `slot` is
            # the pass instant precomputed by spawn_jobs (due-test and
            # de-dup key are the same read); None means a fresh read.
            if slot is None:
                slot = schedule_slot(job)
            if crontab.test(slot):
                logger.debug(
                    "Job %s (%s) is scheduled for now",
                    job.name,
                    job.schedule_unparsed,
                )
                return True
            else:
                logger.debug(
                    "Job %s (%s) not scheduled for now",
                    job.name,
                    job.schedule_unparsed,
                )
                return False
        else:
            return False

    async def launch_scheduled_job(self, job: JobConfig) -> None:
        # The pause gate for scheduled fires (manual start and catch-up
        # use maybe_launch_job directly). The synthetic "skipped" ledger
        # row keeps the catch-up watermark advancing across the pause; it
        # carries no ranAt and never enters _last_completed_at, so the
        # retry ladder's superseded-by-run guards cannot mistake a held
        # slot for a run.
        #
        # @reboot jobs are EXEMPT: they only arrive here from the
        # pause-aware reboot callers, which already spent the
        # once-per-boot token across an await. Skipping on a pause that
        # lands in that window would FORFEIT the boot run instead of
        # deferring it. Safe because no scheduled fire can arrive here
        # for an @reboot job.
        pause = self._pause_active(job.name)
        is_reboot = isinstance(job.schedule, str) and job.schedule == "@reboot"
        if pause is not None and not is_reboot:
            logger.info(
                "Job %s skipped: paused until %s%s",
                job.name,
                pause.until.isoformat(),
                " ({})".format(pause.note) if pause.note else "",
            )
            output = JobOutputStream()
            output.closed = True
            self._record_run(
                job.name,
                JobRunInfo(
                    outcome="skipped",
                    exit_code=None,
                    started_at=None,
                    finished_at=get_now(datetime.UTC),
                    fail_reason=None,
                    output=output,
                    skip_reason="paused",
                ),
            )
            return
        if not await self._depends_on_past_ok(job):
            logger.info(
                "Job %s skipped: onlyIfLastSucceeded and its last run is "
                "not recorded as a success",
                job.name,
            )
            return
        if job.pool is None:
            # The launch starts the fire's retry sequence under the launch
            # lock, once the fire is past the Forbid drop.  It tells the
            # fire by its task, because stand-ins for maybe_launch_job
            # take the job alone.
            fire = asyncio.current_task()
            self._fire_tasks.add(fire)
            try:
                await self.maybe_launch_job(job)
            finally:
                self._fire_tasks.discard(fire)
            return
        ladder = None
        if not self._supervised(job):
            await self._begin_retry_sequence(job)
        elif job.name in self.retry_state:
            return  # its queue entry or its saved retry is the boot run
        else:
            ladder = self.retry_state[job.name] = self._ladder_at(job, 0)
        try:
            await self.maybe_launch_job(job)
        except (PoolError, *POOL_UNAVAILABLE) as ex:
            logger.warning(
                "Job %s could not enter pool %s: %s", job.name, job.pool, ex
            )
            # The boot marker keeps the next start from running the job.
            if ladder and self.retry_state.get(job.name) is ladder:
                await self._arm_next_retry(job.name, ladder)

    async def _begin_retry_sequence(
        self, job: JobConfig
    ) -> JobRetryState | None:
        """End the job's retry sequence and install a scheduled fire's
        ladder.

        Returns the ladder, or ``None`` for a job that allows no retry.

        Ending a pooled job's sequence awaits writes to the pool, and the
        admission of an earlier fire can install that fire's ladder
        meanwhile.  The fire ends that ladder too, as it ends one that a
        run carries when the fire arrives.
        """
        while True:
            await self.cancel_job_retries(job.name)
            if job.name not in self.retry_state:
                break
        retry = job.onFailure["retry"]
        logger.debug("Job %s retry config: %s", job.name, retry)
        if not retry["maximumRetries"]:
            return None
        ladder = JobRetryState(
            retry["initialDelay"],
            retry["backoffMultiplier"],
            retry["maximumDelay"],
        )
        self.retry_state[job.name] = ladder
        return ladder

    async def maybe_launch_job(
        self,
        job: JobConfig,
        *,
        with_retries: bool = True,
        pool_ticket: Ticket | None = None,
        catchup_after: datetime.datetime | None = None,
        params: dict[str, Any] | None = None,
        refusals: "list[tuple[int, str]] | None" = None,
        triggered_by: str | None = None,
    ) -> bool | None:
        """Accept a job into its pool queue or launch it immediately.

        Return True when accepted or launched. Concurrency rules apply at
        launch under a per-job lock. with_retries=False keeps catch-up
        work independent of the job's retry ladder. The launch that
        :meth:`launch_scheduled_job` makes for a job with no pool starts
        the fire's retry sequence, unless Forbid drops the fire. ``params``
        carries the run parameter values a manual start supplied, already
        checked; a launch without them uses the job's defaults (see
        _launch_params). ``triggered_by`` is the label of the token that
        supplied them, for the run's record.

        Any other return means that nothing started. False covers a
        launch that the job's Replace pursuit holds until another node
        yields the cluster slot, and None means that a fail-closed claim
        of that slot got no answer from the state store (see
        _claim_cluster_slot).

        ``refusals`` collects ``(HTTP status, reason)`` for a launch that
        concurrencyPolicy or the cluster slot holds back; see
        :meth:`start_job`.
        """
        if job.pool is not None and pool_ticket is None:
            await self._pools.enqueue_job(
                job,
                with_retries=with_retries,
                catchup_after=catchup_after,
                params=params,
                triggered_by=triggered_by,
            )
            return True
        # A launch that carries supplied values takes the job's retry lock
        # before the launch lock, so it stays out of a due retry's launch
        # (see _retry_launch_lock). A pool admission carries them in its
        # ticket. It takes the lock under every policy and pool, because a
        # reload can change either between the retry's snapshot of the job
        # and this one.
        supplied = params is not None or (
            pool_ticket is not None
            and isinstance(pool_ticket.payload.get("params"), dict)
        )
        retry_lock: contextlib.AbstractAsyncContextManager[None] = (
            self._retry_launch_locks[job.name]
            if supplied
            else contextlib.nullcontext()
        )
        async with retry_lock, self._launch_locks[job.name]:
            if pool_ticket is not None:
                catchup_after = _parse_iso_utc(
                    pool_ticket.payload.get("catchupAfter")
                )
            # Recheck under the launch lock: a normal spawn may have held
            # it when the backfill last checked. Pool admission can wait
            # much longer still, so carry the same guard in its receipt.
            if self._resume_satisfied(job, catchup_after):
                if pool_ticket is not None:
                    await self._pools.finish(
                        pool_ticket, "cancelled", "resume covered by a run"
                    )
                    return True  # receipt resolved; do not requeue it
                return False
            return await self._launch_job_locked(
                job,
                with_retries,
                pool_ticket,
                params,
                asyncio.current_task() in self._fire_tasks,
                refusals,
                triggered_by,
            )

    @staticmethod
    def _launch_params(
        job: JobConfig,
        pool_ticket: Ticket | None,
        params: dict[str, Any] | None,
    ) -> tuple[dict[str, Any] | None, bool]:
        """The parameter values one launch of ``job`` runs with, and
        whether a manual start supplied them.

        ``None`` for a job that declares no parameters. The values a manual
        start supplied arrive as ``params``, or in the pool entry that
        carried them through the queue. Every other launch (a scheduled
        fire, a catch-up run, a retry) takes the defaults of the current
        declaration.
        """
        declared = getattr(job, "params", ())
        if not declared:
            return None, False
        if pool_ticket is not None:
            queued = pool_ticket.payload.get("params")
            if isinstance(queued, dict):
                params = queued
        if params is not None:
            return params, True
        defaults = run_params.resolve(
            declared, {}, "job {!r}".format(job.name)
        )
        return defaults, False

    @staticmethod
    def _launch_label(
        pool_ticket: Ticket | None, supplied: bool, triggered_by: str | None
    ) -> str | None:
        """The ``triggeredBy`` label one launch records: that of the token
        whose manual start supplied the launch's values.

        ``None`` for a launch that takes the defaults. A pooled launch
        reads the label from the entry that carried the values through the
        queue.
        """
        if not supplied:
            return None
        if pool_ticket is not None:
            return _triggered_by(pool_ticket.payload)
        return triggered_by

    def _take_retry_ladder(
        self, name: str
    ) -> tuple[JobRetryState | None, JobRetryState | None]:
        """The job's retry ladder, for a launch that will carry it.

        Taking it up clears ``unclaimed``, which a dropped fire sets.  The
        second value is the ladder if the launch found it unclaimed, for
        :meth:`_hand_back_retry_ladder`, and ``None`` otherwise.
        """
        state = self.retry_state.get(name)
        if state is None or not state.unclaimed:
            return state, None
        state.unclaimed = False
        return state, state

    def _end_refused_run(self, name: str) -> None:
        """End the retry of a boot run that the pool only seemed to refuse.

        The process starts now, so neither the retry's timer nor its saved
        record may start it again.
        """
        state = self.retry_state.get(name)
        if state is None or not state.count or state.pool_retry is not None:
            return
        state.cancelled = True
        if state.task is not None:
            state.task.cancel()
        self._persist_retry_settled(name, "launched", state.count)

    @staticmethod
    def _hand_back_retry_ladder(reclaimed: JobRetryState | None) -> None:
        """Mark a fire's ladder unclaimed: the cluster slot dropped the
        fire, or a launch took the ladder up and registered no run."""
        if reclaimed is not None:
            reclaimed.unclaimed = True

    @staticmethod
    async def _cancel_for_replacement(live: list[RunningJob]) -> None:
        """Cancel the instances that a Replace launch found live."""
        # ``live`` is a SNAPSHOT: the reaper concurrently remove()s from
        # running_jobs, and shrinking that list mid-iteration would skip
        # an instance, leaving it running beside the replacement.
        for running_job in live:
            if running_job.ended:
                # ended while an earlier instance was canceled
                continue
            # mark before canceling so the reaper treats the forced
            # termination as a replacement, not a job failure.
            running_job.replaced = True
            await running_job.cancel()

    async def _launch_job_locked(
        self,
        job: JobConfig,
        with_retries: bool,
        pool_ticket: Ticket | None = None,
        params: dict[str, Any] | None = None,
        scheduled_fire: bool = False,
        refusals: "list[tuple[int, str]] | None" = None,
        triggered_by: str | None = None,
    ) -> bool | None:
        """The body of :meth:`maybe_launch_job`, under its per-job lock."""
        retry_current = True
        if pool_ticket is not None:
            retry_current = await self._pools.retry_current(
                pool_ticket.payload.get("retryGuard")
            ) and not pool_ticket.payload.get("retryCancelled", False)
            saved = pool_ticket.payload.get("retry")
            if saved and saved["count"] > 0 and not retry_current:
                await self._pools.finish(
                    pool_ticket, "cancelled", "retry superseded"
                )
                return False
        values, supplied = self._launch_params(job, pool_ticket, params)
        triggered_by = self._launch_label(pool_ticket, supplied, triggered_by)
        # the launch that waits in the job's Replace pursuit, read before
        # the pursuit can take it. This launch takes its place by starting,
        # or when the claim parks this one there (see
        # _end_replaced_retries).
        waiting = self._slot_pursuit_launch.get(job.name)
        live = self._live_instances(job.name)
        if live:
            # an overlap that the default Allow permits is routine
            logger.log(
                logging.INFO
                if job.concurrencyPolicy == "Allow"
                else logging.WARNING,
                "Job %s: still running and concurrencyPolicy is %s",
                job.name,
                job.concurrencyPolicy,
            )
            if job.concurrencyPolicy == "Forbid":
                # the slot is deliberately DROPPED, not late (an overrun
                # is maxRuntime's to report). Pop the due slot so the
                # stale due cannot latch lateAfter in the window between
                # the run finishing and the next slot launching; mirrors
                # the cluster-slot path's _sla_peer_owns_slot excuse.
                self._sla_due.pop(job.name, None)
                _refuse(
                    refusals,
                    409,
                    "job {!r} is still running and its concurrencyPolicy "
                    "is Forbid".format(job.name),
                )
                return False
        fire_ladder: JobRetryState | None = None
        if scheduled_fire:
            # Past the Forbid drop, which leaves the run in flight its
            # ladder and any retry that it has armed.
            fire_ladder = await self._begin_retry_sequence(job)
        if live:
            if job.concurrencyPolicy == "Replace":
                await self._replace_running(job, supplied, live)
            elif job.concurrencyPolicy != "Allow":
                raise AssertionError  # pragma: no cover
        claimed = await self._claim_launch_slot(
            job,
            with_retries,
            pool_ticket,
            params,
            waiting,
            fire_ladder,
            refusals,
            triggered_by,
        )
        if not claimed:
            return claimed
        logger.info("Starting job %s", job.name)
        retry_state, reclaimed = (
            self._take_retry_ladder(job.name)
            if with_retries and pool_ticket is None
            else (None, None)
        )
        if pool_ticket is not None and with_retries:
            saved = pool_ticket.payload.get("retry")
            policy = job.onFailure["retry"]
            if saved is not None and retry_current:
                retry_state = JobRetryState(
                    saved["delay"],
                    policy["backoffMultiplier"],
                    policy["maximumDelay"],
                )
                retry_state.count = saved["count"]
                retry_state.pool_retry = pool_ticket.payload.get("retryGuard")
                retry_state.pool_claim = pool_ticket.owner
                self._end_refused_run(job.name)
                self.retry_state[job.name] = retry_state
                self._restored_retries.add(job.name)
        run_token: str | None = None
        try:
            # register with the loopback state API BEFORE the child
            # launches, so the child's first callback is already
            # authorized. Inside the try: staging fromFile secrets awaits
            # the executor, and a cancellation parked there (a client gone
            # mid-POST) must hand the slot claim back like any failed
            # spawn. Cancellation cannot strand a registered token: the
            # await in _prepare_job_api_run precedes register_run.
            run_token, extra_env = await self._prepare_job_api_run(
                job, retry_state, pool_ticket=pool_ticket, params=values
            )
            running_job = RunningJob(
                job,
                retry_state,
                extra_env=extra_env,
                state_token=run_token,
                run_id=extra_env.get("CRONSTABLE_RUN_ID"),
            )
            running_job.params = values
            running_job.supplied_params = supplied
            running_job.triggered_by = triggered_by
            running_job.pool_ticket = pool_ticket
            running_job.on_left_process = (
                self._renew_inflight if self._supervised(job) else None
            )
            if pool_ticket is not None:
                pool_ticket.running = running_job
            # the gate releases before the except arm runs, so cleanup
            # below never holds a spawn permit.
            async with self._spawn_gate:
                if pool_ticket is not None:
                    self._pools.check_ticket(pool_ticket)
                await self._spawn(running_job)
        except BaseException:
            self._hand_back_retry_ladder(reclaimed)
            # start() handles expected spawn failures itself; anything
            # escaping here never registers, so the slot claim must be
            # handed back or its refcount (and renew task) would outlive
            # the launch forever.
            if job.concurrencyScope == "cluster":
                await self._release_cluster_slot(job)
            # likewise the job-API registration: a launch that never
            # registers is never reaped, so drop its token/secrets here.
            if run_token is not None and self._job_api is not None:
                await self._job_api.finish_run(run_token)
            raise
        # An instance that has ended and awaits the reaper is not live, so
        # the open record below names this run.
        first_instance = not self._live_instances(job.name)
        self._add_running_instance(running_job)
        # this run is the job's newest: a Replace pursuit that still waits
        # holds an older launch
        self._retire_slot_pursuit(job.name)
        # every actual launch (scheduled, manual, catch-up, retry) clears
        # the lateAfter breach condition (see _sla_periodic).
        now = self._sla_last_start[job.name] = get_now(datetime.UTC)
        self._first_start.setdefault(job.name, running_job.started_at or now)
        if self.state_backend is not None and first_instance:
            # record the run as in-flight (0 -> 1 live instances) so a crash
            # leaves an "open" record for reconciliation; _settle_inflight
            # follows it as the reaper records the job's instances. Ordered
            # via the per-job inflight tail so the close cannot sort ahead.
            self._inflight_named[job.name] = running_job
            self._queue_inflight_write(
                job.name,
                lambda: self._persist_inflight_open(job, running_job),
            )
        if retry_state is None:
            # the run carries no ladder, so a sequence whose attempt waited
            # in that pursuit has no attempt left
            await self._end_replaced_retries(job.name, waiting=waiting)
        logger.info("Job %s spawned", job.name)
        if (
            pool_ticket is not None
            and retry_state is not None
            and retry_state.count > 0
        ):
            self.metrics.job_retry_launched(job.name)
        return True

    async def _spawn(self, run: RunningJob) -> None:
        """Start ``run``'s process, which a stop doesn't interrupt.

        The process can have begun, and the next daemon would start it
        again (see :meth:`_drain_late_launches`).
        """
        task = asyncio.current_task()
        if task is not None and task.cancelling():
            # Python 3.11's wait_for can swallow the cancel
            raise asyncio.CancelledError
        started = self._spawning[task] = asyncio.Event()
        try:
            await run.start()
        finally:
            del self._spawning[task]
            started.set()

    async def _replace_running(
        self, job: JobConfig, supplied: bool, live: list[RunningJob]
    ) -> None:
        """Cancel ``job``'s live instances to make way for a new one.

        The concurrencyPolicy: Replace arm of a launch. ``supplied`` says
        that the new run takes supplied values, which ends a retry
        sequence whose running attempt it replaces (see
        _end_replaced_retries).
        """
        if supplied:
            await self._end_replaced_retries(job.name, running=live)
        await self._cancel_for_replacement(live)

    async def _end_replaced_retries(
        self,
        name: str,
        *,
        running: Iterable[RunningJob] = (),
        waiting: dict[str, Any] | None = None,
    ) -> None:
        """End ``name``'s retry sequence if a run outside the ladder takes
        the place of its attempt.

        Under concurrencyPolicy: Replace the newest launch wins. A run
        outside the ladder carries no retry state forward and a replaced
        run arms no retry, so a sequence whose attempt gives way to one
        has no attempt left. ``running`` are the instances that a start
        with supplied values replaces. ``waiting`` is the launch in the
        job's slot pursuit (see _spawn_slot_pursuit) whose place a run
        outside the ladder takes, for example a start with supplied
        values or a catch-up run.
        """
        ladder = self.retry_state.get(name)
        if (
            ladder is None
            # count 0 is the state a first run carries: no failure is on
            # record, so no sequence is in progress
            or ladder.count == 0
            # a retry that still waits to fire stays owed. A launch that
            # gives way before it fires only shared the ladder.
            or (ladder.task is not None and not ladder.task.done())
        ):
            return
        if any(instance.retry_state is ladder for instance in running) or (
            # a launch with retries takes the job's ladder when it starts
            waiting is not None and waiting["with_retries"]
        ):
            logger.info(
                "Job %s: a run outside its retry sequence takes the place "
                "of the sequence's attempt; the sequence ends",
                name,
            )
            await self.cancel_job_retries(name, settle="replaced")

    # --- cluster-wide concurrency slots (concurrencyScope: cluster) -------

    def _slot_holder(self) -> str:
        """The slot lease holder string: host plus a per-process token.

        Process-unique so a restarted daemon (or a second daemon on this
        host) can never adopt the other's slot; the host prefix is display
        only and never compared for gating.
        """
        return "{}#{}".format(self._state_host, self._proc_token)

    async def _prepare_job_api_run(
        self,
        job: JobConfig,
        retry_state: JobRetryState | None,
        *,
        pool_ticket: Ticket | None = None,
        params: dict[str, Any] | None = None,
    ) -> tuple[str | None, dict[str, str]]:
        """Register this run with the loopback state API; return its env.

        Mints the run id + token, stages the job's secrets, registers the
        RunContext, and returns (token, injected_env). Secret staging lives
        in jobapi.stage_secrets.

        ``params`` is the run's parameter values. The injected env carries
        one ``CRONSTABLE_PARAM_<NAME>`` variable for each, and the
        RunContext serves them to ``cronstable param``. With no job API
        running the token is None and the env holds those variables alone.
        """
        param_env = run_params.environment(params) if params else {}
        await self._job_api_ready.wait()
        api = self._job_api
        if api is None or api.base_url is None:
            return None, param_env
        from cronstable.jobapi import (
            RunContext,
            run_environment,
            stage_secrets,
        )

        secrets = await stage_secrets(job.secrets, "job {}".format(job.name))
        await self._job_api_ready.wait()
        api = self._job_api  # an edit can end or replace it meanwhile
        if api is None or api.base_url is None:
            return None, param_env
        slot = self._last_run_slot.get(job.name)
        ctx = RunContext(
            token=os.urandom(32).hex(),
            run_id=os.urandom(16).hex(),
            job_name=job.name,
            attempt=retry_state.count if retry_state is not None else 0,
            scheduled_at=(
                pool_ticket.payload.get("scheduledAt")
                if pool_ticket is not None
                else slot.isoformat()
                if slot is not None
                else None
            ),
            host=self._state_host,
            default_scope=job.name,
            allowed_scopes=set(job.stateAllowedScopes),
            secrets=secrets,
            params=params or {},
        )
        api.register_run(ctx)
        env = run_environment(ctx, api.base_url, api.cacert)
        env.update(param_env)
        return ctx.token, env

    @staticmethod
    def _slot_name(name: str) -> str:
        """Both the slot LEASE name and the cancel-record stream name."""
        return SLOT_STREAM_PREFIX + name

    def _slot_mutex(self, name: str) -> asyncio.Lock:
        return self._slot_locks.setdefault(name, asyncio.Lock())

    async def _slot_fidelity_reason(self) -> str | None:
        """The reason the store's locks cannot fence, or ``None`` (they can).

        Probed once per backend generation (see
        :meth:`cronstable.state.FilesystemStateBackend.verify_locking`) and
        latched; a probe that cannot run right now latches nothing and is
        retried on the next claim.
        """
        backend = self.state_backend
        if backend is None:
            return None
        if self._slot_fidelity is None:
            try:
                reason = await asyncio.wait_for(
                    backend.verify_locking(), timeout=STATE_OP_TIMEOUT
                )
            except Exception:  # noqa: BLE001 - inconclusive; retry later
                return None
            self._slot_fidelity = reason or ""
            if reason:
                logger.error(
                    "state: the store's file locks cannot be trusted for "
                    "cluster-wide concurrency (%s); concurrencyScope: "
                    "cluster claims degrade per onStoreUnavailable",
                    reason,
                )
        return self._slot_fidelity or None

    async def _acquire_slot_lease(
        self, backend: StateBackend, name: str
    ) -> Lease | None:
        """``acquire_lease`` for a cluster slot; timeout or store error
        maps to ``None`` so the caller's read-back-and-policy path
        decides. Never raises (bar cancellation): an escaped store error
        here would terminate the whole scheduler loop.
        """

        async def acquire() -> Lease | None:
            try:
                return await asyncio.wait_for(
                    backend.acquire_lease(
                        self._slot_name(name),
                        self._slot_holder(),
                        self._slot_ttl,
                    ),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception:  # noqa: BLE001 - a raised store error is as
                # ambiguous as a timeout; fail closed via the read-back path
                # rather than letting it escape and crash the loop.
                return None

        claim = asyncio.create_task(acquire())
        try:
            return await asyncio.shield(claim)
        except asyncio.CancelledError:
            # the store can still grant the slot
            self._track_state_write(self._release_phantom_slot(name, claim))
            raise

    async def _claim_launch_slot(
        self,
        job: JobConfig,
        with_retries: bool,
        pool_ticket: Ticket | None,
        params: dict[str, Any] | None,
        waiting: dict[str, Any] | None,
        fire_ladder: JobRetryState | None,
        refusals: "list[tuple[int, str]] | None" = None,
        triggered_by: str | None = None,
    ) -> bool | None:
        """:meth:`_claim_cluster_slot` for the launch that
        :meth:`_launch_job_locked` makes. True for a job outside
        ``concurrencyScope: cluster``.

        A refusal settles the retry ladders. ``fire_ladder``, the ladder of
        a scheduled fire, goes back unclaimed. ``waiting`` is the launch
        that waited in the job's Replace pursuit before the claim (see
        _end_replaced_retries). ``refusals`` passes through to the claim.
        ``triggered_by`` goes with a launch that the claim parks.
        """
        if job.concurrencyScope != "cluster":
            return True
        # cluster-wide half of Forbid/Replace: a TTL slot lease on the
        # shared store excludes instances on OTHER nodes. Bounded; a
        # foreign Replace holder is pursued by a background task,
        # never waited out on the scheduler path.
        try:
            claimed = await self._claim_cluster_slot(
                job,
                # a pool entry stays queued and the dispatcher re-attempts
                # it, so a pursuit has nothing to launch for it
                None
                if pool_ticket is not None
                else _launch_request(with_retries, params, triggered_by),
                refusals,
            )
        except BaseException:
            # a stop can cancel the launch once it holds the slot
            self._track_state_write(self._release_cluster_slot(job))
            raise
        if claimed:
            return claimed
        # no launch carries the fire's ladder
        self._hand_back_retry_ladder(fire_ladder)
        if (
            not with_retries
            # the default is ``waiting``, so a launch that the
            # pursuit took during the claim reads as unchanged
            and self._slot_pursuit_launch.get(job.name, waiting) is not waiting
        ):
            # the claim parked this launch in the pursuit, and the
            # pursuit makes it without the ladder
            await self._end_replaced_retries(job.name, waiting=waiting)
        return claimed

    async def _claim_cluster_slot(
        self,
        job: JobConfig,
        launch: dict[str, Any] | None = None,
        refusals: "list[tuple[int, str]] | None" = None,
    ) -> bool | None:
        """Claim the cluster-wide concurrency slot for one launch of ``job``.

        True means launch (holding the lease, or degraded to node-local
        per onStoreUnavailable). False means that another node holds the
        slot: Forbid skips the launch, and Replace hands ``launch`` (its
        maybe_launch_job keywords) to the background pursuit, which makes
        it when the holder yields. None means that the store did not
        answer and onStoreUnavailable is fail-closed, so the launch is
        skipped with nothing learned about the slot. Runs under a per-job
        lock, serialized against the finish-path release, which could
        otherwise revoke a fresh claim's lease. Honesty contract:
        at-least-once, not exactly-once; a holder that loses its lease to
        a store outage keeps running, and degrade trades the cluster gate
        for availability.

        A Forbid skip and a fail-closed skip add ``(HTTP status, reason)``
        to ``refusals``; a Replace pursuit adds nothing, since it launches
        the run once the slot frees. A claim given ``refusals`` (a manual
        start) waits :data:`MANUAL_START_STORE_BUDGET` for the store in all;
        past it, the store counts as not answering.
        """
        backend = self.state_backend
        if not self._state_configured:
            # unreachable via the parse-time cross-check; bypassing test
            # configs fall back to node-local enforcement.
            return True
        fail_closed = self._state_on_unavailable == "fail-closed"
        name = job.name
        deadline = (
            asyncio.get_running_loop().time() + MANUAL_START_STORE_BUDGET
            if refusals is not None
            else None
        )

        def _unavailable(why: str) -> bool | None:
            if fail_closed:
                logger.warning(
                    "Job %s skipped: cannot claim its cluster concurrency "
                    "slot (%s) and onStoreUnavailable is fail-closed",
                    name,
                    why,
                )
                _refuse(
                    refusals,
                    503,
                    "job {!r} cannot claim its cluster concurrency slot "
                    "({}), and onStoreUnavailable is fail-closed".format(
                        name, why
                    ),
                )
                return None
            logger.warning(
                "Job %s: cannot claim its cluster concurrency slot (%s); "
                "enforcing concurrencyPolicy on this node only for this "
                "run (onStoreUnavailable: degrade)",
                name,
                why,
            )
            self._slot_refs[name] = self._slot_refs.get(name, 0) + 1
            return True

        if backend is None:
            return _unavailable("the state store is unavailable")
        # None past the budget: inconclusive, like a probe that cannot run
        fidelity = await _bounded(self._slot_fidelity_reason(), None, deadline)
        if fidelity is not None:
            return _unavailable(fidelity)
        async with self._slot_mutex(name):
            held = self._slot_leases.get(name)
            renewer = self._slot_renewers.get(name)
            if held is not None and renewer is not None and not renewer.done():
                # already holding (a Replace re-launch, or Allow-scoped
                # overlap after a reload): adopt the live lease.
                self._slot_refs[name] = self._slot_refs.get(name, 0) + 1
                return True
            lease_name = self._slot_name(name)
            got = await _bounded(
                self._acquire_slot_lease(backend, name), None, deadline
            )
            if got is None:
                # denied, sick, or timed out: a bounded read tells a
                # foreign holder apart from a store that cannot answer
                # (the lease API fails closed; None alone proves nothing).
                observed: Lease | None = None
                answered = False
                try:
                    observed = await _bounded(
                        backend.read_lease(lease_name),
                        STATE_OP_TIMEOUT,
                        deadline,
                    )
                    answered = observed is not None
                except TimeoutError:
                    pass
                except Exception:  # noqa: BLE001 - a raised store error here
                    # is as ambiguous as a timeout: leave answered=False so the
                    # "store did not answer" branch below returns _unavailable
                    # (fail closed) instead of letting it crash the loop.
                    pass
                if observed is not None:
                    if observed.holder == self._slot_holder():
                        # our own acquire landed after its timeout was
                        # abandoned (the documented UNKNOWN case): adopt it.
                        got = observed
                    elif (
                        get_now(datetime.UTC).timestamp() > observed.expires_at
                    ):
                        # expired but unreclaimed: treat as unanswered and
                        # let the policy decide (the next attempt acquires).
                        answered = False
                        observed = None
                    elif job.concurrencyPolicy == "Forbid":
                        holder = observed.holder.rsplit("#", 1)[0]
                        logger.warning(
                            "Job %s skipped: its cluster concurrency slot "
                            "is held by %s (concurrencyPolicy: Forbid, "
                            "concurrencyScope: cluster)",
                            name,
                            holder,
                        )
                        self._sla_peer_owns_slot(name)
                        _refuse(
                            refusals,
                            409,
                            "job {!r} is running on {} (concurrencyPolicy: "
                            "Forbid, concurrencyScope: cluster)".format(
                                name, holder
                            ),
                        )
                        return False
                    else:  # Replace
                        self._spawn_slot_pursuit(job, observed, launch)
                        self._sla_peer_owns_slot(name)
                        return False
                if got is None and not answered:
                    return _unavailable("the store did not answer")
            if got is None:  # pragma: no cover - defensive; handled above
                return _unavailable("the store did not answer")
            self._slot_leases[name] = got
            self._slot_refs[name] = self._slot_refs.get(name, 0) + 1
            if renewer is not None and not renewer.done():
                renewer.cancel()
            self._slot_renewers[name] = asyncio.create_task(
                self._slot_renewer(name)
            )
            # a fresh slot win is the one moment a foreign orphaned run is
            # provably unrenewed: reconcile its in-flight record (does not
            # prove the process died; see _reconcile_open_record).
            await self._reconcile_takeover_inflight(job)
            return True

    def _spawn_slot_pursuit(
        self,
        job: JobConfig,
        observed: Lease,
        launch: dict[str, Any] | None = None,
    ) -> None:
        """Start (or keep) the background Replace pursuit for ``job``.

        The pursuit (asking the foreign holder to yield, waiting it out,
        then making the launch) takes up to ~2 slot TTLs, so it must
        never run inline on the scheduler pass (one held slot would stall
        every other due job); single-flight per job. ``launch`` is the
        refused launch, as maybe_launch_job keywords. The pursuit holds
        one launch, the newest that was handed to it, and ``None`` hands
        it nothing.
        """
        name = job.name
        if launch is not None:
            # the newest refused launch is the one to make: had both
            # started, Replace would have let it win
            self._slot_pursuit_launch[name] = launch
        existing = self._slot_pursuits.get(name)
        if existing is not None and not existing.done():
            return
        logger.info(
            "Job %s: cluster Replace: asking the current slot holder (%s) "
            "to yield; the launch is re-attempted when the slot frees",
            name,
            observed.holder.rsplit("#", 1)[0],
        )
        task = asyncio.create_task(self._pursue_replace_slot(job, observed))
        self._slot_pursuits[name] = task

        def _clear(done: asyncio.Task) -> None:
            if self._slot_pursuits.get(name) is done:
                del self._slot_pursuits[name]
                # a pursuit that gave up makes no launch
                self._slot_pursuit_launch.pop(name, None)

        task.add_done_callback(_clear)

    def _retire_slot_pursuit(self, name: str) -> None:
        """Stand down ``name``'s Replace pursuit: a run of the job started.

        That run is the job's newest. A pursuit left waiting would find
        this node holding the slot at its next poll and replace the run
        with the older launch it holds. The run that the pursuit itself
        starts arrives here too, and changes nothing.
        """
        pursuit = self._slot_pursuits.get(name)
        if pursuit is not None and pursuit is not asyncio.current_task():
            # drop the launch as well as cancelling: a cancel that lands
            # while the pursuit's lease read resolves is not reliably
            # raised (see _slot_renewer)
            self._slot_pursuit_launch.pop(name, None)
            pursuit.cancel()

    async def _pursue_replace_slot(
        self, job: JobConfig, observed: Lease
    ) -> None:
        """Ask a foreign slot holder to yield, wait, then make the launch.

        The cancel record targets the holder's exact FENCE, so a stale
        request from a previous incarnation is inert. The holder's renew
        task observes it within one renew period. The launch is the one
        that _spawn_slot_pursuit holds for the job when the slot frees,
        and it goes back through every normal gate. Supplied values that
        the job's current declaration refuses forfeit the launch. A
        pursuit that holds none (a pooled job, whose queue entry
        re-attempts itself) only asks. Bounded: a holder that never yields
        forfeits this launch (no-run over double-run).
        """
        backend = self.state_backend
        name = job.name
        if backend is None:
            return
        cancel = {
            "kind": "cancel",
            "fence": observed.fence,
            "by": self._state_host,
            "at": get_now(datetime.UTC).isoformat(),
        }
        stream = self._slot_name(name)
        try:
            await asyncio.wait_for(
                backend.append_record(
                    stream, cancel, prune_keep=SLOT_STREAM_KEEP
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - give up, log, no launch
            logger.warning(
                "Job %s: could not record the cluster Replace cancel "
                "request: %s",
                name,
                ex,
            )
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2 * self._slot_ttl
        poll = max(1.0, self._slot_ttl / 6)
        while True:
            if self._stop_event.is_set():
                return
            await asyncio.sleep(poll)
            current: Lease | None = observed
            try:
                current = await asyncio.wait_for(
                    backend.read_lease(self._slot_name(name)),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception:  # noqa: BLE001 - keep waiting
                pass
            now = get_now(datetime.UTC).timestamp()
            if (
                current is None
                or now > current.expires_at
                or current.holder == self._slot_holder()
            ):
                break
            if loop.time() >= deadline:
                logger.warning(
                    "Job %s: the foreign holder (%s) did not yield its "
                    "cluster concurrency slot within %.0fs; skipping this "
                    "launch (no-run over double-run)",
                    name,
                    current.holder.rsplit("#", 1)[0],
                    2 * self._slot_ttl,
                )
                return
        launch = self._slot_pursuit_launch.pop(name, None)
        # launch the job's current configuration (the held launch can be
        # newer than this task). Supplied values run as they are, and a
        # reload can change the declaration they were checked against, so
        # they must fit the current one with no default filled in.
        configured = self.cron_jobs.get(name)
        if launch is None or configured is None:
            return
        supplied = launch.get("params")
        if supplied is not None:
            refused = run_params.check_stored(
                getattr(configured, "params", ()), supplied
            )
            if refused:
                # names only: the daemon never logs parameter values
                logger.warning(
                    "Job %s: not launching the manual start that waited for "
                    "the cluster slot: its values do not fit the current "
                    "params declaration (%s)",
                    name,
                    ", ".join(sorted(refused)),
                )
                return
        if await self.maybe_launch_job(configured, **launch):
            logger.info(
                "Job %s: launched after the previous cluster slot holder "
                "yielded (concurrencyPolicy: Replace)",
                name,
            )

    async def _slot_renewer(self, name: str) -> None:
        """Keep a held slot lease alive while the job runs here.

        Renews at a third of the TTL and doubles as the Replace listener
        (a cancel record for our exact fence cancels local instances,
        marked replaced, in the background: renewal continues through
        the drain). A positively refused renew stops renewing but
        NEVER cancels the running work; an ambiguous refusal keeps
        retrying (same-fence renew slightly past expiry is allowed, so a
        single blip self-heals).
        """
        me = asyncio.current_task()
        pace = RenewalPace()
        while (lease := self._slot_leases.get(name)) is not None:
            # per period: a state-section reload changes _slot_ttl under
            # a kept renewer.
            await pace.wait(lease, self._slot_ttl)
            lease = self._slot_leases.get(name)
            if lease is None:
                return
            # If an edit's backend couldn't start, the previous one goes on.
            backend = self.state_backend or self._job_api_backend
            if backend is None:
                # the lease is still ours, so wait (the finish path retires
                # a renewer whose store never returns).
                continue
            try:
                recs = await asyncio.wait_for(
                    backend.list_records(
                        self._slot_name(name), limit=1, newest_first=True
                    ),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception:  # noqa: BLE001 - the listener is best-effort
                recs = []
            rec = recs[0] if recs else None
            if (
                rec is not None
                and rec.get("kind") == "cancel"
                and rec.get("fence") == lease.fence
            ):
                # the finish path releases the slot; keep renewing till then
                self._cancel_replaced_instances(name, rec.get("by"))
            try:
                renewed = await asyncio.wait_for(
                    backend.renew_lease(lease, self._slot_ttl),
                    timeout=STATE_OP_TIMEOUT,
                )
            except TimeoutError:
                continue  # unknown; retry next period
            except Exception:  # noqa: BLE001 - a RAISED store error is as
                # ambiguous as a timeout and must NOT kill the renewer: a
                # dead renewer lets the lease expire under a live holder
                # and a standby double-fires the fenced job. Retry.
                logger.warning(
                    "Job %s: cluster concurrency slot renewal errored; "
                    "will retry next period",
                    name,
                )
                continue
            if self._slot_renewers.get(name) is not me:
                # Retired mid-renew (release or re-acquire replaced us).
                # A cancel racing this point does NOT reliably raise: on
                # Python <=3.11 asyncio.wait_for returns the resolved
                # result instead of propagating CancelledError. Stand down
                # WITHOUT touching _slot_leases: re-populating the entry
                # the release just popped would leak the slot a whole TTL,
                # and the takeover branch below could pop a genuine
                # re-claim's lease. The finish path owns the release.
                return
            if renewed is not None:
                self._slot_leases[name] = renewed
                continue
            observed: Lease | None = None
            try:
                observed = await asyncio.wait_for(
                    backend.read_lease(self._slot_name(name)),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception:  # noqa: BLE001 - ambiguous; retry
                continue
            if observed is not None and (
                observed.holder != lease.holder
                or observed.fence != lease.fence
            ):
                logger.warning(
                    "Job %s: its cluster concurrency slot was taken over "
                    "by %s while it is still running here (a store outage "
                    "outlasted the slot TTL?); the run continues -- the "
                    "overlap is the documented at-least-once trade",
                    name,
                    observed.holder.rsplit("#", 1)[0],
                )
                self._slot_leases.pop(name, None)
                return
            # our lease on disk (blip) or unreadable: keep trying.

    def _cancel_replaced_instances(self, name: str, by: Any) -> None:
        """Cancel the local instances a cluster Replace request names.

        Each cancel runs as a tracked task: cancel() blocks up to
        killTimeout, longer than the lease may have left, so the renewer
        never awaits it. ``replaced`` is the single-flight guard; the
        cancel record stays in the stream and is re-read every period.
        """
        pending = [rj for rj in self._live_instances(name) if not rj.replaced]
        if not pending:
            return
        logger.info(
            "Job %s: node %s requested this instance be replaced "
            "(concurrencyPolicy: Replace, concurrencyScope: cluster); "
            "cancelling",
            name,
            by,
        )
        for running_job in pending:
            running_job.replaced = True
            task = asyncio.create_task(
                self._cancel_replaced_instance(running_job)
            )
            self._replace_cancel_tasks.add(task)
            task.add_done_callback(self._replace_cancel_tasks.discard)

    async def _cancel_replaced_instance(self, running_job: RunningJob) -> None:
        try:
            await running_job.cancel()
        except Exception:  # noqa: BLE001 - the reaper still completes the run
            logger.warning(
                "Job %s: cancelling the replaced instance failed",
                running_job.config.name,
                exc_info=True,
            )

    async def _release_cluster_slot(self, job: JobConfig) -> None:
        """Hand back the slot when a cluster-scoped job's last user is done.

        Refcounted (_slot_refs): released only at zero AND with no
        registered instances, so an overlap or mid-spawn claim cannot
        lose its lease to a stale release. Fire-and-forget; with no
        recorded lease a phantom check releases any lease held by THIS
        process so a phantom cannot block other nodes for a whole TTL.
        """
        name = job.name
        async with self._slot_mutex(name):
            refs = self._slot_refs.get(name, 0) - 1
            if refs > 0:
                self._slot_refs[name] = refs
                return
            self._slot_refs.pop(name, None)
            if self.running_jobs.get(name):
                return
            renewer = self._slot_renewers.pop(name, None)
            if renewer is not None and not renewer.done():
                renewer.cancel()
            lease = self._slot_leases.pop(name, None)
            if lease is not None:
                self._track_state_write(self._release_slot_lease(name, lease))
            else:
                self._track_state_write(self._release_phantom_slot(name))

    async def _release_slot_lease(self, name: str, lease: Lease) -> None:
        backend = self.state_backend or self._job_api_backend
        if backend is None:
            return
        # Serialized under the per-job slot mutex: a same-holder
        # re-acquire KEEPS the fence, so this stale fire-and-forget
        # release could otherwise revoke a fresh claim's lease. Once
        # _slot_leases[name] is present (installed under this mutex) this
        # release is stale by definition and stands down.
        async with self._slot_mutex(name):
            if self._slot_leases.get(name) is not None:
                return  # a fresh claim adopted the on-disk lease; keep it
            try:
                await asyncio.wait_for(
                    backend.release_lease(lease), timeout=STATE_OP_TIMEOUT
                )
            except Exception as ex:  # noqa: BLE001 - TTL is the fallback
                logger.warning(
                    "state: failed to release the concurrency slot for %s "
                    "(%s); it frees by TTL",
                    name,
                    ex,
                )

    async def _release_phantom_slot(
        self, name: str, claim: asyncio.Future | None = None
    ) -> None:
        """Release a slot that this process holds without a recorded lease,
        once a canceled ``claim`` has ended."""
        if claim is not None:
            await asyncio.wait({claim})
        backend = self.state_backend
        if backend is None:
            return
        # Serialized under the per-job slot mutex: the phantom check
        # matches only on the process-wide holder string, so without the
        # mutex it could release a fresh claim's live lease out from
        # under a run. Once _slot_leases[name] is present this cleanup is
        # a no-op.
        async with self._slot_mutex(name):
            if self._slot_leases.get(name) is not None:
                return  # a live claim owns the slot now; not a phantom
            try:
                observed = await asyncio.wait_for(
                    backend.read_lease(self._slot_name(name)),
                    timeout=STATE_OP_TIMEOUT,
                )
                if (
                    observed is not None
                    and observed.holder == self._slot_holder()
                    and self._slot_leases.get(name) is None
                ):
                    await asyncio.wait_for(
                        backend.release_lease(observed),
                        timeout=STATE_OP_TIMEOUT,
                    )
            except Exception:  # noqa: BLE001 - best-effort cleanup
                pass

    # --- in-flight run records and crash reconciliation -------------------

    @staticmethod
    def _supervised(job: JobConfig) -> bool:
        """Whether ``job`` keeps a process running for the whole OS boot."""
        return (
            isinstance(job.schedule, str)
            and job.schedule == "@reboot"
            and bool(job.onFailure["retry"]["maximumRetries"] == -1)
        )

    def _peers_supervise(self, job: JobConfig) -> bool:
        """Whether peers on the store can supervise copies of ``job`` too.

        Their records are in the same streams as this host's, and a run in
        the ledger names no host.
        """
        backend = self.state_backend
        return (
            isinstance(job.schedule, str)
            and job.schedule == "@reboot"
            and backend is not None
            and backend.supports_shared_locking()
        )

    def _records_kept(self, name: str, keep: int) -> dict[str, Any]:
        """The records of a job's stream that an append leaves in place."""
        job = self.cron_jobs.get(name)
        if job is not None and self._peers_supervise(job):
            return {"prune_keep": PEER_STREAM_KEEP, "prune_latest_by": "host"}
        return {"prune_keep": keep}

    @staticmethod
    def _inflight_stream(name: str) -> str:
        return INFLIGHT_STREAM_PREFIX + name

    def _queue_run_write(
        self, name: str, make_coro: Callable[[], Coroutine[Any, Any, None]]
    ) -> asyncio.Task:
        """Run a run-ledger write ordered behind the job's previous one.

        The :meth:`_queue_inflight_write` idiom, for the same reason and the
        same failure: ``runs/<job>`` records are appended fire-and-forget on
        pooled worker threads, and each record's filename sort key (which is
        what orders the stream, and what both rehydration and the prune read
        it back by) is minted on the thread that runs the append.  Two
        completions of one job whose appends overlap can therefore land
        inverted, leaving the OLDER run newest.  Chaining per job keeps the
        stream's order equal to completion order; different jobs still write
        concurrently.  Ordering only, as everywhere else: a predecessor's
        failure is its own (``_install_tail_task`` waits, it does not
        propagate), and each write is individually bounded by
        ``STATE_OP_TIMEOUT``, so a wedged store delays a job's next ledger
        write rather than stranding the chain.

        Same-node only, by construction: two nodes sharing a mount write
        through different processes and no local chain can order them, which
        is exactly why the readers that must not be fooled fold by
        ``finished_at`` instead of trusting position.

        Takes a factory rather than a coroutine, for the reason
        :meth:`_install_tail_task` gives: a write shed under overload closes
        the ordered wrapper, and an eagerly-built inner coroutine would be
        left neither awaited nor closed.
        """
        return self._install_tail_task(
            self._run_write_tail,
            name,
            make_coro,
            spawn=self._track_state_write,
        )

    def _queue_inflight_write(
        self, name: str, make_coro: Callable[[], Coroutine[Any, Any, None]]
    ) -> asyncio.Task:
        """Run an inflight-stream write ordered behind the job's previous one.

        Unordered open/close pairs could land filename-inverted for a
        near-instant run, leaving "open" newest: a spurious interrupted
        run on restart. Takes a factory, not a coroutine, per
        _install_tail_task: a shed write would leave an eager coroutine
        neither awaited nor closed.
        """
        return self._install_tail_task(
            self._inflight_write_tail,
            name,
            make_coro,
            spawn=self._track_state_write,
        )

    async def _persist_inflight_open(
        self,
        job: JobConfig,
        running_job: RunningJob,
        *,
        started_at: datetime.datetime | None = None,
    ) -> None:
        """Record that ``running_job`` is in flight for ``job`` on this
        node.

        ``started_at`` is the instant the run started, for a record that
        is written after the launch (see :meth:`_settle_inflight`).  The
        record of a launch carries the present instant.
        """
        backend = self.state_backend
        if backend is None:
            return
        proc = getattr(running_job, "proc", None)
        pid = proc.pid if proc is not None else None
        if started_at is None:
            started_at = get_now(datetime.UTC)
        ladder = getattr(running_job, "retry_state", None)
        left = getattr(running_job, "left_process", None)
        record = {
            "kind": "open",
            "host": self._state_host,
            "proc": self._proc_token,
            # null once the command has failed: a retry follows, whatever
            # the command left behind
            "pid": None if left is False else pid,
            "startedAt": started_at.isoformat(),
            "bootId": platform.os_boot_id(),
            "jobDigest": job_digest_cached(job),
            # null for a run that no retry follows, not even after a crash
            "attempt": None
            if ladder is None
            or getattr(running_job, "cancelled", False)
            or left
            else ladder.count,
        }
        values = getattr(running_job, "params", None)
        if values is not None:
            # so a run that a crash interrupts is recorded with its values
            # (see _reconcile_open_record)
            record["params"] = values
        if getattr(running_job, "supplied_params", False):
            # so the row that reconciles an interrupted run stays outside
            # the retry ladder, like the row of a run that finishes
            record["suppliedParams"] = True
        label = getattr(running_job, "triggered_by", None)
        if label is not None:
            record["triggeredBy"] = label
        stream = self._inflight_stream(job.name)
        try:
            # Bounded: a wedged mount must not hang this tracked task and
            # pile up _pending_state_writes. A supervised process gets more
            # time, because a crash without the record leaves it down.
            await asyncio.wait_for(
                backend.append_record(
                    stream,
                    record,
                    **self._records_kept(job.name, INFLIGHT_STREAM_KEEP),
                ),
                timeout=STATE_OP_TIMEOUT * (6 if self._supervised(job) else 1),
            )
        except Exception as ex:  # noqa: BLE001 - fire-and-forget
            self.metrics.state_write_dropped("inflight")
            logger.warning(
                "state: failed to record the in-flight run of %s; trying "
                "again in about a minute: %s",
                job.name,
                str(ex) or type(ex).__name__,
            )
            self._refused_inflight[job.name] = False

    async def _persist_inflight_closed(
        self, name: str, reason: str = "finished", *, final: bool = False
    ) -> None:
        """Record that ``name`` went 1 -> 0 live instances on this node.

        ``final`` is for a supervised process that gets no retry. Without the
        record, the next start would run it again, so the daemon doesn't give
        up the write.
        """
        backend = self.state_backend
        if backend is None:
            return
        record = {
            "kind": "closed",
            "host": self._state_host,
            "proc": self._proc_token,
            "reason": reason,
            "at": get_now(datetime.UTC).isoformat(),
        }
        if name in self._refused_inflight:
            self._refused_inflight[name] = final
        try:
            await asyncio.wait_for(
                backend.append_record(
                    self._inflight_stream(name),
                    record,
                    **self._records_kept(name, INFLIGHT_STREAM_KEEP),
                ),
                timeout=None if final else STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - fire-and-forget
            self.metrics.state_write_dropped("inflight")
            logger.warning(
                "state: failed to close the in-flight record of %s: %s",
                name,
                str(ex) or type(ex).__name__,
            )
            self._refused_inflight[name] = final

    def _close_inflight(self, name: str, final: bool) -> None:
        self._queue_inflight_write(
            name, lambda: self._persist_inflight_closed(name, final=final)
        )

    def _settle_inflight(self, job: RunningJob, last_instance: bool) -> None:
        """Update the job's in-flight record once the reaper has recorded
        ``job``.

        While an instance of the job is still to be recorded, the newest
        record is an open one that names such an instance, so boot
        reconciliation after a crash writes its row for a run that has
        none.  A closed record follows the last instance.  Ordered behind
        the job's earlier in-flight writes (see _inflight_write_tail).
        """
        name = job.config.name
        if last_instance:
            self._inflight_named.pop(name, None)
            if self.state_backend is not None:
                self._close_inflight(
                    name,
                    final=self._supervised(job.config)
                    and (job.cancelled or not job.failed),
                )
            return
        if self._inflight_named.get(name) is not job:
            return
        remaining = self.running_jobs[name]
        # a live instance ahead of one that has ended, as at launch
        left = next((rj for rj in remaining if not rj.ended), remaining[0])
        self._inflight_named[name] = left
        self._renew_inflight(left)

    def _renew_inflight(self, run: RunningJob) -> None:
        """Write the open record again if it names ``run``."""
        name = run.config.name
        if (
            self.state_backend is not None
            and self._inflight_named.get(name) is run
        ):
            self._queue_inflight_write(
                name,
                lambda: self._persist_inflight_open(
                    run.config, run, started_at=run.started_at
                ),
            )

    async def _repeat_refused_records(self) -> None:
        """Write the records again that the store refused.

        Without the record of its start or its retry, a crash would leave a
        supervised process down. A refused record can also land late and hide
        a newer one. One job at a time, because running jobs need the store
        too.
        """
        for name in list(self._refused_inflight):
            backend = self.state_backend
            if backend is None:
                return
            if backend.is_busy("append", self._inflight_stream(name)):
                continue  # it hangs, and each one keeps a worker of the store
            final = self._refused_inflight.pop(name, None)
            run = self._inflight_named.get(name)
            if run is not None:
                self._renew_inflight(run)
            elif final:
                self._close_inflight(name, final)
            else:
                continue
            await asyncio.wait(
                {self._inflight_write_tail[name]}, timeout=STATE_OP_TIMEOUT
            )
        for name in list(self._refused_retries):
            backend = self.state_backend
            if backend is None:
                return
            if self._has_unrecorded_instance(name):
                continue  # The retry has started.
            record = self._refused_retries.pop(name, None)
            job = self.cron_jobs.get(name)
            if (
                record is not None
                and job is not None
                and (name in self.retry_state or record["kind"] == "settled")
                # else it could hide a newer record of a peer
                and (
                    self._peers_supervise(job)
                    or not backend.supports_shared_locking()
                )
            ):
                write = self._queue_retry_write(name, record)
                await asyncio.wait({write}, timeout=STATE_OP_TIMEOUT)

    async def _bounded_boot_scan(
        self,
        items: list[tuple[str, JobConfig]],
        step: Callable[[str, JobConfig], Awaitable[str | None]],
        timeout_message: str,
        unread: dict[str, JobConfig] | None = None,
        again: bool = False,
    ) -> int:
        """Run ``step`` over ``items`` behind a small bounded worker pool.

        The one boot-scan pool (history warm-up, in-flight
        reconciliation, retry re-arm). Workers share one iterator
        (next() is synchronous, so items partition race-free). ``step``
        returns "timeout" to abandon the whole pass (timeout_message
        logged once, with the item name interpolated); "unread" for a job
        that it couldn't read, as an error of the store does; "counted"
        adds to the returned tally; None counts nothing. ``unread`` gets the
        jobs that weren't read. A pass that reads them ``again`` has one
        worker, because the running jobs need the store too, and only the
        third failure in a row ends it.
        """
        it = iter(items)
        left = dict(items)
        aborted = False
        counted = failed = 0

        async def _worker() -> None:
            nonlocal aborted, counted, failed
            for name, job in it:
                if aborted:
                    break
                try:
                    outcome = await step(name, job)
                except (OSError, _DocumentUnreadable) as ex:
                    logger.warning(
                        "boot scan: cannot read the state of job %s: %s",
                        name,
                        str(ex) or type(ex).__name__,
                    )
                    outcome = "unread"
                except Exception:  # noqa: BLE001 - degrade, never crash
                    # gather() without return_exceptions hands the first
                    # exception to the awaiter but does not cancel the
                    # siblings, so an unexpected error here would otherwise
                    # abort the boot tail (dag reconcile, retry re-arm, the
                    # last-run scan) while the other workers kept mutating
                    # scheduler state behind it. One bad job degrades to a
                    # logged skip, like the per-job arms inside the steps;
                    # a sick store is the separate "timeout" verdict.
                    logger.exception(
                        "boot scan: job %s failed; skipping it", name
                    )
                    outcome = None
                if outcome == "timeout" and not aborted:
                    logger.warning(timeout_message, name)
                if outcome in ("timeout", "unread"):
                    left[name] = left.pop(name)  # the next pass tries it last
                    failed += 1
                    aborted |= failed == 3 if again else outcome == "timeout"
                    continue
                failed = 0
                del left[name]
                counted += outcome == "counted"

        workers = (
            1 if again else min(_REHYDRATE_CONCURRENCY, max(1, len(items)))
        )
        await asyncio.gather(*(_worker() for _ in range(workers)))
        if unread is not None:
            unread.update(left)
        return counted

    async def _scan_read(
        self,
        read: Callable[..., Coroutine[Any, Any, Any]],
        stream: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """``read(stream, ...)`` for a boot scan, bounded.

        A read that hangs keeps one of the store's few workers, so a later
        scan starts no second one for the stream. A record that can't be read
        raises, because it can be the newest one.
        """
        backend = self.state_backend
        if backend is not None and backend.is_busy("list", stream):
            raise OSError("the last read hasn't ended yet")
        return await asyncio.wait_for(
            read(stream, *args, strict=True, **kwargs),
            timeout=STATE_OP_TIMEOUT,
        )

    async def _reconcile_inflight(
        self, jobs: dict[str, JobConfig] | None = None
    ) -> None:
        """Close runs the PREVIOUS daemon on this host left in flight.

        Runs once per rehydration (after the ledger warm, before the
        retry re-arm), and again for the ``jobs`` that it couldn't read:
        an ``open`` record from this host whose writing
        process is gone becomes an ``unknown``-outcome ledger row. Three
        guards keep live runs safe: a record by THIS process is skipped,
        live local instances outrank the ledger, and a recorded pid that
        still exists bearing a start time no later than the record's is
        left alone. So is a supervised run that has left a process in its
        group. Uses the bounded boot-scan pool; safe
        because each per-job step touches only its own stream/keys and
        per-job write order still goes through _queue_inflight_write.
        """
        backend = self.state_backend
        if backend is None:
            return
        await self._bounded_boot_scan(
            list((self.cron_jobs if jobs is None else jobs).items()),
            self._reconcile_one_inflight,
            "state: in-flight reconciliation timed out reading %s; "
            "trying again later (store unhealthy?)",
            self._unread_jobs,
            again=jobs is not None,
        )

    async def _reconcile_one_inflight(
        self, name: str, job: JobConfig
    ) -> str | None:
        """One job's step of the boot reconciliation scan (see the caller).

        Returns ``"timeout"`` when the in-flight read timed out, which tells
        the scan's worker pool to abandon the rest of the pass; ``"unread"``
        when it failed or the run's retry couldn't be saved; ``None`` in
        every other case, reconciled and skipped alike.
        """
        backend = self.state_backend
        if backend is None:
            return None
        live = self.running_jobs.get(name)
        if live:
            if self._supervised(job):
                # it can have started without this store, whose newest
                # record can then be an earlier daemon's
                self._renew_inflight(
                    self._inflight_named.setdefault(name, live[0])
                )
            return None
        try:
            # judge THIS host's newest record: on a shared store, peers'
            # records interleave in the one stream, and a foreign newer
            # record must not hide a local open one (the host-filter rule
            # _reboot_marker_covers applies). Foreign records are the slot
            # takeover's business.
            rec = await self._scan_read(
                backend.newest_record_with,
                self._inflight_stream(name),
                "host",
                self._state_host,
            )
        except TimeoutError:
            return "timeout"
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: cannot read the in-flight record of %s: %s",
                name,
                ex,
            )
            return "unread"
        if rec is None or rec.get("kind") != "open":
            return None
        if rec.get("proc") == self._proc_token:
            return None  # our own live run; the backend was just rebuilt
        pid = rec.get("pid")
        boot_id = platform.os_boot_id()
        if boot_id and rec.get("bootId") not in (None, boot_id):
            pid = None  # another process can have it after an OS reboot
        if rec.get("suppliedParams") is not True:
            self._retry_stand_ins.add(name)
        if (
            isinstance(pid, int)
            and not isinstance(pid, bool)
            and platform.pid_alive(pid)
        ):
            started = platform.process_start_time(pid)
            own = platform.process_start_time(os.getpid())
            ran = _parse_iso_utc(rec.get("startedAt"))
            if pid == os.getpid() or (
                platform.START_TIMES_KEEP_ORDER
                and started is not None
                and own is not None
                and started > own
                # else a second daemon on this host can have started it
                and (ran is None or ran < self._process_start)
            ):
                # a restarted container gives this daemon's threads and
                # jobs the same pids again
                return await self._reconcile_crashed_run(name, job, rec)
            if not self._pid_could_be_record(started, rec):
                # the pid exists but its process began after the record
                # was written: a recycled pid (an earlier OS boot's
                # record, typically). Close the record instead of leaving
                # it open behind a stranger forever. A clock set forward
                # gives the same picture, so no retry starts a second copy.
                self._reconcile_open_record(name, job, rec, "reconciled-crash")
                return None
            if isinstance(job.schedule, str) and job.schedule == "@reboot":
                # remembered for the @reboot boot gate and the deferred
                # launch paths: a boot run that is still running must not
                # be launched again by THIS daemon, whatever the boot
                # marker turns out to say. Only @reboot jobs are
                # recorded; nothing consults survivors of ordinary runs.
                self._boot_survivors[name] = (pid, started)
            logger.warning(
                "Job %s: the previous daemon's run (pid %d) still "
                "appears to be running; leaving its in-flight record "
                "open",
                name,
                pid,
            )
            return None
        if (
            self._supervised(job)
            and isinstance(pid, int)
            and platform.process_group_exists(pid)
        ):
            if (
                boot_id is None or rec.get("bootId") != boot_id
            ) and not self._pid_could_be_record(platform.os_boot_time(), rec):
                # a stranger's group after a reboot of the computer
                self._reconcile_open_record(name, job, rec, "reconciled-crash")
                return None
            # a server that the command started, for example
            self._boot_survivors[name] = (pid, 0.0)
            logger.warning(
                "Job %s: a process that the previous daemon's run (pid %d) "
                "started still appears to be running; leaving its in-flight "
                "record open",
                name,
                pid,
            )
            return None
        return await self._reconcile_crashed_run(name, job, rec)

    async def _reconcile_crashed_run(
        self, name: str, job: JobConfig, rec: dict[str, Any]
    ) -> str | None:
        """Close the record of a run that ended with the previous daemon.

        The boot marker keeps a supervised process from starting again, so
        an interrupted run of one counts as failed: its next retry goes on
        record first, and _rehydrate_retries arms it. A pooled run needs
        one only if its queue entry doesn't start it again. Another run of
        an @reboot job can have succeeded unseen, so it isn't repeated.
        "unread" leaves the record open for the next look, because the
        store hasn't taken the retry.
        """
        attempt = rec.get("attempt", 0)  # older versions record none
        guard = None
        if (
            isinstance(attempt, int)
            and self._supervised(job)
            # with a store that comes up late, this daemon can have run it
            and name not in self._sla_last_start
            and not self._ended_on_record(job, rec)
            and (
                job.pool is None
                or (guard := await self._pools.interrupted_retry(job))
            )
        ):
            now = get_now(datetime.UTC)
            # from the start of the run, so a process that takes the daemon
            # down each time backs off, and any other starts at once
            started = _parse_iso_utc(rec.get("startedAt")) or now
            delay = datetime.timedelta(
                seconds=self._ladder_at(job, attempt).next_delay()
            )
            due = max(now, min(started, now) + delay)
            if job.concurrencyScope == "cluster":
                # until then, the crashed daemon can hold the slot
                due = max(
                    due, now + datetime.timedelta(seconds=self._slot_ttl)
                )
            if name in self._retry_write_tail:
                return "unread"  # the last write hasn't ended yet
            write = self._persist_retry_pending(job, attempt + 1, due, guard)
            if write is not None:
                await asyncio.wait({write}, timeout=STATE_OP_TIMEOUT)
                if not (write.done() and write.result()):
                    logger.warning(
                        "state: the retry of %s isn't on record yet; "
                        "trying again later (store unhealthy?)",
                        name,
                    )
                    return "unread"
        if not self._has_unrecorded_instance(name):  # else it has a new one
            self._reconcile_open_record(name, job, rec, "reconciled-crash")
        return None

    def _ended_on_record(self, job: JobConfig, rec: dict[str, Any]) -> bool:
        """Whether the ledger has the run that ``rec`` names, so that only
        its closed record is missing."""
        last = self.last_run.get(job.name)
        started = _parse_iso_utc(rec.get("startedAt"))
        return (
            last is not None
            and last.started_at is not None
            and last.finished_at is not None
            and started is not None
            and last.started_at <= started <= last.finished_at
            # else the newest run can be a peer's
            and not self._peers_supervise(job)
        )

    @staticmethod
    def _pid_could_be_record(
        started: float | None, rec: dict[str, Any]
    ) -> bool:
        """False only when the pid's process provably postdates ``rec``.

        A genuine survivor started before its record was written; a
        recycled pid's process started after it. Compared with
        :data:`BOOT_TIME_TOLERANCE` slack, since process start times ride
        the wall clock. Unreadable on either side -> True, keeping the
        leave-the-record-open direction pid probes err toward.
        """
        if started is None:
            return True
        raw = rec.get("startedAt")
        if not isinstance(raw, str):
            return True
        try:
            recorded = datetime.datetime.fromisoformat(raw).timestamp()
        except ValueError:
            return True
        return started <= recorded + BOOT_TIME_TOLERANCE

    async def _reconcile_takeover_inflight(self, job: JobConfig) -> None:
        """On a fresh slot win, close a foreign holder's orphaned run.

        A just-acquired slot proves the previous holder made NO successful
        renewal for a full TTL, not that its process died (it may still
        be running if it lost store access; that overlap is the documented
        at-least-once trade).  The fence supersession is what makes closing
        the record safe: any late write the old incarnation makes is
        detectable against the bumped fence.
        """
        backend = self.state_backend
        if backend is None:
            return
        try:
            recs = await asyncio.wait_for(
                backend.list_records(
                    self._inflight_stream(job.name),
                    limit=1,
                    newest_first=True,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception:  # noqa: BLE001 - reconciliation is best-effort
            return
        rec = recs[0] if recs else None
        if rec is None or rec.get("kind") != "open":
            return
        if rec.get("host") == self._state_host:
            # same-host orphan: our own live run is never reconciled, and
            # a still-alive recorded pid means the job outlived its daemon
            # (NOT interrupted). Only a foreign host's record is judged
            # purely by fence supersession (its pid names another machine).
            if rec.get("proc") == self._proc_token:
                return  # our own live run
            pid = rec.get("pid")
            if (
                isinstance(pid, int)
                and not isinstance(pid, bool)
                and platform.pid_alive(pid)
            ):
                logger.warning(
                    "Job %s: a previous daemon's run (pid %d) on this host "
                    "still appears to be running; leaving its in-flight "
                    "record open on the slot takeover",
                    job.name,
                    pid,
                )
                return
        self._reconcile_open_record(job.name, job, rec, "reconciled-takeover")

    def _reconcile_open_record(
        self,
        name: str,
        job: JobConfig | None,
        rec: dict[str, Any],
        reason: str,
    ) -> None:
        """Close an orphaned ``open`` record and make the run visible.

        Appends a ``closed`` record and a synthetic ``unknown``-outcome
        ledger row (a non-verdict everywhere; no started_at, so no skewed
        durations). Policy-aware watermark: onMissed: skip carries
        finished_at (watermark advances over the interrupted slot);
        run-once/run-all carry interruptedAt instead so the occurrence
        stays owed to catch-up. A record that carries ``suppliedParams``
        is of a run that took supplied values. The superseded-by-run
        guards leave its row out, as they do when such a run finishes
        (see JobRunInfo.supersedes_retries).
        """
        started_iso = rec.get("startedAt")
        if not isinstance(started_iso, str):
            started_iso = get_now(datetime.UTC).isoformat()
        fail_reason = (
            "run interrupted: no completion was recorded for the run started "
            "at {} on {}. The server may have stopped or lost access to saved "
            "state before completion"
        ).format(started_iso, rec.get("host"))
        data: dict[str, Any] = {
            "outcome": "unknown",
            "exit_code": None,
            "started_at": None,
            "duration": None,
            "fail_reason": fail_reason,
        }
        values = rec.get("params")
        if not isinstance(values, dict):
            values = None
        if values is not None:
            data["params"] = values
        supplied = rec.get("suppliedParams") is True
        if supplied:
            data["suppliedParams"] = True
        label = _triggered_by(rec)
        if label is not None:
            data["triggeredBy"] = label
        if job is None or job.onMissed == "skip":
            data["finished_at"] = started_iso
            # the run-instant mirror the durable superseded-by-run guard
            # folds over (see JobRunInfo.to_dict): an interrupted run IS a
            # run, so a ladder armed before it started is resolved. A run
            # with supplied values resolves none, and carries the instant
            # under its own key.
            data["suppliedRanAt" if supplied else "ranAt"] = started_iso
        else:
            data["interruptedAt"] = started_iso
        finished = _parse_iso_utc(started_iso) or get_now(datetime.UTC)
        # a run on record can have ended after this one started
        prune = not self._recorded_late(self.last_run.get(name), finished)
        self._queue_inflight_write(
            name, lambda: self._persist_inflight_closed(name, reason)
        )
        if self._reconciled_runs.get(name) == started_iso:
            return  # an earlier look, whose closed record got lost
        self._reconciled_runs[name] = started_iso
        # through the same per-job chain as a live completion: reconciliation
        # runs at boot alongside them, and an unordered pair here would
        # invert exactly as two completions would.
        self._queue_run_write(
            name,
            lambda: self._persist_reconciled_record(name, data, prune=prune),
        )
        # make it visible on this node's dashboard immediately (bypassing
        # _record_run: no metric emission, no double-persist).
        output = JobOutputStream()
        output.close()
        info = JobRunInfo(
            outcome="unknown",
            exit_code=None,
            started_at=None,
            finished_at=finished,
            fail_reason=fail_reason,
            output=output,
            params=values,
            supplied_params=supplied,
            triggered_by=label,
        )
        # Whose crash this was decides whether the row outranks a newer
        # completion. THIS host's interrupted run is the latest news about
        # this host whatever finished around it, unless this daemon has run
        # the job before the store was readable, and `finished` above is
        # the run's START, so with concurrencyPolicy: Allow (the default)
        # an overlapping instance routinely finishes after it; folding
        # would hide the crash behind that instance on GET /jobs, the
        # dashboard tile, the cronstable_job_last_run_* gauges and the log
        # replay target. A takeover's row belongs to ANOTHER node, says
        # nothing about what ran here, and keeps taking the fold.
        prev = self.last_run.get(name)
        self._install_run_info(
            name,
            info,
            promote=rec.get("host") == self._state_host
            and name not in self._sla_last_start,
        )
        # and release the superseded row's ring, the same way _record_run
        # does after its own install: on a runtime takeover the outgoing
        # last_run can be a real local run holding a full ring, which would
        # otherwise sit in run_history until it fell out of
        # RUN_HISTORY_LIMIT. Symmetric for the same reason, though only
        # `prev` can ever free anything here: the synthetic row's own
        # output is the fresh empty stream closed just above.
        current = self.last_run.get(name)
        superseded = prev if current is info else info
        if (
            superseded is not None
            and current is not None
            and superseded is not current
            and superseded.output is not current.output
        ):
            superseded.output.release_lines()
        # a takeover can reconcile a foreign record older than a run this
        # node already recorded, so advance the supersede watermark rather
        # than assigning it (the durable side is a derive_max, i.e. already
        # monotonic).
        previous = self._last_completed_at.get(name)
        if info.supersedes_retries and (
            previous is None or finished > previous
        ):
            self._last_completed_at[name] = finished
        logger.warning(
            "Job %s: reconciled an interrupted run (%s): %s",
            name,
            reason,
            fail_reason,
        )

    async def _persist_reconciled_record(
        self, name: str, data: dict[str, Any], *, prune: bool = True
    ) -> None:
        backend = self.state_backend
        if backend is None:
            return
        stream = self._run_stream(name)
        try:
            await backend.append_record(
                stream,
                data,
                prune_keep=self._run_prune_keep() if prune else None,
            )
        except Exception as ex:  # noqa: BLE001 - fire-and-forget
            self.metrics.state_write_dropped("run-record")
            logger.warning(
                "state: failed to persist the reconciled run record for "
                "%s: %s",
                name,
                ex,
            )

    async def _wait_for_running_jobs(self) -> None:
        """Register waits for launched jobs and handle their completions."""
        wait_tasks: dict[RunningJob, asyncio.Task] = {}
        # One scan covers jobs already running when this reaper starts,
        # including the final shutdown drain. Later launches register
        # through _add_running_instance.
        self._reaper_pending.update(
            (id(job), job)
            for jobs in self.running_jobs.values()
            for job in jobs
        )
        # Each wait task files its completion in constant time.
        finished: list[RunningJob] = []
        completed = asyncio.Event()

        def _on_done(job: RunningJob, _task: asyncio.Task) -> None:
            finished.append(job)
            completed.set()

        # standing waits on _jobs_running and `completed`: a launch, the
        # shutdown signal, or a finished job wakes the reaper at once,
        # with no poll timeout.
        event_wait: asyncio.Task | None = None
        completion_wait: asyncio.Task | None = None
        try:
            # The reaper parks until the next launch or completion, and a
            # parked coroutine keeps its locals alive. The helpers below
            # own every reference to a run, so none outlives its call.
            while self.running_jobs or not self._stop_event.is_set():
                try:
                    self._reaper_register(wait_tasks, _on_done)
                    # Registration and clearing share one event-loop turn.
                    # Clear even when empty: a pending job can be removed
                    # before the reaper consumes its launch notification.
                    self._jobs_running.clear()
                    if not wait_tasks:
                        # Nothing running: block until a launch or shutdown
                        # (the only events that change the loop condition).
                        await self._jobs_running.wait()
                        continue
                    if not finished:
                        if event_wait is None or event_wait.done():
                            event_wait = asyncio.create_task(
                                self._jobs_running.wait()
                            )
                        if completion_wait is None or completion_wait.done():
                            completion_wait = asyncio.create_task(
                                completed.wait()
                            )
                        await asyncio.wait(
                            [event_wait, completion_wait],
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    # one batch: every job filed so far. Nothing awaits
                    # between this clear and the batch's own copy and
                    # clear, so nothing slips between them; a completion
                    # during the batch is filed for the next.
                    completed.clear()
                    await self._reap_batch(finished, wait_tasks)
                except Exception:  # pragma: no cover
                    logger.exception("please report this as a bug (3)")
                    await asyncio.sleep(1)
        finally:
            for waiter in (event_wait, completion_wait):
                if waiter is not None and not waiter.done():
                    waiter.cancel()

    def _reaper_register(
        self,
        wait_tasks: dict[RunningJob, asyncio.Task],
        on_done: Callable[[RunningJob, asyncio.Task], None],
    ) -> None:
        """Start a wait for every launched job the reaper has yet to watch."""
        for job in list(self._reaper_pending.values()):
            if job not in wait_tasks:
                task = asyncio.create_task(job.wait())
                wait_tasks[job] = task
                task.add_done_callback(partial(on_done, job))
            self._reaper_pending.pop(id(job), None)

    async def _reap_batch(
        self,
        finished: list[RunningJob],
        wait_tasks: dict[RunningJob, asyncio.Task],
    ) -> None:
        """Handle every completion in ``finished``, and empty it."""
        done_jobs = finished[:]
        finished.clear()
        try:
            for job in done_jobs:
                task = wait_tasks.pop(job)
                if task.cancelled():
                    # result() would raise CancelledError and end the reaper
                    logger.error(
                        "The wait on job %s was canceled; please report "
                        "this as a bug (9)",
                        job.config.name,
                    )
                else:
                    try:
                        task.result()
                    except Exception:
                        logger.exception(
                            "Unexpected error while waiting on job %s; "
                            "please report this as a bug (2)",
                            job.config.name,
                        )
                try:
                    await self._handle_finished_job(job)
                except Exception:
                    # Per-job, so one job's failure to finish does not
                    # skip the rest of the batch. No pragma: this arm is
                    # covered by test_reaper_finishes_whole_batch_when_
                    # one_job_raises.
                    logger.exception(
                        "Unexpected error finishing job %s; please report "
                        "this as a bug (6)",
                        job.config.name,
                    )
                    # A handler can fail before removing the instance.
                    # Keep it eligible for another completion attempt.
                    if any(
                        instance is job
                        for instance in self.running_jobs.get(
                            job.config.name, ()
                        )
                    ):
                        self._reaper_pending[id(job)] = job
        finally:
            # Flush buffered DAG-task completions in one RMW per run. In a
            # finally: the buffer holds completions from jobs ALREADY
            # handled, and nothing else drains it, so skipping the flush
            # on a later job's exception would strand their dag_run
            # entries as RUNNING indefinitely.
            await self._dag.flush_completions()

    def _add_running_instance(self, running_job: RunningJob) -> None:
        """Register a launched instance and notify the reaper.

        Every launch adds to ``running_jobs`` through this helper, which
        queues its wait registration and invalidates response memos.
        """
        name = running_job.config.name
        self.running_jobs[name].append(running_job)
        self._reaper_pending[id(running_job)] = running_job
        self._jobs_running.set()
        self._bust_response_memos()

    def _live_instances(self, name: str) -> list[RunningJob]:
        """The instances of a job that have a process left to signal.

        An instance that has ended stays in ``running_jobs`` until the
        reaper records it.  It keeps its outcome, so a cancel, a
        replacement, and a concurrency check all pass it over.  A gate
        that waits on that outcome asks :meth:`_has_unrecorded_instance`.
        """
        # .get(), not a bare subscript: subscripting this defaultdict
        # would INSERT a phantom empty-list key, which makes running_jobs
        # truthy with nothing to reap and spins the reaper hot at
        # shutdown.
        return [rj for rj in self.running_jobs.get(name) or () if not rj.ended]

    def _has_unrecorded_instance(self, name: str) -> bool:
        """Whether the reaper has yet to record an instance of a job.

        True for a live instance and for one that has ended (see
        :meth:`_live_instances`).  The run row and the retry of an ended
        instance are still to come, so the gates that read either one
        wait for it: ``onlyIfLastSucceeded``, the backfill drain, and the
        retry re-arm and claim scans.
        """
        return bool(self.running_jobs.get(name))

    def _remove_running_instance(
        self, running_job: RunningJob, *, missing_ok: bool = False
    ) -> bool:
        """Drop a finished instance; the ONE writer removing from
        ``running_jobs``.

        The removing half of :meth:`_add_running_instance`, under the same
        funnel discipline and the same source-shape pin.
        """
        # returns True when it was the last live instance. missing_ok is the
        # DAG reaper's defensive shape; the default keeps
        # _handle_finished_job's strict KeyError/ValueError crash-on-bug
        # behavior
        name = running_job.config.name
        self._reaper_pending.pop(id(running_job), None)
        if missing_ok:
            jobs_list = self.running_jobs.get(name)
            if jobs_list is None:
                return False
            try:
                jobs_list.remove(running_job)
            except ValueError:  # pragma: no cover - defensive
                # already reaped, but still drop an emptied key: a phantom
                # empty list keeps running_jobs truthy with nothing to
                # reap, which spins the reaper at shutdown (the hazard
                # _live_instances' own .get() comment names). The
                # pre-refactor copy of this arm fell through to the same
                # cleanup.
                if not jobs_list:
                    del self.running_jobs[name]
                return False
        else:
            jobs_list = self.running_jobs[name]
            jobs_list.remove(running_job)
        last = not jobs_list
        if last:
            del self.running_jobs[name]
        self._bust_response_memos()
        return last

    def _install_run_info(
        self,
        name: str,
        info: JobRunInfo,
        promote: bool | None = None,
    ) -> None:
        """Record one finished-run row; the ONE writer of ``run_history``
        and ``last_run``.

        Every recording path funnels through here so the memo bust
        cannot be forgotten (the shared /jobs product folds over
        last_run and the history slice). The source-shape test pins the
        funnel.

        ``last_run`` is by default the NEWEST finished run by
        ``finished_at`` (:func:`_run_finish_key`), not the last row
        installed. Three paths install a row older than one this node
        already recorded: a slot takeover reconciling a FOREIGN node's
        interrupted run (see :meth:`_reconcile_open_record`, which
        advances rather than assigns its own watermark for the same
        reason), a completion landing out of order on a mount a peer
        node also writes, and a killed run that the reaper records after
        a newer run of the job (see :meth:`_finished_at`). ``>=`` keeps a
        same-instant install behaving exactly as the plain assignment
        did, which several tests depend on.

        ``promote`` overrides the fold in ONE direction. ``True`` installs
        the row whatever its instant, for the one caller that knows its
        row is the latest news about this host regardless of what
        finished around it: this host's own crash-reconciled run, whose
        synthetic instant is the interrupted run's START and so routinely
        predates instances that overlapped it (``concurrencyPolicy:
        Allow`` is the default). ``None`` and ``False`` both take the
        fold; ``False`` is the foreign-takeover answer, which does not
        BAR the row from becoming ``last_run``, it only makes it lose to
        a newer local run.

        ``run_history`` is appended to unconditionally: it is a bounded
        display ring, and dropping or re-sorting rows here would hide the
        interrupted run the reconcile exists to surface.

        ``_last_real_run`` takes the same fold over every row except a
        pause's ``skipped`` one.
        """
        self.run_history[name].append(info)
        key = _run_finish_key(info)
        prev = self.last_run.get(name)
        if prev is None or promote or key >= _run_finish_key(prev):
            self.last_run[name] = info
        if info.outcome != "skipped":
            real = self._last_real_run.get(name)
            if real is None or promote or key >= real[0]:
                self._last_real_run[name] = (key, info.outcome)
        self._bust_response_memos()

    @staticmethod
    def _recorded_late(
        prev: JobRunInfo | None, finished: datetime.datetime
    ) -> bool:
        """Whether the row of a run that ended at ``finished`` is recorded
        out of finish order.

        ``prev`` is the job's last run when the row is recorded.  A run
        that the daemon killed is recorded after its output drain, when a
        run that ended after it can be on record (see :meth:`_finished_at`),
        and the row of an interrupted run carries the instant that run
        started.  The ledger append of a late row carries no prune (see
        :meth:`_run_prune_keep`).

        A last run that ended after the present instant makes no row
        late.  A wall clock that stepped back leaves one, and every row
        trails it until the clock passes it.
        """
        if prev is None:
            return False
        newest = _run_finish_key(prev)
        return finished < newest <= get_now(newest.tzinfo)

    def _record_run(self, name: str, info: JobRunInfo) -> None:
        # the latest finished run (for status/log replay) plus the bounded
        # history (for the dashboard's history/stats view); in-memory only.
        prev = self.last_run.get(name)
        self._install_run_info(name, info)
        # this run changes the trends aggregate, so drop any cached payload
        # for the job rather than serve it stale out to the TTL.
        self._trends_cache.pop(name, None)
        # every recorded run also feeds the Prometheus counters/histogram,
        # so /metrics and the run-history API always agree on outcomes.
        self.metrics.job_run_recorded(
            name,
            info.outcome,
            info.duration,
            info.resource_usage,
            limits=info.limits,
        )
        # The three watermarks below advance rather than assign, for the
        # reason last_run does (see _install_run_info): a completion can
        # land older than one already recorded. Their siblings elsewhere
        # fold this way (the rehydrate seeds are a max fold, and
        # _reconcile_open_record advances _last_completed_at), whereas an
        # unconditional assignment here could re-stale the SLA reference,
        # reopen an onlyIfLastSucceeded gate a newer failure had closed,
        # or rewind the retry ladder's supersede watermark.
        #
        # the maxTimeSinceSuccess reference (see _sla_periodic): every
        # recorded success moves it, whatever path ran the job.
        if info.outcome == "success" and info.finished_at is not None:
            sla_prev = self._sla_last_success.get(name)
            if sla_prev is None or info.finished_at > sla_prev:
                self._sla_last_success[name] = info.finished_at
        # onlyIfLastSucceeded's eviction-proof memo (_depends_on_past_ok):
        # a long pause's synthetic rows can push the last real outcome out
        # of the bounded ring and reopen a gate a failure had closed.
        if info.outcome in ("success", "failure") and (
            info.finished_at is not None
        ):
            real_prev = self._last_real_outcome.get(name)
            if real_prev is None or info.finished_at >= real_prev[0]:
                self._last_real_outcome[name] = (
                    info.finished_at,
                    info.outcome,
                )
        # retry ladder's superseded-by-run watermark
        # (_validate_pending_retry). Every row that supersedes_retries
        # counts enters it: a pause-held slot ran nothing and a run with
        # supplied values is outside the ladder, so neither one may settle
        # it.
        if info.supersedes_retries and info.finished_at is not None:
            done_prev = self._last_completed_at.get(name)
            if done_prev is None or info.finished_at > done_prev:
                self._last_completed_at[name] = info.finished_at
        # persist the run to the ledger (fire-and-forget: a slow store
        # must never stall run handling). No-op on the stateless default.
        if self.state_backend is not None:
            # The archive's line snapshot is taken HERE, synchronously: a
            # back-to-back completion can supersede this record and
            # release its ring before the persist task body runs.
            job = self.cron_jobs.get(name)
            archive_lines = (
                list(info.output.lines)
                if job is not None and job.archiveOutput
                else None
            )
            prune = not self._recorded_late(prev, _run_finish_key(info))
            self._queue_run_write(
                name,
                lambda: self._persist_run_record(
                    name, info, archive_lines, prune=prune
                ),
            )
        # Release the superseded record's ring buffer: only the NEWEST
        # finished run's output is replayable, yet the other record's ring
        # would otherwise sit in run_history for many more completions.
        #
        # Symmetric, because _install_run_info's promotion is conditional:
        # when it declines an out-of-order row THIS run is the superseded
        # one and `prev` keeps serving log replay, so releasing `prev`
        # unconditionally would empty the drawer of the run still on
        # display, and releasing nothing would leak `info`'s 1000-line
        # ring until it fell out of RUN_HISTORY_LIMIT. Release whichever
        # of the pair is not last_run. The identity guards keep odd
        # construction shapes safe.
        current = self.last_run.get(name)
        superseded = prev if current is info else info
        if (
            superseded is not None
            and current is not None
            and superseded is not current
            and superseded.output is not current.output
        ):
            superseded.output.release_lines()

    @staticmethod
    def _run_stream(name: str) -> str:
        """The durable ledger stream name for a job's finished runs."""
        return RUN_STREAM_PREFIX + name

    @staticmethod
    def _log_stream(name: str) -> str:
        """The durable stream name for a job's archived captured output."""
        return LOG_STREAM_PREFIX + name

    @staticmethod
    def _retry_stream(name: str) -> str:
        """The durable stream name for a job's retry-ladder records."""
        return RETRY_STREAM_PREFIX + name

    @staticmethod
    def _reboot_stream(name: str) -> str:
        """The durable stream name for a job's @reboot boot markers."""
        return REBOOT_STREAM_PREFIX + name

    @staticmethod
    def _pause_stream(name: str) -> str:
        """The durable stream name for a job's pause/resume records."""
        return PAUSE_STREAM_PREFIX + name

    def _counters_stream(self) -> str:
        """The durable stream name for this host's counter snapshots."""
        return COUNTER_STREAM_PREFIX + self._state_host

    def _run_prune_keep(self) -> int | None:
        """How many per-job records (``runs/<job>`` and the archived
        output in ``logs/<job>``) an append prunes down to, or None.

        ``maxRunsPerJob <= 0`` means unbounded (None). Any positive value
        is floored at 2, and the adjustment is logged once at backend
        start (see :meth:`start_stop_state`).

        A retention of 1 leaves no room for an inverted pair. The prune
        keeps the newest records by WRITE order, so an append this node
        did not order (a peer sharing the mount) can leave the newer run
        deleted and the older one retained, which is unrecoverable rather
        than merely misread. Keeping two records means an ADJACENT
        inverted pair both survive the cut, so the order-tolerant readers
        can still find the newer of the two. A deeper interleaving of a
        peer's appends is not covered (with a keep of 2 and a write order
        of newest, older, older still, the newest is the one deleted),
        and it is why the readers fold by finish time rather than relying
        on retention.

        This node's own appends are out of finish order when a row is
        recorded late (see :meth:`_recorded_late`). The append of a late
        row carries no prune, so each prune lands on the append of a row
        that is not late, and keeps that row. The store counts only the
        appends that carry a prune toward its cadence, so a stream holds
        its late rows beyond the bound until an append in finish order
        is due to prune.

        The prune itself is deliberately NOT made order-tolerant: a
        crash-reconciled row under ``onMissed`` run-once/run-all carries
        ``interruptedAt`` and NO ``finished_at`` (see
        :meth:`_reconcile_open_record`), so a finished_at-keyed prune
        would have no sort key for exactly the records the reconciliation
        path writes.
        """
        if self._state_max_runs <= 0:
            return None
        return max(2, self._state_max_runs)

    async def _persist_run_record(
        self,
        name: str,
        info: JobRunInfo,
        archive_lines: list[tuple[str, str]] | None = None,
        *,
        prune: bool = True,
    ) -> None:
        """Append one finished run to the durable ledger, prune, and archive.

        Background task; errors are logged and swallowed (durability
        failures must never break job handling). Archives from
        ``archive_lines``, the record-time ring snapshot, never the live
        ring (it may have been released by a newer completion); None
        means the job did not archive at record time and a later
        archiveOutput flip must not archive an unsnapshotted ring.
        ``prune`` is False for a row recorded late, whose appends carry
        no prune (see :meth:`_run_prune_keep`).
        """
        backend = self.state_backend
        if backend is None:  # torn down between scheduling and running
            return
        stream = self._run_stream(name)
        try:
            # include_series: the ledger rehydrates the resource charts
            # after a restart; bounded per record and per stream.
            await asyncio.wait_for(
                backend.append_record(
                    stream,
                    info.to_dict(include_series=True),
                    prune_keep=self._run_prune_keep() if prune else None,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
            job = self.cron_jobs.get(name)
            if (
                job is not None
                and job.archiveOutput
                and archive_lines is not None
            ):
                await self._archive_output(
                    job, info, archive_lines, prune=prune
                )
        except Exception as ex:  # noqa: BLE001 - fire-and-forget; log, survive
            self.metrics.state_write_dropped("run-record")
            logger.warning(
                "state: failed to persist run record for %s: %s", name, ex
            )
        # piggyback the throttled counter snapshot: a finished run is the
        # moment the counters changed. Has its own error handling.
        await self._persist_counter_snapshot(throttled=True)

    async def _persist_counter_snapshot(
        self, *, throttled: bool = False
    ) -> None:
        """Append a durable snapshot of the Prometheus counter accumulators.

        Host-scoped stream; newest wins on rehydration. ``throttled``
        skips the write within COUNTER_SNAPSHOT_INTERVAL; shutdown writes
        one final unthrottled snapshot. Lossy by design (a crash reads as
        an ordinary counter reset). Gated on _counters_seeded so the seed
        can never read back a snapshot this process wrote and
        double-count.
        """
        backend = self.state_backend
        if backend is None or not self._counters_seeded:
            return
        if throttled:
            now = asyncio.get_running_loop().time()
            if now < self._counter_snapshot_next:
                return
            self._counter_snapshot_next = now + COUNTER_SNAPSHOT_INTERVAL
        record = self.metrics.counters_snapshot()
        record["at"] = get_now(datetime.UTC).isoformat()
        stream = self._counters_stream()
        try:
            await asyncio.wait_for(
                backend.append_record(
                    stream, record, prune_keep=COUNTER_STREAM_KEEP
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - fire-and-forget; log, survive
            self.metrics.state_write_dropped("counters")
            logger.warning(
                "state: failed to persist the counter snapshot: %s", ex
            )

    async def _archive_output(
        self,
        job: JobConfig,
        info: JobRunInfo,
        raw: list[tuple[str, str]],
        *,
        prune: bool = True,
    ) -> None:
        """Write a finished run's captured output to the durable log store.

        Opt-in per job (archiveOutput). Archives ``raw``, the record-time
        ring snapshot (evicted lines are counted in dropped_lines).
        saveLimit: 0 archives nothing. Lines are scrubbed via
        redact.redact_lines unless redactArchivedSecrets: false;
        encryption-at-rest is the mount's job, this only redacts. Pruned
        to the same per-job bound as the ledger, on the appends that
        prune the ledger (``prune``).
        """
        backend = self.state_backend
        if backend is None:
            return
        if job.saveLimit == 0:
            return
        redact = job.redactArchivedSecrets
        if redact:
            # Executor-offloaded, but sre keeps the GIL while it scans, so
            # a scan stalls the event loop. Each pattern is linear and
            # scans at most cronstable.redact.LINE_SCAN_LIMIT characters;
            # only the PEM marker search reads a longer line.
            texts = await asyncio.get_running_loop().run_in_executor(
                None, redact_lines, [line for _stream, line in raw]
            )
        else:
            texts = [line for _stream, line in raw]
        lines = [
            {"stream": stream_name, "line": text}
            for (stream_name, _), text in zip(raw, texts, strict=True)
        ]
        record = {
            "finished_at": info.finished_at.isoformat(),
            "outcome": info.outcome,
            "exit_code": info.exit_code,
            "redacted": redact,
            "dropped_lines": max(0, info.output.published - len(raw)),
            "lines": lines,
        }
        stream = self._log_stream(job.name)
        # Bounded; the caller catches a timeout as a dropped write.
        await asyncio.wait_for(
            backend.append_record(
                stream,
                record,
                prune_keep=self._run_prune_keep() if prune else None,
            ),
            timeout=STATE_OP_TIMEOUT,
        )

    async def _warm_last_success_beyond_history(
        self, name: str, history: Iterable[JobRunInfo]
    ) -> None:
        """Find the staleness reference outside the warmed history window.

        A job failing more often than RUN_HISTORY_LIMIT since its last
        success has no success in the warmed window, and an unset
        reference re-baselines maxTimeSinceSuccess every restart. Re-read
        deeper once; failing that fall back to the OLDEST record seen (a
        lower bound on staleness: pages later than the truth, never
        earlier). Only jobs configuring the check reach here.
        """
        backend = self.state_backend
        seen = [r.finished_at for r in history if r.finished_at is not None]
        if backend is not None:
            deeper = max(SLA_SUCCESS_SCAN_LIMIT, self._state_max_runs)
            try:
                recs = await asyncio.wait_for(
                    backend.list_records(
                        self._run_stream(name),
                        limit=deeper,
                        newest_first=True,
                    ),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception as ex:  # noqa: BLE001 - the floor below stands
                logger.warning(
                    "state: cannot widen the last-success scan for %s "
                    "(falling back to the oldest warmed record): %s",
                    name,
                    ex,
                )
                recs = []
            successes = []
            for restored in (_job_run_info_from_dict(r) for r in recs):
                if restored is None or restored.finished_at is None:
                    continue
                if restored.outcome == "success":
                    successes.append(restored.finished_at)
                seen.append(restored.finished_at)
            if successes:
                self._sla_last_success.setdefault(name, max(successes))
                return
        if seen:
            self._sla_last_success.setdefault(name, min(seen))

    async def _warm_last_real_run_beyond_history(self, name: str) -> bool:
        """Find the last real run when pause skips fill the warmed window.

        A job paused across a restart can warm only ``skipped`` records,
        which would leave its badge on ``pending``. Re-read deeper once,
        stopping at the first real runs. setdefault, so a live run recorded
        mid-await wins. A store error or timeout leaves the badge on
        ``pending``. Returns False when the read timed out.
        """
        backend = self.state_backend
        if backend is None:
            return True
        # a timed-out scan keeps reading on the store's worker thread, so
        # the depth has a fixed cap whatever the retention
        limit = (
            LAST_RUN_SCAN_LIMIT
            if self._state_max_runs <= 0
            else min(
                max(SLA_SUCCESS_SCAN_LIMIT, self._state_max_runs),
                LAST_RUN_SCAN_LIMIT,
            )
        )
        try:
            recs = await asyncio.wait_for(
                backend.list_records(
                    self._run_stream(name),
                    limit=limit,
                    newest_first=True,
                    predicate=lambda rec: rec.get("outcome") != "skipped",
                    # a few, since appends can land out of finish order
                    max_matches=RUN_HISTORY_LIMIT,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - the badge reads pending
            logger.warning(
                "state: cannot widen the last-run scan for %s: %s",
                name,
                str(ex) or type(ex).__name__,
            )
            return not isinstance(ex, TimeoutError)
        reals = [
            info
            for info in (_job_run_info_from_dict(r) for r in recs)
            if info is not None and info.outcome != "skipped"
        ]
        # a reload during the read can drop the job
        if reals and name in self.cron_jobs:
            newest = max(reals, key=_run_finish_key)
            self._last_real_run.setdefault(
                name, (_run_finish_key(newest), newest.outcome)
            )
        return True

    def _start_last_run_scan(self) -> None:
        """Start the owed last-run scans once a web app serves badges.

        The badges are the scans' only reader. start_stop_web_app calls
        this on every pass, so badges turned on by a reload start them.
        """
        if not self._last_run_scan_owed or not self._serves_badges():
            return
        names, self._last_run_scan_owed = self._last_run_scan_owed, []
        if self._last_run_scan_task is not None:
            self._last_run_scan_task.cancel()
        self._last_run_scan_task = self._track_state_write(
            self._scan_last_real_runs(names)
        )

    def _serves_badges(self) -> bool:
        """Whether the running web app serves the badge routes."""
        return (
            self.web_runner is not None
            and self.web_config is not None
            and resolve_badges_config(self.web_config) is not None
        )

    async def _scan_last_real_runs(self, names: list[str]) -> None:
        """Run the deeper last-run scans that the boot warm-up deferred.

        One scan at a time, ending at the first timeout: a timed-out scan
        holds its store worker thread and bulk slot until the read
        finishes, so this pass holds at most one slot.
        """
        for name in names:
            if name in self._last_real_run or name not in self.cron_jobs:
                continue
            if not await self._warm_last_real_run_beyond_history(name):
                logger.warning(
                    "state: skipping the rest of the last-run scans "
                    "(store slow?)"
                )
                return

    async def _seed_stale_reference(
        self, name: str, history: Iterable[JobRunInfo]
    ) -> None:
        """Warm the maxTimeSinceSuccess staleness reference from ``history``.

        Split out so the warm-up's early-continue guards still seed the
        reference (a job that only FAILED during a state outage must not
        re-baseline on process start). By finished_at, not position:
        run-record writes are unserialized, so the last-APPENDED success
        can be older than one appended before it. setdefault throughout,
        so a live success recorded mid-await is never clobbered.
        """
        history = list(history)
        successes = [
            r.finished_at
            for r in history
            if r.outcome == "success" and r.finished_at is not None
        ]
        if successes:
            self._sla_last_success.setdefault(name, max(successes))
            return
        # a reload during one of the awaits above can drop the job, so .get()
        # rather than a subscript.
        warmed_job = self.cron_jobs.get(name)
        if warmed_job is not None and (
            warmed_job.sla.get("maxTimeSinceSuccessSeconds") is not None
        ):
            await self._warm_last_success_beyond_history(name, history)

    async def _rehydrate_from_state(self) -> None:
        """Warm the in-memory history from the durable ledger, once, on boot.

        Loads each job's newest records into last_run/run_history so the
        status surfaces are correct from the first scrape. Bypasses
        _record_run deliberately: rehydration must not re-emit counters
        or re-persist what it just read. Poison records are skipped,
        never fatal. Reads via the bounded boot-scan pool. A job whose
        warmed rows are all pause skips gets its last real run from one
        background pass after the boot steps, while a web app serves
        badges (_start_last_run_scan).
        """
        backend = self.state_backend
        if backend is None or self._state_rehydrated:
            return
        self._state_rehydrated = True
        # jobs owed a deeper last-run scan; it runs after the boot steps,
        # since timed-out scans hold bulk slots the boot reads need
        deeper: list[str] = []

        async def _keep_live_history(name: str) -> None:
            # existing in-memory history stays the source of truth, but
            # the staleness reference is still seeded from it (a job that
            # only FAILED during a state outage must not re-baseline), and
            # when it holds only pause skips (a job paused while the store
            # was down) the badge's last run comes from the ledger.
            await self._seed_stale_reference(name, self.run_history[name])
            if name not in self._last_real_run:
                deeper.append(name)

        async def _warm_one(name: str, _job: JobConfig) -> str | None:
            if self.run_history.get(name):
                await _keep_live_history(name)
                return None
            try:
                recs = await asyncio.wait_for(
                    backend.list_records(
                        self._run_stream(name),
                        limit=RUN_HISTORY_LIMIT,
                        newest_first=True,
                    ),
                    timeout=STATE_OP_TIMEOUT,
                )
            except TimeoutError:
                # abandoning the warm-up costs little: the dashboard
                # fills in as jobs run.
                return "timeout"
            except OSError as ex:
                logger.warning(
                    "state: failed to rehydrate history for %s: %s", name, ex
                )
                return None
            if self.run_history.get(name):
                # a run finished while we awaited the read: the live run
                # is fresher; appending old records would regress
                # last_run and scramble history order.
                await _keep_live_history(name)
                return None
            # oldest-first: the stable sort below then keeps stream order
            # as the equal-instant tiebreak, matching a live node's
            # append order.
            recs.reverse()
            restored_rows = [
                info
                for info in (_job_run_info_from_dict(rec) for rec in recs)
                if info is not None
            ]
            # By finish time, not stream position. The per-job write chain
            # orders THIS node's appends by record time, which trails the
            # finish of a killed run; a peer sharing the mount appends
            # through its own process and no local chain can order those.
            # Either way the last record in the listing can be an older run.
            # sorted() is stable, so records sharing an instant keep their
            # stream order. At most RUN_HISTORY_LIMIT rows per job, once
            # per boot, and they all end up in the deque anyway.
            restored_rows.sort(key=_run_finish_key)
            for restored in restored_rows:
                self._install_run_info(name, restored)
            history = self.run_history.get(name)
            if not history:
                return None
            # warm the staleness reference too: with a durable ledger
            # maxTimeSinceSuccess must page from the REAL last success,
            # not re-baseline on process start.
            await self._seed_stale_reference(name, history)
            # a short first read already holds the whole stream
            if (
                len(recs) >= RUN_HISTORY_LIMIT
                and name not in self._last_real_run
            ):
                deeper.append(name)
            # and the onlyIfLastSucceeded memo: a pause across the
            # restart can fill the warmed ring with "skipped" rows. By
            # finished_at, not position (unserialized writes): the
            # last-APPENDED real outcome could pick an older success
            # over a newer failure and reopen the gate.
            reals = [
                r
                for r in history
                if r.outcome in ("success", "failure")
                and r.finished_at is not None
            ]
            if reals:
                newest = max(reals, key=lambda r: r.finished_at)
                self._last_real_outcome.setdefault(
                    name, (newest.finished_at, newest.outcome)
                )
            # and the retry ladder's supersede watermark: a pause across
            # the restart makes the LAST row a "skipped" one whose fresh
            # finished_at would settle every pending retry, and so would
            # the row of a run with supplied values. A max fold over the
            # rows that supersedes_retries counts, not a backward walk off
            # the end of the deque: the rows above are installed in finish
            # order, but the fold is what makes this reader correct on its
            # own, and it mirrors the _last_real_outcome fold just above.
            completed = [
                r
                for r in history
                if r.supersedes_retries and r.finished_at is not None
            ]
            if completed:
                self._last_completed_at.setdefault(
                    name, max(_run_finish_key(r) for r in completed)
                )
            return "counted"

        warmed = await self._bounded_boot_scan(
            list(self.cron_jobs.items()),
            _warm_one,
            "state: rehydration timed out reading %s; skipping the rest "
            "of the warm-up (store unhealthy?)",
        )
        if warmed:
            logger.info(
                "state: rehydrated run history for %d job(s) from the ledger",
                warmed,
            )
        # BEFORE the retry re-arm: a reconciled interrupted run advances
        # _last_completed_at (see _reconcile_open_record), and the
        # superseded-by-run guard must see it.
        await self._reconcile_inflight()
        await self._rehydrate_counters()
        # pause state before the retry re-arm too: a re-armed ladder's gate
        # loop must defer on a durable pause from its very first check.
        await self._refresh_pauses_from_store()
        await self._rehydrate_retries()
        # adopt this node's active DAG runs from durable state (the DAG
        # analogue of _reconcile_inflight); resumed from that state,
        # never from memory.
        await self._dag.reconcile_on_boot()
        if self._unread_jobs:
            # after the boot launches, or a job could start twice
            self._retry_claim_next = (
                asyncio.get_running_loop().time() + RETRY_CLAIM_INTERVAL
            )
        self._last_run_scan_owed = deeper
        self._start_last_run_scan()

    async def _rehydrate_counters(self) -> None:
        """Seed the Prometheus accumulators from the newest durable snapshot.

        At most ONCE per process: seeding ADDS, so seeding twice (or from
        a snapshot THIS process wrote) would double-count. The latch is
        set BEFORE the read and also gates _persist_counter_snapshot. An
        unreadable store forfeits the seed (an ordinary counter reset to
        Prometheus).
        """
        backend = self.state_backend
        if backend is None or self._counters_seeded:
            return
        self._counters_seeded = True
        try:
            recs = await asyncio.wait_for(
                backend.list_records(
                    self._counters_stream(), limit=1, newest_first=True
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: cannot rehydrate the metric counters (the seed is "
                "forfeited for this process): %s",
                ex,
            )
            return
        if not recs:
            return
        seeded = self.metrics.seed_counters(recs[0], set(self.cron_jobs))
        if seeded:
            logger.info(
                "state: rehydrated Prometheus counters for %d job(s) from "
                "the durable snapshot",
                seeded,
            )

    async def _rehydrate_retries(
        self, jobs: dict[str, JobConfig] | None = None
    ) -> None:
        """Re-arm pending durable retries after a restart, those of every job
        or of ``jobs``.

        ABSOLUTE-deadline re-arming: notBefore is an instant, so the
        re-armed task sleeps only the remaining time. Invalidation is by
        PER-JOB config digest (job_digest), not job-set id. An ambiguous
        record settles the ladder: no-run-on-ambiguity is the documented
        bias. An @reboot ladder re-arms unless the boot marker shows that
        this boot's run is still owed (a fresh boot run supersedes the
        stale ladder). Foreign-host pending records are neither
        re-armed nor settled; a record older than the newest KNOWN run is
        settled as superseded. Re-armed via the ordinary
        schedule_retry_job, so gate re-checks and shutdown behave as for
        a never-restarted ladder.
        """
        backend = self.state_backend
        if backend is None:
            return
        await self._bounded_boot_scan(
            list((self.cron_jobs if jobs is None else jobs).items()),
            partial(self._rearm_pending_retry, again=jobs is not None),
            "state: retry re-arm timed out reading %s; "
            "trying again later (store unhealthy?)",
            self._unread_jobs,
            again=jobs is not None,
        )

    async def _read_unread_jobs(self) -> None:
        """Repeat both scans for the jobs that they couldn't read.

        Each gets the definition from the start, whose digest the job's
        records carry. With a low ``maxOpsPerSecond``, many jobs take minutes,
        so the supervised processes come first.
        """
        jobs = {}
        for name, job in list(self._unread_jobs.items()):
            now_job = self.cron_jobs.get(name)
            away = now_job is None or not now_job.enabled
            if away and self._supervised(job):
                continue  # a scan would keep its process down for good
            del self._unread_jobs[name]
            if now_job is not None:
                jobs[name] = job
        for first in (True, False):
            part = {
                name: job
                for name, job in jobs.items()
                if self._supervised(job) == first
            }
            await self._reconcile_inflight(part)
            await self._rehydrate_retries(part)

    @staticmethod
    def _ladder_at(job: JobConfig, attempt: int) -> JobRetryState:
        """The retry ladder of ``job`` after ``attempt`` retries.

        Its count is ``attempt``, and its delay is what the next failure
        would sleep.
        """
        retry = job.onFailure["retry"]
        state = JobRetryState(
            retry["initialDelay"],
            retry["backoffMultiplier"],
            retry["maximumDelay"],
        )
        for _ in range(attempt):
            state.next_delay()
        return state

    async def _refresh_last_completed(self, name: str) -> None:
        """Take the time of the job's last run from the ledger, if newer."""
        last = _parse_iso_utc(
            await asyncio.wait_for(
                self.durable_last_completed_at(name), timeout=STATE_OP_TIMEOUT
            )
        )
        known = self._last_completed_at.get(name)
        if last is not None and (known is None or last > known):
            self._last_completed_at[name] = last

    async def _rearm_pending_retry(
        self, name: str, job: JobConfig, again: bool = False
    ) -> str | None:
        """One job's step of the retry re-arm scan (see the caller).

        "timeout" abandons the rest of the pass; "unread" is a failed
        read; None in every other case, re-armed or settled or skipped
        alike. With ``again``, the start couldn't read the job.
        """
        backend = self.state_backend
        if backend is None:
            return None
        if (
            name in self.retry_state
            or self._has_unrecorded_instance(name)
            # its pool would take the saved retry for the interrupted run
            or (job.pool is not None and name in self._unread_jobs)
            or (
                name in self._retry_stand_ins
                and self._boot_survivor_running(name)
            )
        ):
            # live activity always outranks the ledger
            ladder = self.retry_state.get(name)
            if (
                ladder is not None
                and ladder.count == 0
                and ladder.armed_at is None
                and self._has_unrecorded_instance(name)
                and self._supervised(job)
            ):
                # the boot run, for example, takes the saved retry's place
                self._persist_retry_settled(name, "superseded-by-run")
            return None
        stream = self._retry_stream(name)
        try:
            if self._peers_supervise(job):
                rec = await self._scan_read(
                    backend.newest_record_with,
                    stream,
                    "host",
                    self._state_host,
                )
            else:
                recs = await self._scan_read(
                    backend.list_records, stream, limit=1, newest_first=True
                )
                rec = recs[0] if recs else None
        except TimeoutError:
            return "timeout"
        except Exception as ex:  # noqa: BLE001 - degrade, never crash
            logger.warning(
                "state: cannot read pending retries for %s: %s", name, ex
            )
            return "unread"
        if rec is None or rec.get("kind") != "pending":
            return None
        ran = _parse_iso_utc(rec.get("ranAt"))
        # a peer's run since this start hides no missed run
        if ran is not None and ran < self._process_start:
            self._retried_run_end[name] = ran.isoformat()
        rec_host = rec.get("host")
        if isinstance(rec_host, str) and rec_host != self._state_host:
            # another node's live ladder (shared store): not ours to
            # re-arm OR settle.
            return None
        if again and not self._supervised(job):
            # Another node can have run the job since the start. If the
            # ledger can't be read, the next look decides.
            await self._refresh_last_completed(name)
        elif name not in self._last_completed_at:
            # A long pause can flood the warmed ring with "skipped" rows,
            # leaving this memo unset; the superseded-by-run guard would
            # then re-arm a ladder a real run already settled. Seed the
            # memo from the flood-independent durable fold (derive_max
            # over ranAt) first. One extra read, only when a pending
            # record exists. Unknown -> guard stays open.
            with contextlib.suppress(Exception):
                await self._refresh_last_completed(name)
        covered = True
        if isinstance(job.schedule, str) and job.schedule == "@reboot":
            try:
                # A deferred boot run starts whatever the marker says. The
                # marker can be from before leader election.
                covered = not self._is_deferrable_reboot(
                    job
                ) and await self._reboot_marker_covers(job)
            except Exception:  # noqa: BLE001 - see _launch_boot_gated
                pass
        now_job = self.cron_jobs.get(name)
        if (
            now_job is None  # removed since the start
            or name in self.retry_state
            or self._has_unrecorded_instance(name)  # started since the read
        ):
            return None
        if not (now_job.enabled and self._supervised(now_job)):
            # Any edit since the start settles the retry, except for a
            # process, whose boot run isn't due before the next start.
            job = now_job
        validated = self._validate_pending_retry(name, job, rec)
        if validated is None:
            return None
        attempt, not_before = validated
        if not covered:
            self._persist_retry_settled(name, "superseded-by-reboot", attempt)
            return None
        state = self._ladder_at(job, attempt)
        self._pools.restore_retry(state, rec)
        now = get_now(datetime.UTC)
        remaining = max(0.0, (not_before - now).total_seconds())
        self.retry_state[name] = state
        self._restored_retries.add(name)
        state.task = asyncio.create_task(
            self.schedule_retry_job(name, remaining, attempt)
        )
        logger.info(
            "Job %s: re-armed pending retry #%d from the durable "
            "ledger (due in %.1f seconds)",
            name,
            attempt,
            remaining,
        )
        return None

    def _validate_pending_retry(
        self, name: str, job: JobConfig, rec: dict[str, Any]
    ) -> tuple[int, datetime.datetime] | None:
        """Judge a pending-retry record against the LIVE job definition.

        Returns ``(attempt, notBefore)`` when the ladder may be re-armed;
        ``None`` after settling it with the reason it must not be:
        unparseable content, retries disabled or the job's config digest
        changed since arming, a newer run proving the ladder resolved,
        the job disabled, the budget exhausted, or the record staler than
        the job's own startingDeadlineSeconds window, unless the job
        supervises a process.
        """
        retry = job.onFailure["retry"]
        parsed = _parse_retry_record(rec)
        if parsed is None:
            self._persist_retry_settled(name, "invalid-record")
            return None
        attempt, not_before = parsed
        rec_digest = rec.get("jobDigest")
        if not retry["maximumRetries"] or rec_digest != job_digest_cached(job):
            # retries disabled since arming, or any behavior-affecting
            # field changed: the old ladder must not run the new definition
            # (nor lurk until a later config revert).
            self._persist_retry_settled(name, "config-changed", attempt)
            return None
        armed_at = _retry_armed_at(rec, not_before)
        # the newest run that supersedes_retries counts, not last_run: a
        # pause-held slot's "skipped" row would settle every ladder the
        # pause is only holding, and a run with supplied values would
        # settle the ladder it ran outside of, while a real run buried
        # under a later pause must still be seen.
        last_at = self._last_completed_at.get(name)
        if (
            last_at is not None
            and last_at > armed_at
            # it can be a peer's, unless this daemon ran the job too
            and (
                name in self._sla_last_start or not self._peers_supervise(job)
            )
        ):
            # a run finished AFTER this retry was armed: the ladder was
            # resolved some way (its settle may have been dropped while
            # the store was down). No-run beats double-run.
            self._persist_retry_settled(name, "superseded-by-run", attempt)
            return None
        if not job.enabled:
            self._persist_retry_settled(name, "disabled", attempt)
            return None
        maximum = retry["maximumRetries"]
        if maximum != -1 and attempt > maximum:
            self._persist_retry_settled(name, "exhausted", attempt)
            return None
        now = get_now(datetime.UTC)
        deadline = job.startingDeadlineSeconds
        if (
            deadline
            and (now - not_before).total_seconds() > deadline
            and not self._supervised(job)  # it can't be late
        ):
            # same bound catch-up honors: a retry stale beyond the job's
            # own catch-up window is not worth replaying.
            self._persist_retry_settled(name, "deadline-passed", attempt)
            return None
        return attempt, not_before

    async def durable_last_run_at(self, name: str) -> str | None:
        """The last finished-run timestamp for a job, from the durable ledger.

        Max finished_at over the immutable records (order-independent;
        ISO-8601 UTC, so lexicographic max is chronological max). None
        with no backend or records. Consumed by missed-run catch-up.
        """
        backend = self.state_backend
        if backend is None:
            return None
        result = await backend.derive_max(
            self._run_stream(name), "finished_at"
        )
        return self._or_retried_run(
            name, result if isinstance(result, str) else None
        )

    async def durable_last_completed_at(
        self, name: str, *, include_supplied: bool = False
    ) -> str | None:
        """The last actual-run timestamp for a job, from the durable ledger.

        durable_last_run_at's skip-blind twin, for the superseded-by-run
        guards. Folds ``ranAt`` (written on the rows that
        JobRunInfo.supersedes_retries counts), never finished_at, which
        synthetic "skipped" rows also carry: folding that would let a
        pause settle every ladder it is only holding. Records without
        ``ranAt`` (finished_at only) are folded in by outcome so they do
        not re-arm resolved ladders. Read by the claim scan and the
        local retry rehydrate, so both paths see the same truth; the
        deeper re-read fires only when the initial fold returns None.

        A run with supplied values is outside the retry ladder, so the
        guards' reading leaves it out. ``include_supplied`` folds its
        ``suppliedRanAt`` in as well. Catch-up passes it, because catch-up
        counts a run with supplied values like any other run.
        """
        backend = self.state_backend
        if backend is None:
            return None
        stream = self._run_stream(name)
        derived = await backend.derive_max(stream, "ranAt")
        best = derived if isinstance(derived, str) else None

        def _fold_pre_ranat(
            records: list[dict[str, Any]], acc: str | None
        ) -> str | None:
            # A row with no ``ranAt`` and outcome != skipped is a real run
            # carrying only finished_at; fold its finished_at, whereas a row
            # carrying ``ranAt`` is already in the derive_max above. A row
            # that ``suppliedParams`` marks has no ``ranAt`` either: it is a
            # run with supplied values, which this fold leaves out as the
            # derive_max does.
            for rec in records:
                if (
                    "ranAt" in rec
                    or rec.get("suppliedParams") is True
                    or rec.get("outcome") == "skipped"
                ):
                    continue
                at = rec.get("finished_at")
                if isinstance(at, str) and (acc is None or at > acc):
                    acc = at
            return acc

        recs = await backend.list_records(
            stream, limit=RUN_HISTORY_LIMIT, newest_first=True
        )
        best = _fold_pre_ranat(recs, best)
        if best is None:
            # A ledger without ``ranAt`` buried under RUN_HISTORY_LIMIT
            # pause-skip rows folds to None and would re-arm a resolved
            # ladder. Re-read once, deeper, on this None path only; one
            # real run with ``ranAt`` keeps this off the steady state.
            deeper = max(SLA_SUCCESS_SCAN_LIMIT, self._state_max_runs)
            deep = await backend.list_records(
                stream, limit=deeper, newest_first=True
            )
            best = _fold_pre_ranat(deep, best)
        if include_supplied:
            supplied = await backend.derive_max(stream, "suppliedRanAt")
            if isinstance(supplied, str) and (best is None or supplied > best):
                best = supplied
            best = self._or_retried_run(name, best)
        return best

    async def _list_gate_records(
        self, backend: Any, name: str
    ) -> list[dict[str, Any]]:
        """Newest durable run records for the onlyIfLastSucceeded gate.

        Probes DEPENDS_GATE_PROBE newest records and widens to
        RUN_HISTORY_LIMIT only when that page is entirely non-run
        outcomes. Raises through to the caller's fail-closed/degrade
        handling on a store error or timeout.
        """
        stream = self._run_stream(name)
        probe = min(DEPENDS_GATE_PROBE, RUN_HISTORY_LIMIT)
        recs: list[dict[str, Any]] = await asyncio.wait_for(
            backend.list_records(stream, limit=probe, newest_first=True),
            timeout=STATE_OP_TIMEOUT,
        )
        # a real outcome in the probe page, or a page shorter than the probe
        # (the stream is exhausted), means widening would reveal nothing newer.
        if len(recs) < probe or any(
            r.get("outcome") in ("success", "failure") for r in recs
        ):
            return recs
        widened: list[dict[str, Any]] = await asyncio.wait_for(
            backend.list_records(
                stream, limit=RUN_HISTORY_LIMIT, newest_first=True
            ),
            timeout=STATE_OP_TIMEOUT,
        )
        return widened

    async def _depends_on_past_ok(self, job: JobConfig) -> bool:
        """Whether ``job``'s depends-on-past gate permits a scheduled fire.

        True unless onlyIfLastSucceeded is set AND the most recent run
        outcome was a failure, or an earlier instance has yet to be
        RECORDED (else the gate is a race; see
        _has_unrecorded_instance). Judges the NEWEST of two sources by
        finished_at: the in-memory history (the ledger alone can be a
        beat stale) and the durable ledger (sees other nodes; a store
        error degrades fail-open to the in-memory view). Non-run
        outcomes are skipped in both; no prior run allows. The
        still-running block is SKIPPED for concurrencyPolicy: Replace
        (a hung run must not freeze the job). Applies to scheduled and
        @reboot fires; retries, backfills, and manual triggers bypass it.
        """
        if not job.onlyIfLastSucceeded:
            return True
        if job.concurrencyPolicy != "Replace" and (
            self._has_unrecorded_instance(job.name)
        ):
            return False
        # Newest real outcome by finished_at, NOT list position: records
        # are written unserialized, so the last-APPENDED run can be OLDER
        # than one appended before it.
        reals = [
            info
            for info in (self.run_history.get(job.name) or ())
            if info.outcome in ("success", "failure")
            and info.finished_at is not None
        ]
        newest = max(reals, key=lambda i: i.finished_at, default=None)
        latest: tuple[datetime.datetime, str] | None = (
            (newest.finished_at, newest.outcome)
            if newest is not None
            else None
        )
        # the bounded ring can lose the last real outcome to consecutive
        # non-run rows; the memo survives that eviction. Take whichever
        # is newer.
        memo = self._last_real_outcome.get(job.name)
        if memo is not None and (latest is None or memo[0] > latest[0]):
            latest = memo
        backend = self.state_backend
        if (
            backend is None
            and self._state_configured
            and self._state_on_unavailable == "fail-closed"
        ):
            # store configured but down under fail-closed: prefer not
            # running over deciding from possibly-stale memory.
            logger.warning(
                "Job %s: onlyIfLastSucceeded blocked: the state store is "
                "configured but unavailable and onStoreUnavailable is "
                "fail-closed",
                job.name,
            )
            return False
        if backend is not None:
            try:
                recs = await self._list_gate_records(backend, job.name)
            except Exception as ex:  # noqa: BLE001 - policy decides below
                if self._state_on_unavailable == "fail-closed":
                    logger.warning(
                        "Job %s: onlyIfLastSucceeded blocked: cannot read "
                        "the run ledger (%s) and onStoreUnavailable is "
                        "fail-closed",
                        job.name,
                        ex,
                    )
                    return False
                logger.warning(
                    "state: cannot read the run ledger for the "
                    "onlyIfLastSucceeded gate on %s (%s); deciding from the "
                    "in-memory history",
                    job.name,
                    ex,
                )
                recs = []
            for rec in recs:
                outcome = rec.get("outcome")
                if outcome not in ("success", "failure"):
                    continue
                finished = _parse_iso_utc(rec.get("finished_at"))
                candidate = (finished or _OLDEST_INSTANT, str(outcome))
                # Fold over ALL real records, max by finished_at, NOT
                # first-by-sequence: an out-of-order write could clear
                # the gate on a stale success ahead of a newer failure.
                if latest is None or candidate[0] > latest[0]:
                    latest = candidate
        if latest is None:
            return True
        return latest[1] == "success"

    async def _handle_finished_job(self, job: RunningJob) -> None:
        completed = False
        try:
            await self._record_finished_job(job)
            completed = True
        finally:
            # Release capacity even if recording is interrupted. Only a
            # completed receipt lets catch-up advance to its next run.
            await self._pools.finish(
                getattr(job, "pool_ticket", None),
                "finished" if completed else "cancelled",
                None if completed else "completion interrupted",
            )

    @staticmethod
    def _finished_at(job: RunningJob) -> datetime.datetime:
        """The instant ``job`` ended, capped at the present instant.

        A killed run is recorded after its output drain, when a newer run
        can already be on record; the cap covers a wall clock stepped back
        since the run ended.
        """
        now = get_now(datetime.UTC)
        ended: datetime.datetime | None = getattr(job, "ended_at", None)
        return ended if ended is not None and ended < now else now

    async def _record_finished_job(self, job: RunningJob) -> None:
        if getattr(job, "dag_ref", None) is not None:
            # a DAG task instance: route to the DAG scheduler and skip
            # the job record/retry/inflight/cluster-slot path; a task's
            # lifecycle lives in its dag_run document.
            await self._handle_finished_dag_task(job)
            return
        last_instance = self._remove_running_instance(job)
        # Ahead of the early returns for a replaced or canceled run, on
        # purpose.
        self._settle_inflight(job, last_instance)
        if job.config.concurrencyScope == "cluster":
            # every claimed launch pairs with exactly one finish here;
            # before the early-returns for the same reason as above.
            await self._release_cluster_slot(job.config)

        if self._job_api is not None and job.state_token is not None:
            # revoke the run's loopback token/secrets and release any
            # lock it holds; before the early returns, paired one-to-one
            # with _prepare_job_api_run.
            await self._job_api.finish_run(job.state_token)

        if job.replaced:
            # deliberately cancelled to make way for a newer instance
            # (concurrencyPolicy=Replace); not a failure, so don't report it
            # or trigger retries.
            logger.info(
                "Job %s was replaced by a newer instance", job.config.name
            )
            return

        if job.cancelled:
            # explicitly cancelled by a user via the web UI: record it (as
            # "cancelled" in the dashboard) but, like a replacement, do not
            # report it as a failure or schedule retries.
            logger.info("Job %s was cancelled via the web UI", job.config.name)
            self._record_run(
                job.config.name,
                JobRunInfo(
                    outcome="cancelled",
                    exit_code=job.retcode,
                    started_at=job.started_at,
                    finished_at=self._finished_at(job),
                    fail_reason="cancelled via web UI",
                    output=job.output,
                    resource_usage=getattr(job, "resource_usage", None),
                    limits=getattr(job, "limits_record", None),
                    params=getattr(job, "params", None),
                    supplied_params=getattr(job, "supplied_params", False),
                    triggered_by=getattr(job, "triggered_by", None),
                ),
            )
            if self._ends_retry_sequence(job):
                await self.cancel_job_retries(
                    job.config.name, settle="cancelled"
                )
            return

        if job.start_failed:
            # counted separately from ordinary failures: a command that
            # cannot launch at all (recorded below as a failure with the
            # conventional exit code 127) is usually a deploy/config bug,
            # not a job bug.
            self.metrics.job_start_failed(job.config.name)

        fail_reason = job.fail_reason
        logger.info(
            "Job %s exit code %s; has stdout: %s, "
            "has stderr: %s; fail_reason: %r",
            job.config.name,
            job.retcode,
            str(bool(job.stdout)).lower(),
            str(bool(job.stderr)).lower(),
            fail_reason,
        )
        # record this run for the web UI's "latest status / latest logs" view
        self._record_run(
            job.config.name,
            JobRunInfo(
                outcome="failure" if fail_reason is not None else "success",
                exit_code=job.retcode,
                started_at=job.started_at,
                finished_at=self._finished_at(job),
                fail_reason=fail_reason,
                output=job.output,
                resource_usage=getattr(job, "resource_usage", None),
                verification=getattr(job, "verification", None),
                limits=getattr(job, "limits_record", None),
                params=getattr(job, "params", None),
                supplied_params=getattr(job, "supplied_params", False),
                triggered_by=getattr(job, "triggered_by", None),
            ),
        )
        self._queue_job_completion(job, failed=fail_reason is not None)

    def _queue_job_completion(self, job: RunningJob, *, failed: bool) -> None:
        """Run a finished job's report+retry-arm sequence as a tracked task.

        Spawned per finished run so a slow reporter cannot stall the
        reaper daemon-wide, chained behind the same job's previous
        sequence so overlapping instances keep serial retry semantics.
        Tracked in _completion_tasks so shutdown drains in-flight reports
        (_drain_completions).
        """
        name = job.config.name

        async def _handle() -> None:
            if failed:
                await self.handle_job_failure(job)
            else:
                await self.handle_job_success(job)

        self._install_tail_task(
            self._completion_tail,
            name,
            _handle,
            spawn=self._spawn_completion,
            bug_log="Unexpected error handling the completion of job %s; "
            "please report this as a bug (8)",
        )

    async def _drain_completions(self) -> None:
        """Await every in-flight report+retry-arm sequence.

        Run by shutdown after the running-job drain, unbounded: reports
        for runs that finished before the stop signal must still go out.
        Also the seam tests use to observe completion side effects.
        """
        while self._completion_tasks:
            await asyncio.wait(set(self._completion_tasks))

    async def _handle_finished_dag_task(self, job: RunningJob) -> None:
        """Reap one finished DAG task instance (see ``_handle_finished_job``).

        Removes it from the running set, drops its loopback token (and
        any lock it still holds), then hands the outcome to the DAG scheduler,
        which records the durable per-task transition and advances the graph.
        Writes no ``runs/`` / ``retries/`` / ``inflight/`` records: a DAG
        task's whole lifecycle lives in its ``dag_run`` document.
        """
        self._remove_running_instance(job, missing_ok=True)
        if self._job_api is not None and job.state_token is not None:
            await self._job_api.finish_run(job.state_token)
        try:
            await self._dag.on_task_finished(job)
        except Exception:  # noqa: BLE001 - never kill the reaper
            logger.exception("dag: failed to record a task completion")
        # Fire the task's own run reporters after the durable transition
        # so a report can never delay it. No retry arming and no
        # onPermanentFailure: a task's attempts are graph-driven.
        # Cancelled/replaced runs are not failures; shutdown skips
        # reporting. A run its command skipped (skipExitCodes) is neither a
        # failure nor a success, so it fires no hook. The enabled-probe
        # keeps the unconfigured case at dict lookups (a mapped fan-out
        # lands many completions at once).
        if not (
            job.cancelled
            or job.replaced
            or job.skipped
            or self._stop_event.is_set()
        ):
            failed = job.fail_reason is not None
            hook = job.config.onFailure if failed else job.config.onSuccess
            if report_config_enabled(hook["report"]):
                self._queue_dag_task_report(job, failed=failed)

    def _queue_dag_task_report(self, job: RunningJob, *, failed: bool) -> None:
        """Spawn one DAG task run's report fan-out as a tracked task.

        The DAG sibling of :meth:`_queue_job_completion`, minus the per-name
        sequencing: a task report carries no retry-arm step, so mapped
        instances of one task finishing together may report concurrently.
        Tracked in ``_completion_tasks`` so shutdown's
        :meth:`_drain_completions` awaits in-flight reports (and tests observe
        them deterministically).
        """

        async def _report() -> None:
            try:
                if failed:
                    await job.report_failure()
                else:
                    await job.report_success()
            except Exception:  # pragma: no cover - defensive
                logger.exception(
                    "Unexpected error reporting the dag task run %s",
                    job.config.name,
                )

        task = asyncio.create_task(_report())
        self._completion_tasks.add(task)
        task.add_done_callback(self._completion_tasks.discard)

    @staticmethod
    def _retries_used_up(job: RunningJob, state: JobRetryState) -> bool:
        maximum: int = job.config.onFailure["retry"]["maximumRetries"]
        return maximum != -1 and state.count >= maximum

    async def handle_job_failure(self, job: RunningJob) -> None:
        if self._stop_event.is_set():
            # The failure goes unreported, and the next daemon retries it.
            state = job.retry_state
            if (
                state is not None
                and not state.cancelled
                and self.state_backend is not None
                and not self._retries_used_up(job, state)
            ):
                await self._arm_next_retry(job.config.name, state)
            return
        if job.stdout:
            logger.info(
                "Job %s STDOUT:\n%s", job.config.name, job.stdout.rstrip()
            )
        if job.stderr:
            logger.info(
                "Job %s STDERR:\n%s", job.config.name, job.stderr.rstrip()
            )
        state = job.retry_state
        if (
            state is not None
            and not state.cancelled
            and self._supervised(job.config)
        ):
            # A report can take a minute. After a crash in that time, only
            # this record starts the process again.
            now = state.armed_at = get_now(datetime.UTC)
            self._persist_retry_pending(
                job.config,
                state.count + 1,
                now + datetime.timedelta(seconds=state.delay),
            )
        await job.report_failure()

        # Handle retries...
        if state is not None and state.pool_retry is not None:
            try:
                if not await self._pools.retry_current(state.pool_retry):
                    state.cancelled = True
            except (PoolError, *POOL_UNAVAILABLE):
                # Admission rechecks the guard and defers during outages.
                logger.warning(
                    "Job %s: deferring its retry guard check", job.config.name
                )
        if state is None or state.cancelled:
            # No retry follows this run.  The ladder of a dropped fire
            # ends with it, as with a success (see _unclaimed_ladder).
            if self._unclaimed_ladder(job.config.name):
                await self.cancel_job_retries(job.config.name)
            self.metrics.job_permanent_failure(job.config.name)
            await job.report_permanent_failure()
            return

        logger.debug(
            "Job %s has been retried %i times", job.config.name, state.count
        )
        if state.task is not None:
            if state.task.done():
                self._reap_retry_task(job.config.name, state.task)
            else:
                state.task.cancel()
        if self._retries_used_up(job, state):
            await self.cancel_job_retries(job.config.name, settle="exhausted")
            self.metrics.job_permanent_failure(job.config.name)
            await job.report_permanent_failure()
        else:
            await self._arm_next_retry(job.config.name, state)

    async def _arm_next_retry(self, name: str, state: JobRetryState) -> None:
        """Start the timer of ``name``'s next retry, or only save the retry
        during a stop."""
        delay = state.next_delay()
        retry = self.schedule_retry_job(name, delay, state.count)
        if self._stop_event.is_set():
            # the stop could cancel a task before its first step
            await retry
        else:
            state.task = asyncio.create_task(retry)

    async def schedule_retry_job(
        self, job_name: str, delay: float, retry_num: int
    ) -> None:
        logger.info(
            "Cron job %s scheduled to be retried (#%i) %s",
            job_name,
            retry_num,
            "after the next start"
            if self._stop_event.is_set()
            else "in {:.1f} seconds".format(delay),
        )
        # Persist the pending retry with its ABSOLUTE deadline so a
        # restart re-arms only the remaining delay (_rehydrate_retries).
        # A write that never lands loses only durability; later ladder
        # writes are ordered after it (_queue_retry_write).
        pending_job = self.cron_jobs.get(job_name)
        if pending_job is not None:
            now_arm = get_now(datetime.UTC)
            not_before = now_arm + datetime.timedelta(seconds=delay)
            self._persist_retry_pending(pending_job, retry_num, not_before)
            # record the absolute fire time (GET /jobs countdown) and the
            # arm instant (a cross-node hand-off anchors its
            # superseded-by-run guard on ARM time, see _abandon_retry).
            armed_state = self.retry_state.get(job_name)
            if armed_state is not None:
                armed_state.next_retry_at = not_before
                armed_state.scheduled_delay = delay
                armed_state.armed_at = now_arm
        if self._stop_event.is_set():
            return  # the next daemon re-arms it
        # Event-loop timers may wake one clock tick early (notably on
        # Windows before Python 3.13, where the loop clock ticks every
        # 15.6 ms). Preserve the minimum delay using a high-resolution
        # monotonic clock, including when restoring a persisted deadline.
        deadline = time.perf_counter() + delay
        remaining = delay
        while True:
            await asyncio.sleep(remaining)
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                break
        deferrals = 0
        while True:
            try:
                job = self.cron_jobs[job_name]
            except KeyError:
                logger.warning(
                    "Cron job %s was scheduled for retry, but "
                    "disappeared from the configuration",
                    job_name,
                )
                # clear the now-stale retry state and stop; falling through
                # here would call maybe_launch_job(job) with an unbound 'job'.
                self.retry_state.pop(job_name, None)
                self._persist_retry_settled(job_name, "job-removed", retry_num)
                return
            decision = "defer"
            async with (
                self._retry_launch_lock(job),
                self._keep_cut_retry(job, retry_num),
            ):
                # A held retry DEFERS: the attempt fires once the hold
                # lifts, never consumed by it (see _retry_hold_reason).
                # Covers boot-rehydrated ladders too (they re-arm through
                # here).
                hold = self._retry_hold_reason(job)
                # Re-check the leadership gate before relaunching: a retry
                # can outlive the leadership it started under, and
                # maybe_launch_job does NOT gate; relaunching
                # unconditionally would double-run a Leader job against
                # the new owner.
                allowed = hold is None and self._cluster_allows(job)
                if allowed:
                    # Settle the durable pending record BEFORE launching
                    # (record-before-run, like the @reboot marker): a crash
                    # after the launch must not re-arm the attempt that
                    # ran. fail-closed defers on an unsettleable record;
                    # degrade launches anyway. With cross-node retry resume
                    # active, the decision serializes on the claim lease
                    # and re-checks the newest ladder record is still OUR
                    # OWN pending; a peer's claim ends it here ("abort")
                    # without settling.
                    decision = await self._retry_consume_decision(
                        job, retry_num, quiet=deferrals > 0
                    )
                    if decision == "launch":
                        # counted on the launch result (not where the retry
                        # is armed) so the counter reports retries actually
                        # launched, net of cancellations, abandonments, and
                        # a concurrencyPolicy=Forbid skip. Pool admission
                        # already happened in _retry_consume_ok. Its
                        # durable receipt replaces the consume-before-spawn
                        # record; the dispatcher counts the retry only when
                        # it actually starts a process.
                        if job.pool is None and await self.maybe_launch_job(
                            job
                        ):
                            self.metrics.job_retry_launched(job_name)
                        return
            if hold is not None:
                state = self.retry_state.get(job_name)
                if (
                    state is None
                    or state.cancelled
                    or self._stop_event.is_set()
                ):
                    return
                recheck = max(delay, RETRY_GATE_RECHECK_FLOOR)
                log = logger.info if deferrals == 0 else logger.debug
                deferrals += 1
                log(
                    "Cron job %s retry (#%i) deferred: %s; re-checking in "
                    "%.1f seconds",
                    job_name,
                    retry_num,
                    hold,
                    recheck,
                )
                await asyncio.sleep(recheck)
                continue
            if decision == "abort":
                state = self.retry_state.get(job_name)
                if state is not None:
                    state.cancelled = True
                self.retry_state.pop(job_name, None)
                logger.warning(
                    "Cron job %s retry (#%i) dropped: another node "
                    "claimed this retry ladder (cross-node retry "
                    "resume); it fires there",
                    job_name,
                    retry_num,
                )
                return
            if not allowed and self._cluster_owner_moved(job):
                # ownership genuinely moved: end this node's retry
                # sequence (hand-off or forfeit; see _abandon_retry).
                self._abandon_retry(job, retry_num)
                return
            # A transient fail-closed denial: this node may still be the
            # rightful owner, and ending the sequence would end it
            # EVERYWHERE for an @reboot keep-alive (reboot_ran was
            # recorded, so no other node restarts it). Keep it alive and
            # re-check.
            state = self.retry_state.get(job_name)
            if state is None or state.cancelled or self._stop_event.is_set():
                # the sequence ended (success / cancellation / shutdown)
                # while we deliberated: nothing left to keep alive.
                return
            recheck = max(delay, RETRY_GATE_RECHECK_FLOOR)
            if allowed and job.pool is not None and state.pool_retry is None:
                # A full queue can stay full for hours, and each look costs an
                # operation on the pool's document.
                recheck = max(
                    recheck, min(30, recheck * 2 ** min(deferrals, 5))
                )
            # first deferral at INFO, repeats at DEBUG (a long outage
            # with a tiny initialDelay would otherwise spam this line).
            log = logger.info if deferrals == 0 else logger.debug
            deferrals += 1
            log(
                "Cron job %s retry (#%i) deferred%s; re-checking in %.1f "
                "seconds",
                job_name,
                retry_num,
                # _retry_consume_ok has logged the other reasons
                ""
                if allowed
                else ": the cluster does not currently allow this node to run "
                "it and no other node positively owns it",
                recheck,
            )
            await asyncio.sleep(recheck)

    def _retry_launch_lock(
        self, job: JobConfig
    ) -> contextlib.AbstractAsyncContextManager[None]:
        """The lock a due retry of ``job`` holds from its hold check to its
        launch.

        For a job with no pool under concurrencyPolicy: Forbid, it is the
        job's retry lock. Any other retry holds nothing, and a pooled one
        waits in its queue entry. Every launch that carries supplied values
        holds the same lock around its launch, whatever its own JobConfig
        says (see maybe_launch_job).

        Such a launch that is still spawning holds the retry back. One that
        arrives while the retry settles waits, and Forbid refuses it if the
        retry launched. Without the lock, Forbid could refuse a retry whose
        record the consume already settled, which loses the attempt.

        Both take it before the job's launch lock, which the retry holds
        only to launch. A scheduled fire and a start without values take
        the launch lock alone, so neither waits for the store calls of a
        retry that settles.
        """
        if job.pool is None and job.concurrencyPolicy == "Forbid":
            return self._retry_launch_locks[job.name]
        return contextlib.nullcontext()

    @contextlib.asynccontextmanager
    async def _keep_cut_retry(
        self, job: JobConfig, retry_num: int
    ) -> AsyncIterator[None]:
        """Save a retry again whose launch the stop cancels.

        Its record can already say ``launched``, and the next daemon starts
        only a pending retry.  A backfill waits until this ends (see
        :meth:`_wait_job_idle`).
        """
        self._launching_retries.add(job.name)
        try:
            yield
        except asyncio.CancelledError:
            state = self.retry_state.get(job.name)
            # whatever else cancels the task ends, advances, or replaces the
            # ladder
            if (
                state is not None
                and state.count == retry_num
                and state.task is asyncio.current_task()
            ):
                write = self._persist_retry_pending(
                    job, retry_num, get_now(datetime.UTC)
                )
                if write is not None:
                    await asyncio.wait({write})
            raise
        finally:
            self._launching_retries.discard(job.name)

    def _retry_hold_reason(self, job: JobConfig) -> str | None:
        """Why ``job``'s due retry has to wait, or ``None`` when it may go.

        A pause holds it until the job resumes. Under concurrencyPolicy:
        Forbid, a live instance with supplied values on this node holds it
        too. That run is outside the ladder, so a launch that Forbid
        refused behind it would spend the attempt with nothing left to arm
        the next one. An instance that has ended holds neither Forbid nor
        the retry (see _live_instances). A pooled retry waits in its queue
        entry instead (see PoolScheduler._tick_pool).
        """
        pause = self._pause_active(job.name)
        if pause is not None:
            return "the job is paused until {}".format(pause.until.isoformat())
        if (
            job.pool is None
            and job.concurrencyPolicy == "Forbid"
            and any(
                getattr(running, "supplied_params", False)
                for running in self._live_instances(job.name)
            )
        ):
            return (
                "a run with supplied values is in progress and "
                "concurrencyPolicy is Forbid"
            )
        return None

    def _persist_retry_pending(
        self,
        job: JobConfig,
        attempt: int,
        not_before: datetime.datetime,
        guard: dict[str, str] | None = None,
    ) -> asyncio.Task | None:
        """Fire-and-forget append of a pending-retry record for ``job``.

        Carries the ABSOLUTE deadline and the job's config digest:
        everything a restart needs to re-arm the ladder. Returns the
        write task so the caller can ORDER later ladder writes after it.
        Its result is False if the store refused the record.
        """
        if self.state_backend is None:
            self._note_retry_write_dropped(job.name, "pending")
            return None
        record = {
            "kind": "pending",
            "attempt": attempt,
            "notBefore": not_before.isoformat(),
            "jobDigest": job_digest_cached(job),
            # the arming node: on a shared store another node's boot must
            # neither re-arm this ladder (its owner is alive) nor settle it.
            "host": self._state_host,
            "at": get_now(datetime.UTC).isoformat(),
        }
        last = self._last_real_outcome.get(job.name)
        ran = self._or_retried_run(job.name, last and last[0].isoformat())
        if ran is not None:
            record["ranAt"] = ran
        state = self.retry_state.get(job.name)
        if state is not None:
            guard = state.pool_retry
        if guard is not None:
            record["poolRetry"] = guard
        return self._queue_retry_write(job.name, record)

    def _persist_retry_settled(
        self, name: str, reason: str, attempt: int | None = None
    ) -> None:
        """Fire-and-forget append of a settled-ladder record for ``name``.

        Whatever ended the ladder (success, supersession, exhaustion,
        abandonment, an invalidation at re-arm time) writes one of these on
        top of the stream so the next boot finds nothing pending.
        """
        if self.state_backend is None:
            self._note_retry_write_dropped(name, reason)
            return
        record: dict[str, Any] = {
            "kind": "settled",
            "reason": reason,
            "host": self._state_host,
            "at": get_now(datetime.UTC).isoformat(),
        }
        if attempt is not None:
            record["attempt"] = attempt
        self._queue_retry_write(name, record)

    def _note_retry_write_dropped(self, name: str, what: str) -> None:
        """Make a retry-ladder write dropped for want of a backend VISIBLE.

        Only when a ``state`` section is configured: a stale pending left
        newest could be resurrected but for the superseded-by-run guard;
        worth a counter and a line, never silence.
        """
        if not self._state_configured:
            return
        self.metrics.state_write_dropped("retry")
        logger.warning(
            "state: dropping retry-ladder record (%s) for %s: the state "
            "store is unavailable",
            what,
            name,
        )

    def _queue_retry_write(
        self, name: str, record: dict[str, Any]
    ) -> asyncio.Task:
        """Queue a retry-stream write ORDERED after the job's previous one.

        Newest-record-wins makes ordering load-bearing: an unordered
        pending/settle pair could land filename-inverted, leaving
        ``pending`` newest and resurrecting a consumed retry on the next
        boot.  For the same reason, a record that still waits when a later
        one is queued isn't written: under a low maxOpsPerSecond, the queue
        would grow for as long as the job fails.
        """

        async def append() -> bool:
            if self._retry_write_tail.get(name) not in (write, None):
                return True
            taken = await self._append_retry_record(name, record)
            if not taken and self._retry_write_tail.get(name) is write:
                self._refused_retries[name] = record
            return taken

        self._refused_retries.pop(name, None)
        write = self._install_tail_task(
            self._retry_write_tail,
            name,
            append,
            spawn=self._track_state_write,
            after=(
                self._retry_write_tail.get(name),
                self._launched_write.get(name),
            ),
        )
        return write

    async def _append_retry_record(
        self, name: str, record: dict[str, Any]
    ) -> bool:
        """Whether the store took the record."""
        backend = self.state_backend
        if backend is None:  # torn down between scheduling and running
            self._note_retry_write_dropped(name, str(record.get("kind")))
            return False
        stream = self._retry_stream(name)
        try:
            await backend.append_record(
                stream, record, **self._records_kept(name, RETRY_STREAM_KEEP)
            )
        except Exception as ex:  # noqa: BLE001 - fire-and-forget; log, survive
            self.metrics.state_write_dropped("retry")
            logger.warning(
                "state: failed to persist retry state for %s: %s", name, ex
            )
            return False
        return True

    def _persist_pause_record(self, name: str, record: dict[str, Any]) -> None:
        """Fire-and-forget append of one pause-stream record.

        Stamps the shared audit fields (``host`` is audit info ONLY: a
        pause is honored by every node sharing the store). Without a
        backend the record holds in memory; with a configured store it
        is held for replay (_defer_pause_write).
        """
        record["at"] = get_now(datetime.UTC).isoformat()
        record["host"] = self._state_host
        if self.state_backend is None:
            self._defer_pause_write(name, record)
            return
        self._queue_pause_write(name, record)

    def _persist_pause(self, name: str, info: "PauseInfo") -> None:
        """Fire-and-forget append of a durable ``paused`` record."""
        self._persist_pause_record(
            name,
            {
                "kind": "paused",
                "since": info.since.isoformat(),
                "until": info.until.isoformat(),
                "note": info.note,
                "by": info.by,
                "channel": info.channel,
            },
        )

    def _persist_resume(self, name: str, by: str, channel: str) -> None:
        """Fire-and-forget append of a durable ``resumed`` record."""
        self._persist_pause_record(
            name, {"kind": "resumed", "by": by, "channel": channel}
        )

    def _defer_pause_write(self, name: str, record: dict[str, Any]) -> None:
        """Hold a pause record for replay once the store comes back.

        Dropping it would let the post-return refresh quietly revert the
        operator's pause (or resume) to the stale record still newest in
        the stream. A failed append against a live store buffers the same
        way. Newest-per-job wins, so a pause/resume pair during the
        outage collapses to the final intent. Stateless installs buffer
        nothing, and a buffer left from before the state section was
        removed is DISCARDED here. The generation bump keeps an in-flight
        refresh from applying its now-stale snapshot.
        """
        if not self._state_configured:
            self._pause_pending_writes.pop(name, None)
            return
        self._pause_gen[name] = self._pause_gen.get(name, 0) + 1
        self._pause_pending_writes[name] = record
        self.metrics.state_write_dropped("pause")
        logger.warning(
            "state: cannot write the %s of job %s; it holds in memory only "
            "and will be written when the store accepts it",
            record.get("kind"),
            name,
        )

    def _replay_pending_pause_writes(self) -> None:
        """Queue the pause records buffered by an outage or a failed write.

        Called from start_stop_state BEFORE the rehydrate's refresh pass,
        from every _pause_periodic pass, and at the stop. The first two run
        it before the refresh, so each replayed write installs its
        _pause_write_tail entry first and the refresh leaves the job's
        memory alone.
        """
        if self.state_backend is None:
            return
        pending = list(self._pause_pending_writes.items())
        self._pause_pending_writes.clear()
        for name, record in pending:
            logger.info(
                "state: writing the %s of job %s held in memory only",
                record.get("kind"),
                name,
            )
            self._queue_pause_write(name, record, held=True)

    def _queue_pause_write(
        self, name: str, record: dict[str, Any], held: bool = False
    ) -> asyncio.Task:
        """Queue a pause-stream write ORDERED after the job's previous one.

        The _queue_retry_write idiom (a resume racing its pause could
        land filename-inverted). The tail entry doubles as the "local
        write in flight" signal the housekeeping refresh consults; the
        generation bump is its edge-triggered half (see _pause_gen).
        """
        self._pause_gen[name] = self._pause_gen.get(name, 0) + 1
        return self._install_tail_task(
            self._pause_write_tail,
            name,
            lambda: self._append_pause_record(name, record, held),
            spawn=self._track_state_write,
        )

    async def _append_pause_record(
        self, name: str, record: dict[str, Any], held: bool = False
    ) -> None:
        backend = self.state_backend
        if backend is None:  # torn down between queueing and running
            self._defer_pause_write(name, record)
            return
        stream = self._pause_stream(name)
        try:
            if held:
                # a later pause or resume on another node wins
                newest = await backend.list_records(
                    stream, limit=1, newest_first=True
                )
                if newest and str(newest[0].get("at") or "") > record["at"]:
                    return
            await backend.append_record(
                stream, record, prune_keep=PAUSE_STREAM_KEEP
            )
        except Exception as ex:  # noqa: BLE001 - fire-and-forget; log, survive
            logger.warning(
                "state: failed to persist pause state for %s: %s", name, ex
            )
            # not just a lost audit row: the superseded record is still
            # newest, so the next refresh would revert the operator's
            # intent. Buffer and let housekeeping retry.
            self._defer_pause_write(name, record)

    async def _retry_consume_ok(
        self, job_name: str, retry_num: int, *, quiet: bool
    ) -> bool:
        """Settle the pending-retry record ahead of the launch; may defer.

        True -> launch. The settle is the record-before-run half of
        restart-durable retries: once it lands, a crash cannot re-arm the
        attempt about to run. When it cannot land, degrade launches
        anyway (at-least-once) and fail-closed defers like a closed
        cluster gate. Stateless is always True with no I/O.
        """
        job = self.cron_jobs.get(job_name)
        if job is not None and job.pool is not None:
            state = self.retry_state.get(job_name)
            if state is None or state.cancelled:
                return False
            if state.count < retry_num:
                # The run before this retry has started again, because the
                # pool didn't learn of its end.
                return True
            first = state.pool_retry is None
            try:
                if not await self._pools.retry_current(state.pool_retry):
                    state.cancelled = True
                    return False
                if self.retry_state.get(job_name) is not state:
                    return True  # it has started again in the meantime
                await self._pools.enqueue_job(job)
            except (PoolError, *POOL_UNAVAILABLE) as ex:
                if not quiet:
                    logger.warning(
                        "Job %s retry #%i waiting for pool admission: %s",
                        job_name,
                        retry_num,
                        ex,
                    )
                return False
            if first:
                # From here on, the entry is the boot run. Someone can cancel
                # it, and a restart must not undo that.
                self._persist_retry_settled(job_name, "launched", retry_num)
                return True
            # Leave the pending ledger row in place: a restart finds this
            # same receipt, and a later completion/attempt supersedes it.
            # Settling before admission would lose a rejected retry; settling
            # after admission could overwrite a fast peer's next attempt.
            return True
        backend = self.state_backend
        fail_closed = (
            self._state_configured
            and self._state_on_unavailable == "fail-closed"
        )
        if backend is None:
            if fail_closed:
                if not quiet:
                    logger.warning(
                        "Cron job %s retry (#%i) deferred: the state store "
                        "is unavailable and onStoreUnavailable is "
                        "fail-closed",
                        job_name,
                        retry_num,
                    )
                return False
            return True
        # Order behind any in-flight ladder write (the pending append for
        # this very attempt, with a tiny/zero delay): the settle below must
        # sort newest. Bounded; a wedged earlier write only costs ordering,
        # and the superseded-by-run re-arm guard is the backstop.
        prev = self._retry_write_tail.get(job_name)
        if prev is not None and not prev.done():
            await asyncio.wait({prev}, timeout=STATE_OP_TIMEOUT)
        record = {
            "kind": "settled",
            "reason": "launched",
            "attempt": retry_num,
            "host": self._state_host,
            "at": get_now(datetime.UTC).isoformat(),
        }
        stream = self._retry_stream(job_name)
        failure: Exception | None = None

        async def settle() -> None:
            nonlocal failure
            try:
                # prune_keep rides the append, applied only after it LANDED,
                # so it cannot affect the settle decision below.
                await backend.append_record(
                    stream,
                    record,
                    **self._records_kept(job_name, RETRY_STREAM_KEEP),
                )
            except Exception as ex:  # noqa: BLE001 - policy decides below
                failure = ex

        # A stop doesn't end this write, and a retry that it cuts is saved
        # behind it (see _keep_cut_retry). Later records also go behind the
        # earlier write, which can still land.
        refused = self._refused_retries.pop(job_name, None)
        write = self._install_tail_task(
            self._launched_write,
            job_name,
            settle,
            spawn=asyncio.create_task,
            after=(),
        )
        try:
            await asyncio.wait_for(
                asyncio.shield(write), timeout=STATE_OP_TIMEOUT
            )
        except TimeoutError as ex:
            write.cancel()
            failure = ex
        if failure is not None:
            self.metrics.state_write_dropped("retry")
            if fail_closed:
                if refused is not None:
                    self._refused_retries[job_name] = refused
                if not quiet:
                    logger.warning(
                        "Cron job %s retry (#%i) deferred: cannot settle "
                        "its durable record (%s) and onStoreUnavailable "
                        "is fail-closed",
                        job_name,
                        retry_num,
                        failure,
                    )
                return False
            logger.warning(
                "state: cannot settle the durable record for %s retry "
                "(#%i) (%s); launching anyway (a crash could replay this "
                "attempt after a restart)",
                job_name,
                retry_num,
                failure,
            )
            return True
        return True

    # --- cross-node retry resume -------------------------------------------

    def _retry_resume_active(self) -> bool:
        """Whether cross-node retry resume applies right now.

        Needs a SHARED store (other nodes can see the ladder records at
        all), leader election (ownership is what moves), and a live
        manager (the claim scan gates on ``_cluster_allows``).
        """
        backend = self.state_backend
        return (
            backend is not None
            and backend.supports_shared_locking()
            and self._elect_leader_configured
            and self.cluster_manager is not None
        )

    def _retry_cross_node_eligible(self, job: JobConfig) -> bool:
        """Whether ``job``'s retry ladder may move between nodes.

        ``EveryNode`` ladders are strictly per-node (every node runs its
        own copy; a foreign pending on the shared stream is another node's
        live ladder, exactly as in rehydration).  ``@reboot`` ladders are
        anchored to a HOST's boot (the re-arm validity is judged against
        this host's boot marker), so they never move either: an
        abandoned @reboot keep-alive still ends cluster-wide, as
        documented.
        """
        return (
            self._retry_resume_active()
            and job.clusterPolicy != "EveryNode"
            and not (
                isinstance(job.schedule, str) and job.schedule == "@reboot"
            )
        )

    @staticmethod
    def _retry_claim_lease(name: str) -> str:
        return RETRY_CLAIM_PREFIX + name

    async def _acquire_retry_claim(
        self,
        backend: StateBackend,
        job: JobConfig,
        retry_num: int,
        *,
        quiet: bool,
    ) -> Lease | None:
        """``acquire_lease`` for a retry claim; timeout or store error
        maps to ``None`` (same containment as _acquire_slot_lease). An
        escape here drops the due retry AND re-raises outside run()'s
        try/except via cancel_job_retries, crashing the daemon.
        """
        try:
            return await asyncio.wait_for(
                backend.acquire_lease(
                    self._retry_claim_lease(job.name),
                    self._slot_holder(),
                    RETRY_CLAIM_TTL,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except TimeoutError:
            return None
        except Exception as ex:  # noqa: BLE001 - flock ENOLCK/EIO/ESTALE on
            # a sick shared mount is as ambiguous as a timeout; the policy
            # fork (defer under fail-closed, unserialized proceed under
            # degrade) decides, never the exception.
            if not quiet:
                logger.warning(
                    "Cron job %s retry (#%i): the retry-claim store call "
                    "raised (%s); treating the claim as unanswered",
                    job.name,
                    retry_num,
                    ex,
                )
            return None

    async def _retry_consume_decision(
        self, job: JobConfig, retry_num: int, *, quiet: bool
    ) -> str:
        """Decide a due retry's fate: ``launch`` | ``defer`` | ``abort``.

        Without cross-node resume this is exactly _retry_consume_ok.
        With it, two additions close the claim/consume race: the consume
        serializes on the SAME per-job claim lease the scan uses, and
        the newest ladder record must still be one THIS host wrote; a
        foreign newest record means the ladder positively moved, and the
        only safe move is ``abort`` without settling (our settle on top
        would bury the claimer's pending). RETRY_CLAIM_GRACE cannot
        protect a gate-deferred owner (its re-check cadence is its own
        ladder delay), so this re-check is load-bearing for
        at-most-once. Read/acquire failures follow onStoreUnavailable:
        degrade proceeds unserialized, fail-closed defers.
        """
        if not self._retry_cross_node_eligible(job):
            ok = await self._retry_consume_ok(job.name, retry_num, quiet=quiet)
            return "launch" if ok else "defer"
        backend = self.state_backend
        if backend is None:
            ok = await self._retry_consume_ok(job.name, retry_num, quiet=quiet)
            return "launch" if ok else "defer"
        fail_closed = self._state_on_unavailable == "fail-closed"
        lease = await self._acquire_retry_claim(
            backend, job, retry_num, quiet=quiet
        )
        if lease is None:
            observed: Lease | None = None
            try:
                observed = await asyncio.wait_for(
                    backend.read_lease(self._retry_claim_lease(job.name)),
                    timeout=STATE_OP_TIMEOUT,
                )
            except TimeoutError:
                pass
            except Exception:  # noqa: BLE001 - as ambiguous as a timeout;
                # observed stays None so the policy fork below decides.
                pass
            if observed is not None and observed.holder != self._slot_holder():
                # a live claimer is working this very ladder: defer and
                # re-check; if it claimed, the next pass aborts.
                return "defer"
            if observed is None and fail_closed:
                if not quiet:
                    logger.warning(
                        "Cron job %s retry (#%i) deferred: cannot "
                        "serialize with cross-node claims (store "
                        "unavailable) and onStoreUnavailable is "
                        "fail-closed",
                        job.name,
                        retry_num,
                    )
                return "defer"
            if observed is not None:
                lease = observed  # our own late-landing acquire: adopt it
        try:
            try:
                recs = await asyncio.wait_for(
                    backend.list_records(
                        self._retry_stream(job.name),
                        limit=1,
                        newest_first=True,
                    ),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception:  # noqa: BLE001 - policy fork below
                if fail_closed:
                    return "defer"
                recs = []
            rec = recs[0] if recs else None
            if (
                rec is not None
                and isinstance(rec.get("host"), str)
                and rec.get("host") != self._state_host
            ):
                return "abort"
            ok = await self._retry_consume_ok(job.name, retry_num, quiet=quiet)
            return "launch" if ok else "defer"
        finally:
            if lease is not None:
                try:
                    await asyncio.wait_for(
                        backend.release_lease(lease),
                        timeout=STATE_OP_TIMEOUT,
                    )
                except Exception:  # noqa: BLE001 - TTL is the fallback
                    pass

    async def _retry_claim_scan(self) -> None:
        """Scan for foreign retry ladders this node should resume.

        The cross-node half of restart-surviving retries: a pending record
        whose owner crashed (stale past its deadline plus
        :data:`RETRY_CLAIM_GRACE`) or a ``handoff`` record from an owner
        that positively relinquished is claimed (under a per-job TTL
        lease, with a re-read inside it) and re-armed locally exactly
        like rehydration re-arms this host's own pendings.  Spawned from
        the housekeeping pass about once a minute; every failure degrades
        to "not this pass".  Reads the jobs first that the scans at the
        start couldn't read.
        """
        if self._unread_jobs:
            await self._read_unread_jobs()
        if not self._retry_resume_active():
            return
        # Enumerate first, read second (the _refresh_pauses_from_store
        # shape): almost every retry stream does not exist, so one
        # enumeration beats a per-job read per minute per node. A failed
        # enumeration degrades to "not this pass".
        backend = self.state_backend
        if backend is None:
            names = list(self.cron_jobs)
        else:
            try:
                streams = await asyncio.wait_for(
                    backend.list_stream_names(RETRY_STREAM_PREFIX),
                    timeout=STATE_OP_TIMEOUT,
                )
            except Exception:  # noqa: BLE001 - not this pass
                return
            names = [stream[len(RETRY_STREAM_PREFIX) :] for stream in streams]
        for name in names:
            job = self.cron_jobs.get(name)
            if job is None:
                continue  # a removed job's stream; GC's business
            try:
                await self._maybe_claim_retry(name, job)
            except Exception:  # noqa: BLE001 - one job must not end the scan
                logger.exception(
                    "state: error scanning job %s for a claimable retry",
                    name,
                )

    async def _newest_retry_record(
        self, backend: StateBackend, name: str
    ) -> dict[str, Any] | None:
        """The newest retry-ladder record, or None.

        None for an empty stream AND for a failed/timed-out read: the
        claim flows treat both as "not this pass" (never settle or claim
        on a read they could not complete).
        """
        try:
            recs = await asyncio.wait_for(
                backend.list_records(
                    self._retry_stream(name), limit=1, newest_first=True
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception:  # noqa: BLE001 - not this pass
            return None
        return recs[0] if recs else None

    async def _maybe_claim_retry(self, name: str, job: JobConfig) -> None:
        backend = self.state_backend
        if backend is None or not self._retry_cross_node_eligible(job):
            return
        if not job.enabled or not job.onFailure["retry"]["maximumRetries"]:
            return
        if self._has_unrecorded_instance(name):
            return
        state = self.retry_state.get(name)
        if state is not None and (state.task is not None or state.count > 0):
            # a live local ladder outranks; a count-0, taskless leftover
            # (a slot-denied scheduled fire armed it and never launched)
            # does not block a claim.
            return
        if not self._cluster_allows(job):
            return
        rec = await self._newest_retry_record(backend, name)
        if rec is None:
            return
        claimable = self._retry_record_claimable(name, job, rec)
        if claimable is None:
            return
        attempt, not_before = claimable
        lease: Lease | None = None
        try:
            lease = await asyncio.wait_for(
                backend.acquire_lease(
                    self._retry_claim_lease(name),
                    self._slot_holder(),
                    RETRY_CLAIM_TTL,
                ),
                timeout=STATE_OP_TIMEOUT,
            )
        except TimeoutError:
            lease = None
        if lease is None:
            return  # a rival claimer or a sick store: next scan retries
        try:
            claimed = await self._claim_retry_under_lease(
                name, job, rec, attempt, not_before
            )
        finally:
            try:
                await asyncio.wait_for(
                    backend.release_lease(lease), timeout=STATE_OP_TIMEOUT
                )
            except Exception:  # noqa: BLE001 - TTL is the fallback
                pass
        if not claimed:
            return
        # Re-apply the top-guard invariant: during the awaits above a
        # scheduled fire could have armed a LIVE local ladder.
        # Overwriting retry_state[name] would strand that task as a
        # second same-node ladder (same host, so the foreign-record
        # abort never fires) and double-fire on ONE node. The live
        # ladder outranks; drop the just-made claim (its durable pending
        # is host-local and the live ladder settles it on consume).
        existing = self.retry_state.get(name)
        if self._has_unrecorded_instance(name) or (
            existing is not None
            and (existing.task is not None or existing.count > 0)
        ):
            logger.info(
                "Job %s: dropping a just-made retry claim; a local retry "
                "ladder was armed while claiming (it supersedes)",
                name,
            )
            return
        state = self._ladder_at(job, attempt)
        self._pools.restore_retry(state, rec)
        now = get_now(datetime.UTC)
        remaining = max(0.0, (not_before - now).total_seconds())
        self.retry_state[name] = state
        state.task = asyncio.create_task(
            self.schedule_retry_job(name, remaining, attempt)
        )
        logger.info(
            "Job %s: claimed pending retry #%d from host %s (cross-node "
            "retry resume); due in %.1f seconds",
            name,
            attempt,
            rec.get("host") or rec.get("fromHost"),
            remaining,
        )

    async def _claim_retry_under_lease(
        self,
        name: str,
        job: JobConfig,
        rec: dict[str, Any],
        attempt: int,
        not_before: datetime.datetime,
    ) -> bool:
        """The claim's critical section: re-check, validate, append.

        Runs while holding the per-job claim lease.  ``True`` means the
        claim record landed and the caller may arm the local ladder.
        """
        backend = self.state_backend
        if backend is None:
            return False
        # re-read under the lease: the record must not have moved.
        recheck = await self._newest_retry_record(backend, name)
        if recheck is None or recheck != rec:
            return False
        # superseded-by-run against the DURABLE ledger (the resolving run
        # likely happened on ANOTHER host). A handoff carries the arm
        # time in armedAt; a pending's own ``at`` is its arm time.
        armed_at = rec.get("armedAt") or rec.get("at") or rec.get("notBefore")
        try:
            # run-only watermark: pause-skip rows must not count here
            # (see durable_last_completed_at).
            last_durable = await asyncio.wait_for(
                self.durable_last_completed_at(name),
                timeout=STATE_OP_TIMEOUT,
            )
        except Exception:  # noqa: BLE001 - ambiguity settles: no claim
            return False
        if (
            isinstance(last_durable, str)
            and isinstance(armed_at, str)
            and last_durable > armed_at
        ):
            # a run finished after the ladder was armed: it resolved (its
            # settle may have been dropped). Settle it here so the scan
            # stops revisiting it; no-run beats double-run.
            self._persist_retry_settled(name, "superseded-by-run", attempt)
            return False
        claim = {
            "kind": "pending",
            "attempt": attempt,
            "notBefore": not_before.isoformat(),
            "jobDigest": job_digest_cached(job),
            "host": self._state_host,
            "at": get_now(datetime.UTC).isoformat(),
            "claimedFrom": rec.get("host") or rec.get("fromHost"),
        }
        if "poolRetry" in rec:
            claim["poolRetry"] = rec["poolRetry"]
        write = self._queue_retry_write(name, claim)
        try:
            # the claim record must LAND before the lease is released, or
            # a rival's post-release re-read could still see the old
            # record and claim it too.
            await asyncio.wait_for(
                asyncio.shield(write), timeout=STATE_OP_TIMEOUT
            )
        except TimeoutError:
            # Abandoning the claim: without this cancel the shielded
            # write could land LATER as an own-host pending that nothing
            # re-arms while a live original owner aborts its ladder (an
            # unreclaimable orphan). Cancel so the foreign record stays
            # newest and the next scan can re-claim cleanly; if the
            # append already completed the cancel is a harmless no-op.
            write.cancel()
            return False
        return True

    def _retry_record_claimable(
        self, name: str, job: JobConfig, rec: dict[str, Any]
    ) -> tuple[int, datetime.datetime] | None:
        """Judge whether a ladder record is another node's claimable retry.

        Mirrors _validate_pending_retry's checks with the cross-node
        rules on top: only a FOREIGN pending stale past
        RETRY_CLAIM_GRACE (a crashed owner) or a handoff (positively
        relinquished; no grace) qualifies. Every failure just declines:
        settling another host's record on local suspicion would race its
        live owner; the durable superseded-by-run check happens under
        the claim lease instead.
        """
        kind = rec.get("kind")
        if kind not in ("pending", "handoff"):
            return None
        parsed = _parse_retry_record(rec)
        if parsed is None:
            return None
        attempt, not_before = parsed
        if rec.get("jobDigest") != job_digest_cached(job):
            return None
        retry = job.onFailure["retry"]
        maximum = retry["maximumRetries"]
        if maximum != -1 and attempt > maximum:
            return None
        now = get_now(datetime.UTC)
        deadline = job.startingDeadlineSeconds
        if deadline and (now - not_before).total_seconds() > deadline:
            return None
        if kind == "pending":
            host = rec.get("host")
            if not isinstance(host, str) or host == self._state_host:
                # our own pending is rehydration's business, never the
                # scan's; declined before the armed_at parse, which an
                # own-host record never needs.
                return None
        armed_at = _retry_armed_at(rec, not_before)
        # the newest ACTUAL run (see _validate_pending_retry): a pause-held
        # slot's "skipped" row is not evidence anything ran.
        last_at = self._last_completed_at.get(name)
        if last_at is not None and last_at > armed_at:
            return None  # locally-known newer run; the ladder resolved
        if kind == "handoff":
            return attempt, max(not_before, now)
        due_anchor = max(not_before, armed_at)
        if (now - due_anchor).total_seconds() <= RETRY_CLAIM_GRACE:
            return None
        return attempt, not_before

    def _cluster_owner_moved(self, job: JobConfig) -> bool:
        """Whether another node is *positively* identified as ``job``'s owner.

        Tells a genuine ownership move (retry may be abandoned) from a
        transient fail-closed denial of _cluster_allows (where abandoning
        would end the sequence for good). Decided from self-recognising
        is_available_* reads, never a display-name comparison.
        """
        mgr = self.cluster_manager
        if mgr is None:
            return False  # election fails closed here; nobody else owns it
        try:
            if mgr.has_conflict():
                # the election is unsafe while nodes conflict: nobody is
                # positively the owner, so treat the denial as transient
                return False
            if not mgr.is_quorate():
                # no trustworthy view of leadership -> no positive owner
                return False
            if not mgr.view_settled():
                # a freshly rebuilt gossip manager holds the available_*
                # gates closed while peers re-attest it, even on the
                # rightful owner; a False is then the hold, not a move.
                # Bounded (~2 poll intervals), so defer and re-check.
                return False
            if mgr.distribution == "spread":
                return not mgr.is_available_job_owner(job.name)
            return not mgr.is_available_leader()
        except Exception:
            # mirrors _cluster_allows: a backend read error is a transient
            # fail-closed condition, never a confirmed ownership move.
            logger.exception(
                "cluster: error checking whether ownership of job %s moved; "
                "treating the denial as transient",
                job.name,
            )
            return False

    def _abandon_retry(self, job: JobConfig, retry_num: int) -> None:
        """End a pending retry sequence whose job's ownership moved off-node.

        Marks the state cancelled BEFORE dropping it: a RunningJob that
        captured this JobRetryState could otherwise re-arm an orphan
        ladder cancel_job_retries can never find. With cross-node retry
        resume active the ladder is HANDED OFF instead of settled dead
        (a handoff record the new owner's claim scan picks up, no
        staleness grace); no cancelled run-history record on that path:
        the attempt is moving, not ending.
        """
        job_name = job.name
        state = self.retry_state.get(job_name)
        if state is not None:
            state.cancelled = True
        self.retry_state.pop(job_name, None)
        if self._retry_cross_node_eligible(job):
            now = get_now(datetime.UTC)
            # Anchor the new owner's superseded-by-run guard on when the
            # attempt was ARMED, not the hand-off instant: a peer may
            # have already claimed and RUN it, and a now-stamped anchor
            # would double-fire across failover. notBefore stays now so
            # an unresolved ladder still runs promptly.
            armed_at = state.armed_at if state is not None else None
            self._queue_retry_write(
                job_name,
                {
                    "kind": "handoff",
                    **(
                        {"poolRetry": state.pool_retry}
                        if state is not None and state.pool_retry is not None
                        else {}
                    ),
                    "attempt": retry_num,
                    "notBefore": now.isoformat(),
                    "jobDigest": job_digest_cached(job),
                    "fromHost": self._state_host,
                    "at": now.isoformat(),
                    "armedAt": (
                        armed_at.isoformat()
                        if armed_at is not None
                        else now.isoformat()
                    ),
                },
            )
            logger.warning(
                "Cron job %s retry (#%i) handed off: the cluster moved "
                "ownership of it to another node; the new owner resumes "
                "the ladder from its durable record (cross-node retry "
                "resume)",
                job_name,
                retry_num,
            )
            return
        # settle the durable ladder: re-arming this attempt on OUR next
        # boot would be the cross-node double-run abandonment avoids.
        self._persist_retry_settled(job_name, "owner-moved", retry_num)
        # Wording: the new owner picks up future SCHEDULED firings only;
        # the message must not promise the job "runs elsewhere".
        logger.warning(
            "Cron job %s retry (#%i) abandoned: the cluster moved ownership "
            "of it to another node; onPermanentFailure will not fire for "
            "this sequence, this attempt is not re-run elsewhere, and any "
            "future scheduled firings happen on the new owner (an @reboot "
            "one-shot has none)",
            job_name,
            retry_num,
        )
        # Record the abandonment in run history, like a web-UI
        # cancellation. No RunningJob exists here, so no report hook or
        # statsd metric fires; the record and WARNING are the trace.
        output = JobOutputStream()
        output.close()
        self._record_run(
            job_name,
            JobRunInfo(
                outcome="cancelled",
                exit_code=None,
                started_at=None,
                finished_at=get_now(datetime.UTC),
                fail_reason="retry abandoned: cluster ownership moved to "
                "another node",
                output=output,
            ),
        )

    def _unclaimed_ladder(self, name: str) -> bool:
        """Whether the job's retry ladder has no launch to carry it.

        A scheduled fire that the cluster concurrency slot drops leaves
        its ladder unclaimed until a launch takes the ladder up.  A
        Replace pursuit is a launch still to come, so the ladder waits
        for it.  A fire that Forbid drops for a live instance on this
        node installs no ladder.
        """
        state = self.retry_state.get(name)
        return (
            state is not None
            and state.unclaimed
            and name not in self._slot_pursuits
        )

    def _ends_retry_sequence(self, job: RunningJob) -> bool:
        """Whether a run's success or cancellation ends the job's retry ladder.

        A ladder with no retry armed belongs to a launch that has yet to
        finish, so only that launch's own run ends it.  The ladder of a
        dropped fire has no launch and ends with any run (see
        :meth:`_unclaimed_ladder`).  A run with supplied values says
        nothing about the default-valued run a pending retry repeats, so
        it leaves every other ladder as it is.
        """
        name = job.config.name
        if self._unclaimed_ladder(name):
            return True
        if getattr(job, "supplied_params", False):
            return False
        state = self.retry_state.get(name)
        return state is None or state is job.retry_state or state.count > 0

    async def handle_job_success(self, job: RunningJob) -> None:
        if self._ends_retry_sequence(job):
            await self.cancel_job_retries(job.config.name, settle="succeeded")
        await job.report_success()

    @staticmethod
    def _reap_retry_task(name: str, task: "asyncio.Task[None]") -> None:
        """Retrieve (never re-raise) a finished retry task's outcome.

        Both awaiters (here and in ``handle_job_failure``) run on launch/
        finish paths outside ``run()``'s try/except, so re-raising an
        exception stored in a dead retry task would crash the whole
        scheduler.  ``.exception()`` also marks the exception retrieved,
        silencing the event loop's "never retrieved" report.
        """
        if task.cancelled():
            return
        ex = task.exception()
        if ex is not None:
            logger.error(
                "Cron job %s: its retry task died with an unexpected "
                "error; that pending retry was lost",
                name,
                exc_info=ex,
            )

    async def cancel_job_retries(
        self, name: str, *, settle: str | None = "superseded"
    ) -> None:
        state = self.retry_state.pop(name, None)
        if state is not None:
            state.cancelled = True
        job = self.cron_jobs.get(name)
        # Settle the durable ladder record so a pending retry is not
        # re-armed on the next boot. Skipped when settle is None and when
        # nothing durable was written (count == 0). A job whose saved retry
        # the start couldn't read has a record even then, and a supervised
        # process can have one.
        if (
            settle is not None
            and state is not None
            and (
                state.count > 0
                or state.armed_at is not None
                or name in self._unread_jobs
                or (job is not None and self._supervised(job))
            )
        ):
            self._persist_retry_settled(name, settle, state.count)
        if state is not None and state.task is not None:
            if state.task.done():
                self._reap_retry_task(name, state.task)
            else:
                state.task.cancel()
        if settle is not None and (
            (job is not None and job.pool is not None)
            or (state is not None and state.pool_retry is not None)
        ):
            await self._pools.settle_retries(name, settle)

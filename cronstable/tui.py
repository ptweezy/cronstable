"""Terminal dashboard for a running cronstable daemon.

``cronstable tui`` uses the same HTTP control API as the web dashboard,
including ``GET /jobs``, server-sent log events, and job control endpoints.
It connects to a local or remote daemon with a configured ``web`` listener.
See ``wiki/HTTP-API.md`` for the API reference.

The terminal layer uses the standard library for raw mode, ANSI output,
keyboard input, and themes. The HTTP client uses the existing ``aiohttp``
dependency, imported only when needed to keep CLI startup fast.

Keyboard shortcuts match the web dashboard. Overlays and text fields
suppress list shortcuts, and modified key combinations pass through.
Terminal-specific shortcuts, such as ``q`` to quit and keys for switching
drawer tabs, appear separately in the keyboard help.

Status classification, sorting, failure correlation, command matching,
and schedule descriptions follow the web dashboard's behavior.

On POSIX, keyboard input uses ``termios`` and ``loop.add_reader``. On
Windows, a reader thread takes key events from the console because the
Proactor event loop cannot watch stdin. ``SetConsoleMode`` enables ANSI
output on Windows.

The module contains utilities, the terminal engine, the API client, views,
the application, and CLI handling, in that order.
"""

import asyncio
import base64
import bisect
import codecs
import contextlib
import datetime
import functools
import hashlib
import heapq
import itertools
import json
import logging
import math
import os
import random
import re
import shlex
import shutil
import subprocess
import sys
import textwrap
import threading
import time
import unicodedata
from collections.abc import Callable, Coroutine, Iterator
from typing import (
    Any,
    NamedTuple,
    cast,
)

from cronstable import _cliargs
from cronstable import params as run_params
from cronstable.badge import badge_addressable, badge_markdown
from cronstable.cronexpr import LOCAL_ZONE, CronTab
from cronstable.croninfo import (
    Finding,
    ScheduleEntry,
    _local_tzinfo,
    _walk_fires,
    describe_cron,
    duplicate_schedules,
    lint_schedule,
    next_fires,
    pad2,
    schedule_pressure,
    suggest_slot,
)
from cronstable.platform import IS_WINDOWS, enable_console_vt

if sys.platform != "win32":  # pragma: no cover (posix)  # pragma: no branch
    # termios and tty live nowhere else
    import fcntl  # noqa: F401  (re-exported guard parity; unused directly)
    import signal
    import termios
    import tty

logger = logging.getLogger("tui")

#: The default daemon address, owned by cronstable._cliargs (the argparse
#: leaf __main__ registers the `tui` subcommand from) and re-exported here.
#: cronstable.webclient resolves the token and the TLS material for the
#: session, as it does for the MCP bridge and `cronstable pair`.
DEFAULT_URL = _cliargs.WEB_DEFAULT_URL

#: Poll cadence choices (ms), mirroring the web settings sheet; 0 = paused.
POLL_CHOICES = [1000, 2000, 3000, 5000, 10000, 0]
DEFAULT_POLL_MS = 3000

#: Failures whose finishes fall inside this window may share a cause
#: (verdict correlation); the same constant as the web UI.
CORR_WINDOW_MS = 60000

#: Wallboard "NO SIGNAL" floor: data older than max(this, 2 polls) is stale.
WB_STALE_AFTER_MS = 15000

#: Multi-tail: max concurrent SSE streams and the re-attach throttle,
#: mirroring TAIL_MAX / TAIL_RETRY_MS in the web page.
TAIL_MAX = 4
TAIL_RETRY_MS = 5000

#: Activity punchcard: max jobs retained and drawn, the same constant as
#: HEAT_MAX_JOBS in the web page.  Both heat paths apply it, so the
#: batched feed cannot retain a fleet's worth of rows the card never
#: draws while the fan-out fallback holds a smaller set.
HEAT_MAX_JOBS = 80

#: The boot self-test replays after this long, like the web page's.
BOOT_EVERY_S = 12 * 3600

#: A trigger that got no answer keeps its ``requestId`` for this long after
#: it was last sent, like the web page's.
TRIGGER_REQUEST_HOLD_S = 10 * 60

#: Status glyphs, identical to the web dashboard's GLYPH map, with a
#: plain-ASCII fallback for terminals/fonts that lack them (--ascii).
GLYPH = {
    "ok": "●",
    "fail": "✕",
    "run": "▶",
    "pending": "◔",
    "disabled": "◌",
    "paused": "⏸",
    "cancelled": "⊘",
    "unknown": "◍",
    "skipped": "⊘",
}
GLYPH_ASCII = {
    "ok": "o",
    "fail": "x",
    "run": ">",
    "pending": ".",
    "disabled": "-",
    "paused": "p",
    "cancelled": "/",
    "unknown": "?",
    "skipped": "/",
}

#: Sort rank of each health key in the jobs table (web STATUS_ORDER).
STATUS_ORDER = {
    "run": 0,
    "fail": 1,
    "pending": 2,
    "unknown": 3,
    "cancelled": 4,
    "ok": 5,
    "paused": 6,
    "disabled": 7,
}

#: Wallboard tile order: worst first (web WB_ORDER).
WB_ORDER = {
    "fail": 0,
    "run": 1,
    "pending": 2,
    "unknown": 3,
    "cancelled": 4,
    "ok": 5,
    "paused": 6,
    "disabled": 7,
}

#: Status-filter segments, in toolbar order (web segment row).
STATUS_SEGMENTS = ["all", "ok", "fail", "run", "off"]

#: Sort keys, in the web dropdown's order.
SORT_KEYS = ["name", "status", "last", "next", "duration"]


# ===================================================================
#  small formatting helpers (ports of the web page's fmt* family)
#  (pad2 moved to cronstable.croninfo with the schedule describers)
# ===================================================================
def _job_frame(
    job: dict[str, Any],
) -> tuple[str, datetime.tzinfo | None]:
    """``(label, zone)`` a job's schedule is read in, as the daemon reads
    it: a configured ``timezone`` outranks the ``utc`` flag.  ``zone`` is
    None for the host clock (the label ``local``); an unknown zone name
    falls back to UTC, keeping its name as the label.
    """
    tz_name = job.get("timezone")
    if tz_name:
        try:
            from zoneinfo import ZoneInfo

            return str(tz_name), ZoneInfo(str(tz_name))
        except Exception:  # noqa: BLE001 - unknown zone: fall back
            return str(tz_name), datetime.UTC
    if job.get("utc", True):
        return "UTC", datetime.UTC
    return "local", None


def fmt_in(sec: float | None) -> str:
    """``in 42s`` / ``in 3m`` / ``now``: the next-fire column."""
    if sec is None:
        return "—"
    if sec <= 0:
        return "now"
    if sec < 60:
        return "in %ds" % int(sec)
    if sec < 3600:
        return "in %dm" % (sec // 60)
    if sec < 172800:
        return "in %dh" % (sec // 3600)
    return "in %dd" % (sec // 86400)


def fmt_til(iso: str | None) -> str:
    """``til HH:MM`` (UTC) for a pause-expiry stamp."""
    t = parse_iso(iso)
    if t is None:
        return "til ?"
    stamp = datetime.datetime.fromtimestamp(t, tz=datetime.UTC)
    return "til %s" % stamp.strftime("%H:%M")


def fmt_ago(iso: str | None, now: float | None = None) -> str:
    """``42s ago`` / ``3m ago`` from an ISO timestamp."""
    t = parse_iso(iso)
    if t is None:
        return "—"
    delta = (now if now is not None else time.time()) - t
    if delta < 0:
        delta = 0
    if delta < 60:
        return "%ds ago" % int(delta)
    if delta < 3600:
        return "%dm ago" % (delta // 60)
    if delta < 172800:
        return "%dh ago" % (delta // 3600)
    return "%dd ago" % (delta // 86400)


def fmt_ago_any(value: Any, now: float | None = None) -> str:
    """:func:`fmt_ago` over either an ISO string or epoch seconds.

    DAG run documents stamp epoch floats (``createdAt``/``updatedAt``)
    where job payloads use ISO strings; the age column takes both.
    """
    if isinstance(value, bool) or value is None:
        return "—"
    if isinstance(value, (int, float)):
        stamp = datetime.datetime.fromtimestamp(
            float(value), tz=datetime.UTC
        ).isoformat()
        return fmt_ago(stamp, now)
    return fmt_ago(value, now)


def ago_short(iso: str | None, now: float | None = None) -> str:
    """Compact age for dense cells: ``42s`` / ``3m`` / ``7h`` / ``2d``."""
    t = parse_iso(iso)
    if t is None:
        return "?"
    delta = max(0.0, (now if now is not None else time.time()) - t)
    if delta < 60:
        return "%ds" % int(delta)
    if delta < 3600:
        return "%dm" % (delta // 60)
    if delta < 172800:
        return "%dh" % (delta // 3600)
    return "%dd" % (delta // 86400)


def fmt_duration(sec: float | None) -> str:
    """``850ms`` / ``4.2s`` / ``3m10s`` / ``2h04m`` for run durations."""
    if sec is None:
        return "—"
    if sec < 1:
        return "%dms" % round(sec * 1000)
    if sec < 60:
        return ("%.1fs" % sec) if sec < 10 else ("%ds" % round(sec))
    if sec < 3600:
        return "%dm%02ds" % (sec // 60, round(sec % 60))
    return "%dh%02dm" % (sec // 3600, (sec % 3600) // 60)


def fmt_countdown(sec: float) -> str:
    """Radar countdown: ``mm:ss`` under an hour, ``XhYYm`` above."""
    s = max(0, round(sec))
    if s >= 3600:
        m0 = round(s / 60)
        return "%dh%sm" % (m0 // 60, pad2(m0 % 60))
    return "%s:%s" % (pad2(s // 60), pad2(s % 60))


def fmt_percent(p: float | None) -> str:
    if p is None:
        return "—"
    return ("%.1f%%" % p) if p < 10 else ("%d%%" % round(p))


def fmt_bytes(n: float | None) -> str:
    if n is None:
        return "—"
    value = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            if unit == "B":
                return "%d%s" % (value, unit)
            return "%.1f%s" % (value, unit)
        value /= 1024
    return "—"  # pragma: no cover - unreachable


def fmt_size(n: float) -> str:
    """A configured size as the daemon's ``format_size`` writes it:
    ``1023 B``, ``512 MiB``, ``1.5 GiB``."""
    if n < 1024:
        return "%d B" % n
    units = ("KiB", "MiB", "GiB", "TiB")
    value = n / 1024
    index = 0
    text = "%.1f" % value
    while float(text) >= 1024 and index < len(units) - 1:
        value /= 1024
        index += 1
        text = "%.1f" % value
    return "%s %s" % (text.removesuffix(".0"), units[index])


def _finite(value: Any) -> float | None:
    """A JSON number as a finite float; ``None`` for anything else."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def caps_text(caps: Any) -> str:
    """A job's ``limits`` payload as ``1.5 CPU · 512 MiB · 64 procs``,
    plus `` (required)``; ``""`` when it sets no cap."""
    if not isinstance(caps, dict):
        return ""
    parts = []
    cpu = _finite(caps.get("cpu"))
    if cpu is not None:
        parts.append("%s CPU" % ("%f" % cpu).rstrip("0").rstrip("."))
    memory = _finite(caps.get("memory_bytes"))
    if memory is not None:
        parts.append(fmt_size(memory))
    procs = _finite(caps.get("processes"))
    if procs is not None:
        parts.append("%d proc%s" % (procs, "" if procs == 1 else "s"))
    if not parts:
        return ""
    required = " (required)" if caps.get("required") is True else ""
    return " · ".join(parts) + required


#: Theme color for each marker :func:`run_marks` can return.
LIMIT_MARK_COLOR = {
    "memory cap": "fail",
    "check memory cap": "fail",
    "caps off": "warn",
}


def limit_marks(limits: Any) -> list[str]:
    """Markers for a run's ``limits`` record: ``memory cap`` when the
    memory cap killed it, ``caps off`` when a cap was not enforced."""
    if not isinstance(limits, dict):
        return []
    marks = []
    if limits.get("memory_exceeded") is True:
        marks.append("memory cap")
    if limits.get("enforced") is False:
        marks.append("caps off")
    return marks


def run_marks(run: Any) -> list[str]:
    """A history run's :func:`limit_marks`, plus ``check memory cap``
    when the memory cap killed its verify check: second, or first when
    the run has no marker of its own."""
    if not isinstance(run, dict):
        return []
    marks = limit_marks(run.get("limits"))
    check = run.get("verification")
    check = check.get("limits") if isinstance(check, dict) else None
    if isinstance(check, dict) and check.get("memory_exceeded") is True:
        marks.insert(1, "check memory cap")
    return marks


def limit_cells(limits: dict[str, Any]) -> list[tuple[str, str]]:
    """``(text, ink)`` cells for a run's ``limits`` record: the markers,
    the kernel's peak memory, throttled CPU time, process-cap hits, and
    why caps were off; ``caps on`` when there is nothing else."""
    cells = [(mark, LIMIT_MARK_COLOR[mark]) for mark in limit_marks(limits)]
    peak = _finite(limits.get("peak_memory_bytes"))
    if peak is not None:
        cells.append(("kernel peak %s" % fmt_bytes(peak), "dim"))
    throttled = _finite(limits.get("cpu_throttled_seconds")) or 0
    if throttled > 0:
        cells.append(("throttled %s" % fmt_duration(throttled), "dim"))
    hits = _finite(limits.get("process_limit_hits")) or 0
    if hits > 0:
        cells.append(
            ("%d process cap hit%s" % (hits, "" if hits == 1 else "s"), "dim")
        )
    reason = limits.get("reason")
    if reason and limits.get("enforced") is False:
        cells.append((oneline(reason), "dim"))
    return cells or [("caps on", "dim")]


def cells_width(cells: list[tuple[str, str]]) -> int:
    """Display cells :func:`paint_cells` needs to show ``cells`` whole."""
    return sum(text_width(text) for text, _ in cells) + 3 * max(
        0, len(cells) - 1
    )


def paint_cells(
    paint: "Painter", cells: list[tuple[str, str]], budget: int
) -> str:
    """``cells`` joined by `` · `` in their own inks, cut to ``budget``
    display cells; a cut ends in an ellipsis."""
    out: list[str] = []
    room = budget
    for index, (text, ink) in enumerate(cells):
        sep = " · " if out else ""
        width = text_width(text)
        # a cell with more after it keeps two cells for a closing " …"
        spare = 2 if index < len(cells) - 1 else 0
        if len(sep) + width + spare <= room:
            if sep:
                out.append(paint.style(sep, "dim"))
            out.append(paint.style(text, ink))
            room -= len(sep) + width
            continue
        left = room - len(sep)
        if out and left < 3:
            # too little room to cut the next cell: a dim ellipsis marks
            # the drop
            out.append(paint.style(" " + _ELLIPSIS, "dim"))
        elif left > 0:
            if sep:
                out.append(paint.style(sep, "dim"))
            out.append(paint.style(truncate(text + _ELLIPSIS, left), ink))
        break
    return "".join(out)


def short_stamp(iso: Any) -> str:
    """An ISO stamp as local ``MM-DD HH:MM``; ``?`` when unreadable."""
    started = parse_iso(iso)
    return (
        datetime.datetime.fromtimestamp(started).strftime("%m-%d %H:%M")
        if started
        else "?"
    )


def parse_iso(value: Any) -> float | None:
    """ISO-8601 -> POSIX seconds; naive stamps are pinned to UTC.

    Mirrors the daemon's own tolerant parser: the payloads cronstable emits
    are always aware UTC, but the TUI must not crash on a foreign record.

    Callers that re-parse the same payload every frame cache per payload
    (see :meth:`AppOverlays._heat_runs`) rather than at module scope, where
    distinct timestamps on a large board would exceed any fixed cache size.
    """
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.UTC)
    return parsed.timestamp()


def utc_clock(now: float | None = None) -> str:
    t = datetime.datetime.fromtimestamp(
        now if now is not None else time.time(), tz=datetime.UTC
    )
    return t.strftime("%H:%M:%S UTC")


# ===================================================================
#  status / health / verdict  (ports of the web page's client logic)
# ===================================================================
#: The one place a run outcome becomes a state key, the port of the web
#: page's ``outcomeCls``. Every panel that paints a run reads it from
#: here so ``skipped`` (a slot held back by a pause) consistently maps to
#: neutral ``off`` rather than ``ok``.
OUTCOME_KEY = {
    "failure": "fail",
    "cancelled": "cancelled",
    "unknown": "unknown",
    "skipped": "skipped",
}
#: Theme color for each key ``outcome_key`` can return. "skipped" takes
#: the neutral "off" ink the web gives it, never "ok".
OUTCOME_COLOR = {
    "ok": "ok",
    "fail": "fail",
    "cancelled": "off",
    "unknown": "pending",
    "skipped": "off",
}

#: Theme color for each key :func:`health` can return, shared by the jobs
#: table, the wallboard tiles, and the job drawer header so every panel
#: renders the same verdict color.
HEALTH_COLOR = {
    "ok": "ok",
    "fail": "fail",
    "run": "run",
    "pending": "pending",
    "disabled": "off",
    "paused": "off",
    "cancelled": "off",
    "unknown": "pending",
}

#: Column id -> table title, for the jobs table's header row.
_COL_TITLES = {
    "status": "status",
    "name": "name",
    "schedule": "schedule",
    "last": "last",
    "next": "next",
    "dur": "dur",
    "spark": "runs",
    "res": "cpu/mem",
    "owner": "owner",
    "cmd": "command",
}

#: Heatmap bucket precedence. "skipped" seeds the bucket and ranks below
#: "ok": an hour that only ever held slots back for a pause must not shade
#: green, but one real success in it outranks any number of holds.  An
#: empty bucket paints a blank shade, so its seed never shows.  One rank
#: per key :func:`outcome_key` can return, test-enforced
#: (tests/test_tui.py); parsing clamps any unknown key to "unknown" first
#: (:meth:`AppOverlays._heat_runs`).
HEAT_RANK = {
    "skipped": 0,
    "ok": 1,
    "unknown": 2,
    "cancelled": 3,
    "fail": 4,
}


def outcome_key(outcome: str | None) -> str:
    """State key for a run outcome: ``fail``/``cancelled``/``unknown``/
    ``skipped``, else ``ok``. Every panel that paints a run calls this
    helper."""
    return OUTCOME_KEY.get(outcome or "", "ok")


#: Theme color for each DAG run/task state, the port of the web page's
#: ``dstVar``.  Maps dag.py's state vocabulary (plus the run-level
#: "scheduled") to theme colors, with ``upstream_failed`` mapped to
#: ``fail``.  The web's dedicated ``--unknown`` ink has no TUI palette
#: twin, so ``dim`` stands in for it and for the web's ``fg-faint``
#: fallback.  Coverage of dag.py's vocabulary is test-enforced
#: (tests/test_tui.py).
DAG_STATE_COLOR = {
    "verifying": "run",
    "queued": "pending",
    "pending": "pending",
    "running": "run",
    "up_for_retry": "pending",
    "success": "ok",
    "failed": "fail",
    "skipped": "off",
    "upstream_failed": "fail",
    "expanded": "dim",
    "scheduled": "pending",  # run-level: created, awaiting its slot
    # TUI-only pseudo-state: _dag_tasks_tab substitutes it for an approval
    # gate parked on a decision, so it never reaches here from dag.py.
    # Painted "pending" because the gate is waiting for operator action.
    "awaiting": "pending",
    "unknown": "dim",
}


def outcome_color(outcome: str | None) -> str:
    """Theme color key for a run outcome, via :func:`outcome_key`."""
    return OUTCOME_COLOR[outcome_key(outcome)]


def health(job: dict[str, Any]) -> tuple[str, str]:
    """``(key, label)`` for a /jobs entry: the web ``health()`` port."""
    if not job.get("enabled"):
        return ("disabled", "Disabled")
    if job.get("paused") and not job.get("running"):
        # a pause parks future slots only: a live run still shows Running
        return ("paused", "Paused")
    if job.get("running"):
        return ("run", "Running")
    last = job.get("last_run")
    if last:
        outcome = last.get("outcome")
        if outcome == "failure":
            return ("fail", "Failed")
        if outcome == "cancelled":
            return ("cancelled", "Cancelled")
        if outcome == "unknown":
            return ("unknown", "Unknown")
        # a pause-skipped slot is not a verdict on the job: it never ran, so
        # it must not paint the green "OK" a real success earns
        if outcome == "skipped":
            return ("pending", "Skipped")
        return ("ok", "OK")
    return ("pending", "Pending")


def segment_of(key: str) -> str:
    """Map a health key onto the toolbar's status segments."""
    if key == "disabled":
        return "off"
    if key in ("ok", "fail", "run"):
        return key
    return ""  # pending/unknown/cancelled/paused match only "all"


def sla_overdue(job: dict[str, Any]) -> bool:
    """True when the payload's ``sla`` block reports the job late."""
    sla = job.get("sla")
    return isinstance(sla, dict) and sla.get("state") == "late"


def correlate(
    failing: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Group failing jobs by (exit_code, fail_reason); dominant group wins.

    Port of the web ``correlate()``: the returned dict carries the group
    size ``n``, the finish-time ``span`` (ms), the shared ``exit`` /
    ``reason``, and the member ``jobs``.
    """
    groups: dict[str, list[dict[str, Any]]] = {}
    for job in failing:
        last = job.get("last_run") or {}
        exit_code = last.get("exit_code")
        key = "%s|%s" % (
            "?" if exit_code is None else exit_code,
            last.get("fail_reason") or "",
        )
        groups.setdefault(key, []).append(job)
    best: dict[str, Any] | None = None
    for group in groups.values():
        if len(group) < 2:
            continue
        times = [
            t
            for t in (
                parse_iso((j.get("last_run") or {}).get("finished_at"))
                for j in group
            )
            if t is not None
        ]
        span = (max(times) - min(times)) * 1000 if times else 0.0
        if best is None or len(group) > best["n"]:
            last = group[0].get("last_run") or {}
            best = {
                "n": len(group),
                "span": span,
                "exit": last.get("exit_code"),
                "reason": last.get("fail_reason"),
                "jobs": group,
            }
    return best


def cluster_alert(data: dict[str, Any] | None) -> dict[str, Any] | None:
    """Distill /cluster into one alert signal (web ``setClusterAlert``)."""
    if not data or not data.get("enabled"):
        return None
    bad = False
    reason = ""
    if data.get("elect_leader"):
        if data.get("conflict"):
            if data.get("conflict_names"):
                reason = "duplicate nodeName"
            elif data.get("size_conflict"):
                reason = "cluster size mismatch"
            elif data.get("policy_conflict"):
                reason = "coordination policy mismatch"
            else:
                reason = "conflict"
            reason += " — Leader jobs paused"
            bad = True
        elif not data.get("quorate"):
            backend = data.get("backend")
            reason = (
                "lease store unreachable — Leader jobs failing closed"
                if backend and backend != "gossip"
                else "no quorum — Leader jobs paused"
            )
            bad = True
    return {"bad": bad, "reason": reason, "node": data.get("node_name")}


def verdict_info(
    jobs: list[dict[str, Any]],
    alert: dict[str, Any] | None,
) -> tuple[dict[str, Any] | None, list[str]]:
    """One operator headline, or ``None`` when healthy.

    Port of the web ``verdictInfo()``: returns ``(verdict, incident_set)``
    where verdict is ``{sev, glyph, head, sub, ago?}`` and incident_set is
    the blast-radius job-name list the timeline/mitigate consoles use.
    """
    failing = [j for j in jobs if health(j)[0] == "fail"]
    corr = correlate(failing) if len(failing) > 1 else None
    incident = [
        j["name"]
        for j in (corr["jobs"] if corr and corr["n"] >= 2 else failing)
    ]
    if alert and alert.get("bad"):
        head = "CLUSTER ALERT — " + str(alert.get("reason", "")).upper()
        sub = (
            ("this node: %s · " % alert["node"]) if alert.get("node") else ""
        ) + (
            "%d job%s also failing"
            % (len(failing), "s" if len(failing) > 1 else "")
            if failing
            else "leadership / quorum degraded"
        )
        return (
            {"sev": "crit", "glyph": "☢", "head": head, "sub": sub},
            incident,
        )
    if not failing:
        return (None, [])
    if len(failing) == 1:
        job = failing[0]
        last = job.get("last_run") or {}
        exit_code = last.get("exit_code")
        sub = "exit %s" % ("?" if exit_code is None else exit_code)
        if last.get("fail_reason"):
            sub += " · %s" % last["fail_reason"]
        return (
            {
                "sev": "warn",
                "glyph": "▲",
                "head": "JOB FAILING — %s" % job["name"],
                "sub": sub,
                "ago": last.get("finished_at"),
            },
            incident,
        )
    head = "MULTIPLE FAILURES — %d jobs failing" % len(failing)
    if corr:
        exit_code = "?" if corr["exit"] is None else corr["exit"]
        sub = "×%d share exit code %s" % (corr["n"], exit_code)
        if corr["reason"]:
            sub += " (%s)" % corr["reason"]
        if corr["span"] <= CORR_WINDOW_MS:
            sub += " within %ds" % max(1, round(corr["span"] / 1000))
        sub += " — may share a cause"
    else:
        sub = "no two share an exit code and reason"
    return ({"sev": "crit", "glyph": "▲", "head": head, "sub": sub}, incident)


def fuzzy(query: str, label: str) -> int:
    """The palette's fuzzy score, an exact port of the web ``fuzzy()``.

    Substring match scores ``100 - index`` (earlier is better), a scattered
    subsequence scores 1, no match scores 0, an empty query scores 1.
    """
    q = query.lower()
    s = label.lower()
    if not q:
        return 1
    idx = s.find(q)
    if idx >= 0:
        return 100 - idx
    qi = 0
    for ch in s:
        if qi < len(q) and ch == q[qi]:
            qi += 1
    return 1 if qi == len(q) else 0


def _filter_admits(job: dict[str, Any], needle: str) -> bool:
    """Whether ``job`` passes the text filter: its name or its command
    contains ``needle``, the filter text stripped and lowercased."""
    return not needle or (
        needle in job.get("name", "").lower()
        or needle in job.get("command", "").lower()
    )


def compute_view(
    jobs: list[dict[str, Any]],
    filter_text: str,
    status_filter: str,
    sort_key: str,
    sort_dir: int,
) -> list[dict[str, Any]]:
    """Filter + sort the job list (web ``computeView`` port).

    The text filter substring-matches name OR command, lowercased; the
    status segments match the health key (``off`` = disabled); ties always
    break on name so the order is stable under equal keys.
    """
    needle = filter_text.strip().lower()
    view = []
    for job in jobs:
        # the needle test spares an unfiltered list one call per job
        if needle and not _filter_admits(job, needle):
            continue
        key = health(job)[0]
        if status_filter != "all" and segment_of(key) != status_filter:
            continue
        view.append(job)

    def sort_value(job: dict[str, Any]) -> tuple[Any, Any]:
        name = job.get("name", "")
        # The web sorts (and tie-breaks) names with localeCompare, whose
        # CLDR root collation is case-insensitive at the primary level and
        # orders lowercase before uppercase on a pure case tie ('apple' <
        # 'Backup' < 'zeta', and 'backup' < 'Backup').  A raw Python str
        # compare uses code-point order instead, which fronts every
        # uppercase-initial name and inverts case ties.  casefold gives
        # the primary level, swapcase the lowercase-first tertiary tie,
        # and the raw name keeps the key total; this applies to the name
        # column and to the trailing tie-break of every other column, so
        # the two frontends render one order.
        name_key = (name.casefold(), name.swapcase(), name)
        if sort_key == "status":
            return (STATUS_ORDER.get(health(job)[0], 9), name_key)
        if sort_key == "last":
            last = job.get("last_run") or {}
            t = parse_iso(last.get("finished_at"))
            # newest first under ascending sort, like the web table
            return (-(t or 0.0), name_key)
        if sort_key == "next":
            sched = job.get("scheduled_in")
            return (sched if sched is not None else float("inf"), name_key)
        if sort_key == "duration":
            last = job.get("last_run") or {}
            dur = last.get("duration")
            return (-(dur if dur is not None else -1.0), name_key)
        return (name_key, name_key)

    view.sort(key=sort_value, reverse=sort_dir < 0)
    return view


class _ViewBuilt(NamedTuple):
    """The inputs that a view was built from, and the view."""

    jobs: list[dict[str, Any]]
    status_filter: str
    sort_key: str
    sort_dir: int
    filter_text: str
    view: list[dict[str, Any]]


def _edit_text(text: str, key: str) -> str | None:
    """``text`` after ``key`` edits it, or ``None`` when ``key`` is no
    editing key."""
    if key == "backspace":
        return text[:-1]
    if key == "ctrl+u":
        return ""
    if len(key) == 1 and key >= " ":
        return text + key
    return None


# ===================================================================
#  cron schedule intelligence: describe_cron / next_fires / the linter
#  moved to cronstable.croninfo (imported and re-exported above), so
#  the daemon's /schedule/preview endpoint and the TUI share one
#  implementation instead of drifting apart.
# ===================================================================


# ===================================================================
#  themes: the web dashboard's ten looks, re-inked in ANSI
# ===================================================================
#: hue -> (dark, light aka paper) palettes.  Each palette is
#: a flat name->#rrggbb map; the painter turns them into SGR sequences.
#: Same five hues and the same t / T cycling as the web page; the hue list
#: itself lives in cronstable._cliargs (the --theme choices are built from
#: it) and is re-exported here, with the default hue, under its original
#: name.
THEME_HUES = _cliargs.THEME_HUES
DEFAULT_THEME_HUE = _cliargs.DEFAULT_THEME_HUE

_P = {
    # carolina: Carolina Blue
    "carolina": {
        "bg": "#06131d",
        "fg": "#9ed3f5",
        "bright": "#d3ecfd",
        "dim": "#3f6d8c",
        "accent": "#4b9cd3",
        "border": "#1d4056",
        "sel": "#12324a",
        "ok": "#37d495",
        "fail": "#ff5d5d",
        "run": "#4b9cd3",
        "pending": "#c9a94a",
        "warn": "#ffb64a",
        "off": "#3f5b6e",
    },
    "carolina-light": {
        "bg": "#eef4f9",
        "fg": "#173751",
        "bright": "#0a2437",
        "dim": "#6d8ba1",
        "accent": "#20618f",
        "border": "#b9cedd",
        "sel": "#cfe2f0",
        "ok": "#0d7a4f",
        "fail": "#c22929",
        "run": "#20618f",
        "pending": "#8a6d1c",
        "warn": "#a05e00",
        "off": "#8aa0b1",
    },
    # amber
    "amber": {
        "bg": "#160d02",
        "fg": "#f5c169",
        "bright": "#ffe3ad",
        "dim": "#8a6a34",
        "accent": "#ffb000",
        "border": "#4d3510",
        "sel": "#3a2a0c",
        "ok": "#8fd44a",
        "fail": "#ff5d43",
        "run": "#ffb000",
        "pending": "#c9a94a",
        "warn": "#ffcf6a",
        "off": "#6e5a35",
    },
    "amber-light": {
        "bg": "#faf3e4",
        "fg": "#4a3510",
        "bright": "#2d1f05",
        "dim": "#9a8557",
        "accent": "#9a6b00",
        "border": "#e0d0a8",
        "sel": "#f0e2bd",
        "ok": "#3d7a0d",
        "fail": "#c23415",
        "run": "#9a6b00",
        "pending": "#8a6d1c",
        "warn": "#a05e00",
        "off": "#a8956a",
    },
    # green
    "green": {
        "bg": "#03130a",
        "fg": "#7ee2a1",
        "bright": "#c8f7d8",
        "dim": "#37744e",
        "accent": "#33ff66",
        "border": "#124d28",
        "sel": "#0c3a1e",
        "ok": "#33ff66",
        "fail": "#ff6e5d",
        "run": "#57d9ff",
        "pending": "#c9c94a",
        "warn": "#ffd24a",
        "off": "#3f6e51",
    },
    "green-light": {
        "bg": "#eef8f0",
        "fg": "#123a22",
        "bright": "#07230f",
        "dim": "#5f8f70",
        "accent": "#0e7a33",
        "border": "#b6dcc2",
        "sel": "#cdeccf",
        "ok": "#0e7a33",
        "fail": "#c22f18",
        "run": "#106a8a",
        "pending": "#7a7a10",
        "warn": "#a05e00",
        "off": "#7fa38c",
    },
    # flat modern
    "modern": {
        "bg": "#101418",
        "fg": "#d7dde3",
        "bright": "#ffffff",
        "dim": "#788591",
        "accent": "#5aa7e8",
        "border": "#2a343d",
        "sel": "#22303c",
        "ok": "#4cc38a",
        "fail": "#f2555a",
        "run": "#5aa7e8",
        "pending": "#d6a648",
        "warn": "#f0a13c",
        "off": "#5c6770",
    },
    "modern-light": {
        "bg": "#f7f9fb",
        "fg": "#22303c",
        "bright": "#101418",
        "dim": "#7d8b98",
        "accent": "#1d6cb0",
        "border": "#d4dde4",
        "sel": "#dbe7f1",
        "ok": "#177a4c",
        "fail": "#c62f34",
        "run": "#1d6cb0",
        "pending": "#8a6d1c",
        "warn": "#a05e00",
        "off": "#93a1ad",
    },
    # standard: the default; plain white-and-saturated-color
    "standard": {
        "bg": "#000000",
        "fg": "#c0c0c0",
        "bright": "#ffffff",
        "dim": "#707070",
        "accent": "#3b78ff",
        "border": "#3a3a3a",
        "sel": "#264f78",
        "ok": "#16c60c",
        "fail": "#e74856",
        "run": "#3b78ff",
        "pending": "#c19c00",
        "warn": "#f9f1a5",
        "off": "#767676",
    },
    "standard-light": {
        "bg": "#ffffff",
        "fg": "#1f1f1f",
        "bright": "#000000",
        "dim": "#767676",
        "accent": "#0037da",
        "border": "#d0d0d0",
        "sel": "#cde5ff",
        "ok": "#107c10",
        "fail": "#c42b1c",
        "run": "#0037da",
        "pending": "#805b00",
        "warn": "#9d5d00",
        "off": "#909090",
    },
}

#: Color-vision remaps (web "color vision" setting): status colors are
#: re-inked so ok/fail/pending stay apart for red-green (deutan) and
#: blue-yellow (tritan) color blindness; glyph shapes differ regardless.
_CVD = {
    "none": {},
    "deutan": {"ok": "#4aa8ff", "fail": "#ffb000", "pending": "#c8c8c8"},
    "tritan": {"ok": "#4cc38a", "fail": "#ff5d8a", "pending": "#c8c8c8"},
}
CVD_MODES = ["none", "deutan", "tritan"]


class Theme:
    """One resolved theme: named colors -> ready-made SGR fragments."""

    def __init__(self, hue: str, light: bool, cvd: str = "none") -> None:
        self.hue = hue if hue in THEME_HUES else DEFAULT_THEME_HUE
        self.light = light
        self.cvd = cvd if cvd in _CVD else "none"
        name = self.hue + ("-light" if light else "")
        palette = dict(_P.get(name, _P[DEFAULT_THEME_HUE]))
        palette.update(_CVD[self.cvd])
        self.colors = palette
        # SGR fragments precomputed once per theme: fg()/bg() run for every
        # styled span of every painted frame, and re-parsing "#rrggbb" hex
        # there dominated their cost.
        self._fg = {key: _sgr_fg(spec) for key, spec in palette.items()}
        self._bg = {key: _sgr_bg(spec) for key, spec in palette.items()}
        # rewrite_sgr's per-token memo: a token always re-inks to the
        # same fragment for one theme, and _retheme() replacing the Theme
        # drops the entries
        self._sgr_memo: dict[str, str] = {}
        self._sgr_dispatch = self._make_sgr_dispatch()

    @property
    def name(self) -> str:
        return self.hue + ("-light" if self.light else "")

    def fg(self, key: str) -> str:
        got = self._fg.get(key)
        return got if got is not None else self._fg["fg"]

    def bg(self, key: str) -> str:
        got = self._bg.get(key)
        return got if got is not None else self._bg["bg"]

    def _make_sgr_dispatch(self) -> Callable[["re.Match[str]"], str]:
        """Translate log escapes with a bounded cache of SGR rewrites.

        A cache hit uses one lookup. Empty rewrites and oversized tokens
        or results remain uncached.
        """
        memo = self._sgr_memo
        get = memo.get

        def dispatch(outer: "re.Match[str]") -> str:
            token = outer.group(0)
            hit = get(token)
            if hit is None:
                hit = _rewrite_sgr_token(token, self)
                if (
                    hit
                    and len(token) <= _SGR_MEMO_TOKEN_MAX
                    and len(hit) <= _SGR_MEMO_TEXT_MAX
                ):
                    if len(memo) >= _SGR_MEMO_MAX:
                        memo.clear()
                    memo[token] = hit
            return hit

        return dispatch


def _hex_rgb(spec: str) -> tuple[int, int, int]:
    spec = spec.lstrip("#")
    return (int(spec[0:2], 16), int(spec[2:4], 16), int(spec[4:6], 16))


def _sgr_fg(spec: str) -> str:
    r, g, b = _hex_rgb(spec)
    return "\x1b[38;2;%d;%d;%dm" % (r, g, b)


def _sgr_bg(spec: str) -> str:
    r, g, b = _hex_rgb(spec)
    return "\x1b[48;2;%d;%d;%dm" % (r, g, b)


RESET = "\x1b[0m"
BOLD = "\x1b[1m"
DIM_SGR = "\x1b[2m"
REVERSE = "\x1b[7m"


# ===================================================================
#  text measurement + ANSI handling
# ===================================================================
_ANSI_RE = re.compile(
    r"\x1b(?:"
    r"\[[0-?]*[ -/]*[@-~]"  # CSI, incl. private params < = > (mouse, DEC)
    r"|\][^\x07\x1b]*(?:\x07|\x1b\\)?"  # OSC (title, clipboard, ...)
    r"|[PX^_][^\x1b]*(?:\x1b\\)?"  # DCS / SOS / PM / APC strings
    r"|[ -/]*[0-~]"  # ESC+intermediates+final: RIS, charset, ESC 7/8/M...
    r"|)"  # a bare or trailing ESC
)

#: The 8-bit C1 controls: one-byte aliases of the ESC-introduced
#: sequences (\u009b is CSI, \u009d is OSC), honored by terminals that
#: interpret C1 in UTF-8 mode, so they die wherever their ESC forms do.
_C1_RE = re.compile(r"[\u0080-\u009f]")


def strip_ansi(text: str) -> str:
    # every _ANSI_RE alternative starts at an ESC, so escape-free text (the
    # overwhelmingly common case for table cells) needs no regex pass at all.
    if "\x1b" not in text:
        return text
    return _ANSI_RE.sub("", text)


def scrub_non_sgr(text: str) -> str:
    """Drop every escape sequence except SGR styling.

    API-derived strings (job and node names arrive from the daemon, and
    under clustering from *other machines* over gossip) are painted to
    the live terminal, so anything that could move the cursor, retitle
    the window, or write the clipboard (OSC 52) must never survive into
    a frame; the painter's own SGR colors do.  The C1 range needs no
    ESC introducer, so it is dropped outright.
    """
    if text.isprintable():
        # ESC, C0 and C1 are all category Cc: nothing here to drop
        return text
    if not text.isascii():
        text = _C1_RE.sub("", text)
    if "\x1b" not in text:
        return text
    return _ANSI_RE.sub(
        lambda m: m.group(0) if _SGR_TOKEN_RE.fullmatch(m.group(0)) else "",
        text,
    )


def char_width(ch: str) -> int:
    """Display cells for one character (0 for combining, 2 for wide)."""
    if " " <= ch <= "~":
        # printable ASCII: always one cell, no unicodedata lookups. This is
        # nearly every character of every frame, and the two category calls
        # below were the painter's single hottest per-character cost.
        return 1
    if ch == "\t":
        return 1  # tabs are pre-expanded by callers; safety net
    cat = unicodedata.category(ch)
    if cat in ("Mn", "Me", "Cf") and ch != "­":
        return 0
    if unicodedata.east_asian_width(ch) in ("F", "W"):
        return 2
    return 1


#: Per-character width memo.  A frame's real character domain is a few
#: dozen glyphs (● ✕ ▶ ⏸ │ — · ↻ and the box drawing), so the memo is warm
#: after the first paint; it is capped and reset wholesale because log
#: lines arrive from job stdout, which makes the key set job-controlled.
_CHAR_W: dict[str, int] = {}
_CHAR_W_MAX = 4096
_char_w_get = _CHAR_W.get


def _char_width_memo(ch: str) -> int:
    """Width of ``ch``, stored for the next frame (the memo-miss half of
    the inlined lookup in :func:`text_width` and :func:`cut_to_width`)."""
    w = char_width(ch)
    if len(_CHAR_W) >= _CHAR_W_MAX:
        _CHAR_W.clear()
    _CHAR_W[ch] = w
    return w


def text_width(text: str) -> int:
    if "\x1b" in text:
        text = _ANSI_RE.sub("", text)
    if text.isascii():
        # ASCII with no escapes: every character is one cell (C0 controls
        # included; char_width reports 1 for them too), so the width IS
        # the length.  A styled ASCII cell lands here too, once the SGR
        # is gone.
        return len(text)
    total = 0
    for ch in text:
        w = _char_w_get(ch)
        total += w if w is not None else _char_width_memo(ch)
    return total


#: the default ellipsis is one cell wide; re-deriving that through
#: text_width's non-ASCII path once per truncate() call is pure overhead
_ELLIPSIS = "…"


def truncate(text: str, width: int, ellipsis: str = _ELLIPSIS) -> str:
    """Cut plain text to ``width`` display cells (ellipsis included)."""
    if width <= 0:
        return ""
    if ellipsis == _ELLIPSIS and "\x1b" not in text and text.isascii():
        # escape-free ASCII with the one-cell default ellipsis: nothing to
        # scrub and every character is one cell, so the cut is a slice.
        return text if len(text) <= width else text[: width - 1] + _ELLIPSIS
    text = scrub_non_sgr(text)
    if text_width(text) <= width:
        return text
    ell_w = 1 if ellipsis == _ELLIPSIS else text_width(ellipsis)
    out: list[str] = []
    used = 0
    limit = width - ell_w
    for ch in text:
        # the inlined width lookup of text_width / cut_to_width: printable
        # ASCII is one cell, everything else goes through the _CHAR_W memo
        if " " <= ch <= "~":
            w = 1
        else:
            memo = _char_w_get(ch)
            w = _char_width_memo(ch) if memo is None else memo
        if used + w > limit:
            break
        out.append(ch)
        used += w
    return "".join(out) + ellipsis


def pad_to(text: str, width: int) -> str:
    """Pad (or truncate) plain text to exactly ``width`` cells."""
    if "\x1b" not in text and text.isascii():
        # the common cell: a job name, a command, a clock.  One cell per
        # character means the pad and the overflow cut are both slices,
        # instead of two scrubs and three width passes through truncate.
        n = len(text)
        if n <= width:
            return text + " " * (width - n)
        return text[: width - 1] + _ELLIPSIS if width > 0 else ""
    text = scrub_non_sgr(text)
    w = text_width(text)
    if w > width:
        text = truncate(text, width)
        w = text_width(text)
    return text + " " * (width - w)


def input_tail(text: str, room: int) -> str:
    """``text`` as an input row shows it in ``room`` cells: whole when it
    fits, else its end behind an ellipsis, so the cursor stays in view."""
    if text_width(text) <= room:
        return text
    start = len(text)
    used = 1  # the ellipsis
    while start and used + char_width(text[start - 1]) <= room:
        start -= 1
        used += char_width(text[start])
    return _ELLIPSIS + text[start:]


def wrap_cells(text: str, width: int) -> list[str]:
    """Plain ``text`` as lines of at most ``width`` cells, broken at
    spaces. A word wider than a line is split."""
    lines: list[str] = []
    line = ""
    for word in text.split():
        joined = "%s %s" % (line, word) if line else word
        if text_width(joined) <= width:
            line = joined
            continue
        if line:
            lines.append(line)
        while text_width(word) > width:
            # a character wider than the line still takes a line
            head = truncate(word, width, "") or word[:1]
            lines.append(head)
            word = word[len(head) :]
        line = word
    if line:
        lines.append(line)
    return lines


#: Flattened-string memo for :func:`oneline`.  The schedule and command
#: cells flatten the same poll-stable strings on every frame, so the memo
#: is warm from the first paint; capped and reset wholesale like _CHAR_W
#: because commands are operator- and job-controlled.
_ONELINE: dict[str, str] = {}
_ONELINE_MAX = 4096


def oneline(text: Any) -> str:
    """Collapse whitespace runs (incl. newlines) to single spaces.

    Multi-line job commands are common (``set -eu\\n...``); a literal
    newline inside a table cell would break the painted row, so cells
    show the command flattened; copying still yields the original.
    Escapes and C0/C1 controls are dropped outright: these strings come
    from the API and carry no legitimate styling of their own.
    """
    key = str(text)
    flat = _ONELINE.get(key)
    if flat is None:
        flat = " ".join(_CTRL_RE.sub("", strip_ansi(key)).split())
        if len(_ONELINE) >= _ONELINE_MAX:
            _ONELINE.clear()
        _ONELINE[key] = flat
    return flat


#: C0 controls, plus the 8-bit C1 range, that must never reach a painted
#: frame (ESC survives for :func:`rewrite_sgr`; \\r and \\t are handled
#: semantically below).
_CTRL_RE = re.compile(
    r"[\x00-\x08\x0b\x0c\x0e-\x1a\x1c-\x1f\x7f\u0080-\u009f]"
)


def sanitize_log_line(line: str) -> str:
    """Make raw job output safe to paint into a terminal row.

    A stray ``\\r`` would yank the cursor to column 1 mid-row (cmd.exe
    jobs emit CRLF; progress bars emit many), so carriage returns get
    log-viewer overwrite semantics: keep the last non-empty segment.
    Tabs expand, and the remaining C0 controls and the 8-bit C1 range
    are dropped, except ``ESC``, which :func:`rewrite_sgr` re-inks or
    strips.
    """
    if "\r" in line:
        segments = line.split("\r")
        kept = ""
        for segment in reversed(segments):
            if segment:
                kept = segment
                break
        line = kept
    if line.isprintable():
        # tabs, C0 and C1 are all category Cc: nothing to expand or drop
        return line
    return _CTRL_RE.sub("", line.replace("\t", "    "))


#: The 8 basic + 8 bright ANSI palette positions, re-inked per theme so a
#: job's coloured log output stays legible on every background (the web
#: page does the same with its log-ANSI palette).
_LOG_BASE = [
    "dim",
    "fail",
    "ok",
    "pending",
    "run",
    "accent",
    "run",
    "fg",
    "dim",
    "fail",
    "ok",
    "warn",
    "run",
    "accent",
    "bright",
    "bright",
]
_SGR_TOKEN_RE = re.compile(r"\x1b\[([0-9;]*)m")

#: bound in the row-cutting loop, which runs these once per escape of every
#: painted row of every frame. The SGR matcher takes a whole run of tokens
#: (the painter emits reset+bg+fg back to back) in one call: cells cannot
#: change between adjacent tokens, so the run copies through as a unit.
_sgr_match = re.compile(r"(?:\x1b\[[0-9;]*m)+").match
_ansi_match = _ANSI_RE.match


#: The SGR cache limits entry count and the ASCII lengths of keys and
#: rewrites. Repeated reset parameters can expand a short token, so both
#: the input and the result have a length limit.
_SGR_MEMO_MAX = 4096
_SGR_MEMO_TOKEN_MAX = 128
_SGR_MEMO_TEXT_MAX = 512


def _rewrite_sgr_token(token: str, theme: Theme) -> str:
    """Re-ink one escape token for ``theme``: the memo-miss half of
    :func:`rewrite_sgr`.  Every non-SGR escape rewrites to nothing."""
    sgr = _SGR_TOKEN_RE.fullmatch(token)
    if sgr is None:
        return ""
    out: list[str] = []
    params = sgr.group(1) or "0"
    parts = params.split(";")
    i = 0
    while i < len(parts):
        try:
            code = int(parts[i] or "0")
        except ValueError:
            i += 1
            continue
        if code == 0:
            out.append(RESET + theme.fg("fg"))
        elif code in (1, 2, 3, 4, 7, 22, 23, 24, 27):
            out.append("\x1b[%dm" % code)
        elif 30 <= code <= 37:
            out.append(theme.fg(_LOG_BASE[code - 30]))
        elif 90 <= code <= 97:
            out.append(theme.fg(_LOG_BASE[code - 90 + 8]))
        elif code == 39:
            out.append(theme.fg("fg"))
        elif code in (38, 48) and i + 1 < len(parts):
            # eat 38;5;n / 38;2;r;g;b (and the bg variants) whole
            skip = 2 if parts[i + 1] == "5" else 4
            if code == 38:
                out.append(theme.fg("bright"))
            i += skip
        i += 1
    return "".join(out)


def rewrite_sgr(line: str, theme: Theme) -> str:
    """Translate a log line's SGR colors into theme colors.

    Bold/dim/reset survive; the 16-color and 256/truecolour foregrounds
    are mapped onto the theme's log palette (background requests are
    dropped: the TUI owns the background).  All non-SGR escapes are
    stripped. Each theme caches nonempty SGR rewrites within its entry
    and text limits (see :meth:`Theme._make_sgr_dispatch`).
    """
    if "\x1b" not in line:
        # every _ANSI_RE alternative is anchored on an ESC, so the sub is
        # a guaranteed identity here; most job output carries no SGR.
        return line
    return _ANSI_RE.sub(theme._sgr_dispatch, line)


def sparkline(history: list[dict[str, Any]], width: int = 10) -> str:
    """Recent-run sparkline: bar height = relative duration, one bar per
    run, oldest first (the terminal cousin of the web SVG sparkline).
    Returns a plain string; the caller colors per-bar via
    :func:`spark_cells`.
    """
    return "".join(ch for ch, _ in spark_cells(history, width))


_SPARK_BARS = "▁▂▃▄▅▆▇█"

#: week calendar bounds: the hum threshold matches the web panel (a job
#: firing more often than ~8x/day is background hum, summarized instead of
#: charted); the enumeration cap bounds the hum count this panel displays
#: ("x200+"), which the web strip does not show
WEEK_PER_JOB_CAP = 200
WEEK_FREQ_MAX = 56


def spark_cells(
    history: list[dict[str, Any]], width: int = 10
) -> list[tuple[str, str]]:
    """``(bar-char, health-color-key)`` cells for the recent-run tail."""
    tail = history[-width:] if history else []
    durations = [
        float(r["duration"]) for r in tail if r.get("duration") is not None
    ]
    top = max(durations) if durations else 0.0
    cells: list[tuple[str, str]] = []
    for run in tail:
        dur = run.get("duration") or 0
        idx = (
            min(
                len(_SPARK_BARS) - 1,
                int((dur / top) * (len(_SPARK_BARS) - 1) + 0.5),
            )
            if top
            else 0
        )
        cells.append((_SPARK_BARS[idx], outcome_color(run.get("outcome"))))
    return cells


def colour_runs(cells: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Merge neighbouring cells that share a color key into ``(text,
    key)`` runs.

    Coalescing adjacent same-color bars emits a single SGR span per run
    instead of one per bar, reducing the bytes :func:`cut_to_width` walks
    and the terminal writes while keeping painted output identical.
    """
    runs: list[tuple[str, str]] = []
    parts: list[str] = []
    key = ""
    for ch, ck in cells:
        if parts and ck == key:
            parts.append(ch)
            continue
        if parts:
            runs.append(("".join(parts), key))
        parts = [ch]
        key = ck
    if parts:
        runs.append(("".join(parts), key))
    return runs


# ===================================================================
#  preferences: the localStorage analogue (a small JSON file)
# ===================================================================
#: Defaults mirror the web page's prefs where they translate to a tty.
PREF_DEFAULTS: dict[str, Any] = {
    "theme": DEFAULT_THEME_HUE,  # hue
    "light": False,  # dark vs paper (light)
    "cvd": "none",  # color-vision remap
    "poll_ms": DEFAULT_POLL_MS,
    "wrap": False,  # log line wrap
    "timestamps": False,  # per-line log timestamps
    "compact": False,  # compact density
    "sound": False,  # terminal bell on failure cues
    "boot": True,  # BIOS-style boot self-test
    "boot_last": 0.0,  # last boot POST, epoch seconds
    "zen": True,  # wallboard screensaver
    "zen_idle_s": 90,
    "ascii": False,  # ASCII status glyphs
    "motion": True,  # the living logo mark (off = honest still pose)
}


def prefs_path() -> str:
    """``%APPDATA%\\cronstable\\tui.json`` / ``$XDG_CONFIG_HOME`` analogue."""
    if IS_WINDOWS:  # pragma: no cover (windows) - exercised on Windows only
        base = os.environ.get("APPDATA") or os.path.expanduser("~")
        return os.path.join(base, "cronstable", "tui.json")
    else:  # pragma: no cover (posix) - XDG, exercised on POSIX only
        base = os.environ.get("XDG_CONFIG_HOME") or os.path.join(
            os.path.expanduser("~"), ".config"
        )
        return os.path.join(base, "cronstable", "tui.json")


def load_prefs(path: str | None = None) -> dict[str, Any]:
    """Read prefs; unknown keys are dropped, bad values fall back."""
    prefs = dict(PREF_DEFAULTS)
    target = path or prefs_path()
    try:
        with open(target, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
    except (OSError, ValueError):
        return prefs
    if isinstance(raw, dict):
        for key, default in PREF_DEFAULTS.items():
            value = raw.get(key, default)
            if isinstance(value, type(default)) or (
                isinstance(default, float) and isinstance(value, (int, float))
            ):
                prefs[key] = value
    if prefs["theme"] not in THEME_HUES:
        prefs["theme"] = PREF_DEFAULTS["theme"]
    if prefs["cvd"] not in CVD_MODES:
        prefs["cvd"] = "none"
    return prefs


def save_prefs(prefs: dict[str, Any], path: str | None = None) -> None:
    """Best-effort persist; the TUI never fails over a prefs write."""
    target = path or prefs_path()
    try:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "w", encoding="utf-8") as fh:
            json.dump(
                {k: prefs[k] for k in PREF_DEFAULTS if k in prefs},
                fh,
                indent=2,
                sort_keys=True,
            )
    except OSError as exc:  # pragma: no cover - depends on host FS
        logger.debug("could not save TUI prefs: %s", exc)


# ===================================================================
#  the living mark: the logo engine, one link, one terminal cell
# ===================================================================
#: The header wordmark's ``l`` is a cart-and-pendulum simulation, the
#: terminal sibling of the web page's logo engine (whose double link
#: projects to a single glyph here, so the TUI simulates the one link a
#: cell can show).  Constants carry the web engine's flavor where it
#: translates: gravity, an authority budget per mode, the 0.55 s
#: motor-dead dangle, the strive-but-never-top energy target while the
#: signal is lost, and the two-timescale breeze.
_MARK_G = 9.81  # gravity (m/s^2)
_MARK_L = 0.34  # arm length (m), the web engine's shoulder link
_MARK_DAMP = 0.15  # viscous damping on the joint (1/s)
_MARK_TRACK = 0.42  # cart travel each side of home (m)
_MARK_DT = 1.0 / 120.0  # physics substep (s)
_MARK_A_BAL = 18.0  # accel authority while balancing (m/s^2)
_MARK_A_SWING = 6.0  # swing-up authority (m/s^2)
_MARK_LIMP_S = 0.55  # motor-dead dangle before the swing starts
_MARK_DEAD_FRAC = 0.93  # climb fraction to strive for while signal-lost
_MARK_STRIVE_S = 28.0  # how long a dead mark strives before resting
_MARK_CATCH_TH = 0.50  # catch basin: |theta| (rad)
_MARK_CATCH_W = 1.80  # catch basin: |omega| (rad/s)
_MARK_W0 = 0.9  # breeze strength on the joint (rad/s^2)
_MARK_GUST_ON = 0.85  # wind ema that starts the shiver ink...
_MARK_GUST_OFF = 0.62  # ...and the lower bound that ends it
_MARK_POKE = 1.5  # one keyboard gust (rad/s)
_MARK_POKE_GROW = 0.5  # escalation per still-warm earlier poke
_MARK_POKE_CAP = 3.5  # angriest possible gust (rad/s)

#: Balance law, cart acceleration a = K.[x, xd, theta, omega]: LQR by
#: discrete Riccati iteration over the upright linearization (the same
#: synthesis the web engine runs at page load), with Q = diag(4, 3.2,
#: 140, 2), R = 0.12 at the 1/120 s step.  Precomputed because the
#: gains are constants of the model, and ``import cronstable.tui``
#: stays free of a few thousand 4x4 iterations.
_MARK_K = (5.2462, 8.8505, 62.0987, 10.5907)


def clamp_f(value: float, lo: float, hi: float) -> float:
    return lo if value < lo else hi if value > hi else value


def _mark_wrap(angle: float) -> float:
    """Fold an angle into (-pi, pi], zero at upright."""
    tau = 2.0 * math.pi
    angle = ((angle % tau) + tau) % tau
    return angle - tau if angle > math.pi else angle


class PendulumMark:
    """The ``l`` of the header wordmark, kept upright by simulation.

    The dashboard's logo is a self-balancing pendulum standing in for
    the wordmark's ``l``; this is the same creature living in one
    terminal cell.  While the daemon is live it balances upright (the
    mark reads as the letter) under a breeze that swells, lulls, and
    leaves real near-still spells; a strong gust shivers the letter's
    ink.  Lose the signal and the motor cuts: it collapses, swings
    hard with what authority it has left (held just short of the top,
    on purpose), then tires into a resting dangle so a long outage
    costs no frames.  When the signal returns it swings itself back up
    and catches into balance.  :meth:`poke` is the keyboard analogue
    of brushing the web mark with the pointer, and repeated pokes
    escalate until the mark goes over and earns its recovery.

    Integrates the nonlinear cart/pendulum dynamics with RK4 at 120 Hz,
    a state-feedback balance law, and an energy-pumping swing-up, then
    projects the pose to one ASCII glyph (``l`` upright, ``/`` and ``\\``
    tipping, ``_`` down) and a theme color key.

    Deterministic under a fixed ``seed`` (the app seeds from the
    clock, the tests pin it); ``breeze=False`` stills the wind for
    rigs that need bit-stable frames.
    """

    def __init__(
        self,
        seed: int | None = None,
        connected: bool = False,
        breeze: bool = True,
    ) -> None:
        self.rand = random.Random(seed)
        self.breeze = breeze
        self.connected = connected
        self.x = 0.0  # cart position (m, 0 = the l's cell)
        self.xd = 0.0  # cart velocity
        self.th = 0.0 if connected else math.pi  # angle from upright
        self.w = 0.0  # angular velocity
        self.mode = "balance" if connected else "limp"
        self.t = 0.0
        self.limp_until = 0.0 if connected else _MARK_LIMP_S
        self.catch_t = -9.0
        self._strive_until = 0.0 if connected else _MARK_STRIVE_S
        self._nb = 0.0  # slow breeze envelope (OU, 9 s memory)
        self._nf = 0.0  # fast flutter (OU, 0.8 s memory)
        self._wind_ema = 0.0
        self._gust = False
        self._poke_t = -9.0
        self._poke_heat = 0.0
        self._knocked = False
        self._bucket = 0 if connected else 3

    # ---- inputs -----------------------------------------------------
    def set_connected(self, up: bool) -> bool:
        """Follow the daemon signal; True when the state flipped."""
        up = bool(up)
        if up == self.connected:
            return False
        self.connected = up
        if not up:
            self._strive_until = self.t + _MARK_STRIVE_S
            if self.mode == "balance":
                self._to_limp()
        return True

    def poke(self, strength: float = _MARK_POKE) -> None:
        """A keyboard gust at the joint.  Pokes remember each other
        for a moment and escalate, so a mash overwhelms the balance
        authority where a lone jab only staggers it."""
        sign = -1.0 if self.rand.random() < 0.5 else 1.0
        k = min(
            _MARK_POKE_CAP,
            strength * (1.0 + _MARK_POKE_GROW * self._poke_heat),
        )
        self._poke_heat += 1.0
        self.w += sign * k * (0.75 + 0.5 * self.rand.random())
        self._poke_t = self.t
        if not self.connected:
            # rattling a dead mark wakes it back into its striving
            self._strive_until = self.t + _MARK_STRIVE_S

    def consume_knockover(self) -> bool:
        """True once per fall that a recent poke caused."""
        hit, self._knocked = self._knocked, False
        return hit

    def park(self, connected: bool) -> None:
        """A still pose that stays honest about state, for reduced
        motion: upright when live, hanging when not."""
        self.connected = bool(connected)
        self.x = self.xd = self.w = 0.0
        self.th = 0.0 if connected else math.pi
        self.mode = "balance" if connected else "limp"
        self.limp_until = self.t + _MARK_LIMP_S
        self.catch_t = -9.0
        self._strive_until = 0.0
        self._nb = self._nf = self._wind_ema = 0.0
        self._gust = False
        self._bucket = 0 if connected else 3

    # ---- time -------------------------------------------------------
    def step(self, elapsed: float) -> None:
        """Advance by real seconds (clamped, substepped at 120 Hz)."""
        remaining = min(max(elapsed, 0.0), 1.5)
        while remaining > 1e-9:
            dt = _MARK_DT if remaining > _MARK_DT else remaining
            remaining -= dt
            self._substep(dt)

    def _to_limp(self) -> None:
        self.mode = "limp"
        self.limp_until = self.t + _MARK_LIMP_S
        if self.t - self._poke_t < 2.0:
            self._knocked = True

    def _balance_accel(self, thw: float, dt: float) -> float:
        a = clamp_f(
            _MARK_K[0] * self.x
            + _MARK_K[1] * self.xd
            + _MARK_K[2] * thw
            + _MARK_K[3] * self.w,
            -_MARK_A_BAL,
            _MARK_A_BAL,
        )
        if self.breeze:
            # The web engine's breeze, verbatim in character: a fast
            # Ornstein-Uhlenbeck flutter whose strength is breathed by
            # a slow envelope (squared then saturated, so a swell has
            # a hard ceiling), faded by how far the cart has strayed.
            rt = math.sqrt(dt)
            rnd = self.rand.random
            self._nb += (-self._nb / 9.0) * dt + 1.63 * rt * (rnd() - 0.5)
            self._nf += (-self._nf / 0.8) * dt + 5.48 * rt * (rnd() - 0.5)
            room = 1.0 / (1.0 + 40.0 * self.x * self.x)
            ease = (
                clamp_f((self.t - self.catch_t) / 1.5, 0.0, 1.0)
                if self.catch_t >= 0
                else 1.0
            )
            swell = self._nb * self._nb
            wind = (
                _MARK_W0
                * (0.25 + 1.05 * swell / (1.0 + swell))
                * self._nf
                * room
                * ease
            )
            self.w += wind * dt
            # the shiver ink keys off the wind itself: the balance law
            # hides the lean, but it cannot hide the weather
            self._wind_ema += (abs(wind) - self._wind_ema) * min(1.0, dt / 0.4)
        return a

    def _swing_accel(self, thw: float) -> float:
        # energy pump (dE/dt tracks the target from either side); while
        # the signal is dead the target starts at 93% of the climb and,
        # once the striving window lapses, eases down to a rest dangle
        e = 0.5 * (_MARK_L * self.w) ** 2 + _MARK_G * _MARK_L * (
            math.cos(self.th) - 1.0
        )
        if self.connected:
            etgt = 0.0
        else:
            hang = -2.0 * _MARK_G * _MARK_L
            strive = clamp_f((self._strive_until - self.t) / 8.0, 0.0, 1.0)
            etgt = hang * 0.995 + strive * (
                hang * (1.0 - _MARK_DEAD_FRAC) - hang * 0.995
            )
        a = clamp_f(
            3.0 * (e - etgt) * self.w * math.cos(self.th),
            -_MARK_A_SWING,
            _MARK_A_SWING,
        )
        a = clamp_f(
            a + clamp_f(-1.6 * self.x - 1.2 * self.xd, -1.5, 1.5),
            -_MARK_A_SWING,
            _MARK_A_SWING,
        )
        if self.connected:
            if abs(thw) < _MARK_CATCH_TH and abs(self.w) < _MARK_CATCH_W:
                self.mode = "balance"
                self.catch_t = self.t
        elif abs(thw) < 0.45:
            # held just short of the top, literally: while the daemon
            # is dead an approach to upright is shoved back down
            a = -_MARK_A_SWING if thw > 0 else _MARK_A_SWING
        return a

    def _substep(self, dt: float) -> None:
        self.t += dt
        self._poke_heat -= self._poke_heat * min(1.0, dt / 1.6)
        thw = _mark_wrap(self.th)
        a = 0.0
        if self.mode == "balance":
            if abs(thw) > 1.0 or abs(self.x) > _MARK_TRACK * 1.02:
                self._to_limp()
            else:
                a = self._balance_accel(thw, dt)
        elif self.mode == "limp":
            a = clamp_f(-2.0 * self.xd, -3.0, 3.0)  # rolling drag only
            if self.t >= self.limp_until:
                self.mode = "swing"
        else:
            a = self._swing_accel(thw)
        self._integrate(a, dt)
        lim = _MARK_TRACK * 1.05
        if abs(self.x) > lim:  # hard end-stops
            self.x = clamp_f(self.x, -lim, lim)
            self.xd = 0.0
            if self.mode == "balance":
                self.mode = "swing"

    def _integrate(self, a: float, dt: float) -> None:
        def deriv(
            x: float, xd: float, th: float, w: float
        ) -> tuple[float, float, float, float]:
            return (
                xd,
                a,
                w,
                (_MARK_G * math.sin(th) - a * math.cos(th)) / _MARK_L
                - _MARK_DAMP * w,
            )

        s = (self.x, self.xd, self.th, self.w)
        k1 = deriv(*s)
        k2 = deriv(*(s[i] + 0.5 * dt * k1[i] for i in range(4)))
        k3 = deriv(*(s[i] + 0.5 * dt * k2[i] for i in range(4)))
        k4 = deriv(*(s[i] + dt * k3[i] for i in range(4)))
        self.x, self.xd, self.th, self.w = (
            s[i] + (dt / 6.0) * (k1[i] + 2 * k2[i] + 2 * k3[i] + k4[i])
            for i in range(4)
        )

    # ---- projection -------------------------------------------------
    def frame(self) -> tuple[str, str | None]:
        """The mark's cell: ``(glyph, ink)``, ink None for the
        wordmark's own.  Buckets carry hysteresis so a pose riding an
        edge cannot flicker."""
        thw = _mark_wrap(self.th)
        ath = abs(thw)
        b = self._bucket
        if b == 0:
            if ath > 0.55:
                b = 3 if ath > 2.1 else (1 if thw > 0 else 2)
        elif b in (1, 2):
            if ath < 0.45:
                b = 0
            elif ath > 2.1:
                b = 3
            else:
                b = 1 if thw > 0 else 2
        elif ath < 1.95:
            b = 0 if ath < 0.45 else (1 if thw > 0 else 2)
        self._bucket = b
        glyph = ("l", "/", "\\", "_")[b]
        if self.mode == "balance":
            if self.t - self.catch_t < 0.9:
                ink: str | None = "ok"  # the catch, flashed
            else:
                self._gust = self._wind_ema > (
                    _MARK_GUST_OFF if self._gust else _MARK_GUST_ON
                )
                ink = "accent" if self._gust else None
        else:
            ink = "accent" if self.connected else "fail"
        return glyph, ink

    def quiescent(self) -> bool:
        """True when 1 Hz sampling does the motion justice: balanced
        under ordinary breeze, or long-dead and resting.  Everything
        else (collapses, striving, swing-ups, catches, pokes) deserves
        the fast clock."""
        if self.mode == "balance":
            return (
                abs(_mark_wrap(self.th)) < 0.35
                and abs(self.w) < 1.0
                and self.t - self.catch_t > 1.4
            )
        if self.mode == "swing" and not self.connected:
            return (
                self.t > self._strive_until
                and abs(_mark_wrap(self.th)) > 2.7
                and abs(self.w) < 1.0
            )
        return False


# ===================================================================
#  terminal engine: raw mode, ANSI painting, key decoding
# ===================================================================
ALT_SCREEN_ON = "\x1b[?1049h"
ALT_SCREEN_OFF = "\x1b[?1049l"
CURSOR_HIDE = "\x1b[?25l"
CURSOR_SHOW = "\x1b[?25h"
CLEAR = "\x1b[2J"
SYNC_ON = "\x1b[?2026h"  # "synchronized output"; ignored where unknown
SYNC_OFF = "\x1b[?2026l"
PASTE_ON = "\x1b[?2004h"  # "bracketed paste"; ignored where unknown
PASTE_OFF = "\x1b[?2004l"
#: The sequences a terminal in bracketed paste mode puts around a paste.
PASTE_START = "\x1b[200~"
PASTE_END = "\x1b[201~"

#: CSI/SS3 escape tails -> key names (POSIX byte-stream decoding).
_CSI_KEYS = {
    "A": "up",
    "B": "down",
    "C": "right",
    "D": "left",
    "H": "home",
    "F": "end",
    "Z": "shift+tab",
    "1~": "home",
    "4~": "end",
    "3~": "delete",
    "5~": "pgup",
    "6~": "pgdn",
    "2~": "insert",
}
_SS3_KEYS = {
    "A": "up",
    "B": "down",
    "C": "right",
    "D": "left",
    "H": "home",
    "F": "end",
}

#: Windows virtual-key codes -> key names, for keys that type no character.
_WIN_KEYS = {
    0x21: "pgup",
    0x22: "pgdn",
    0x23: "end",
    0x24: "home",
    0x25: "left",
    0x26: "up",
    0x27: "right",
    0x28: "down",
    0x2D: "insert",
    0x2E: "delete",
}
_WIN_ARROWS = ("left", "up", "right", "down")


def _decode_control(ch: str) -> str:
    """Map a control character onto its key name."""
    if ch in ("\r", "\n"):
        return "enter"
    if ch == "\t":
        return "tab"
    if ch in ("\x7f", "\x08"):
        return "backspace"
    if ch == "\x1b":
        return "esc"
    if "\x01" <= ch <= "\x1a":
        return "ctrl+" + chr(ord(ch) + 96)
    return ch


def _win_key(down: bool, vk: int, unit: int, state: int) -> str | None:
    """The key that one Windows console key event names, or ``None``.

    ``unit`` is the UTF-16 code unit that the key types, or 0. A character
    comes back as that one unit, so half of a surrogate pair comes back
    alone.
    """
    if not down:
        # Alt+numpad entry delivers its character as Alt is released
        if vk != 0x12 or not unit:
            return None
    elif vk == 0x09 and state & 0x10:  # Tab with Shift held
        return "shift+tab"
    if unit:
        ch = chr(unit)
        return _decode_control(ch) if ch < " " or ch == "\x7f" else ch
    if state & 0x03:  # Alt held: the digits of an Alt+numpad entry
        return None
    name = _WIN_KEYS.get(vk)
    # with Ctrl held, only the arrows keep their meaning
    if state & 0x0C and name not in _WIN_ARROWS:
        return None
    return name


class _Pasted(str):
    """One character of pasted text. It equals the typed character, and
    only a text field takes it."""

    __slots__ = ()


class KeyDecoder:
    """Incremental bytes -> key-name decoder for the POSIX byte stream.

    Escape sequences may arrive split across reads, and a bare ``Esc``
    press is only distinguishable from the head of a sequence by time;
    ``flush_escape()`` is called by the reader after a short quiet gap to
    resolve a pending lone escape.

    Some terminals send Alt as an ``Esc`` ahead of the key's own sequence.
    A CSI or SS3 key with that prefix decodes as the key without it.

    The text between ``PASTE_START`` and ``PASTE_END`` is a paste. Its
    printable characters come out as :class:`_Pasted`, and its line breaks
    and other control characters are dropped. A paste whose end marker is
    lost takes every later key as text, so a Ctrl+C byte that follows a
    quiet gap ends the paste and comes out as ``ctrl+c``.
    """

    def __init__(self) -> None:
        self._utf8 = codecs.getincrementaldecoder("utf-8")("replace")
        self._pending = ""  # a partially-received escape sequence
        self._pasting = False
        self._quiet = False  # the paste paused for a quiet gap
        self._held = False  # a flush kept the head of a start marker

    def feed(self, data: bytes) -> list[str]:
        keys: list[str] = []
        for ch in self._utf8.decode(data):
            if self._pasting:
                self._paste(ch, keys)
                continue
            if self._held:
                # a head that a flush kept takes a parameter byte or
                # the closing tilde, and no other key
                self._held = False
                if ch not in "0123456789;~":
                    self._pending = ""
            if self._pending:
                self._pending += ch
                seq = self._pending
                if seq.startswith("\x1b\x1b"):
                    # An Esc ahead of a CSI or SS3 sequence is the Alt
                    # prefix. Ahead of a paste marker or any other byte
                    # it is a key press.
                    seq = seq[1:]
                    if seq == PASTE_START or seq[1:2] not in ("", "[", "O"):
                        keys.append("esc")
                        self._pending = seq
                    if seq in ("\x1b", "\x1b\x1b"):
                        continue  # the pair waits for the byte behind it
                if seq == PASTE_START:
                    self._pending, self._pasting = "", True
                    continue
                done, name = self._try_escape(seq)
                if done:
                    self._pending = ""
                    if name:
                        keys.append(name)
                continue
            if ch == "\x1b":
                self._pending = ch
                continue
            if ch < " " or ch == "\x7f":
                keys.append(_decode_control(ch))
            else:
                keys.append(ch)
        return keys

    def _paste(self, ch: str, keys: list[str]) -> None:
        """Take one character of a paste: text, or part of ``PASTE_END``."""
        quiet, self._quiet = self._quiet, False
        if quiet and ch == "\x03":
            # A paste arrives in a burst, so this byte was typed.
            self._pending, self._pasting = "", False
            keys.append("ctrl+c")
        elif self._pending or ch == "\x1b":
            seq = self._pending + ch
            self._pending = ""
            if seq == PASTE_END:
                self._pasting = False
            elif PASTE_END.startswith(seq):
                self._pending = seq
            else:
                # an Esc that starts no end marker is dropped, and the
                # characters behind it are pasted text
                for late in seq[1:]:
                    self._paste(late, keys)
        elif ch >= " " and ch != "\x7f":
            keys.append(_Pasted(ch))

    def flush_escape(self) -> list[str]:
        """Resolve a lone ``Esc`` (or abandon a malformed sequence) after
        a quiet gap. An ``Esc`` ahead of another is a key press. A paste
        notes the gap and keeps what may be the head of its end marker,
        and the head of a start marker stays pending."""
        if self._pasting:
            self._quiet = True
            return []
        pending = self._pending
        keys: list[str] = []
        if pending.startswith("\x1b\x1b"):
            keys.append("esc")
            pending = pending[1:]
        # "\x1b[" alone may be Alt+[, so the marker's head starts at "\x1b[2"
        if len(pending) > 2 and PASTE_START.startswith(pending):
            self._pending = pending
            self._held = True
            return keys
        self._pending = ""
        if pending == "\x1b":
            keys.append("esc")
        return keys

    @staticmethod
    def _try_escape(seq: str) -> tuple[bool, str | None]:
        """``(complete, key-or-None)`` for a buffered escape sequence."""
        if len(seq) == 1:
            return (False, None)
        second = seq[1]
        if second == "[":
            body = seq[2:]
            if body and body[-1] >= "@":  # final byte reached
                if body in _CSI_KEYS:
                    return (True, _CSI_KEYS[body])
                # modified arrows/navigation ("1;5A") -> the plain key
                if body[-1] in "ABCDHF":
                    return (True, _CSI_KEYS.get(body[-1]))
                stripped = body.rstrip("~").split(";")[0]
                if body[-1] == "~" and stripped + "~" in _CSI_KEYS:
                    return (True, _CSI_KEYS[stripped + "~"])
                return (True, None)  # unrecognised CSI: swallow
            return (len(body) > 16, None)  # runaway guard
        if second == "O":
            if len(seq) >= 3:
                return (True, _SS3_KEYS.get(seq[2]))
            return (False, None)
        if second == "]":  # OSC: swallow to terminator
            if seq.endswith("\x07") or seq.endswith("\x1b\\"):
                return (True, None)
            return (len(seq) > 256, None)
        # Alt+char and anything else: swallow the pair
        return (True, None)


def _queued_key(queue: "asyncio.Queue[str]") -> str | None:
    """The next key in ``queue`` when one is waiting, else ``None``."""
    try:
        return queue.get_nowait()
    except asyncio.QueueEmpty:
        return None


class PosixKeyReader:
    """stdin -> key-name queue on POSIX, via ``loop.add_reader``."""

    def __init__(self, loop: asyncio.AbstractEventLoop, fd: int) -> None:
        self._loop = loop
        self._fd = fd
        self._decoder = KeyDecoder()
        self._queue: "asyncio.Queue[str]" = asyncio.Queue()
        self._flusher: asyncio.TimerHandle | None = None
        loop.add_reader(fd, self._on_readable)

    def _on_readable(self) -> None:
        try:
            data = os.read(self._fd, 1024)
        except OSError:
            return
        for key in self._decoder.feed(data):
            self._queue.put_nowait(key)
        if self._flusher is not None:
            self._flusher.cancel()
        # a lone Esc resolves after a quiet gap (sequence bytes arrive
        # effectively instantly, so 30ms is generous and imperceptible)
        self._flusher = self._loop.call_later(0.03, self._flush)

    def _flush(self) -> None:
        for key in self._decoder.flush_escape():
            self._queue.put_nowait(key)

    async def get(self) -> str:
        return await self._queue.get()

    def get_nowait(self) -> str | None:
        return _queued_key(self._queue)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._loop.remove_reader(self._fd)
        if self._flusher is not None:
            self._flusher.cancel()


if sys.platform == "win32":  # pragma: no cover (windows)

    class _WinConsole:  # pragma: no cover - needs a real console
        """The console's input buffer, read as key event records.

        A record tells a typed U+00E0 from the prefix of an extended key,
        which ``msvcrt.getwch()`` cannot.
        """

        def __init__(self) -> None:
            import ctypes
            from ctypes import wintypes

            class Record(ctypes.Structure):
                # INPUT_RECORD with its union spelled as a key event
                _fields_ = [
                    ("EventType", wintypes.WORD),
                    ("bKeyDown", wintypes.BOOL),
                    ("wRepeatCount", wintypes.WORD),
                    ("wVirtualKeyCode", wintypes.WORD),
                    ("wVirtualScanCode", wintypes.WORD),
                    ("UnicodeChar", wintypes.WORD),
                    ("dwControlKeyState", wintypes.DWORD),
                ]

            handle, dword = wintypes.HANDLE, wintypes.DWORD
            flag, text = wintypes.BOOL, wintypes.LPCWSTR
            address, count = wintypes.LPVOID, ctypes.POINTER(dword)
            handles, records = ctypes.POINTER(handle), ctypes.POINTER(Record)
            # A wrapper of its own, because ctypes.windll shares its
            # prototypes with every caller. Each entry is the result type,
            # then the arguments: an undeclared handle is cut to an int.
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            for function, (restype, *argtypes) in {
                "CreateFileW": (handle, text, dword, dword, address)
                + (dword, dword, handle),
                "CreateEventW": (handle, address, flag, flag, text),
                "SetEvent": (flag, handle),
                "CloseHandle": (flag, handle),
                "GetConsoleMode": (flag, handle, count),
                "SetConsoleMode": (flag, handle, dword),
                "WaitForMultipleObjects": (dword, dword, handles, flag, dword),
                "GetNumberOfConsoleInputEvents": (flag, handle, count),
                "ReadConsoleInputW": (flag, handle, records, dword, count),
            }.items():
                prototype = getattr(kernel32, function)
                prototype.restype, prototype.argtypes = restype, argtypes
            self._kernel32 = kernel32
            self._lock = threading.Lock()
            self._closed = False
            # GENERIC_READ | GENERIC_WRITE, shared, OPEN_EXISTING
            conin = kernel32.CreateFileW(
                "CONIN$", 0xC0000000, 0x3, None, 3, 0, None
            )
            if conin in (None, handle(-1).value):
                raise ctypes.WinError(ctypes.get_last_error())
            self._mode = dword()
            if not kernel32.GetConsoleMode(conin, ctypes.byref(self._mode)):
                kernel32.CloseHandle(conin)
                raise ctypes.WinError(ctypes.get_last_error())
            self._conin = conin
            self._wake = kernel32.CreateEventW(None, True, False, None)
            self._waits = (handle * 2)(self._wake, conin)
            self._records = (Record * 512)()
            self._count = dword()
            self._counted = ctypes.byref(self._count)
            # No line input, echo, Ctrl+C signal or escape sequences: the
            # mode msvcrt.getwch() reads in.
            kernel32.SetConsoleMode(conin, 0)

        def read(self) -> list[tuple[bool, int, int, int]] | None:
            """Wait for input, then take every key event that waits in the
            console as ``(down, vk, unit, state)``. ``None`` once
            :meth:`stop` ran or the console is gone."""
            kernel32, conin = self._kernel32, self._conin
            count, counted, records = self._count, self._counted, self._records
            # index 0 is the stop event, index 1 the console
            if (
                kernel32.WaitForMultipleObjects(
                    2, self._waits, False, 0xFFFFFFFF
                )
                != 1
            ):
                return None
            events = []
            want = len(records)
            while True:
                if not kernel32.ReadConsoleInputW(
                    conin, records, want, counted
                ):
                    return None
                for idx in range(count.value):
                    record = records[idx]
                    if record.EventType == 1:  # KEY_EVENT
                        events.append(
                            (
                                bool(record.bKeyDown),
                                record.wVirtualKeyCode,
                                record.UnicodeChar,
                                record.dwControlKeyState,
                            )
                        )
                # A call hands the GIL to a busy loop thread, and keys
                # typed meanwhile join the batch: only a full buffer is
                # worth a second call.
                if count.value < len(records):
                    return events
                if not kernel32.GetNumberOfConsoleInputEvents(conin, counted):
                    return None
                want = min(count.value, len(records))
                if not want:
                    return events

        def stop(self) -> None:
            """Make :meth:`read` return ``None``, from any thread."""
            with self._lock:
                if not self._closed:
                    self._kernel32.SetEvent(self._wake)

        def close(self) -> None:
            """Restore the console's input mode and release the handles."""
            kernel32 = self._kernel32
            with self._lock:
                self._closed = True
                kernel32.SetConsoleMode(self._conin, self._mode.value)
                kernel32.CloseHandle(self._conin)
                kernel32.CloseHandle(self._wake)

    class WindowsKeyReader:
        """Console reader thread -> key-name queue (Proactor-safe).

        The Proactor loop cannot watch stdin, so a daemon thread waits on
        the console and marshals decoded keys onto the loop.  Keys that
        wait in the console together, as a paste does, reach the queue in
        one loop callback and form one batch.
        """

        def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
            self._loop = loop
            self._queue: "asyncio.Queue[list[str]]" = asyncio.Queue()
            self._batch: Iterator[str] = iter(())
            self._high = ""  # a high surrogate that waits for its pair
            self._console: Any = None
            with contextlib.suppress(Exception):  # no console: no keys
                self._console = _WinConsole()
            self._thread = threading.Thread(
                target=self._pump,
                args=(self._console,),
                name="tui-keys",
                daemon=True,
            )
            self._thread.start()

        def _pump(self, console: Any) -> None:
            if console is None:
                return
            with contextlib.suppress(Exception):  # no console: stop reading
                while (events := console.read()) is not None:
                    keys = [
                        key
                        for event in events
                        if (key := self._key(*event)) is not None
                    ]
                    if keys and not self._post(keys):
                        break
            with contextlib.suppress(Exception):
                console.close()

        def _key(
            self, down: bool, vk: int, unit: int, state: int
        ) -> str | None:
            """The key for one key event. The two halves of a surrogate
            pair make one key, and a half without its pair makes none."""
            key = _win_key(down, vk, unit, state)
            if key is None:
                return None
            high, self._high = self._high, ""
            if "\ud800" <= key <= "\udbff":
                self._high = key
                return None
            if "\udc00" <= key <= "\udfff":
                if not high:
                    return None
                return chr(
                    0x10000
                    + ((ord(high) - 0xD800) << 10)
                    + (ord(key) - 0xDC00)
                )
            return key

        def _post(self, keys: list[str]) -> bool:
            """Hand ``keys`` to the loop; ``False`` once the loop is closed."""
            try:
                self._loop.call_soon_threadsafe(self._enqueue, keys)
            except RuntimeError:  # loop already closed mid-exit
                return False
            return True

        def _enqueue(self, keys: list[str]) -> None:
            self._queue.put_nowait(keys)

        async def get(self) -> str:
            key = self.get_nowait()
            while key is None:
                self._batch = iter(await self._queue.get())
                key = next(self._batch, None)
            return key

        def get_nowait(self) -> str | None:
            key = next(self._batch, None)
            if key is None and not self._queue.empty():
                self._batch = iter(self._queue.get_nowait())
                key = next(self._batch, None)
            return key

        def drop_batch(self) -> None:
            """Discard the keys that arrived with the key last taken."""
            self._batch = iter(())

        def close(self) -> None:
            if self._console is not None:
                self._console.stop()
                # the thread restores the console's input mode as it ends
                self._thread.join(1)


class Term:
    """The live terminal: raw mode, alternate screen, diffed painting.

    All escape output is written in one buffered chunk per frame, and
    only rows that changed since the previous frame are repainted, so a
    1-second tick over an idle board costs a handful of bytes.
    """

    def __init__(self, stream: Any = None) -> None:
        self._out = stream if stream is not None else sys.stdout
        self._saved: Any = None
        self._last_rows: list[str] = []
        self._last_size = (0, 0)

    #: A POSIX terminal marks each paste while the dashboard holds it. The
    #: Windows console delivers no paste markers to a reader of key events.
    _PASTE_ON = "" if IS_WINDOWS else PASTE_ON
    _PASTE_OFF = "" if IS_WINDOWS else PASTE_OFF

    # ---- lifecycle ---------------------------------------------------
    def enter(self) -> None:
        if sys.platform == "win32":  # pragma: no cover (windows)
            enable_console_vt()
        else:  # pragma: no cover (posix) - raw mode via termios
            fd = sys.stdin.fileno()
            self._saved = termios.tcgetattr(fd)
            tty.setraw(fd, termios.TCSADRAIN)
        self._write(ALT_SCREEN_ON + CURSOR_HIDE + CLEAR + self._PASTE_ON)
        self.flush()

    def exit(self) -> None:
        self._write(self._PASTE_OFF + RESET + ALT_SCREEN_OFF + CURSOR_SHOW)
        self.flush()
        if sys.platform != "win32" and self._saved is not None:
            termios.tcsetattr(
                sys.stdin.fileno(), termios.TCSADRAIN, self._saved
            )

    # ---- painting ----------------------------------------------------
    def size(self) -> tuple[int, int]:
        """``(cols, rows)`` right now."""
        try:
            sz = shutil.get_terminal_size()
            return (sz.columns, sz.lines)
        except OSError:  # pragma: no cover - no tty
            return (80, 24)

    def paint(self, rows: list[str], bg: str) -> None:
        """Present a frame: ``rows`` are ready-made ANSI row strings."""
        cols, lines = self.size()
        full = self._last_size != (cols, lines)
        self._last_size = (cols, lines)
        out: list[str] = [SYNC_ON]
        if full:
            out.append(bg + CLEAR)
        last = self._last_rows
        n_rows, n_last = len(rows), len(last)
        for idx in range(lines):
            row = rows[idx] if idx < n_rows else ""
            if not full and idx < n_last and last[idx] == row:
                continue
            out.append("\x1b[%d;1H" % (idx + 1))
            out.append(bg + "\x1b[K" + row + RESET)
        out.append(SYNC_OFF)
        # the slice is a fresh list, so no second copy is needed
        self._last_rows = rows[:lines]
        self._write("".join(out))
        self.flush()

    def invalidate(self) -> None:
        """Force the next paint to redraw every row."""
        self._last_size = (0, 0)
        self._last_rows = []

    # ---- little extras -----------------------------------------------
    def bell(self) -> None:
        self._write("\x07")
        self.flush()

    def osc52_copy(self, text: str) -> None:
        """Ask the terminal to place ``text`` on the system clipboard."""
        payload = base64.b64encode(text.encode("utf-8")).decode("ascii")
        self._write("\x1b]52;c;%s\x07" % payload)
        self.flush()

    def _write(self, data: str) -> None:
        try:
            self._out.write(data)
        except UnicodeEncodeError:
            # the stream's encoding lacks a character, or the text holds
            # half a surrogate pair: "?" stands in
            encoding = getattr(self._out, "encoding", None) or "utf-8"
            self._out.write(
                data.encode(encoding, "replace").decode(encoding, "replace")
            )

    def flush(self) -> None:
        with contextlib.suppress(Exception):
            self._out.flush()


class HeadlessTerm(Term):
    """A fixed-size, in-memory terminal for the test-suite.

    Frames are recorded rather than diff-painted, and ``screen()`` gives
    the visible text with all escapes stripped, so tests assert on what a
    user would actually see.
    """

    def __init__(self, cols: int = 100, lines: int = 30) -> None:
        super().__init__(stream=None)
        self._cols = cols
        self._lines = lines
        self.frames: list[list[str]] = []
        self.bells = 0
        self.copied: list[str] = []

    def enter(self) -> None:  # no tty to configure
        pass

    def exit(self) -> None:
        pass

    def size(self) -> tuple[int, int]:
        return (self._cols, self._lines)

    def paint(self, rows: list[str], bg: str) -> None:
        self.frames.append(list(rows))

    def bell(self) -> None:
        self.bells += 1

    def osc52_copy(self, text: str) -> None:
        self.copied.append(text)

    def screen(self) -> str:
        if not self.frames:
            return ""
        return "\n".join(strip_ansi(row) for row in self.frames[-1])


class ScriptedKeys:
    """A scriptable key source for the test-suite."""

    def __init__(self) -> None:
        self.queue: "asyncio.Queue[str]" = asyncio.Queue()

    def send(self, *keys: str) -> None:
        for key in keys:
            self.queue.put_nowait(key)

    async def get(self) -> str:
        return await self.queue.get()

    def get_nowait(self) -> str | None:
        return _queued_key(self.queue)

    def close(self) -> None:
        pass


def copy_to_clipboard(term: Term, text: str) -> bool:
    """Best-effort clipboard: OSC 52 plus the platform's copy tool."""
    term.osc52_copy(text)
    try:
        if IS_WINDOWS:  # pragma: no cover (windows) - Windows only
            proc = subprocess.run(
                ["clip.exe"], input=text.encode("utf-16-le"), timeout=3
            )
            return proc.returncode == 0
        else:  # pragma: no cover (posix) - pbcopy/wl-copy/xclip
            # The macOS arm nests here rather than sitting beside the
            # Windows one so the whole non-Windows tail has a header the
            # profiles can tag; it keeps a bare pragma of its own because
            # the matrix has no macOS row to measure it in.
            if sys.platform == "darwin":  # pragma: no cover - macOS only
                proc = subprocess.run(
                    ["pbcopy"], input=text.encode("utf-8"), timeout=3
                )
                return proc.returncode == 0
            for tool in (["wl-copy"], ["xclip", "-selection", "clipboard"]):
                if shutil.which(tool[0]):
                    proc = subprocess.run(
                        tool, input=text.encode("utf-8"), timeout=3
                    )
                    return proc.returncode == 0
    except (OSError, subprocess.SubprocessError):  # pragma: no cover
        pass
    return True  # OSC 52 alone very likely worked; stay quiet either way


# ===================================================================
#  HTTP + SSE client (the thin layer the web page's apiFetch plays)
# ===================================================================
class Unauthorized(Exception):
    """401 from the daemon: the app opens the token modal, like the page."""


class ApiError(Exception):
    """A non-2xx response worth telling the operator about."""

    def __init__(self, status: int, message: str = "") -> None:
        super().__init__(message or ("HTTP %d" % status))
        self.status = status


class Api:
    """Bearer-authenticated JSON/SSE client over the core aiohttp dep.

    ``aiohttp`` is imported on first use (not at module import), so the
    CLI's subcommand registration stays light; see the module
    docstring.  A missing/wrong token surfaces as :class:`Unauthorized`
    exactly where the web page would pop its token modal.

    ``ssl_context`` (from :func:`cronstable.webclient.resolve_tls`) is
    applied once, to the session's connector; ``None`` leaves aiohttp's
    default transport in place, which is what every http:// daemon wants.
    """

    def __init__(
        self,
        url: str,
        token: str | None,
        ssl_context: Any | None = None,
    ) -> None:
        self.url = url.rstrip("/")
        self.token = token
        self.ssl_context = ssl_context
        self._session: Any = None

    async def _ensure(self) -> Any:
        if self._session is None:
            import aiohttp

            # No total timeout: SSE streams are held open indefinitely.
            # Individual JSON calls pass their own per-request timeout.
            kwargs: dict[str, Any] = {
                "timeout": aiohttp.ClientTimeout(total=None)
            }
            if self.ssl_context is not None:
                # Connector level, not per request: aiohttp's per-request
                # ssl= would have to be repeated on get_json, get_text,
                # post AND stream, and the easiest one to forget is
                # stream(), the SSE path, whose connection is both the
                # longest-lived and the one carrying the log traffic.  One
                # connector means a new request method cannot be born
                # unverified.  The session owns the connector and closes
                # it in close(), so no extra teardown is needed.
                kwargs["connector"] = aiohttp.TCPConnector(
                    ssl=self.ssl_context
                )
            self._session = aiohttp.ClientSession(**kwargs)
        return self._session

    def _headers(self, accept: str = "application/json") -> dict[str, str]:
        headers = {"Accept": accept}
        if self.token:
            headers["Authorization"] = "Bearer %s" % self.token
        return headers

    async def get_json(self, path: str, timeout_s: float = 10.0) -> Any:
        import aiohttp

        session = await self._ensure()
        async with session.get(
            self.url + path,
            headers=self._headers(),
            # a bounded connect keeps an unreachable host (VPN down,
            # firewall DROP) from eating the whole request budget
            timeout=aiohttp.ClientTimeout(
                total=timeout_s, connect=min(3.0, timeout_s)
            ),
        ) as resp:
            if resp.status == 401:
                raise Unauthorized()
            if resp.status >= 400:
                raise ApiError(resp.status)
            return await resp.json(content_type=None)

    async def get_text(self, path: str, timeout_s: float = 10.0) -> str:
        import aiohttp

        session = await self._ensure()
        # text/plain, deliberately: /job-set-id content-negotiates and
        # would answer a JSON Accept with its JSON shape
        async with session.get(
            self.url + path,
            headers=self._headers(accept="text/plain"),
            timeout=aiohttp.ClientTimeout(
                total=timeout_s, connect=min(3.0, timeout_s)
            ),
        ) as resp:
            if resp.status == 401:
                raise Unauthorized()
            if resp.status >= 400:
                raise ApiError(resp.status)
            text: str = await resp.text()
            return text

    async def post(
        self,
        path: str,
        body: dict[str, Any] | None = None,
        timeout_s: float = 15.0,
    ) -> tuple[int, Any]:
        """POST; returns ``(status, parsed-body-or-text)``, raising only
        on auth (the callers toast per-status, mirroring the page)."""
        import aiohttp

        session = await self._ensure()
        kwargs: dict[str, Any] = {
            "headers": self._headers(),
            "timeout": aiohttp.ClientTimeout(total=timeout_s),
        }
        if body is not None:
            kwargs["json"] = body
        async with session.post(self.url + path, **kwargs) as resp:
            if resp.status == 401:
                raise Unauthorized()
            try:
                payload = await resp.json(content_type=None)
            except ValueError:
                payload = await resp.text()
            return (resp.status, payload)

    async def stream(self, path: str) -> Any:
        """Async iterator over an SSE endpoint: yields ``(event, data)``.

        Parses the ``event:``/``data:`` frames the daemon emits
        (``event: line`` with a JSON body, ``event: end``, and ``: ping``
        keep-alives, which are skipped).  The caller cancels the iterator
        (closing the response) when its panel closes.
        """
        import aiohttp

        session = await self._ensure()
        # no total timeout (the stream is held open indefinitely), but a
        # bounded connect, and a read timeout comfortably above the
        # daemon's 15s SSE keep-alive ping so a silently dead connection
        # surfaces as an error instead of freezing the tail forever
        async with session.get(
            self.url + path,
            headers=self._headers(),
            timeout=aiohttp.ClientTimeout(
                total=None, connect=5.0, sock_read=60.0
            ),
        ) as resp:
            if resp.status == 401:
                raise Unauthorized()
            if resp.status >= 400:
                raise ApiError(resp.status)
            event = "message"
            data_lines: list[str] = []
            async for raw in resp.content:
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if line == "":
                    if data_lines:
                        text = "\n".join(data_lines)
                        try:
                            payload = json.loads(text)
                        except ValueError:
                            payload = {"line": text}
                        yield (event, payload)
                    event = "message"
                    data_lines = []
                    continue
                if line.startswith(":"):
                    continue  # keep-alive comment
                if line.startswith("event:"):
                    event = line[6:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].lstrip())

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None


async def in_daemon_thread(func: Callable[..., Any], *args: Any) -> Any:
    """Await blocking ``func(*args)`` on a thread that exit leaves behind.

    The loop joins every ``asyncio.to_thread`` worker when it shuts down,
    so a stalled socket there holds the terminal after the operator quits.
    Cancelling this call returns at once, and the thread ends by itself.
    """
    loop = asyncio.get_running_loop()
    future: asyncio.Future[Any] = loop.create_future()

    def deliver(result: Any, error: BaseException | None) -> None:
        if future.done():  # the caller was cancelled
            return
        if error is None:
            future.set_result(result)
        else:
            future.set_exception(error)

    def work() -> None:
        result: Any = None
        error: BaseException | None = None
        try:
            result = func(*args)
        except BaseException as exc:  # noqa: BLE001 - raised by the caller
            error = exc
        # The loop is closed when the app exited first.
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(deliver, result, error)

    threading.Thread(target=work, name="tui-blocking", daemon=True).start()
    return await future


class LogTail:
    """One job/task's live log: an SSE stream feeding a capped buffer.

    Mirrors the page's tail semantics: the daemon replays the retained
    buffer then follows; the stream ends when the run does.  With
    ``follow`` the tail re-attaches after ``TAIL_RETRY_MS`` (the page's
    reconnect throttle) so the pane picks up the next run.
    """

    MAX_LINES = 5000

    def __init__(
        self,
        api: Api,
        path: str,
        label: str,
        on_change: Callable[[], None],
    ) -> None:
        self.api = api
        self.path = path
        self.label = label
        self.lines: list[tuple[str, str, float]] = []  # (stream, line, t)
        #: entries the MAX_LINES cap has trimmed off the head.  A reader
        #: that remembers this alongside ``lines``' identity can tell
        #: "the buffer only grew" from "the buffer shifted under me",
        #: which is what lets the log search scan the new tail instead of
        #: the whole buffer.  A wholesale reset replaces ``lines`` with a
        #: new object, so identity alone catches that case.
        self.dropped = 0
        self.ended: str | None = None  # end reason ("" = plain end)
        self.error: str | None = None
        self.follow = True
        self._on_change = on_change
        self._task: "asyncio.Task[None] | None" = None

    def start(self) -> "asyncio.Task[None]":
        if self._task is None or self._task.done():
            self._task = asyncio.get_running_loop().create_task(self._run())
        return self._task

    def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            self._task = None

    def _trim(self) -> None:
        """Hold the buffer at MAX_LINES, counting what leaves the head."""
        excess = len(self.lines) - self.MAX_LINES
        if excess > 0:
            del self.lines[:excess]
            self.dropped += excess

    def _last_block(self) -> list[tuple[str, str]]:
        """The ``(stream, line)`` pairs of the newest run on screen:
        the entries between the last two end markers."""
        block: list[tuple[str, str]] = []
        for stream, line, _ in reversed(self.lines):
            if stream == "meta":
                if not block:
                    continue  # skip the trailing end marker itself
                break
            block.append((stream, line))
        block.reverse()
        return block

    async def _run(self) -> None:
        # the previous attempt died mid-run, or a 401 ended it and the
        # buffer still holds the run
        clear_next = self.error == "unauthorized"
        dedupe_next = False  # the previous attempt saw its run end
        retry = TAIL_RETRY_MS / 1000
        while True:
            self.ended = None
            self.error = None
            fresh_attempt = clear_next
            clear_next = False
            # After a clean end the daemon replays the *same finished
            # run's* retained buffer on every re-attach (the stream
            # carries no run identity), so replayed lines are held
            # aside until they diverge from the block already on
            # screen: an identical replay that just ends again is the
            # old run repeated and is dropped whole, while divergence
            # is the next run's output and flushes through, so runs
            # stack up behind their end markers, like the page.
            expect = self._last_block() if dedupe_next else []
            staged: list[tuple[str, str, float]] | None = (
                [] if dedupe_next else None
            )
            dedupe_next = False
            try:
                async for event, payload in self.api.stream(self.path):
                    if event == "line":
                        if fresh_attempt:
                            # a mid-run reconnect replays the same run's
                            # retained buffer: start clean rather than
                            # duplicate it.
                            self.lines = []
                            fresh_attempt = False
                        entry = (
                            str(payload.get("stream", "")),
                            sanitize_log_line(str(payload.get("line", ""))),
                            time.time(),
                        )
                        if staged is not None:
                            if (
                                len(staged) < len(expect)
                                and expect[len(staged)] == entry[:2]
                            ):
                                staged.append(entry)
                                continue
                            self.lines.extend(staged)  # diverged: new run
                            staged = None
                        self.lines.append(entry)
                        self._trim()
                        self._on_change()
                    elif event == "end":
                        self.ended = str(payload.get("reason") or "")
                        duplicate = staged is not None and len(staged) == len(
                            expect
                        )
                        if staged is not None and not duplicate:
                            self.lines.extend(staged)
                        staged = None
                        dedupe_next = True
                        # each duplicate replay backs the re-attach off
                        # (the daemon re-serves the whole retained
                        # buffer per attach); new output resets it
                        retry = (
                            min(retry * 2, 30.0)
                            if duplicate
                            else TAIL_RETRY_MS / 1000
                        )
                        if not duplicate:
                            if payload.get("reason") != "no-output":
                                self.lines.append(
                                    (
                                        "meta",
                                        "end of run output",
                                        time.time(),
                                    )
                                )
                            self._trim()
                            self._on_change()
            except Unauthorized:
                self.error = "unauthorized"
                self._on_change()
                return
            except Exception as exc:  # noqa: BLE001 - surfaced in-pane
                self.error = str(exc) or exc.__class__.__name__
                clear_next = True  # replay would duplicate this run
                dedupe_next = False
                retry = TAIL_RETRY_MS / 1000
                self._on_change()
            if not self.follow:
                return
            await asyncio.sleep(retry)


# ===================================================================
#  frame composition helpers
# ===================================================================
def cut_to_width(row: str, width: int) -> str:
    """Cut an ANSI row string to ``width`` visible cells.

    SGR sequences are copied through (they occupy no cells), so styling
    survives the cut; every other escape is dropped here as the last
    line of defense before a row reaches the terminal.  A trailing
    reset keeps later splices clean.  This is what lets the job drawer
    sit beside the dimmed table like the web page's right-hand aside.
    """
    if width <= 0:
        return RESET
    if "\x1b" not in row and row.isascii():
        # escape-free ASCII: every character is one visible cell, so the cut
        # is a plain slice with no per-character regex attempts or width sums.
        cut = row[:width]
        return cut + " " * (width - len(cut)) + RESET
    out: list[str] = []
    used = 0
    idx = 0
    row_len = len(row)
    while idx < row_len and used < width:
        ch = row[idx]
        # every escape sequence starts with ESC, so only attempt the (fairly
        # expensive) regex match there instead of at every character.
        if ch == "\x1b":
            # almost every escape in a painted row is one of the painter's
            # own SGR tokens, so try that pattern first: a hit is the whole
            # decision, where the general pass costs a second regex and a
            # group() copy to reach the same answer.  The two patterns agree
            # on the end offset (_ANSI_RE's CSI branch stops its [0-?]* run
            # at the same 'm' that closes the SGR token), so a row cuts
            # byte for byte the same either way.
            match = _sgr_match(row, idx)
            if match is not None:
                out.append(match.group(0))
                idx = match.end()
                continue
            match = _ansi_match(row, idx)
            if match is not None:
                idx = max(match.end(), idx + 1)
                continue
            end = idx + 1  # a bare ESC no pattern took: one cell
        else:
            end = row.find("\x1b", idx)
            if end < 0:
                end = row_len
        # the plain-text run up to the next escape: every ASCII character
        # (C0 included) is one cell, so an ASCII run is cut by slicing
        # instead of a per-character walk
        chunk = row[idx:end]
        if chunk.isascii():
            room = width - used
            if end - idx <= room:
                out.append(chunk)
                used += end - idx
                idx = end
                continue
            out.append(chunk[:room])
            used = width
            break
        # walk for widths only, then copy what fits as one slice
        taken = 0
        for ch in chunk:
            if used >= width:
                break  # a zero-width mark at the edge is cut
            if " " <= ch <= "~":
                w = 1
            else:
                memo = _char_w_get(ch)
                w = _char_width_memo(ch) if memo is None else memo
            if used + w > width:
                break
            used += w
            taken += 1
        else:
            out.append(chunk)
            idx = end
            continue
        out.append(chunk[:taken])
        break
    out.append(" " * (width - used))
    out.append(RESET)
    return "".join(out)


def drawer_widths(cols: int) -> tuple[int, int]:
    """``(drawer width, left gutter width)`` for the right-hand aside.

    Shared by the compositor and by the caller that renders the base
    table cut to the gutter, so the two cannot disagree about where the
    border sits.
    """
    drawer_w = max(46, min(90, (cols * 3) // 5))
    return (drawer_w, cols - drawer_w)


def overlay_center(
    base: list[str],
    panel: list[str],
    cols: int,
    lines: int,
    fill: str,
) -> list[str]:
    """Replace a centered band of ``base`` rows with ``panel`` rows.

    Modal surfaces (palette, help, settings, ...) take whole rows (the
    margins are painted with the dimmed ``fill`` style), which keeps the
    compositor trivial and every frame byte-identical for the differ.
    """
    rows = list(base)
    top = max(0, (lines - len(panel)) // 2)
    for offset, prow in enumerate(panel):
        idx = top + offset
        if 0 <= idx < lines:
            pw = text_width(prow)
            left = max(0, (cols - pw) // 2)
            rows[idx] = (
                fill
                + " " * left
                + RESET
                + prow
                + RESET
                + fill
                + " " * max(0, cols - left - pw)
                + RESET
            )
    return rows


class Painter:
    """Row-string assembly against one theme."""

    def __init__(self, theme: Theme) -> None:
        self.theme = theme
        self.bg = theme.bg("bg")
        # style() is the per-span hot path: bind the theme's fragment
        # lookups and the constant tail once per painter
        self._fg = theme.fg
        self._bgf = theme.bg
        self._tail = RESET + self.bg

    def style(
        self,
        text: str,
        fg: str = "fg",
        bg: str | None = None,
        bold: bool = False,
        dim: bool = False,
        reverse: bool = False,
    ) -> str:
        head = self._fg(fg)
        if bg is None:
            if not (bold or dim or reverse):
                return head + text + self._tail
            return (
                head
                + (BOLD if bold else "")
                + (DIM_SGR if dim else "")
                + (REVERSE if reverse else "")
                + text
                + self._tail
            )
        return (
            head
            + self._bgf(bg)
            + (BOLD if bold else "")
            + (DIM_SGR if dim else "")
            + (REVERSE if reverse else "")
            + text
            + RESET
        )

    def row(self, *spans: str) -> str:
        return self.bg + "".join(spans)

    def hline(self, width: int, char: str = "─") -> str:
        return self.style(char * width, "border")

    def glyph(self, key: str, ascii_mode: bool) -> str:
        table = GLYPH_ASCII if ascii_mode else GLYPH
        return table.get(key, "?")


def finding_rows(
    findings: list[Finding],
    paint: "Painter",
    width: int,
    limit: int,
) -> list[str]:
    """Painted rows for schedule-lint findings, shared by the cron
    sandbox and the job drawer so the two panels cannot drift in how a
    finding level looks."""
    rows: list[str] = []
    for finding in findings[:limit]:
        if finding.code == "never-fires":
            marker, color = "✕", "fail"
        elif finding.level == "warning":
            marker, color = "⚠", "warn"
        else:
            marker, color = "·", "dim"
        segments = textwrap.wrap(finding.message, max(20, width - 7)) or [""]
        for i, segment in enumerate(segments):
            prefix = " %s " % marker if i == 0 else "   "
            rows.append(paint.style(prefix + segment, color))
    return rows


def panel_frame(
    paint: Painter,
    title: str,
    body: list[str],
    width: int,
    footer: str = "",
) -> list[str]:
    """A bordered modal panel: title bar, body rows, optional hint row.

    ``body`` rows are pre-styled ANSI strings no wider than ``width - 4``
    visible cells; they are padded onto the panel background.
    """
    inner = width - 2
    top = paint.style(
        "┌" + ("╴" + title + "╶").center(inner, "─") + "┐", "accent"
    )
    rows = [top]
    lead = paint.style("│ ", "accent") + paint.bg
    tail = paint.bg + paint.style(" │", "accent")
    body_w = inner - 2
    for line in body:
        rows.append(lead + cut_to_width(line, body_w) + tail)
    if footer:
        rows.append(paint.style("├" + "─" * inner + "┤", "accent"))
        rows.append(
            paint.style("│ ", "accent")
            + paint.style(pad_to(footer, inner - 2), "dim")
            + paint.style(" │", "accent")
        )
    rows.append(paint.style("└" + "─" * inner + "┘", "accent"))
    return rows


def pair_layout(
    pair: dict[str, Any], cols: int, lines: int
) -> tuple[int, list[str], list[tuple[str, str]], str]:
    """The Pair a device panel for a window size, before theme colors.

    Returns the panel width, the symbol's rows in their own colors, the
    text rows as ``(text, style)``, and the hint row. In a short window
    the caption gives way to the code, and a window too small for the code
    says what it needs.
    """
    # Imported here: only this panel needs the encoder.
    from cronstable import pairlink, qr

    width = min(64, cols - 4)
    inner = max(20, width - 4)
    message = pair.get("error")
    if message is None:
        matrix, notes = pair["matrix"], pair["notes"]
        keys = "c copy payload · esc close"
        label = pairlink.label(pair["name"], pair["url"])
        text = [("", "fg"), (truncate(label, inner), "bright")]
        caption = " ".join(filter(None, [*pair["hint"], pair.get("lan_note")]))
        text += [(segment, "dim") for segment in textwrap.wrap(caption, inner)]
        for _short, note in notes:
            text += [
                (segment, "warn") for segment in textwrap.wrap(note, inner)
            ]
        # 4 cells of frame beside the body, 4 rows of frame around it.
        frame = (8, 4)
        room = (cols - frame[0], lines - frame[1])
        code = qr.fit_half_blocks(matrix, room[0], room[1] - len(text))
        shorts = ""
        if code is None:
            # The caption gives way to the code, and the notes move to
            # the hint row in their short form.
            text = []
            code = qr.fit_half_blocks(matrix, *room)
            if notes:
                shorts = "⚠ " + " · ".join(short for short, _note in notes)
        if code is not None:
            width = max(width, len(code[0]) + 4)
            footer = keys
            if shorts:
                # The panel widens for the notes while the window has
                # room. In a narrower one the notes are cut, and the keys
                # stay whole.
                joined = "%s · %s" % (shorts, keys)
                width = max(width, min(cols - 4, text_width(joined) + 4))
                spare = width - 4 - text_width(keys) - 3
                if spare >= 8:
                    footer = "%s · %s" % (truncate(shorts, spare), keys)
            left = " " * ((width - 4 - len(code[0])) // 2)
            rows = [left + qr.INK_ON_PAPER + row + RESET for row in code]
            return width, rows, text, footer
        message = qr.too_small(matrix, cols, lines, frame)
    text = [
        (segment, "warn") for segment in textwrap.wrap(str(message), inner)
    ]
    return width, [], text, "esc close"


def scroll_window(total: int, visible: int, cursor: int, offset: int) -> int:
    """Keep ``cursor`` inside the ``visible`` window; returns new offset."""
    if total <= visible:
        return 0
    offset = min(max(0, offset), total - visible)
    if cursor < offset:
        offset = cursor
    elif cursor >= offset + visible:
        offset = cursor - visible + 1
    return offset


# ===================================================================
#  the application
# ===================================================================
#: Text inputs and the overlay each belongs to (focus routing).
INPUT_HOMES = {
    "filter": None,
    "palette": "palette",
    "logsearch": "drawer",
    "tailadd": "tail",
    "sandbox": "sandbox",
    "token": "token",
    "backfill": "dag",
    "params": "dag",
    "jobparams": "drawer",
}

#: The drawers' input rows and their labels. A row that takes parameters
#: lists the declared ones on the line under it.
INPUT_ROW_LABELS = {
    "backfill": "backfill FROM..TO: ",
    "params": "run with: ",
    "jobparams": "run with: ",
}

#: An input row keeps at most this many cells of a refusal, because it wraps
#: the kept text on every frame.
REFUSAL_MAX = 2000


#: payload types of the per-frame memo slots (see App.__init__)
_TimelineEntry = tuple[str, str | None, str, Any, str, Any]
_PaletteRow = tuple[str, str, Callable[[], Any]]
_FleetMatrix = tuple[list[dict[str, Any]], int, int, int, list[str]]
# (depth, task keys, [(task key, its dependencies, its note)]); the note is
# the task's trigger rule ("" for the default all_success) and its `when:`
# comparisons.
_DagGraphLayer = tuple[int, list[str], list[tuple[str, list[str], str]]]

#: the `when:` operators, in the order the daemon exports them
_WHEN_OPERATORS = (
    "equals",
    "notEquals",
    "in",
    "notIn",
    "lessThan",
    "lessThanOrEqual",
    "greaterThan",
    "greaterThanOrEqual",
)


def when_text(when: Any) -> str:
    """A task's ``when:`` comparisons as one phrase, from ``GET /dags``.

    Matches the dashboard's ``whenText``. The phrase is one line, because an
    XCom comparison value can hold a line break.
    """
    parts = []
    for cond in when if isinstance(when, list) else ():
        if not isinstance(cond, dict):
            continue
        xcom = cond.get("xcom")
        if isinstance(xcom, dict):
            source = "xcom %s/%s" % (xcom.get("task", ""), xcom.get("key", ""))
        else:
            source = "param %s" % cond.get("param", "")
        op = next((op for op in _WHEN_OPERATORS if op in cond), "")
        wanted = cond.get(op)
        values = wanted if isinstance(wanted, list) else [wanted]
        parts.append(
            "%s %s %s"
            % (
                source,
                op,
                ", ".join(
                    v if isinstance(v, str) else json.dumps(v) for v in values
                ),
            )
        )
    return " ".join("; ".join(parts).split())


def skip_reason_text(reason: Any) -> str:
    """Why a workflow task is skipped, from its ``skipReason``.

    Matches the dashboard's ``skipReasonText``. A rejected gate returns ""
    here: its row already says the gate was rejected.
    """
    if not isinstance(reason, dict) or reason.get("kind") == "approval":
        return ""
    detail = str(reason.get("detail") or "")
    if detail and reason.get("kind") == "exit_code":
        return "skipped itself, " + detail
    return detail


class App:
    """State + tasks + key dispatch for the TUI (the page's script tag).

    The terminal, key source, and clock hooks are injectable so the test
    suite drives the whole app headless: a scripted key queue in, painted
    frames out, with a fake daemon on a loopback port behind ``api``.
    """

    def __init__(
        self,
        api: Api,
        term: Term,
        keys: Any,
        prefs: dict[str, Any],
        start_wallboard: bool = False,
        start_job: str | None = None,
        boot: bool | None = None,
        prefs_file: str | None = None,
    ) -> None:
        self.api = api
        self.term = term
        self.keys = keys
        self.prefs = prefs
        self.prefs_file = prefs_file
        self.theme = Theme(
            prefs["theme"], bool(prefs["light"]), str(prefs["cvd"])
        )

        # ---- data mirrors of the daemon ----
        self.jobs: list[dict[str, Any]] = []
        self.by_name: dict[str, dict[str, Any]] = {}
        # Per-poll aggregates over self.jobs (see _refresh_job_aggregates):
        # pure functions of the payload, folded once per poll and read by
        # the per-frame renderers.
        self.health_counts: dict[str, int] = {}
        self._health_keyed: list[tuple[str, dict[str, Any]]] = []
        self._col_flags = (False, False, False, False)
        self._wb_shown: tuple[int, list[tuple[str, dict[str, Any]]]] | None = (
            None
        )
        self.fetched_mono = 0.0  # monotonic stamp of the last good /jobs
        self.version = ""
        self.job_set_id = ""
        # /whoami's badges: None until a daemon that serves them says so.
        # Read on the first good poll after start, a token change, a failed
        # poll, or a minute since the last read (polls keep succeeding
        # across a reload that changes web.badges), and on each poll until
        # a read succeeds.
        self.badges: dict[str, Any] | None = None
        self._badges_due = True
        self._badges_read = 0.0  # monotonic stamp of the last /whoami read
        self._badges_busy = False  # a /whoami read in flight
        self.cluster: dict[str, Any] | None = None
        self.fleet: dict[str, Any] | None = None
        self.dags: list[dict[str, Any]] = []
        # the trigger the daemon has not answered: (workflow, values as
        # JSON, requestId, time last sent); see _trigger_request_id
        self._trigger_request: tuple[str, str, str, float] | None = None
        self.state_data: dict[str, Any] | None = None
        self.node: dict[str, Any] | None = None
        self.connected = False
        self.conn_error = ""

        # ---- list view ----
        self.view: list[dict[str, Any]] = []
        self.sel = 0
        self.table_offset = 0
        self.filter_text = ""
        self.status_filter = "all"
        self.sort_key = "name"
        self.sort_dir = 1
        # filter edits the input loop holds for one view rebuild (see
        # _input_loop): the editing keys in order, and the filter text
        # before the first of them
        self._filter_hold = False
        self._filter_typed: list[str] = []
        self._filter_base = ""
        # what self.view was built from, by the last recompute_view
        self._view_built: _ViewBuilt | None = None

        # ---- surfaces ----
        self.open_overlays: list[str] = []  # stack, last = topmost
        self.wallboard = bool(start_wallboard)
        self.booting = False
        self.focus: str | None = None
        self.inputs: dict[str, str] = dict.fromkeys(INPUT_HOMES, "")
        # why an input row's last commit failed, as (input, toast kind,
        # text): the row shows it until an edit
        self.refusal: tuple[str, str, str] | None = None
        self.quit = False
        self._start_job = start_job
        self._boot_override = boot

        # ---- the living mark (the header wordmark's l) ----
        # born hanging and signal-less: the first successful poll is
        # what stands it up, so every launch opens on a swing-up
        self.mark_sim = PendulumMark(seed=time.time_ns() & 0x7FFFFFFF)
        self._mark_wake = asyncio.Event()
        self._mark_fast = False
        self._mark_mono = 0.0
        self._mark_egg_toast = False

        # ---- verdict / alarm (fleetSound port) ----
        self.verdict: dict[str, Any] | None = None
        self.incident_set: list[str] = []
        self.prev_fin: dict[str, str] = {}
        self.just_failed: set[str] = set()
        self.any_failing = False
        self.alarm_ack = False

        # ---- drawer ----
        self.drawer_job: str | None = None
        self.drawer_tab = "logs"
        self.drawer_runs: dict[str, Any] | None = None
        self.drawer_res: dict[str, Any] | None = None
        self.log_tail: LogTail | None = None
        self.log_scroll = 0  # rows up from the tail; 0 = following
        self.log_matches: list[int] = []
        self.log_match_idx = 0
        self.wrap = bool(prefs["wrap"])
        self.timestamps = bool(prefs["timestamps"])

        # ---- DAG drawer ----
        self.dag_name: str | None = None
        self.dag_tab = "runs"
        self.dag_runs: list[dict[str, Any]] = []
        self.dag_run: dict[str, Any] | None = None
        self.dag_run_key: str | None = None
        self.dag_xcom: dict[str, Any] | None = None
        self.dag_sel = 0
        self.dag_task_tail: LogTail | None = None
        # Each memo holds one task snapshot. API refreshes replace the
        # task containers; closing the drawer releases the snapshots.
        self._dag_graph_memo: tuple[Any, list[_DagGraphLayer]] | None = None
        self._dag_graph_run_memo: tuple[list[Any], dict[str, Any]] | None = (
            None
        )

        # ---- multi-tail ----
        self.tails: list[LogTail] = []
        self.tail_sel = 0

        # ---- palette ----
        self.palette_sel = 0

        # ---- pair a device ----
        # None while the panel loads. Dropped on close: the payload and
        # the symbol carry the access token.
        self.pair: dict[str, Any] | None = None
        self._pair_seq = 0

        # ---- timeline / mitigate ----
        self.timeline_fail_only = False
        self.timeline_sel = 0
        self.mitigate_names: list[str] = []
        self.mitigate_label = ""
        self.mitigate_log: list[str] = []
        self.mitigate_running = False
        self.mitigate_abort = False

        # ---- cards ----
        self.heat_data: dict[str, list[dict[str, Any]]] = {}
        # per heatmap row: (the run list it was built from, its parsed
        # (epoch, outcome key) pairs).  Keyed by identity of the payload
        # _load_heat swaps in, so it stays the size of heat_data itself.
        self._heat_parsed: dict[str, tuple[Any, list[tuple[float, str]]]] = {}
        self.heat_loaded = 0.0
        # schedule pressure: computed LOCALLY from the /jobs snapshot via
        # croninfo (the same analyzers the daemon serves), so the panel
        # works against any daemon version; recomputed when stale.
        self.pressure: dict[str, Any] | None = None
        self.press_dups: list[dict[str, Any]] = []
        self.press_suggest: dict[str, dict[str, Any]] = {}
        self.press_computed = 0.0
        self._press_busy = False
        # heat overlay load in flight (spawned off the poll path; the flag
        # stops a slow load from being double-spawned past the 60s gate)
        self._heat_busy = False
        # week calendar: 7-day fire outlook computed locally, like pressure
        self.week: dict[str, Any] | None = None
        self.week_computed = 0.0
        self._week_busy = False
        self.state_tab = "view"
        self.state_detail: dict[str, Any] | None = None
        self.state_sel = 0
        self.settings_sel = 0
        self.panel_scroll = 0
        self.dags_sel = 0
        self.fleet_fail_only = False
        self.node_history: dict[str, Any] | None = None

        # ---- wallboard / zen / boot ----
        self.zen_on = False
        self.last_key_mono = time.monotonic()
        self.boot_rows: list[str] = []

        # ---- plumbing ----
        # memo for the per-line ANSI transforms: line -> (rewritten,
        # plain).  rewrite_sgr inks with the current theme, so the memo
        # is valid for one theme only; _retheme() clears it.
        self._ansi_cache: dict[str, tuple[str, str]] = {}
        # styled spark spans per (job, width, ink); cleared by the poll
        # fold and by _retheme() (see _spark_span)
        self._spark_memo: dict[
            tuple[Any, ...], tuple[dict[str, Any], str]
        ] = {}
        # constant chrome rows (table header, footer hints), keyed by
        # their build inputs; inked with the current theme, so
        # _retheme() clears this too
        self._chrome_cache: dict[tuple[Any, ...], str] = {}
        # single-slot rendered-body caches for the pressure and week
        # panels (see render_press / render_week); also theme-inked,
        # also cleared by _retheme()
        self._press_body: tuple[Any, ...] | None = None
        self._week_body: tuple[Any, ...] | None = None
        # wrapped-row counts per line, valid for one content width (a
        # resize or a timestamp toggle changes it and clears the memo)
        self._wrap_rows_cache: dict[str, int] = {}
        self._wrap_width = -1
        # the wrapped buffer's per-entry start rows, carried between
        # frames and extended by what the buffer gained (see _wrap_starts)
        self._wrap_tally: tuple[Any, ...] | None = None
        # single-slot rendered bodies for the drawer's history and
        # resources tabs, theme-inked like _press_body and cleared with it
        self._history_body: tuple[Any, ...] | None = None
        self._res_body: tuple[Any, ...] | None = None
        # ink-free single-slot memos: the schedule tab's parsed facts, the
        # palette's match list, the timeline entries, the fleet matrix
        self._sched_facts: tuple[Any, ...] | None = None
        self._palette_memo: (
            tuple[
                str,
                list[dict[str, Any]],
                list[dict[str, Any]],
                bool,
                bool,
                list[_PaletteRow],
            ]
            | None
        ) = None
        self._timeline_memo: (
            tuple[list[dict[str, Any]], bool, list[_TimelineEntry]] | None
        ) = None
        self._fleet_memo: tuple[dict[str, Any], bool, _FleetMatrix] | None = (
            None
        )
        # last inputs of _log_search_recompute, so a repaint with an
        # unchanged needle and buffer skips the full rescan
        self._log_search_state: (
            tuple[str, "LogTail | None", int, Any] | None
        ) = None
        # what the last scan actually covered: (needle, tail, the buffer
        # list itself, LogTail.dropped at the time, entries scanned, the
        # last entry scanned).  _log_search_carry resumes from it.
        self._log_search_scan: (
            tuple[str, "LogTail", list[tuple[str, str, float]], int, int, Any]
            | None
        ) = None
        self.toasts: list[tuple[str, str, float]] = []
        self._dirty_event = asyncio.Event()
        self._poll_wakeup = asyncio.Event()
        self._tasks: list["asyncio.Task[None]"] = []
        self._background_tasks: set["asyncio.Task[None]"] = set()
        self._paint_gate = 0.0

    # ---------------------------------------------------------------
    #  little state helpers
    # ---------------------------------------------------------------
    def mark(self) -> None:
        self._dirty_event.set()

    #: Cache bound: ~2x the worst-case buffered line count across every
    #: live tail (the drawer tail, the DAG task tail, and up to TAIL_MAX
    #: console tails), so all buffers fit yet the memo stays finite.
    ANSI_CACHE_MAX = 2 * LogTail.MAX_LINES * (TAIL_MAX + 2)

    def _ansi_line(self, line: str) -> tuple[str, str]:
        """``(rewrite_sgr(line), strip_ansi(line))``, memoised.

        Buffered log lines are immutable and repaint every frame, so
        each distinct line pays for its two regex passes once instead
        of once per paint.  Entries carry theme-inked SGR, hence the
        wholesale clear in :meth:`_retheme`.
        """
        cached = self._ansi_cache.get(line)
        if cached is None:
            if len(self._ansi_cache) >= self.ANSI_CACHE_MAX:
                self._trim_ansi_cache()
            cached = (rewrite_sgr(line, self.theme), strip_ansi(line))
            self._ansi_cache[line] = cached
        return cached

    def _trim_ansi_cache(self) -> None:
        """Drop the oldest quarter of the ANSI memo.

        Clearing the whole memo would discard entries for lines still on
        screen and force a full re-ink of the visible window (and, in wrap
        mode, of the whole buffer).  Dict order is arrival order, so the
        quarter dropped is the oldest arrivals.
        """
        cache = self._ansi_cache
        drop = max(1, len(cache) // 4)
        for line in list(itertools.islice(cache, drop)):
            del cache[line]

    def toast(self, kind: str, message: str) -> None:
        # toasts embed job names and server error strings; flatten and
        # strip escapes so API-derived text cannot reach the tty raw
        self.toasts.append((kind, oneline(message), time.monotonic() + 3.0))
        self.mark()

    def _refused(
        self, row: str | None, kind: str, payload: Any, action: str
    ) -> None:
        """Report a failed ``action``. The toast leads with the daemon's
        reasons from ``payload``, which keeps them inside the toast's cut.
        Input ``row`` shows them on the line under it."""
        reasons = _refusal_reasons(payload)
        self.toast(kind, "%s (%s)" % (reasons, action) if reasons else action)
        if row is not None:
            self.refuse_input(row, kind, reasons or action)

    def refuse_input(self, name: str, kind: str, text: str) -> None:
        """Show ``text`` on the line under input row ``name``: why its
        commit failed."""
        # flattened and stripped of escapes, as a toast is, then cut
        self.refusal = (name, kind, truncate(oneline(text), REFUSAL_MAX))
        self.mark()

    def top_overlay(self) -> str | None:
        return self.open_overlays[-1] if self.open_overlays else None

    def is_open(self, name: str) -> bool:
        return name in self.open_overlays

    def open(self, name: str) -> None:
        """Put overlay ``name`` on top, raising it when it is open already.

        The top overlay is the one drawn, the one that takes keys, and the
        one that Esc closes. The palette takes keys ahead of every other
        overlay, so opening another overlay closes the palette. A focused
        input takes keys ahead of the overlays too, so an input that lives
        outside ``name`` loses the focus.
        """
        if name != "palette" and self.is_open("palette"):
            self.close("palette")
        if name in self.open_overlays:
            self.open_overlays.remove(name)
        self.open_overlays.append(name)
        if self.focus and INPUT_HOMES.get(self.focus) != name:
            self.focus = None
        self.panel_scroll = 0
        self.mark()

    def close(self, name: str) -> None:
        if name in self.open_overlays:
            self.open_overlays.remove(name)
        if self.focus and INPUT_HOMES.get(self.focus) == name:
            self.focus = None
        if name == "drawer":
            self._close_drawer_streams()
        if name == "dag":
            self._close_dag_streams()
        if name == "tail":
            for tail in self.tails:
                tail.stop()
            self.tails = []
        if name == "pair":
            self.pair = None
            self._pair_seq += 1
        self.mark()

    def selected_job(self) -> dict[str, Any] | None:
        if not self.view:
            return None
        return self.view[min(self.sel, len(self.view) - 1)]

    def next_run_seconds(self, job: dict[str, Any]) -> float | None:
        """scheduled_in, drift-corrected since the poll (web port)."""
        sched = job.get("scheduled_in")
        if sched is None:
            return None
        return float(sched) - (time.monotonic() - self.fetched_mono)

    def recompute_view(self) -> None:
        # the aggregates fold rides along: every path that swaps or
        # reshapes the job data ends in a recompute_view
        self._refresh_job_aggregates()
        typed, self._filter_typed = self._filter_typed, []
        if typed:
            self.view, self.sel = self._retype_filter(typed)
        else:
            self.view, self.sel = self._filter_step(
                self.view, None, self.sel, self.filter_text
            )
        self._view_built = _ViewBuilt(
            jobs=self.jobs,
            status_filter=self.status_filter,
            sort_key=self.sort_key,
            sort_dir=self.sort_dir,
            filter_text=self.filter_text,
            view=self.view,
        )

    def _filter_step(
        self,
        view: list[dict[str, Any]],
        needle: str | None,
        sel: int,
        text: str,
    ) -> tuple[list[dict[str, Any]], int]:
        """The view for filter ``text`` and the row selected in it, given
        the ``view`` and the row ``sel`` before the change.

        The selection follows its job by name and keeps its row number
        when the job leaves the view. ``needle`` is the lowercased filter
        text whose matches ``view`` holds under the current jobs, sort
        and status segment, or ``None``. A text that contains ``needle``
        filters ``view`` and skips the sort.
        """
        current = view[min(sel, len(view) - 1)] if view else None
        keep = current.get("name") if current is not None else None
        want = text.strip().lower()
        if needle is not None and needle in want:
            view = [job for job in view if _filter_admits(job, want)]
        else:
            view = compute_view(
                self.jobs,
                text,
                self.status_filter,
                self.sort_key,
                self.sort_dir,
            )
        if keep is not None:
            for idx, job in enumerate(view):
                if job.get("name") == keep:
                    sel = idx
                    break
        return view, max(0, min(sel, max(0, len(view) - 1)))

    def _retype_filter(
        self, typed: list[str]
    ) -> tuple[list[dict[str, Any]], int]:
        """The view and the selected row after the editing keys ``typed``
        that the input loop held, as one rebuild per key leaves them.

        The selected row depends on every intermediate filter (see
        :meth:`_filter_step`), so the edits are taken in order. An edit
        whose filter still admits the selected job builds no view until a
        later edit drops the job or the run ends.
        """
        built = self._view_built
        view, sel = self.view, self.sel
        needle = None
        if (
            built is not None
            and built.jobs is self.jobs
            and built.status_filter == self.status_filter
            and built.sort_key == self.sort_key
            and built.sort_dir == self.sort_dir
            and built.view is view
        ):
            needle = built.filter_text.strip().lower()
        text = self._filter_base
        owed: str | None = None
        for key in typed:
            text = _edit_text(text, key) or ""
            if needle is not None and view:
                job = view[min(sel, len(view) - 1)]
                if job.get("name") is not None and _filter_admits(
                    job, text.strip().lower()
                ):
                    owed = text
                    continue
            if owed is not None:
                view, sel = self._filter_step(view, needle, sel, owed)
                needle, owed = owed.strip().lower(), None
            view, sel = self._filter_step(view, needle, sel, text)
            needle = text.strip().lower()
        if owed is not None:
            view, sel = self._filter_step(view, needle, sel, owed)
        return view, sel

    def _settle_view(self) -> None:
        """Rebuild the view for the filter edits the input loop holds."""
        if self._filter_typed:
            self.recompute_view()

    def stale(self) -> bool:
        """Wallboard NO-SIGNAL rule: data older than max(15s, 2 polls)."""
        if self.fetched_mono == 0.0:
            return True
        poll_ms = int(self.prefs["poll_ms"]) or DEFAULT_POLL_MS
        horizon = max(WB_STALE_AFTER_MS, poll_ms * 2) / 1000
        return (time.monotonic() - self.fetched_mono) > horizon

    # ---------------------------------------------------------------
    #  lifecycle
    # ---------------------------------------------------------------
    async def run(self) -> None:
        self.term.enter()
        try:
            if sys.platform != "win32":
                with contextlib.suppress(
                    NotImplementedError, RuntimeError
                ):  # pragma: no cover - needs a real loop signal API
                    asyncio.get_running_loop().add_signal_handler(
                        signal.SIGWINCH, self._on_resize
                    )
            do_boot = (
                self._boot_override
                if self._boot_override is not None
                else bool(self.prefs["boot"])
                and time.time() - float(self.prefs["boot_last"]) > BOOT_EVERY_S
            )
            if do_boot:
                await self._boot_sequence()
            # Run startup requests in the background so input and painting
            # remain responsive while the daemon is unavailable.
            self._spawn(self._startup())
            self._tasks = [
                asyncio.get_running_loop().create_task(coro)
                for coro in (
                    self._poll_loop(),
                    self._tick_loop(),
                    self._input_loop(),
                    self._paint_loop(),
                    self._mark_loop(),
                )
            ]
            done, _ = await asyncio.wait(
                self._tasks, return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:  # surface a crashed task's traceback
                exc = task.exception()
                if exc is not None and not isinstance(
                    exc, asyncio.CancelledError
                ):
                    raise exc
        finally:
            self._close_drawer_streams()
            self._close_dag_streams()
            for tail in self.tails:
                tail.stop()
            # Finish request and stream cleanup before closing the session.
            tasks = [*self._tasks, *self._background_tasks]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            with contextlib.suppress(Exception):
                self.keys.close()
            await self.api.close()
            self.term.exit()

    def _on_resize(self) -> None:  # pragma: no cover - tty signal only
        self.term.invalidate()
        self.mark()

    async def _startup(self) -> None:
        """First load plus the ``--job`` deep link, as a background task
        so the UI is responsive from the first frame."""
        await self._first_load()
        if self._start_job:
            self.open_drawer(self._start_job, "logs")
            if self.is_open("token"):
                # a token prompt is waiting (the first poll answered
                # 401): it keeps the screen and the keys, with the
                # drawer beneath it
                self.open("token")
                self.focus = "token"

    async def _first_load(self) -> None:
        with contextlib.suppress(Exception):
            self.version = (await self.api.get_text("/version")).strip()
        with contextlib.suppress(Exception):
            self.job_set_id = (await self.api.get_text("/job-set-id")).strip()
        await self._poll_once()
        with contextlib.suppress(Exception):
            await self._load_dags()

    async def _load_badges(self) -> bool:
        """Read whether the daemon serves status badges (``/whoami``).

        A daemon with ``web.badges: false``, or one older than the badges,
        sends no ``badges`` object, and the palette hides its copy-badge
        rows. Returns whether the read succeeded; a failed one keeps the
        last answer.
        """
        try:
            whoami = await self.api.get_json("/whoami")
        except ApiError as exc:
            if exc.status >= 500:
                return False
            # a daemon or proxy that does not serve /whoami serves no badges
            self.badges = None
            return True
        except Exception:  # noqa: BLE001 - the next poll reads it again
            return False
        badges = whoami.get("badges") if isinstance(whoami, dict) else None
        self.badges = badges if isinstance(badges, dict) else None
        return True

    async def _read_badges(self) -> None:
        """Run :meth:`_load_badges` as the one read in flight.

        ``_poll_once`` spawns it beside the fan-out. A failed read marks
        the badges due again. Success leaves ``_badges_due`` as it is, so
        a token change or failed poll during the read still gets a fresh
        read.
        """
        try:
            if not await self._load_badges():
                self._badges_due = True
            self.mark()
        finally:
            self._badges_busy = False

    # ---------------------------------------------------------------
    #  background loops
    # ---------------------------------------------------------------
    async def _poll_loop(self) -> None:
        while not self.quit:
            poll_ms = int(self.prefs["poll_ms"])
            if poll_ms <= 0:  # paused: poll only on a manual refresh
                await self._poll_wakeup.wait()
                self._poll_wakeup.clear()
                if self.quit:
                    return
                await self._poll_once()
                continue
            try:
                await asyncio.wait_for(
                    self._poll_wakeup.wait(), poll_ms / 1000
                )
            except TimeoutError:
                pass
            self._poll_wakeup.clear()
            if self.quit:
                return
            await self._poll_once()

    def refresh_now(self) -> None:
        self._poll_wakeup.set()

    def _refresh_job_aggregates(self) -> None:
        """Fold the whole-list aggregates the frame renderers read.

        One walk per poll: the toolbar's health counts, the wallboard's
        (health key, job) pairs and the column-layout flags are all pure
        functions of the /jobs payload, whose row dicts are never mutated
        between polls (``self.jobs`` has a single writer, ``_poll_once``).
        Frames render at up to ~30 Hz during log floods, so the renderers
        read these folds instead of re-walking every job per frame.  The
        spark memo (:meth:`_spark_span`) is cleared here for the same
        reason, so it rides on the same single-writer invariant.

        The column flags are ``(spread, monitored, overdue, paused)``.
        The OVERDUE badge and the "⏸ til HH:MM" cell want a wider column,
        but only as a bonus paid out of leftover slack: neither is allowed
        to price a whole droppable column off the board.
        """
        counts: dict[str, int] = {}
        keyed: list[tuple[str, dict[str, Any]]] = []
        spread = monitored = overdue = paused = False
        for job in self.jobs:
            key = health(job)[0]
            counts[key] = counts.get(key, 0) + 1
            keyed.append((key, job))
            if not spread and "clusterOwner" in job:
                spread = True
            if not monitored and job.get("running_resources") is not None:
                monitored = True
            if not overdue and sla_overdue(job):
                overdue = True
            if not paused and job.get("paused"):
                paused = True
        self.health_counts = counts
        self._health_keyed = keyed
        self._col_flags = (spread, monitored, overdue, paused)
        self._wb_shown = None
        self._spark_memo.clear()

    async def _poll_once(self) -> None:
        try:
            jobs = await self.api.get_json("/jobs")
        except Unauthorized:
            self.connected = False
            self.conn_error = "unauthorized"
            self._mark_signal(False)
            self._badges_due = True
            if not self.is_open("token"):
                self.open("token")
                self.focus = "token"
            self.mark()
            return
        except Exception as exc:  # noqa: BLE001 - shown in the header
            self.connected = False
            self.conn_error = str(exc) or exc.__class__.__name__
            self._mark_signal(False)
            # the daemon may come back with another web.badges setting
            self._badges_due = True
            self.mark()
            return
        first = self.fetched_mono == 0.0
        self.connected = True
        self.conn_error = ""
        self._mark_signal(True)
        self.jobs = jobs if isinstance(jobs, list) else []
        self.by_name = {j.get("name", ""): j for j in self.jobs}
        self.fetched_mono = time.monotonic()
        self._fleet_sound(first)
        self.recompute_view()
        if not self._badges_busy and (
            self._badges_due or time.monotonic() - self._badges_read > 60
        ):
            # spawned, never awaited: a stalled /whoami must not hold up
            # the fan-out and the verdict below
            self._badges_busy = True
            self._badges_due = False
            self._badges_read = time.monotonic()
            self._spawn(self._read_badges())
        # verdict rides the cluster alert; /cluster is refreshed in the
        # same fan-out the web page does on every successful poll
        await self._fanout()
        alert = cluster_alert(self.cluster)
        self.verdict, self.incident_set = verdict_info(self.jobs, alert)
        self.mark()

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> None:
        self._track_task(asyncio.get_running_loop().create_task(coro))

    def _track_task(self, task: "asyncio.Task[None]") -> None:
        """Keep background tasks available for shutdown until they finish."""
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        # Retrieve failures so they do not produce an unhandled-task warning.
        task.add_done_callback(
            lambda t: None if t.cancelled() else t.exception()
        )

    async def _fanout(self) -> None:
        # the secondary GETs are independent of one another, so they go
        # out together: awaited back to back, every poll cycle paid the
        # sum of the round trips (up to four serial timeouts against a
        # stalled daemon) where one round trip covers the whole batch
        async def leg(attr: str, path: str) -> None:
            with contextlib.suppress(Exception):
                setattr(self, attr, await self.api.get_json(path))

        legs = [leg("cluster", "/cluster"), leg("node", "/node")]
        if self.is_open("fleet"):
            legs.append(leg("fleet", "/fleet"))
        if self.is_open("state") and self.state_tab == "view":
            legs.append(leg("state_data", "/state"))
        await asyncio.gather(*legs)
        if self.is_open("heat") and (time.monotonic() - self.heat_loaded > 60):
            # Spawned rather than awaited: this issues a batched /activity
            # fetch (or a per-job /runs fan-out against an older daemon),
            # and awaiting it inline would block the poll pipeline (jobs
            # table, verdict, header) while the overlay is open. The busy
            # flag prevents overlapping loads past the 60s gate.
            if not self._heat_busy:
                self._heat_busy = True
                self._spawn(self._load_heat())
        if self.is_open("press") and (
            time.monotonic() - self.press_computed > 60
        ):
            await self._recompute_pressure_bg()
        # same cadence as pressure, so the panel tracks reloads and rolls
        # its 7-day window past midnight without a manual refresh
        if self.is_open("week") and (
            time.monotonic() - self.week_computed > 60
        ):
            await self._recompute_week_bg()

    def _fleet_sound(self, first: bool) -> None:
        """Poll-diff for failure cues + the standing alarm (web port)."""
        just_failed: set[str] = set()
        next_fin: dict[str, str] = {}
        for job in self.jobs:
            name = job.get("name", "")
            last = job.get("last_run") or {}
            fin = last.get("finished_at")
            prev = self.prev_fin.get(name)
            if not first and fin and prev is not None and prev != fin:
                if last.get("outcome") == "failure":
                    just_failed.add(name)
                    if self.prefs["sound"]:
                        self.term.bell()
            if fin:
                next_fin[name] = fin
            elif prev is not None:
                next_fin[name] = prev
        self.prev_fin = next_fin
        self.just_failed = just_failed
        now_failing = any(
            (j.get("last_run") or {}).get("outcome") == "failure"
            for j in self.jobs
        )
        if just_failed:
            self.alarm_ack = False
        if not now_failing:
            self.alarm_ack = False
        self.any_failing = now_failing

    async def _tick_loop(self) -> None:
        while not self.quit:
            await asyncio.sleep(1)
            now = time.monotonic()
            if self.toasts and any(t[2] <= now for t in self.toasts):
                self.toasts = [t for t in self.toasts if t[2] > now]
            # zen: engage on an idle, healthy wallboard (web governor);
            # an open overlay keeps the board up, because the board
            # draws the overlay and zen does not
            if self.wallboard and self.prefs["zen"]:
                idle = now - self.last_key_mono
                healthy = not self.any_failing and not any(
                    j.get("running") for j in self.jobs
                )
                want = (
                    idle > float(self.prefs["zen_idle_s"])
                    and healthy
                    and not self.stale()
                    and not self.open_overlays
                )
                if want != self.zen_on:
                    self.zen_on = want
            elif self.zen_on:
                self.zen_on = False
            self._mark_ambient()
            self.mark()  # clocks, countdowns, ages

    # ---------------------------------------------------------------
    #  the living mark: cadence + signal plumbing
    # ---------------------------------------------------------------
    def _mark_ambient(self) -> None:
        """One 1 Hz breath for the header mark, riding the tick (whose
        ``mark()`` already repaints the header row for the clock, so a
        calm board pays nothing extra for staying alive).  When the
        sim turns lively, hand the clock to the fast loop."""
        if self._mark_fast or not self.prefs["motion"]:
            return
        now = time.monotonic()
        if self._mark_mono:
            self.mark_sim.step(now - self._mark_mono)
        self._mark_mono = now
        if not self.mark_sim.quiescent():
            self._mark_wake.set()

    async def _mark_loop(self) -> None:
        """~12 fps for the mark, but only while it is worth watching:
        collapses, striving, swing-ups, catches, pokes.  Parked on an
        event the rest of the time, so a balanced (or long-dead,
        resting) mark animates on the tick alone."""
        while not self.quit:
            await self._mark_wake.wait()
            self._mark_wake.clear()
            self._mark_fast = True
            try:
                self._mark_mono = time.monotonic()
                shown = self.mark_sim.frame()
                while (
                    not self.quit
                    and bool(self.prefs["motion"])
                    and not self.mark_sim.quiescent()
                ):
                    now = time.monotonic()
                    self.mark_sim.step(now - self._mark_mono)
                    self._mark_mono = now
                    if self.mark_sim.consume_knockover():
                        self._mark_egg()
                    frame = self.mark_sim.frame()
                    if frame != shown:
                        shown = frame
                        self.mark()
                    await asyncio.sleep(0.08)
            finally:
                self._mark_fast = False

    def _mark_egg(self) -> None:
        # the once-a-session payoff for battering the mark over by
        # hand; the recovery it is about to perform is the proof
        if not self._mark_egg_toast:
            self._mark_egg_toast = True
            self.toast("info", "⌁ stability is not a metaphor")

    def _mark_signal(self, up: bool) -> None:
        """Feed the poll outcome to the mark: losing the daemon cuts
        the motor, getting it back starts the swing-up."""
        if not self.mark_sim.set_connected(up):
            return
        if self.prefs["motion"]:
            self._mark_wake.set()
        else:
            self.mark_sim.park(up)

    def _sync_mark_motion(self) -> None:
        """The settings toggle: still pose off, live physics on."""
        if self.prefs["motion"]:
            self._mark_mono = 0.0
            self._mark_wake.set()
        else:
            self.mark_sim.park(self.connected)

    async def _input_loop(self) -> None:
        while not self.quit:
            key: str | None = await self.keys.get()
            # Keys that are queued together, as a paste is, are handled
            # in one pass. The filter edits among them share one view
            # rebuild: handle_key runs it before any other key acts, and
            # the pass ends with it, so every other key, the next frame
            # and the next poll read the view for the text typed so far.
            self._filter_hold = True
            try:
                while key is not None and not self.quit:
                    self.last_key_mono = time.monotonic()
                    if self.zen_on:  # any key wakes zen without acting
                        self.zen_on = False
                    else:
                        held = self.focus
                        await self.handle_key(key)
                        if held is not None and self.focus != held:
                            self._drop_paste_tail()
                    self.mark()
                    take = getattr(self.keys, "get_nowait", None)
                    key = take() if take is not None else None
            finally:
                self._filter_hold = False
            self._settle_view()

    def _drop_paste_tail(self) -> None:
        """Discard the keys that reached the key source together with a
        key that took the focus out of a text field. A source that marks
        no paste, as the Windows console, delivers a pasted line break,
        tab or escape as that key, and the keys behind it are the rest of
        the paste."""
        drop = getattr(self.keys, "drop_batch", None)
        if drop is not None:
            drop()

    def _edits_filter(self, key: str) -> bool:
        """Whether ``key`` edits the filter box. :meth:`handle_key` routes
        on this test, so it is the one definition of a filter edit."""
        return (
            self.focus == "filter"
            and not self.booting
            and not self.is_open("palette")
            and _edit_text("", key) is not None
        )

    async def _paint_loop(self) -> None:
        while not self.quit:
            await self._dirty_event.wait()
            self._dirty_event.clear()
            # coalesce bursts (SSE floods, key repeats) to ~30 fps
            delay = self._paint_gate - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            self._paint_gate = time.monotonic() + 0.033
            self.paint()
        # one final frame so "quitting" states are not left half-drawn

    # ---------------------------------------------------------------
    #  data loads for panels
    # ---------------------------------------------------------------
    async def _load_dags(self) -> None:
        with contextlib.suppress(Exception):
            data = await self.api.get_json("/dags")
            self.dags = data if isinstance(data, list) else []

    async def _load_heat(self) -> None:
        """One batched /activity fetch for the punchcard, memoized
        daemon-side; the per-job fan-out is kept as the fallback against
        a daemon that predates the endpoint. Runs as a spawned task (see
        _fanout)."""
        try:
            self.heat_loaded = time.monotonic()
            if not await self._load_heat_batched():
                await self._load_heat_fanout()
            self.mark()
        finally:
            self._heat_busy = False

    async def _load_heat_batched(self) -> bool:
        # Only a 404 (the old-daemon signature: aiohttp answers unmatched
        # paths 404) reports the batch unavailable and triggers the
        # fan-out, so a transient 500 or timeout on a new daemon never
        # launches a 40-request burst; the stale card just survives until
        # the next window.
        try:
            # jobs and sort ask for the rows render_heat draws: the
            # first HEAT_MAX_JOBS by name
            data = await self.api.get_json(
                "/activity?jobs=%d&sort=name" % HEAT_MAX_JOBS
            )
        except ApiError as exc:
            return exc.status != 404
        except Exception:  # noqa: BLE001 - transient; keep the stale card
            return True
        jobs = data.get("jobs") if isinstance(data, dict) else None
        if isinstance(jobs, dict):
            # wholesale replacement, so the fan-out path's prune of
            # removed names is implicit here and _heat_parsed's orphan
            # sweep covers the shrinkage. Capped like the fan-out and the
            # web card: a daemon that predates the jobs parameter ignores
            # it and answers with a row list for every job, all but
            # HEAT_MAX_JOBS of them never drawn. Selected in the order
            # render_heat draws, so the retained set is the set the user
            # can actually reach.
            names = sorted(str(name) for name in jobs)[:HEAT_MAX_JOBS]
            self.heat_data = {
                name: (jobs[name] if isinstance(jobs.get(name), list) else [])
                for name in names
            }
        return True

    async def _load_heat_fanout(self) -> None:
        """Batch /jobs/{name}/runs for the punchcard (capped, cached):
        the fallback against a daemon that predates /activity.

        A few requests in flight at a time: strictly sequential awaits
        cost sum-of-RTTs (seconds against a remote daemon), while an
        unbounded gather would slam the daemon with the whole burst at
        once.
        """
        gate = asyncio.Semaphore(5)

        async def fetch(job: dict[str, Any]) -> None:
            name = job.get("name", "")
            async with gate:
                with contextlib.suppress(Exception):
                    data = await self.api.get_json(
                        "/jobs/%s/runs" % _quote(name)
                    )
                    self.heat_data[name] = data.get("runs", [])

        # the web page's cap, and the same selection the batched path
        # makes, so the two agree on WHICH jobs the card retains
        ordered = sorted(self.jobs, key=lambda j: str(j.get("name", "")))
        chosen = ordered[:HEAT_MAX_JOBS]
        await asyncio.gather(*(fetch(j) for j in chosen))
        # Only the names selected above stay: a job that left the
        # configuration or the first HEAT_MAX_JOBS never refreshes its
        # entry.
        keep = {job.get("name", "") for job in chosen}
        for stale in [k for k in self.heat_data if k not in keep]:
            del self.heat_data[stale]

    def _pressure_entries(self) -> list[ScheduleEntry]:
        """Analyzable rows from the /jobs and /dags snapshots.

        Mirrors the daemon's own entry builder: enabled cron-scheduled
        jobs plus each scheduled DAG's synthetic ``dag:<name>`` job (the
        /dags rows graft its schedule string).  An H job's
        ``schedule_resolved`` is parsed instead of its source, so no hash
        key is needed here.  Two remote-TUI approximations the payloads
        force: a job on the daemon's local clock (``utc: false``, no
        explicit timezone) resolves in THIS terminal's zone, which only
        matches the daemon when the two hosts share a zone, and a DAG
        schedule is assumed to be in the config default frame (UTC),
        because /dags carries neither flag.
        """
        entries: list[ScheduleEntry] = []
        for job in self.jobs:
            if not job.get("enabled"):
                continue
            text = str(
                job.get("schedule_resolved") or job.get("schedule") or ""
            ).strip()
            if not text or text.lower() == "@reboot":
                continue
            try:
                tab = CronTab(text)
            except (ValueError, KeyError):
                continue
            _frame, tz = _job_frame(job)
            entries.append(ScheduleEntry(str(job.get("name", "")), tab, tz))
        seen = {entry.name for entry in entries}
        for dag in self.dags:
            name = "dag:%s" % dag.get("name", "")
            text = str(dag.get("schedule") or "").strip()
            if not text or text.lower() == "@reboot" or name in seen:
                continue
            try:
                tab = CronTab(text)
            except (ValueError, KeyError):
                continue  # e.g. an H form; /dags has no resolved spelling
            entries.append(ScheduleEntry(name, tab, datetime.UTC))
        return entries

    async def _recompute_pressure_bg(self) -> None:
        """The pressure walk on a worker thread.

        The compute is pure CPU over a snapshot of the /jobs and /dags
        rows, so running it off the loop keeps keys and repaints live on
        a large fleet; the guard collapses overlapping requests."""
        if self._press_busy:
            return
        self._press_busy = True
        try:
            await asyncio.to_thread(self._recompute_pressure)
        finally:
            self._press_busy = False

    def _recompute_pressure(self) -> None:
        """Refresh the schedule-pressure panel's data, locally.

        Same analyzers the daemon serves on /schedule/pressure (croninfo),
        run over the /jobs snapshot, so the panel needs no new endpoint
        and works against an older daemon.  Failures keep the last data.
        """
        try:
            entries = self._pressure_entries()
            start = datetime.datetime.now(datetime.UTC)
            pressure = schedule_pressure(entries, start=start)
            # both suggestions score the pressure walk's own grid, so the
            # panel pays for ONE fire enumeration instead of three
            self.press_suggest = {
                "hourly": suggest_slot(
                    entries, "hourly", start=start, grid=pressure["grid"]
                ),
                "daily": suggest_slot(
                    entries, "daily", start=start, grid=pressure["grid"]
                ),
            }
            self.pressure = pressure
            self.press_dups = duplicate_schedules(entries)
            self.press_computed = time.monotonic()
        except Exception:  # noqa: BLE001 - an analyzer bug must not kill
            logger.exception("schedule load recompute failed")
        self.mark()

    async def _recompute_week_bg(self) -> None:
        """The week-calendar walk on a worker thread, like pressure's."""
        if self._week_busy:
            return
        self._week_busy = True
        try:
            await asyncio.to_thread(self._recompute_week)
        finally:
            self._week_busy = False

    def _recompute_week(self) -> None:
        """Refresh the week calendar's data, locally.

        The TUI sibling of the web dashboard's week calendar: every fire
        over the next 7 UTC days, enumerated per job in its own zone by
        the engine itself (the same rows as the pressure panel).  Jobs
        firing more than WEEK_FREQ_MAX times in the window are background
        hum, summarized by name and count instead of flooding the agenda,
        exactly like the web panel's strip.
        """
        try:
            entries = self._pressure_entries()
            now = datetime.datetime.now(datetime.UTC)
            start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            end = start + datetime.timedelta(days=7)
            grid = [[0] * 24 for _ in range(7)]
            items: list[tuple[datetime.datetime, str]] = []
            frequent: list[tuple[str, int, bool]] = []
            # from one second before midnight, so a fire exactly at 00:00
            # lands in the window (occurrences() is strictly-after), the
            # same rule as the web panel
            probe = start - datetime.timedelta(seconds=1)
            # the host clock walks on a fixed offset wherever the week and
            # the engine's look-back hold no transition (_walk_fires)
            local_tz = _local_tzinfo()
            for entry in entries:
                zone = entry.timezone or local_tz
                fires: list[datetime.datetime] = []
                capped = False
                for when in _walk_fires(entry.tab, zone, probe, end):
                    utc = when.astimezone(datetime.UTC)
                    if len(fires) >= WEEK_PER_JOB_CAP:
                        capped = True
                        break
                    fires.append(utc)
                if len(fires) > WEEK_FREQ_MAX:
                    frequent.append((entry.name, len(fires), capped))
                    continue
                for utc in fires:
                    items.append((utc, entry.name))
                    grid[(utc - start).days][utc.hour] += 1
            items.sort(key=lambda item: (item[0], item[1]))
            frequent.sort()
            self.week = {
                "start": start,
                "grid": grid,
                "items": items,
                "frequent": frequent,
                "schedules": len(entries),
            }
            self.week_computed = time.monotonic()
        except Exception:  # noqa: BLE001 - an analyzer bug must not kill
            logger.exception("week calendar recompute failed")
        self.mark()

    async def _load_drawer_runs(self) -> None:
        if not self.drawer_job:
            return
        with contextlib.suppress(Exception):
            self.drawer_runs = await self.api.get_json(
                "/jobs/%s/runs" % _quote(self.drawer_job)
            )
            self.mark()

    async def _load_drawer_resources(self) -> None:
        if not self.drawer_job:
            return
        with contextlib.suppress(Exception):
            self.drawer_res = await self.api.get_json(
                "/jobs/%s/resources" % _quote(self.drawer_job)
            )
            self.mark()

    async def _load_dag_runs(self) -> None:
        if not self.dag_name:
            return
        with contextlib.suppress(Exception):
            data = await self.api.get_json(
                "/dags/%s/runs?limit=50" % _quote(self.dag_name)
            )
            self.dag_runs = data.get("runs", [])
            self.mark()

    async def _load_dag_run(self) -> None:
        if not self.dag_name or not self.dag_run_key:
            return
        with contextlib.suppress(Exception):
            self.dag_run = await self.api.get_json(
                "/dags/%s/runs/%s"
                % (_quote(self.dag_name), _quote(self.dag_run_key))
            )
            self.mark()

    async def _load_dag_xcom(self) -> None:
        if not self.dag_name or not self.dag_run_key:
            return
        with contextlib.suppress(Exception):
            self.dag_xcom = await self.api.get_json(
                "/dags/%s/runs/%s/xcom"
                % (_quote(self.dag_name), _quote(self.dag_run_key))
            )
            self.mark()

    async def _load_state_detail(self) -> None:
        if self.state_tab == "documents":
            namespaces = self._state_namespaces()
            if not namespaces:
                return
            ns = namespaces[min(self.state_sel, len(namespaces) - 1)]
            with contextlib.suppress(Exception):
                self.state_detail = await self.api.get_json(
                    "/state/documents?ns=%s" % _quote(ns)
                )
                self.mark()
        elif self.state_tab == "records":
            streams = self._state_streams()
            if not streams:
                return
            stream = streams[min(self.state_sel, len(streams) - 1)]
            with contextlib.suppress(Exception):
                self.state_detail = await self.api.get_json(
                    "/state/records?stream=%s&limit=100" % _quote(stream)
                )
                self.mark()

    def _state_namespaces(self) -> list[str]:
        data = self.state_data or {}
        docs = data.get("documents") or {}
        if isinstance(docs, dict):
            return sorted(str(k) for k in docs.keys())
        return []

    def _state_streams(self) -> list[str]:
        data = self.state_data or {}
        records = data.get("records") or {}
        if isinstance(records, dict):
            return sorted(
                str(k)
                for k in records.keys()
                if not str(k).startswith("logs/")
            )
        return []

    @staticmethod
    def _dag_state_color(state: str) -> str:
        """Theme color key for a DAG run/task state string.

        Reads the explicit :data:`DAG_STATE_COLOR` port of the web page's
        ``dstVar``; anything outside the known vocabulary paints "dim",
        matching the web's fg-faint fallback.
        """
        return DAG_STATE_COLOR.get(state.lower(), "dim")

    # ---- implemented by the mixin layers below (one concrete class,
    #      :class:`TuiApp`; the stubs keep each layer type-checkable) ----
    def open_drawer(self, name: str, tab: str = "logs") -> None:
        raise NotImplementedError

    def _close_drawer_streams(self) -> None:
        raise NotImplementedError

    def _close_dag_streams(self) -> None:
        raise NotImplementedError

    async def _boot_sequence(self) -> None:
        raise NotImplementedError

    async def handle_key(self, key: str) -> None:
        raise NotImplementedError

    def paint(self) -> None:
        raise NotImplementedError

    def settings_rows(
        self,
    ) -> list[tuple[str, str, Callable[[], None]]]:
        raise NotImplementedError

    def timeline_entries(
        self,
    ) -> list[tuple[str, str | None, str, Any, str, Any]]:
        raise NotImplementedError

    def _timeline_cached(
        self,
    ) -> list[tuple[str, str | None, str, Any, str, Any]]:
        """:meth:`timeline_entries` for the current payload and filter,
        built once rather than per frame and per key: the entries are a
        pure function of the two, and the slot pins the list it was
        built from, so a recycled id cannot validate a stale entry."""
        jobs = self.jobs
        fail_only = self.timeline_fail_only
        cached = self._timeline_memo
        if cached is not None and cached[0] is jobs and cached[1] == fail_only:
            return cached[2]
        built = self.timeline_entries()
        self._timeline_memo = (jobs, fail_only, built)
        return built

    def _compose_drawer(
        self,
        paint: "Painter",
        base: list[str],
        cols: int,
        lines: int,
        which: str,
    ) -> list[str]:
        raise NotImplementedError

    def render_overlay(
        self, paint: "Painter", top: str, cols: int, lines: int
    ) -> list[str]:
        raise NotImplementedError


def _quote(text: str) -> str:
    from urllib.parse import quote

    return quote(text, safe="")


def parse_param_words(words: list[str], declared: Any) -> dict[str, Any]:
    """``name=value`` words as a ``params`` request map.

    Each value is converted to the type the workflow declares for the name,
    because the API takes typed JSON and coerces nothing. Raises
    :class:`ValueError` with the text to show for a word that is not
    ``name=value``, a name the workflow does not declare, and a value that
    is not of the declared type.
    """
    kinds = {
        str(p.get("name")): str(p.get("type", run_params.STRING))
        for p in declared or []
        if isinstance(p, dict)
    }
    out: dict[str, Any] = {}
    for word in words:
        name, sep, value = word.partition("=")
        if not sep or not name:
            raise ValueError("%s is not name=value" % word)
        kind = kinds.get(name)
        if kind is None:
            raise ValueError("%s %s" % (name, run_params.UNDECLARED))
        try:
            out[name] = run_params.parse_text(kind, value)
        except ValueError as exc:
            raise ValueError("%s %s" % (name, exc)) from exc
    return out


def split_words(text: str) -> list[str]:
    """An input row's text as words. A quoted value can hold spaces, and
    a backslash is an ordinary character, so a Windows path survives.
    Raises :class:`ValueError` for an unclosed quote."""
    lexer = shlex.shlex(text, posix=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    lexer.escape = ""
    try:
        return list(lexer)
    except ValueError as exc:
        raise ValueError("unclosed quote") from exc


def param_hint(declared: Any) -> str:
    """The declared parameters on one line, for the input row's hint:
    ``name=default`` for each, ``name=?`` for a required one, and the
    choices after a name that has ``allowed`` values."""
    bits = []
    for p in declared or []:
        if not isinstance(p, dict):
            continue
        name = str(p.get("name", "?"))
        if p.get("required"):
            bit = name + "=?"
        else:
            bit = "%s=%s" % (name, run_params.env_text(p.get("default")))
        allowed = p.get("allowed")
        if isinstance(allowed, list) and allowed:
            bit += " (%s)" % "|".join(run_params.env_text(v) for v in allowed)
        bits.append(bit)
    return "  ".join(bits)


def _refusal_reasons(payload: Any) -> str:
    """Why the daemon refused an action, from its error envelope: the
    reason per refused parameter, or else the envelope's own reason."""
    if not isinstance(payload, dict):
        return ""
    errors = payload.get("paramErrors")
    if isinstance(errors, dict) and errors:
        return "; ".join(
            "%s %s" % (name, why) for name, why in sorted(errors.items())
        )
    return str(payload.get("error") or "")


def _backfill_counts(payload: Any) -> str:
    """The backfill toast's count suffix, the same text the page shows."""
    created = payload.get("created") if isinstance(payload, dict) else None
    if not isinstance(created, int) or isinstance(created, bool):
        return ""
    text = " (%d run%s" % (created, "" if created == 1 else "s")
    existing = payload.get("existing")
    if isinstance(existing, int) and existing > 0:
        text += ", %d already existed" % existing
    return text + ")"


def _backfill_next(payload: Any) -> str | None:
    """Where a backfill that the daemon cut short continues: the
    response's ``nextFrom``, or ``None`` for a backfill that covered its
    range."""
    if not isinstance(payload, dict) or payload.get("truncated") is not True:
        return None
    following = payload.get("nextFrom")
    return oneline(following) if isinstance(following, str) else None


def fleet_warnings(dag: Any) -> list[str]:
    """The ``fleetWarnings`` that ``GET /dags`` lists for a workflow, one
    line for each live host below the run engine level it needs."""
    listed = dag.get("fleetWarnings") if isinstance(dag, dict) else None
    if not isinstance(listed, list):
        return []
    # flattened and stripped of escapes: each line holds a host's name
    lines = (oneline(text) for text in listed if isinstance(text, str))
    return [line for line in lines if line]


def _same_param(sent: Any, stored: Any) -> bool:
    """Whether the daemon's echo holds the value the client sent. A number
    equals a number of the same value, and a boolean only a boolean."""
    if isinstance(sent, bool) or isinstance(stored, bool):
        return sent is stored
    if isinstance(sent, (int, float)) and isinstance(stored, (int, float)):
        return sent == stored
    return type(sent) is type(stored) and bool(sent == stored)


def params_unconfirmed(sent: dict[str, Any] | None, payload: Any) -> str:
    """Why a response fails to confirm the values a request chose, or
    ``""`` when it confirms them.

    A daemon that takes the values echoes the run's whole map as
    ``params``. A response without the map came from a daemon that ignored
    the request body, so the run took the defaults.
    """
    if not sent:
        return ""
    echoed = payload.get("params") if isinstance(payload, dict) else None
    if not isinstance(echoed, dict):
        return (
            "the daemon did not confirm the values, so the run may use "
            "the defaults"
        )
    differing = sorted(
        name
        for name, value in sent.items()
        if name not in echoed or not _same_param(value, echoed[name])
    )
    if not differing:
        return ""
    return "the run stores other values for %s" % ", ".join(
        oneline(name) for name in differing
    )


# ===================================================================
#  the application: actions
# ===================================================================
class AppActions(App):
    """Operator actions (run/cancel/theme/palette/...), kept apart from
    the state plumbing above purely for readability; ``TuiApp`` at the
    bottom of the file is the concrete class the CLI instantiates."""

    # ---- job actions (instant + toast, exactly like the page) -------
    async def run_job(
        self,
        name: str,
        params: dict[str, Any] | None = None,
        row: str | None = None,
    ) -> bool:
        """POST the start; ``params`` are sent only when given. Returns
        whether the daemon accepted it: the job started, was queued, or
        waits for its cluster slot. On a failure, input ``row`` shows why."""
        path = "/jobs/%s/start" % _quote(name)
        try:
            if params:
                status, payload = await self.api.post(
                    path, body={"params": params}
                )
            else:
                status, payload = await self.api.post(path)
        except Unauthorized:
            self.open("token")
            self.focus = "token"
            return False
        except TimeoutError:
            self._refused(
                row, "fail", None, "start %s: no answer from the daemon" % name
            )
            return False
        except Exception as exc:  # noqa: BLE001 - toast + carry on
            self._refused(row, "fail", None, "start %s: %s" % (name, exc))
            return False
        if status in (200, 202):
            if isinstance(payload, dict) and payload.get("pending") is True:
                # the daemon accepted the start, and nothing runs yet:
                # the run waits for another node to yield the job's
                # cluster slot
                self.toast(
                    "info",
                    "%s starts when another node yields its cluster slot"
                    % name,
                )
            else:
                self._toast_started(
                    ("queued %s" if status == 202 else "▶ started %s") % name,
                    params,
                    payload,
                )
            self.refresh_now()
            return True
        if status == 409:
            # a disabled job, or a concurrencyPolicy that admitted no run:
            # the daemon's reason says which
            self._refused(row, "warn", payload, "%s did not start" % name)
        elif status == 404:
            self._refused(row, "fail", None, "no such job: %s" % name)
        else:
            self._refused(
                row, "fail", payload, "start %s: HTTP %d" % (name, status)
            )
        return False

    def _toast_started(
        self,
        text: str,
        params: dict[str, Any] | None,
        payload: Any,
        kind: str = "ok",
    ) -> None:
        """The toast for a start the daemon accepted. It warns when the
        response does not confirm the ``params`` the request chose."""
        doubt = params_unconfirmed(params, payload)
        if doubt:
            self.toast("warn", "%s, but %s" % (text, doubt))
        else:
            self.toast(kind, text)

    def job_params_declared(self, name: str | None) -> list[Any]:
        """The ``params`` declaration ``GET /jobs`` lists for ``name``."""
        declared = (self.by_name.get(name or "") or {}).get("params")
        return declared if isinstance(declared, list) else []

    async def run_job_or_prompt(self, name: str) -> None:
        """Start ``name``, or open its parameter row when it declares
        parameters. An empty row then starts it with the defaults."""
        if not self.job_params_declared(name):
            await self.run_job(name)
            return
        if self.drawer_job != name or not self.is_open("drawer"):
            self.open_drawer(name)
        elif self.top_overlay() != "drawer":
            self.open("drawer")  # beneath another overlay: raise the row
        self.inputs["jobparams"] = ""
        self.refusal = None
        self.focus = "jobparams"
        self.mark()

    async def run_job_from_input(self, text: str) -> None:
        """The job parameter row's commit. A refused row stays focused with
        its text, so the operator corrects it in place."""
        name = self.drawer_job
        if not name:
            self.focus = None
            return
        try:
            params = parse_param_words(
                split_words(text), self.job_params_declared(name)
            )
        except ValueError as exc:
            self.toast("warn", "params: %s" % exc)
            self.refuse_input("jobparams", "warn", str(exc))
            return
        if (
            await self.run_job(name, params, row="jobparams")
            or self.focus != "jobparams"
        ):
            self.inputs["jobparams"] = ""
            if self.focus == "jobparams":
                self.focus = None

    async def cancel_job(self, name: str) -> None:
        try:
            status, _ = await self.api.post("/jobs/%s/cancel" % _quote(name))
        except Unauthorized:
            self.open("token")
            self.focus = "token"
            return
        except Exception as exc:  # noqa: BLE001 - toast + carry on
            self.toast("fail", "cancel %s: %s" % (name, exc))
            return
        if status == 200:
            self.toast("ok", "■ cancelled %s" % name)
            self.refresh_now()
        elif status == 409:
            self.toast("warn", "%s is not running" % name)
        else:
            self.toast("fail", "cancel %s: HTTP %d" % (name, status))

    async def pause_job(self, name: str) -> None:
        try:
            status, _ = await self.api.post("/jobs/%s/pause" % _quote(name))
        except Unauthorized:
            self.open("token")
            self.focus = "token"
            return
        except Exception as exc:  # noqa: BLE001 - toast + carry on
            self.toast("fail", "pause %s: %s" % (name, exc))
            return
        if status == 200:
            self.toast("ok", "⏸ paused %s" % name)
            self.refresh_now()
        elif status == 404:
            self.toast("fail", "no such job: %s" % name)
        else:
            self.toast("fail", "pause %s: HTTP %d" % (name, status))

    async def resume_job(self, name: str) -> None:
        try:
            status, _ = await self.api.post("/jobs/%s/resume" % _quote(name))
        except Unauthorized:
            self.open("token")
            self.focus = "token"
            return
        except Exception as exc:  # noqa: BLE001 - toast + carry on
            self.toast("fail", "resume %s: %s" % (name, exc))
            return
        if status == 200:
            self.toast("ok", "⏵ resumed %s" % name)
            self.refresh_now()
        elif status == 404:
            self.toast("fail", "no such job: %s" % name)
        else:
            self.toast("fail", "resume %s: HTTP %d" % (name, status))

    async def run_all_failing(self) -> None:
        failing = [j["name"] for j in self.jobs if health(j)[0] == "fail"]
        if not failing:
            self.toast("info", "nothing failing")
            return
        for name in failing:
            await self.run_job(name)

    def copy_command(self, job: dict[str, Any]) -> None:
        copy_to_clipboard(self.term, job.get("command", ""))
        self.toast("ok", "❏ copied command")

    # ---- theme + prefs ----------------------------------------------
    def _retheme(self) -> None:
        self.theme = Theme(
            str(self.prefs["theme"]),
            bool(self.prefs["light"]),
            str(self.prefs["cvd"]),
        )
        # memoised log lines, chrome rows and panel bodies carry the old
        # theme's SGR ink
        self._ansi_cache.clear()
        self._spark_memo.clear()
        self._chrome_cache.clear()
        self._press_body = None
        self._week_body = None
        self._history_body = None
        self._res_body = None
        self.term.invalidate()
        self.mark()

    def save_prefs(self) -> None:
        save_prefs(self.prefs, self.prefs_file)

    def cycle_theme(self) -> None:
        hues = THEME_HUES
        idx = hues.index(str(self.prefs["theme"]))
        self.prefs["theme"] = hues[(idx + 1) % len(hues)]
        self.save_prefs()
        self._retheme()
        self.toast("info", "◐ theme: %s" % self.theme.name)

    def toggle_light_dark(self) -> None:
        self.prefs["light"] = not bool(self.prefs["light"])
        self.save_prefs()
        self._retheme()
        self.toast(
            "info", "◑ %s" % ("paper" if self.prefs["light"] else "dark")
        )

    def cycle_cvd(self) -> None:
        idx = CVD_MODES.index(str(self.prefs["cvd"]))
        self.prefs["cvd"] = CVD_MODES[(idx + 1) % len(CVD_MODES)]
        self.save_prefs()
        self._retheme()
        self.toast("info", "◓ color vision: %s" % self.prefs["cvd"])

    def cycle_poll(self) -> None:
        try:
            idx = POLL_CHOICES.index(int(self.prefs["poll_ms"]))
        except ValueError:
            idx = -1
        self.prefs["poll_ms"] = POLL_CHOICES[(idx + 1) % len(POLL_CHOICES)]
        self.save_prefs()
        self.refresh_now()
        label = (
            "paused"
            if not self.prefs["poll_ms"]
            else "%gs" % (self.prefs["poll_ms"] / 1000)
        )
        self.toast("info", "↻ refresh: %s" % label)

    # ---- surfaces ----------------------------------------------------
    def open_drawer(self, name: str, tab: str = "logs") -> None:
        self._close_drawer_streams()
        self.drawer_job = name
        self.drawer_tab = tab
        self.drawer_runs = None
        self.drawer_res = None
        self.log_scroll = 0
        self.log_matches = []
        self.inputs["logsearch"] = ""
        self.open("drawer")
        self._spawn(self._load_drawer_runs())
        if tab == "resources":
            self._spawn(self._load_drawer_resources())
        self.log_tail = LogTail(
            self.api,
            "/jobs/%s/logs" % _quote(name),
            name,
            self.mark,
        )
        self._track_task(self.log_tail.start())

    def _close_drawer_streams(self) -> None:
        if self.log_tail is not None:
            self.log_tail.stop()
            self.log_tail = None
        self.drawer_job = None

    def _start_unauthorized_streams(self) -> None:
        """Start each open log stream that a ``401`` ended.

        A stream that gets a ``401`` stops and does not retry. Saving a
        token calls this method, so the job drawer, the DAG drawer, and
        the live logs panel request their logs with the saved token.
        """
        for tail in (self.log_tail, self.dag_task_tail, *self.tails):
            if tail is not None and tail.error == "unauthorized":
                self._track_task(tail.start())

    def open_dag(self, name: str) -> None:
        self._close_dag_streams()
        self.dag_name = name
        self.dag_tab = "runs"
        self.dag_runs = []
        self.dag_run = None
        self.dag_run_key = None
        self.dag_xcom = None
        self.dag_sel = 0
        self.open("dag")
        self._spawn(self._load_dag_runs())

    def _close_dag_streams(self) -> None:
        if self.dag_task_tail is not None:
            self.dag_task_tail.stop()
            self.dag_task_tail = None
        self.dag_name = None
        self._dag_graph_memo = None
        self._dag_graph_run_memo = None

    def open_tail(self, names: list[str]) -> None:
        self.open("tail")
        for name in names:
            self.add_tail(name)

    def add_tail(self, name: str) -> None:
        if len(self.tails) >= TAIL_MAX:
            self.toast("warn", "live logs is full (%d jobs)" % TAIL_MAX)
            return
        if any(t.label == name for t in self.tails):
            return
        if name not in self.by_name:
            self.toast("fail", "no such job: %s" % name)
            return
        tail = LogTail(
            self.api, "/jobs/%s/logs" % _quote(name), name, self.mark
        )
        self._track_task(tail.start())
        self.tails.append(tail)
        self.mark()

    def tail_preset(self, kind: str) -> None:
        wanted = [j["name"] for j in self.jobs if (health(j)[0] == kind)][
            :TAIL_MAX
        ]
        if not wanted:
            self.toast("info", "no %s jobs right now" % kind)
            return
        self.open_tail(wanted)

    def open_mitigate(self, names: list[str], label: str) -> None:
        self.mitigate_names = names
        self.mitigate_label = label
        self.mitigate_log = []
        self.mitigate_running = False
        self.mitigate_abort = False
        self.open("mitigate")

    async def mitigate_bulk(self, kind: str) -> None:
        """Staggered bulk start/cancel over the mitigate set (web port)."""
        if self.mitigate_running:
            return
        targets = []
        for name in self.mitigate_names:
            job = self.by_name.get(name)
            if job is None:
                continue
            if kind == "cancel":
                if job.get("running"):
                    targets.append(name)
            elif job.get("enabled") and not job.get("running"):
                targets.append(name)
        verb = "cancel" if kind == "cancel" else "start"
        if not targets:
            self.mitigate_log.append("nothing to %s (no eligible jobs)" % verb)
            self.mark()
            return
        self.mitigate_running = True
        self.mitigate_abort = False
        self.mitigate_log.append(
            "— %sing %d job%s —"
            % (verb, len(targets), "s" if len(targets) > 1 else "")
        )
        done = failed = 0
        for name in targets:
            if self.mitigate_abort:
                self.mitigate_log.append(
                    "aborted (%d/%d sent)" % (done, len(targets))
                )
                break
            try:
                status, _ = await self.api.post(
                    "/jobs/%s/%s" % (_quote(name), verb)
                )
                if status == 200:
                    done += 1
                    self.mitigate_log.append("  ✓ %s %s" % (verb, name))
                else:
                    failed += 1
                    self.mitigate_log.append(
                        "  ✕ %s (HTTP %d)" % (name, status)
                    )
            except Unauthorized:
                self.mitigate_log.append("  ! unauthorized — set a token")
                break
            except Exception:  # noqa: BLE001 - keep the sweep going
                failed += 1
                self.mitigate_log.append("  ✕ %s (error)" % name)
            self.mark()
            await asyncio.sleep(0.3)  # the page's 300ms stagger
        self.mitigate_log.append(
            "done: %d ok%s"
            % (done, (", %d failed" % failed) if failed else "")
        )
        self.mitigate_running = False
        self.mark()
        self.refresh_now()

    def mitigate_writeup(self) -> str:
        """The Markdown incident summary the web console copies."""
        lines = [
            "## cronstable incident — %s" % self.mitigate_label,
            "",
            "As of %s:" % utc_clock(),
            "",
        ]
        for name in self.mitigate_names:
            job = self.by_name.get(name) or {}
            last = job.get("last_run") or {}
            exit_code = last.get("exit_code")
            lines.append(
                "- `%s`: exit=%s%s, finished %s"
                % (
                    name,
                    "?" if exit_code is None else exit_code,
                    (
                        ", reason: %s" % last["fail_reason"]
                        if last.get("fail_reason")
                        else ""
                    ),
                    fmt_ago(last.get("finished_at")),
                )
            )
        if self.verdict:
            lines += [
                "",
                "Verdict: %s — %s"
                % (self.verdict["head"], self.verdict["sub"]),
            ]
        return "\n".join(lines) + "\n"

    def ack_alarm(self) -> None:
        if self.any_failing and not self.alarm_ack:
            self.alarm_ack = True
            self.toast("info", "◔ alarm acknowledged")

    def set_wallboard(self, value: bool) -> None:
        self.wallboard = value
        self.zen_on = False
        self.term.invalidate()
        self.mark()

    def dag_params_declared(self, name: str | None) -> list[Any]:
        """The ``params`` declaration ``GET /dags`` lists for ``name``."""
        for entry in self.dags:
            if str(entry.get("name", "")) == name:
                declared = entry.get("params")
                return declared if isinstance(declared, list) else []
        return []

    def _trigger_request_id(
        self, name: str, params: dict[str, Any] | None
    ) -> str:
        """The ``requestId`` for a trigger of ``name`` with ``params``.

        A trigger keeps its ID until the daemon answers it, so the same
        trigger sent again after a timeout names the same run. It takes a
        new ID once :data:`TRIGGER_REQUEST_HOLD_S` have passed since it was
        last sent, and so does a trigger of another workflow or with other
        values.
        """
        key = (name, json.dumps(params or {}, sort_keys=True))
        # wall clock, so the time a suspended machine sleeps counts
        now = time.time()
        held = self._trigger_request
        if (
            held is None
            or held[:2] != key
            or now - held[3] > TRIGGER_REQUEST_HOLD_S
        ):
            request_id = os.urandom(16).hex()
        else:
            request_id = held[2]
        self._trigger_request = (*key, request_id, now)
        return request_id

    async def dag_trigger_or_prompt(self, name: str) -> None:
        """Trigger ``name``, or open its parameter row when it declares
        parameters. An empty row then runs it with the defaults."""
        if not self.dag_params_declared(name):
            await self.dag_trigger(name)
            return
        if self.dag_name != name or not self.is_open("dag"):
            self.open_dag(name)
        elif self.top_overlay() != "dag":
            self.open("dag")  # beneath another overlay: raise the row
        self.inputs["params"] = ""
        self.refusal = None
        self.focus = "params"
        self.mark()

    async def dag_trigger(
        self,
        name: str,
        params: dict[str, Any] | None = None,
        row: str | None = None,
    ) -> bool:
        """POST the trigger; ``params`` are sent only when given. Returns
        whether the daemon answered with the run. On a failure, input
        ``row`` shows why.

        Every trigger carries a ``requestId`` (see
        :meth:`_trigger_request_id`), so one sent again after no answer
        gets the run that the first one created.
        """
        path = "/dags/%s/trigger" % _quote(name)
        body: dict[str, Any] = {
            "requestId": self._trigger_request_id(name, params)
        }
        if params:
            body["params"] = params
        try:
            status, payload = await self.api.post(path, body=body)
        except Unauthorized:
            self.open("token")
            self.focus = "token"
            return False
        except TimeoutError:
            # the daemon may have the request; the held requestId makes a
            # repeat of this trigger return that run
            self._refused(
                row,
                "fail",
                None,
                "trigger %s: no answer from the daemon; send the same "
                "trigger again within %d minutes, and the run starts only "
                "once" % (name, TRIGGER_REQUEST_HOLD_S // 60),
            )
            return False
        except Exception as exc:  # noqa: BLE001
            self._refused(row, "fail", None, "trigger %s: %s" % (name, exc))
            return False
        if status < 500:
            # the daemon answered: the next trigger is a new request
            self._trigger_request = None
        if status == 200 and isinstance(payload, dict):
            run_key = oneline(payload.get("runKey", ""))
            if payload.get("created") is False:
                # the run that an unanswered trigger created
                self._toast_started(
                    "%s run %s was already started by this trigger"
                    % (name, run_key),
                    params,
                    payload,
                    "info",
                )
            else:
                self._toast_started(
                    "▶ %s run %s" % (name, run_key), params, payload
                )
            self._spawn(self._load_dag_runs())
            return True
        self._refused(
            row, "fail", payload, "trigger %s: HTTP %d" % (name, status)
        )
        return False

    async def dag_trigger_from_input(self, text: str) -> None:
        """The parameter row's commit. A refused row stays focused with its
        text, so the operator corrects it in place."""
        name = self.dag_name
        if not name:
            self.focus = None
            return
        try:
            params = parse_param_words(
                split_words(text), self.dag_params_declared(name)
            )
        except ValueError as exc:
            self.toast("warn", "params: %s" % exc)
            self.refuse_input("params", "warn", str(exc))
            return
        if (
            await self.dag_trigger(name, params, row="params")
            or self.focus != "params"
        ):
            self.inputs["params"] = ""
            if self.focus == "params":
                self.focus = None

    async def dag_decision(self, task_key: str, decision: str) -> None:
        if not self.dag_name or not self.dag_run_key:
            return
        try:
            status, _ = await self.api.post(
                "/dags/%s/runs/%s/tasks/%s/decision"
                % (
                    _quote(self.dag_name),
                    _quote(self.dag_run_key),
                    _quote(task_key),
                ),
                body={"decision": decision, "by": "tui"},
            )
        except Unauthorized:
            self.open("token")
            self.focus = "token"
            return
        except Exception as exc:  # noqa: BLE001
            self.toast("fail", "%s: %s" % (decision, exc))
            return
        if status == 200:
            self.toast("ok", "%s %s" % (decision, task_key))
            self._spawn(self._load_dag_run())
        else:
            self.toast("fail", "%s: HTTP %d" % (decision, status))

    async def dag_backfill(self, spec: str) -> bool:
        """``from..to`` ISO dates from the backfill input row, and after
        them any ``name=value`` run parameters. Returns whether the daemon
        queued the whole range. On a failure, the row shows why. When the
        daemon stops at its limit for one backfill, the row holds the rest
        of the range."""
        if not self.dag_name:
            return False
        try:
            words = split_words(spec)
            params = parse_param_words(
                [w for w in words if "=" in w],
                self.dag_params_declared(self.dag_name),
            )
        except ValueError as exc:
            self.toast("warn", "backfill: %s" % exc)
            self.refuse_input("backfill", "warn", str(exc))
            return False
        dates = " ".join(w for w in words if "=" not in w)
        parts = [p.strip() for p in re.split(r"\.\.| ", dates) if p.strip()]
        if len(parts) != 2:
            wants = "backfill wants: FROM..TO (ISO dates)"
            self.toast("warn", wants)
            self.refuse_input("backfill", "warn", wants)
            return False
        body: dict[str, Any] = {"from": parts[0], "to": parts[1]}
        if params:
            body["params"] = params
        try:
            status, payload = await self.api.post(
                "/dags/%s/backfill" % _quote(self.dag_name), body=body
            )
        except Unauthorized:
            self.open("token")
            self.focus = "token"
            return False
        except TimeoutError:
            self._refused(
                "backfill", "fail", None, "backfill: no answer from the daemon"
            )
            return False
        except Exception as exc:  # noqa: BLE001
            self._refused("backfill", "fail", None, "backfill: %s" % exc)
            return False
        if status == 200:
            self._spawn(self._load_dag_runs())
            queued = "▶ backfill queued" + _backfill_counts(payload)
            following = _backfill_next(payload)
            if following is None:
                self.toast("ok", queued)
                return True
            # the daemon stopped at its limit: the row stays open on the
            # rest of the range, with the same values
            rest = [following + ".." + parts[1]]
            rest += [shlex.quote(w) for w in words if "=" in w]
            self.inputs["backfill"] = " ".join(rest)
            more = (
                "the daemon stopped at its limit for one backfill; press "
                "enter to continue from %s" % following
            )
            self.toast("warn", "%s; %s" % (queued, more))
            self.refuse_input("backfill", "warn", more)
            return False
        self._refused(
            "backfill", "fail", payload, "backfill: HTTP %d" % status
        )
        return False

    async def dag_backfill_from_input(self, text: str) -> None:
        """The backfill row's commit. An empty row closes. A refused row
        stays focused with its text, so the operator corrects it in place,
        and so does a row that holds the rest of a range the daemon cut
        short."""
        if (
            not (text and self.dag_name)
            or await self.dag_backfill(text)
            or self.focus != "backfill"
        ):
            self.inputs["backfill"] = ""
            if self.focus == "backfill":
                self.focus = None

    def save_log(self) -> None:
        """The Logs tab's download button: write the buffer to a file."""
        tail = self.log_tail
        if tail is None or not self.drawer_job:
            return
        stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        path = os.path.join(
            os.path.expanduser("~"),
            "cronstable-%s-%s.log" % (self.drawer_job, stamp),
        )
        try:
            with open(path, "w", encoding="utf-8") as fh:
                for stream, line, _ in tail.lines:
                    fh.write("[%s] %s\n" % (stream, strip_ansi(line)))
        except OSError as exc:
            self.toast("fail", "save failed: %s" % exc)
            return
        self.toast("ok", "saved %s" % path)


# ===================================================================
#  the application: command palette
# ===================================================================
class AppPalette(AppActions):
    def palette_commands(self) -> list[tuple[str, str, Callable[[], Any]]]:
        """(icon, label, action) rows: the page's three command pools.

        Web-only rows (desktop notifications, UI scale, run
        ledger, columns) have no terminal analogue and are omitted; the
        panel toggles reach the TUI's overlay screens instead of inline
        cards, which is the same action under the same name.
        """
        out: list[tuple[str, str, Callable[[], Any]]] = [
            ("↻", "Refresh now", self.refresh_now),
            (
                "▶",
                "Run all failing jobs",
                lambda: self._spawn(self.run_all_failing()),
            ),
            ("◐", "Cycle theme", self.cycle_theme),
            ("◑", "Toggle light / dark", self.toggle_light_dark),
            ("◓", "Cycle color vision mode", self.cycle_cvd),
            ("⊟", "Toggle compact density", self._toggle_compact),
            ("♪", "Toggle audible cues", self._toggle_sound),
            ("⌁", "Toggle upcoming runs", lambda: self._toggle("radar")),
            ("▦", "Toggle activity heatmap", lambda: self._toggle("heat")),
            ("▥", "Toggle schedule load", lambda: self._toggle("press")),
            ("◫", "Toggle week calendar", lambda: self._toggle("week")),
            ("⊞", "Toggle fleet view", lambda: self._toggle("fleet")),
            ("◉", "Toggle cluster panel", lambda: self._toggle("cluster")),
            ("▤", "Toggle node resources", lambda: self._toggle("node")),
            ("≋", "Live logs", lambda: self.open_tail([])),
            (
                "≋",
                "Live logs: failing jobs",
                lambda: self.tail_preset("fail"),
            ),
            ("≋", "Live logs: running jobs", lambda: self.tail_preset("run")),
            (
                "▣",
                "Wallboard / TV mode",
                lambda: self.set_wallboard(not self.wallboard),
            ),
            ("▤", "Incident timeline", lambda: self.open("timeline")),
            ("▸", "Review actions for failing jobs", self._mitigate_failing),
            ("◴", "Schedule preview", lambda: self.open("sandbox")),
            ("▮", "Toggle startup checks", self._toggle_boot),
            ("❏", "Copy version", lambda: self._copy_chip(self.version)),
            ("❏", "Copy job-set ID", lambda: self._copy_chip(self.job_set_id)),
            *(
                [
                    (
                        "❏",
                        "Copy fleet badge Markdown",
                        lambda: self._copy_badge_markdown(None),
                    )
                ]
                if self.badges is not None
                else []
            ),
            ("⚙", "Open settings", lambda: self.open("settings")),
            ("?", "Keyboard shortcuts", lambda: self.open("help")),
            ("⚿", "Set access token", self._open_token),
            ("▦", "Pair a device (QR)", self._open_pair),
            ("⧉", "Toggle workflows", self._toggle_dags),
            ("⛁", "Toggle state inspector", lambda: self._toggle("state")),
            ("⌕", "Focus filter", self._focus_filter),
        ]
        ascii_mode = bool(self.prefs["ascii"])
        for dag in self.dags:
            name = str(dag.get("name", ""))
            out.append(
                (
                    "⧉",
                    "Workflow: %s" % name,
                    functools.partial(self.open_dag, name),
                )
            )
            out.append(
                (
                    "▶",
                    "Run workflow: %s" % name,
                    functools.partial(self._act_trigger_dag, name),
                )
            )
        for job in self.jobs:
            name = str(job.get("name", ""))
            key = health(job)[0]
            glyph = (GLYPH_ASCII if ascii_mode else GLYPH).get(key, "?")
            out.append(
                (
                    glyph,
                    "Logs: %s" % name,
                    functools.partial(self.open_drawer, name, "logs"),
                )
            )
            if job.get("enabled") and not job.get("running"):
                out.append(
                    (
                        "▶",
                        "Run: %s" % name,
                        functools.partial(self._act_run_job, name),
                    )
                )
            if job.get("running"):
                out.append(
                    (
                        "■",
                        "Cancel: %s" % name,
                        functools.partial(self._act_cancel_job, name),
                    )
                )
            if "paused" in job:  # absent from an older daemon's payload
                if job.get("paused"):
                    out.append(
                        (
                            "⏵",
                            "Resume: %s" % name,
                            functools.partial(self._act_resume_job, name),
                        )
                    )
                else:
                    out.append(
                        (
                            "⏸",
                            "Pause: %s" % name,
                            functools.partial(self._act_pause_job, name),
                        )
                    )
            out.append(
                (
                    "❏",
                    "Copy command: %s" % name,
                    functools.partial(self._copy_job_command, name),
                )
            )
            if self.badges is not None and badge_addressable(name):
                out.append(
                    (
                        "❏",
                        "Copy badge Markdown: %s" % name,
                        functools.partial(self._copy_badge_markdown, name),
                    )
                )
            out.append(
                (
                    "◴",
                    "Schedule: %s" % name,
                    functools.partial(self.open_drawer, name, "schedule"),
                )
            )
            out.append(
                (
                    "≋",
                    "Tail: %s" % name,
                    functools.partial(self._act_tail_one, name),
                )
            )
        return out

    def _act_trigger_dag(self, name: str) -> None:
        self._spawn(self.dag_trigger_or_prompt(name))

    def _act_run_job(self, name: str) -> None:
        self._spawn(self.run_job_or_prompt(name))

    def _act_cancel_job(self, name: str) -> None:
        self._spawn(self.cancel_job(name))

    def _act_pause_job(self, name: str) -> None:
        self._spawn(self.pause_job(name))

    def _act_resume_job(self, name: str) -> None:
        self._spawn(self.resume_job(name))

    def _act_tail_one(self, name: str) -> None:
        self.open_tail([name])

    def palette_matches(
        self,
    ) -> list[tuple[str, str, Callable[[], Any]]]:
        """The ranked palette rows for the typed query.

        One build serves the key handler and every frame the palette is
        open: the rows are a pure function of the query, the two payload
        lists (swapped wholesale per poll), the glyph set, and whether the
        daemon serves badges, and each action reads app state when
        invoked, not when built.  The slot pins both lists, so a recycled
        id cannot validate a stale entry.
        """
        query = self.inputs["palette"].strip()
        jobs, dags = self.jobs, self.dags
        ascii_mode = bool(self.prefs["ascii"])
        badges = self.badges is not None
        cached = self._palette_memo
        if (
            cached is not None
            and cached[0] == query
            and cached[1] is jobs
            and cached[2] is dags
            and cached[3] == ascii_mode
            and cached[4] == badges
        ):
            return cached[5]
        scored: list[tuple[int, tuple[str, str, Callable[[], Any]]]] = []
        for icon, label, action in self.palette_commands():
            score = fuzzy(query, label)
            if score > 0:
                scored.append((score, (icon, label, action)))
        # nlargest is sorted(..., reverse=True)[:60]: descending score,
        # ties in build order
        matches = [
            item
            for _score, item in heapq.nlargest(
                60, scored, key=lambda pair: pair[0]
            )
        ]
        self._palette_memo = (query, jobs, dags, ascii_mode, badges, matches)
        return matches

    # small palette helpers -------------------------------------------
    def _toggle(self, name: str) -> None:
        if self.is_open(name):
            self.close(name)
            return
        self.open(name)
        if name == "fleet":
            self._spawn(self._refresh_json("fleet", "/fleet"))
        elif name == "state":
            self._spawn(self._refresh_json("state_data", "/state"))
        elif name == "heat":
            self._spawn(self._load_heat())
        elif name == "press":
            self._spawn(self._recompute_pressure_bg())
        elif name == "week":
            self._spawn(self._recompute_week_bg())
        elif name == "node":
            self._spawn(self._refresh_json("node_history", "/node/history"))

    async def _refresh_json(self, attr: str, path: str) -> None:
        with contextlib.suppress(Exception):
            setattr(self, attr, await self.api.get_json(path))
            self.mark()

    def _toggle_dags(self) -> None:
        if self.is_open("dags"):
            self.close("dags")
            return
        self.open("dags")
        self._spawn(self._load_dags())

    def _toggle_compact(self) -> None:
        self.prefs["compact"] = not bool(self.prefs["compact"])
        self.save_prefs()
        self.toast(
            "info",
            "⊟ compact: %s" % ("on" if self.prefs["compact"] else "off"),
        )

    def _toggle_sound(self) -> None:
        self.prefs["sound"] = not bool(self.prefs["sound"])
        self.save_prefs()
        self.toast(
            "info", "♪ cues: %s" % ("on" if self.prefs["sound"] else "off")
        )

    def _toggle_boot(self) -> None:
        self.prefs["boot"] = not bool(self.prefs["boot"])
        self.save_prefs()
        self.toast(
            "info",
            "▮ startup checks: %s" % ("on" if self.prefs["boot"] else "off"),
        )

    def _mitigate_failing(self) -> None:
        failing = [j["name"] for j in self.jobs if health(j)[0] == "fail"]
        self.open_mitigate(failing, "failing jobs")

    def _copy_chip(self, value: str) -> None:
        if value:
            copy_to_clipboard(self.term, value)
            self.toast("ok", "❏ copied")

    def _copy_job_command(self, name: str) -> None:
        job = self.by_name.get(name)
        if job:
            self.copy_command(job)

    def _copy_badge_markdown(self, name: str | None) -> None:
        """Copy Markdown that embeds a status badge, as the page does.

        ``name`` picks one job's badge, and ``None`` the fleet's.
        """
        from cronstable import pairlink

        badges = self.badges or {}
        try:
            # the Markdown goes into a README, so it must not carry the
            # credentials in --url
            base = pairlink.base_url(self.api.url)
        except ValueError:
            self.toast("fail", "copy badge Markdown: --url is not http(s)")
            return
        link = bool(badges.get("dashboard", True))
        copy_to_clipboard(self.term, badge_markdown(base, name, link=link))
        # a page elsewhere shows only public badges, so name the setting;
        # at most 40 cells, the toast width on an 80-column terminal
        public = bool(badges.get("public"))
        self.toast(
            "ok",
            "❏ copied badge Markdown"
            if public
            else "❏ copied; embeds need web.badges.public",
        )

    def _open_token(self) -> None:
        self.open("token")
        self.focus = "token"

    # ---- pair a device (the page's QR panel) -------------------------
    def _open_pair(self) -> None:
        self.open("pair")
        self._build_pair()

    def _build_pair(self) -> None:
        """Start a build of the panel's code, in place of the one shown.

        The overlay stack keeps its order, so an overlay over the panel
        stays on top.
        """
        self.pair = None
        self._pair_seq += 1
        self._spawn(self._load_pair(self._pair_seq))
        self.mark()

    async def _load_pair(self, seq: int) -> None:
        """Build the pairing code for the open panel.

        ``seq`` drops an answer that lands after the panel closed or
        reloaded, like the page's ``pairSeq``.
        """
        # Imported here: only this panel needs the encoder and the
        # address check.
        from cronstable import pairlink, pairprobe, qr

        built: dict[str, Any]
        try:
            whoami = await self.api.get_json("/whoami")
            base = pairlink.base_url(self.api.url)
            # The check sends blocking requests.
            url = await in_daemon_thread(
                pairprobe.phone_url, base, whoami, self.api.ssl_context
            )
            pairing = pairlink.pairing(
                whoami, url, self.api.token, cluster=self.cluster
            )
            built = dict(
                pairing._asdict(),
                matrix=qr.encode_for_screen(pairing.link),
                lan_note=pairlink.lan_note(base, url),
            )
        except Unauthorized:
            built = {
                "error": "The server needs a valid access token. Select "
                "Set access token in the command palette, and the panel "
                "builds the code."
            }
            if seq == self._pair_seq:
                self._open_token()
        except pairprobe.Unreachable as exc:
            built = {"error": "%s %s" % (oneline(exc), exc.advice("tui"))}
        except Exception as exc:  # noqa: BLE001 - shown in the panel
            # A timeout has no message of its own.
            reason = oneline(exc) or exc.__class__.__name__
            built = {"error": "Could not build the pairing code: %s" % reason}
        if seq == self._pair_seq:
            self.pair = built
            self.mark()

    def _focus_filter(self) -> None:
        # the filter belongs to the list, and an overlay over the list
        # keeps the keys
        if not self.open_overlays:
            self.focus = "filter"


# ===================================================================
#  the application: key dispatch (the web keymap, ported)
# ===================================================================
class AppKeys(AppPalette):
    async def handle_key(self, key: str) -> None:
        """One key press.  A filter edit goes to the filter box, and
        every other key acts on the view for the text typed so far.
        Structure and guards for those keys mirror the web page's single
        keydown handler: palette submode first, then the palette chord
        (global, except on the wallboard), Esc (closes the top overlay),
        focused-field editing, ``w``/``a`` (list or wallboard, never in
        overlays), overlay-local keys (over the list or the wallboard),
        and finally the list keys, which the wallboard leaves inert."""
        if self._edits_filter(key):
            self._edit_input("filter", key)
            return
        self._settle_view()
        if key == "ctrl+c":
            self.quit = True
            return
        if self.booting:
            return  # the boot sequence consumes its own skip key
        if self.is_open("palette"):
            await self._palette_key(key)
            return
        if key in ("ctrl+k", "ctrl+p"):
            if self.wallboard:
                # the TV board is a display: the palette and its
                # actions stay out of reach here, like the list keys
                # (leave with w or Esc first)
                return
            self.open("palette")
            self.inputs["palette"] = ""
            self.palette_sel = 0
            self.focus = "palette"
            return
        if key == "esc":
            self._close_topmost()
            return
        if self.focus is not None:
            await self._input_key(self.focus, key)
            return
        if isinstance(key, _Pasted):
            # pasted text is no hotkey: past this point only an overlay
            # that is itself a text input takes it
            top = self.top_overlay()
            if top is None or INPUT_HOMES.get(top) != top:
                return
        if key in ("w", "a") and not self.open_overlays:
            if key == "w":
                self.set_wallboard(not self.wallboard)
            else:
                self.ack_alarm()
            return
        top = self.top_overlay()
        if top is not None:
            # the overlay on screen, over the list or the TV board
            await self._overlay_key(top, key)
            return
        if self.wallboard:
            return  # the list keys are inert on the TV board
        await self._list_key(key)

    # ---------------------------------------------------------------
    def _close_topmost(self) -> None:
        if self.focus == "logsearch":
            # blur the in-drawer search box first; Esc again closes
            # the drawer itself (the other inputs live in dedicated
            # overlays, which close() blurs via INPUT_HOMES)
            self.focus = None
            self.mark()
            return
        top = self.top_overlay()
        if top is not None:
            # the overlay on screen: a drawer opened from a panel peels
            # off first, and the panel beneath it on the next Esc
            self.close(top)
            return
        if self.focus is not None:
            self.focus = None
            self.mark()
            return
        if self.wallboard:
            self.set_wallboard(False)

    async def _palette_key(self, key: str) -> None:
        if key == "esc":
            self.close("palette")
            self.focus = None
            return
        if key == "down":
            matches = self.palette_matches()
            self.palette_sel = min(
                self.palette_sel + 1, max(0, len(matches) - 1)
            )
            return
        if key == "up":
            self.palette_sel = max(0, self.palette_sel - 1)
            return
        if key == "enter":
            matches = self.palette_matches()
            if matches:
                idx = min(self.palette_sel, len(matches) - 1)
                action = matches[idx][2]
                self.close("palette")
                self.focus = None
                result = action()
                if asyncio.iscoroutine(result):  # pragma: no cover
                    await result
            return
        self._edit_input("palette", key)
        self.palette_sel = 0

    async def _input_key(self, name: str, key: str) -> None:
        if key == "enter":
            await self._input_commit(name)
            return
        if key == "tab" and name == "filter":
            self.focus = None
            return
        self._edit_input(name, key)

    async def _input_commit(self, name: str) -> None:
        value = self.inputs[name].strip()
        self.refusal = None  # a commit sets its own
        if name == "filter":
            self.focus = None
        elif name == "token":
            self.api.token = value or None
            self.close("token")
            self.focus = None
            self.toast("ok", "⚿ token %s" % ("set" if value else "cleared"))
            # a token-gated /whoami answers only now
            self._badges_due = True
            self.refresh_now()
            self._start_unauthorized_streams()
            if self.is_open("pair"):
                # the code embeds the token: rebuild it, as the page does
                self._build_pair()
        elif name == "logsearch":
            # release the input so n/N/f/t/w/d act on the drawer again,
            # and land on the current (first) match, not the second
            self.focus = None
            self._log_search_jump(0)
        elif name == "tailadd":
            self.inputs["tailadd"] = ""
            self.focus = None
            if value:
                match = self._match_job(value)
                if match:
                    self.add_tail(match)
                else:
                    self.toast("fail", "no job matches %r" % value)
        elif name == "sandbox":
            self.focus = None  # results render live; Enter just settles
        elif name == "backfill":
            await self.dag_backfill_from_input(value)
        elif name == "params":
            await self.dag_trigger_from_input(value)
        elif name == "jobparams":
            await self.run_job_from_input(value)

    def _match_job(self, query: str) -> str | None:
        if query in self.by_name:
            return query
        scored = sorted(
            ((fuzzy(query, name), name) for name in self.by_name),
            key=lambda pair: -pair[0],
        )
        if scored and scored[0][0] > 0:
            return scored[0][1]
        return None

    def _edit_input(self, name: str, key: str) -> None:
        before = self.inputs[name]
        buf = _edit_text(before, key)
        if buf is None:
            return
        self.inputs[name] = buf
        if buf != before and self.refusal and self.refusal[0] == name:
            self.refusal = None  # it was for the text before this edit
        if name == "filter":
            self.filter_text = buf
            if self._filter_hold:
                # the input loop rebuilds the view for the whole run
                if not self._filter_typed:
                    self._filter_base = before
                self._filter_typed.append(key)
            else:
                self.recompute_view()
        if name == "logsearch":
            self._log_search_recompute(reset=True)
        self.mark()

    # ---------------------------------------------------------------
    async def _list_key(self, key: str) -> None:
        if self._list_move_key(key):
            return
        if key == "/":
            self.focus = "filter"
        elif key == "?":
            self.open("help")
        elif key == "g":
            self.refresh_now()
            self.toast("info", "↻ refreshing")
        elif key == "t":
            self.cycle_theme()
        elif key == "T":
            self.toggle_light_dark()
        elif key == "i":
            if self.is_open("timeline"):
                self.close("timeline")
            else:
                self.open("timeline")
        elif key == "enter":
            job = self.selected_job()
            if job:
                self.open_drawer(job["name"], "logs")
        elif key == "r":
            job = self.selected_job()
            if job and job.get("enabled") and not job.get("running"):
                await self.run_job_or_prompt(job["name"])
        elif key == "x":
            job = self.selected_job()
            if job and job.get("running"):
                await self.cancel_job(job["name"])
        elif key == "p":
            # toggle; inert against an older daemon whose /jobs payload
            # has no "paused" key
            job = self.selected_job()
            if job and "paused" in job:
                if job.get("paused"):
                    await self.resume_job(job["name"])
                else:
                    await self.pause_job(job["name"])
        elif key == "c":
            job = self.selected_job()
            if job:
                self.copy_command(job)
        else:
            self._list_extra_key(key)

    def _list_move_key(self, key: str) -> bool:
        """Selection movement; ``j``/``k`` wrap like the web table."""
        view = self.view
        if key in ("j", "down"):
            if view:
                self.sel = (self.sel + 1) % len(view)
        elif key in ("k", "up"):
            if view:
                self.sel = (self.sel - 1) % len(view)
        elif key == "pgdn":
            self.sel = min(len(view) - 1, self.sel + 10) if view else 0
        elif key == "pgup":
            self.sel = max(0, self.sel - 10)
        elif key == "home":
            self.sel = 0
        elif key == "end":
            self.sel = max(0, len(view) - 1)
        else:
            return False
        return True

    def _list_extra_key(self, key: str) -> None:
        """Terminal-only extras (grouped separately in the ? overlay)."""
        if key == "q":
            self.quit = True
        elif key == "s":
            idx = SORT_KEYS.index(self.sort_key)
            self.sort_key = SORT_KEYS[(idx + 1) % len(SORT_KEYS)]
            self.recompute_view()
            self.toast("info", "sort: %s" % self.sort_key)
        elif key == "S":
            self.sort_dir = -self.sort_dir
            self.recompute_view()
            self.toast(
                "info",
                "sort: %s%s"
                % (self.sort_key, " ↓" if self.sort_dir < 0 else " ↑"),
            )
        elif key == "f":
            idx = STATUS_SEGMENTS.index(self.status_filter)
            self.status_filter = STATUS_SEGMENTS[
                (idx + 1) % len(STATUS_SEGMENTS)
            ]
            self.recompute_view()
        elif key == "m":
            self.open_tail([])
        elif key == "~":
            # the pointer brushes the web page's mark; the keyboard
            # gusts this one.  Deliberately absent from the help
            # overlay: the boot self-test whispers the key, and a mash
            # is answered in kind (see PendulumMark.poke)
            if self.prefs["motion"]:
                self.mark_sim.poke()
                self._mark_wake.set()

    # ---------------------------------------------------------------
    async def _overlay_key(self, top: str, key: str) -> None:
        handler = getattr(self, "_key_" + top, None)
        if handler is not None:
            await handler(key)

    async def _key_help(self, key: str) -> None:
        if key == "?":
            self.close("help")
        elif key in ("j", "down"):
            self.panel_scroll += 1
        elif key in ("k", "up"):
            self.panel_scroll = max(0, self.panel_scroll - 1)

    async def _key_settings(self, key: str) -> None:
        rows = self.settings_rows()
        if key in ("j", "down"):
            self.settings_sel = min(len(rows) - 1, self.settings_sel + 1)
        elif key in ("k", "up"):
            self.settings_sel = max(0, self.settings_sel - 1)
        elif key in ("enter", " ", "right", "left"):
            idx = min(self.settings_sel, len(rows) - 1)
            rows[idx][2]()  # cycle/toggle the row's value

    async def _key_token(self, key: str) -> None:
        # all typing routes through the focused-input path; nothing else
        self.focus = "token"
        await self._input_key("token", key)

    async def _key_pair(self, key: str) -> None:
        if key == "c" and self.pair and "payload" in self.pair:
            # the page's Copy button: the JSON the app takes as pasted text
            copy_to_clipboard(self.term, self.pair["payload"])
            self.toast("ok", "❏ copied pairing payload")

    async def _key_timeline(self, key: str) -> None:
        entries = self._timeline_cached()
        if key in ("j", "down"):
            self.timeline_sel = min(
                max(0, len(entries) - 1), self.timeline_sel + 1
            )
        elif key in ("k", "up"):
            self.timeline_sel = max(0, self.timeline_sel - 1)
        elif key == "f":
            self.timeline_fail_only = not self.timeline_fail_only
            self.timeline_sel = 0
        elif key == "m":
            names = self.incident_set or [
                j["name"] for j in self.jobs if health(j)[0] == "fail"
            ]
            self.close("timeline")
            self.open_mitigate(names, "incident set")
        elif key == "enter":
            if entries:
                idx = min(self.timeline_sel, len(entries) - 1)
                self.close("timeline")
                self.open_drawer(entries[idx][0], "logs")

    async def _key_mitigate(self, key: str) -> None:
        if key == "s" and not self.mitigate_running:
            self._spawn(self.mitigate_bulk("start"))
        elif key == "x" and not self.mitigate_running:
            self._spawn(self.mitigate_bulk("cancel"))
        elif key == "a" and self.mitigate_running:
            self.mitigate_abort = True
        elif key == "y":
            writeup = self.mitigate_writeup()
            copy_to_clipboard(self.term, writeup)
            stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
            path = os.path.join(
                os.path.expanduser("~"),
                "cronstable-incident-%s.md" % stamp,
            )
            try:
                with open(path, "w", encoding="utf-8") as fh:
                    fh.write(writeup)
                self.toast("ok", "writeup: %s (and clipboard)" % path)
            except OSError:
                self.toast("ok", "writeup copied to clipboard")

    async def _key_sandbox(self, key: str) -> None:
        self.focus = "sandbox"
        await self._input_key("sandbox", key)

    async def _key_dags(self, key: str) -> None:
        if key in ("j", "down"):
            self.dags_sel = min(max(0, len(self.dags) - 1), self.dags_sel + 1)
        elif key in ("k", "up"):
            self.dags_sel = max(0, self.dags_sel - 1)
        elif key == "enter":
            if self.dags:
                idx = min(self.dags_sel, len(self.dags) - 1)
                self.open_dag(str(self.dags[idx].get("name", "")))
        elif key == "t":
            if self.dags:
                idx = min(self.dags_sel, len(self.dags) - 1)
                await self.dag_trigger_or_prompt(
                    str(self.dags[idx].get("name", ""))
                )
        elif key == "r":
            self._spawn(self._load_dags())

    async def _key_state(self, key: str) -> None:
        tabs = ["view", "documents", "records"]
        if key in ("left", "right", "tab", "shift+tab"):
            step = -1 if key in ("left", "shift+tab") else 1
            idx = (tabs.index(self.state_tab) + step) % len(tabs)
            self.state_tab = tabs[idx]
            self.state_sel = 0
            self.state_detail = None
        elif key in ("j", "down"):
            self.state_sel += 1
        elif key in ("k", "up"):
            self.state_sel = max(0, self.state_sel - 1)
        elif key == "enter":
            await self._load_state_detail()
        elif key == "r":
            self._spawn(self._refresh_json("state_data", "/state"))

    async def _key_cluster(self, key: str) -> None:
        await self._panel_scroll_key(key)

    async def _key_fleet(self, key: str) -> None:
        if key == "f":
            self.fleet_fail_only = not self.fleet_fail_only
        elif key == "r":
            self._spawn(self._refresh_json("fleet", "/fleet"))
        else:
            await self._panel_scroll_key(key)

    async def _key_heat(self, key: str) -> None:
        if key == "r":
            self.heat_loaded = 0.0
            self._spawn(self._load_heat())
        else:
            await self._panel_scroll_key(key)

    async def _key_press(self, key: str) -> None:
        if key == "r":
            await self._recompute_pressure_bg()
        else:
            await self._panel_scroll_key(key)

    async def _key_week(self, key: str) -> None:
        if key == "r":
            await self._recompute_week_bg()
        else:
            await self._panel_scroll_key(key)

    async def _key_radar(self, key: str) -> None:
        await self._panel_scroll_key(key)

    async def _key_node(self, key: str) -> None:
        await self._panel_scroll_key(key)

    async def _panel_scroll_key(self, key: str) -> None:
        if key in ("j", "down"):
            self.panel_scroll += 1
        elif key in ("k", "up"):
            self.panel_scroll = max(0, self.panel_scroll - 1)
        elif key == "pgdn":
            self.panel_scroll += 10
        elif key == "pgup":
            self.panel_scroll = max(0, self.panel_scroll - 10)
        elif key == "home":
            self.panel_scroll = 0

    async def _key_tail(self, key: str) -> None:
        if key == "a":
            self.focus = "tailadd"
        elif key == "x":
            if self.tails:
                idx = min(self.tail_sel, len(self.tails) - 1)
                self.tails.pop(idx).stop()
                self.tail_sel = max(0, self.tail_sel - 1)
        elif key in ("j", "down"):
            self.tail_sel = min(max(0, len(self.tails) - 1), self.tail_sel + 1)
        elif key in ("k", "up"):
            self.tail_sel = max(0, self.tail_sel - 1)
        elif key == "t":
            self.timestamps = not self.timestamps
        elif key == "w":
            self.wrap = not self.wrap
        elif key == "pgup":
            self.panel_scroll += 10
        elif key == "pgdn":
            self.panel_scroll = max(0, self.panel_scroll - 10)
        elif key == "end":
            self.panel_scroll = 0

    # ---- the job drawer ---------------------------------------------
    DRAWER_TABS = ["logs", "history", "resources", "schedule"]

    async def _key_drawer(self, key: str) -> None:
        if key in ("left", "right", "tab", "shift+tab"):
            step = -1 if key in ("left", "shift+tab") else 1
            tabs = self.DRAWER_TABS
            idx = (tabs.index(self.drawer_tab) + step) % len(tabs)
            self.drawer_tab = tabs[idx]
            self.panel_scroll = 0
            if self.drawer_tab == "history" and self.drawer_runs is None:
                self._spawn(self._load_drawer_runs())
            if self.drawer_tab == "resources" and self.drawer_res is None:
                self._spawn(self._load_drawer_resources())
            return
        if self.drawer_tab == "logs":
            await self._key_drawer_logs(key)
            return
        if key in ("j", "down"):
            self.panel_scroll += 1
        elif key in ("k", "up"):
            self.panel_scroll = max(0, self.panel_scroll - 1)
        elif key == "pgdn":
            self.panel_scroll += 10
        elif key == "pgup":
            self.panel_scroll = max(0, self.panel_scroll - 10)
        elif key == "r" and self.drawer_job:
            await self.run_job_or_prompt(self.drawer_job)
        elif key == "x" and self.drawer_job:
            await self.cancel_job(self.drawer_job)

    async def _key_drawer_logs(self, key: str) -> None:
        if key == "/":
            self.focus = "logsearch"
        elif key in ("j", "down"):
            self.log_scroll = max(0, self.log_scroll - 1)
        elif key in ("k", "up"):
            self.log_scroll += 1
        elif key == "pgup":
            self.log_scroll += 10
        elif key == "pgdn":
            self.log_scroll = max(0, self.log_scroll - 10)
        elif key == "end":
            self.log_scroll = 0  # back to following the tail
        elif key == "home":
            self.log_scroll = 10**9  # clamped to the top at render
        elif key == "n":
            self._log_search_jump(1)
        elif key == "N":
            self._log_search_jump(-1)
        elif key == "f" and self.log_tail is not None:
            self.log_tail.follow = not self.log_tail.follow
            self.toast(
                "info",
                "follow: %s" % ("on" if self.log_tail.follow else "off"),
            )
        elif key == "t":
            self.timestamps = not self.timestamps
            self.prefs["timestamps"] = self.timestamps
            self.save_prefs()
        elif key == "w":
            self.wrap = not self.wrap
            self.prefs["wrap"] = self.wrap
            self.save_prefs()
        elif key == "d":
            self.save_log()
        elif key == "r" and self.drawer_job:
            await self.run_job_or_prompt(self.drawer_job)
        elif key == "x" and self.drawer_job:
            await self.cancel_job(self.drawer_job)

    def _log_search_recompute(self, reset: bool = False) -> None:
        """Rebuild the match list; keep the cursor on its match unless
        ``reset`` (the needle changed): resetting on every repaint or
        jump would pin n/N to the same match forever."""
        needle = self.inputs["logsearch"].strip().lower()
        tail = self.log_tail
        # the drawer calls this on every paint while a needle is typed;
        # rescan the buffer only when an input changed.  The state keys
        # on the tail object itself (not id(): addresses get reused) and
        # on the newest entry as well as the count, because appends at
        # the MAX_LINES cap trim the head and leave the count constant.
        state = (
            needle,
            tail,
            len(tail.lines) if tail is not None else -1,
            tail.lines[-1] if tail is not None and tail.lines else None,
        )
        if not reset and state == self._log_search_state:
            return
        self._log_search_state = state
        prev: int | None = None
        if not reset and self.log_matches:
            prev = self.log_matches[
                min(self.log_match_idx, len(self.log_matches) - 1)
            ]
        carried, start = (
            ([], 0) if reset else self._log_search_carry(needle, tail)
        )
        self._log_search_scan = None
        self.log_matches = carried
        self.log_match_idx = 0
        if not needle or tail is None:
            return
        lines = tail.lines
        for idx in range(start, len(lines)):
            if needle in strip_ansi(lines[idx][1]).lower():
                self.log_matches.append(idx)
        scanned = len(lines)
        self._log_search_scan = (
            needle,
            tail,
            lines,
            tail.dropped,
            scanned,
            lines[scanned - 1] if scanned else None,
        )
        if prev is not None and self.log_matches:
            for pos, line_idx in enumerate(self.log_matches):
                if line_idx >= prev:
                    self.log_match_idx = pos
                    break
            else:
                self.log_match_idx = len(self.log_matches) - 1

    def _log_search_carry(
        self, needle: str, tail: "LogTail | None"
    ) -> tuple[list[int], int]:
        """Matches already known for this needle, and where to resume.

        A live tail invalidates the whole-buffer memo above on every
        appended line, so without this the search re-strips and re-lowers
        all 5,000 buffered lines to find the matches in the one that is
        new.  The buffer only ever grows at the tail and shrinks at the
        head, so the earlier matches stay valid, shifted down by whatever
        ``LogTail._trim`` took off the front.

        Everything else falls back to a full rescan: a different needle
        or tail, a buffer replaced wholesale (caught by identity), or a
        head that moved without the counter (caught by re-checking that
        the last entry scanned is still the same object).
        """
        scan = self._log_search_scan
        if scan is None or not needle or tail is None:
            return ([], 0)
        was_needle, was_tail, was_lines, was_dropped, scanned, sentinel = scan
        if (
            was_needle != needle
            or was_tail is not tail
            or was_lines is not tail.lines
            or tail.dropped < was_dropped
        ):
            return ([], 0)
        shift = tail.dropped - was_dropped
        start = scanned - shift
        if start < 0 or start > len(tail.lines):
            return ([], 0)
        if start and tail.lines[start - 1] is not sentinel:
            return ([], 0)
        if not shift:  # nothing left the head: the indices still stand
            return (self.log_matches, start)
        return ([m - shift for m in self.log_matches if m >= shift], start)

    def _log_search_jump(self, step: int) -> None:
        self._log_search_recompute()
        tail = self.log_tail
        if not self.log_matches or tail is None:
            return
        self.log_match_idx = (self.log_match_idx + step) % len(
            self.log_matches
        )
        target = self.log_matches[self.log_match_idx]
        # scroll so the match sits ~centre; render clamps the rest
        self.log_scroll = max(0, len(tail.lines) - target - 1)
        self.mark()

    # ---- the DAG drawer ---------------------------------------------
    DAG_TABS = ["runs", "graph", "tasks", "xcom", "logs"]

    async def _key_dag(self, key: str) -> None:
        if key in ("left", "right"):
            step = -1 if key == "left" else 1
            tabs = self.DAG_TABS
            idx = (tabs.index(self.dag_tab) + step) % len(tabs)
            self.dag_tab = tabs[idx]
            self.dag_sel = 0
            self.panel_scroll = 0
            if self.dag_tab == "xcom" and self.dag_xcom is None:
                self._spawn(self._load_dag_xcom())
            return
        if key == "t" and self.dag_name:
            await self.dag_trigger_or_prompt(self.dag_name)
            return
        if key == "b":
            self.refusal = None
            self.focus = "backfill"
            return
        if self.dag_tab == "runs":
            if key in ("j", "down"):
                self.dag_sel = min(
                    max(0, len(self.dag_runs) - 1), self.dag_sel + 1
                )
            elif key in ("k", "up"):
                self.dag_sel = max(0, self.dag_sel - 1)
            elif key == "enter" and self.dag_runs:
                idx = min(self.dag_sel, len(self.dag_runs) - 1)
                run = self.dag_runs[idx]
                self.dag_run_key = str(
                    run.get("runKey") or run.get("run_key") or ""
                )
                self.dag_tab = "tasks"
                self.dag_sel = 0
                self._spawn(self._load_dag_run())
            return
        if self.dag_tab == "tasks":
            tasks = self.dag_run_tasks()
            if key in ("j", "down"):
                self.dag_sel = min(max(0, len(tasks) - 1), self.dag_sel + 1)
            elif key in ("k", "up"):
                self.dag_sel = max(0, self.dag_sel - 1)
            elif key in ("a", "R") and tasks:
                idx = min(self.dag_sel, len(tasks) - 1)
                task_key = str(tasks[idx].get("key", ""))
                decision = "approve" if key == "a" else "reject"
                await self.dag_decision(task_key, decision)
            elif key == "enter" and tasks:
                idx = min(self.dag_sel, len(tasks) - 1)
                self._open_dag_task_logs(str(tasks[idx].get("key", "")))
            return
        await self._panel_scroll_key(key)

    def dag_run_tasks(self) -> list[dict[str, Any]]:
        run = self.dag_run or {}
        tasks = run.get("tasks")
        if isinstance(tasks, list):
            return tasks
        if isinstance(tasks, dict):
            return [
                dict(v, key=k) if isinstance(v, dict) else {"key": k}
                for k, v in tasks.items()
            ]
        return []

    def _open_dag_task_logs(self, task_key: str) -> None:
        if not self.dag_name or not self.dag_run_key:
            return
        if self.dag_task_tail is not None:
            self.dag_task_tail.stop()
        self.dag_task_tail = LogTail(
            self.api,
            "/dags/%s/runs/%s/tasks/%s/logs"
            % (
                _quote(self.dag_name),
                _quote(self.dag_run_key),
                _quote(task_key),
            ),
            task_key,
            self.mark,
        )
        self.dag_task_tail.follow = False  # a finished task's log ends
        self._track_task(self.dag_task_tail.start())
        self.dag_tab = "logs"
        self.panel_scroll = 0


#: The zen field's dot, ink and cell width, per breath state.  The width
#: is what advances the row cursor, so it is carried beside the glyph
#: rather than re-measured per placed dot.
_ZEN_SOON = ("●", "ok", char_width("●"))
_ZEN_BREATH_IN = ("∙", "dim", char_width("∙"))
_ZEN_BREATH_OUT = ("·", "dim", char_width("·"))

#: Dot placement per job name.  The digest is a pure function of the name,
#: so an entry can never go stale; the memo is only capped (and reset
#: wholesale) so a long-lived session that churns job names stays bounded.
_ZEN_SEEDS: dict[str, tuple[int, int]] = {}
_ZEN_SEEDS_MAX = 20000


def _zen_seed(name: str) -> tuple[int, int]:
    """``(row byte, column byte)`` of ``name``'s md5, memoised."""
    seed = _ZEN_SEEDS.get(name)
    if seed is None:
        digest = hashlib.md5(
            name.encode("utf-8"), usedforsecurity=False
        ).digest()
        seed = (digest[0], digest[1])
        if len(_ZEN_SEEDS) >= _ZEN_SEEDS_MAX:
            _ZEN_SEEDS.clear()
        _ZEN_SEEDS[name] = seed
    return seed


# ===================================================================
#  the application: rendering, part 1 (base screen + wallboard)
# ===================================================================
#: per-frame constants shared by every table row (see render_table):
#: (glyph table, wall clock, monotonic drift since the poll,
#: (separator, selected separator), (marker, selected marker))
_RowFrame = tuple[
    dict[str, str], float, float, tuple[str, str], tuple[str, str]
]
#: bound on the spark memo while polling is off (nothing else clears it)
_SPARK_MEMO_MAX = 4096


class AppRender(AppKeys):
    def paint(self) -> None:
        cols, lines = self.term.size()
        paint = Painter(self.theme)
        if self.booting:
            rows = [paint.row(r) for r in self.boot_rows]
        elif self.wallboard and self.zen_on:
            rows = self.render_zen(paint, cols, lines)
        else:
            # the top overlay composes over either base screen, the
            # table or the wallboard
            top = self.top_overlay()
            if top in ("drawer", "dag"):
                gutter = drawer_widths(cols)[1] - 1
                if self.wallboard:
                    # the board lays its tiles out for the gutter, and
                    # the cut pads every row out to the drawer's border
                    rows = [
                        cut_to_width(row, gutter)
                        for row in self.render_wallboard(paint, gutter, lines)
                    ]
                else:
                    # the compositor clips the table to the left gutter,
                    # so lay it out for cols but cut each row once,
                    # there, which walks the rows a single time
                    rows = self.render_base(paint, cols, lines, gutter)
                rows = self._compose_drawer(paint, rows, cols, lines, top)
            else:
                rows = (
                    self.render_wallboard(paint, cols, lines)
                    if self.wallboard
                    else self.render_base(paint, cols, lines)
                )
                if top is not None:
                    panel = self.render_overlay(paint, top, cols, lines)
                    fill = self.theme.bg("bg") + DIM_SGR
                    rows = overlay_center(rows, panel, cols, lines, fill)
            if top is not None or not self.wallboard:
                # the table and every overlay show toasts; the bare
                # wallboard does not
                rows = self._compose_toasts(paint, rows, cols, lines)
        self.term.paint(rows, self.theme.bg("bg"))

    # ---------------------------------------------------------------
    def render_base(
        self,
        paint: Painter,
        cols: int,
        lines: int,
        cut: int | None = None,
    ) -> list[str]:
        """The default screen's rows, laid out for ``cols``.

        ``cut`` narrows the width each row is finally cut to without
        touching the layout (:meth:`_columns` still picks the ``cols``
        column set), so the drawer gets rows already clipped to its left
        gutter rather than full-width rows it has to walk again.
        """
        header = self.render_header(paint, cols)
        rows = [header if cut is None else cut_to_width(header, cut)]
        rows.append(self.render_toolbar(paint, cols, cut))
        if self.verdict is not None:
            rows.append(self.render_verdict_bar(paint, cols, cut))
        body_top = len(rows) + 1  # + column headers
        body_rows = max(1, lines - body_top - 1)
        rows.extend(self.render_table(paint, cols, body_rows, cut))
        blank = paint.row() if cut is None else cut_to_width(paint.row(), cut)
        while len(rows) < lines - 1:
            rows.append(blank)
        rows = rows[: lines - 1]
        rows.append(self.render_footer(paint, cols, cut))
        return rows

    def render_header(self, paint: Painter, cols: int) -> str:
        # the wordmark's l is the living mark: while it balances, the
        # word reads whole; lose the daemon and the letter itself goes
        # over ("cronstab_e"), exactly like the web page's logo
        glyph, ink = self.mark_sim.frame()
        left = [
            paint.style(" cronstab", "bright", bold=True),
            paint.style(glyph, ink or "bright", bold=True),
            paint.style("e ", "bright", bold=True),
            paint.style("⌁ tui ", "accent"),
        ]
        if self.version:
            left.append(paint.style("v%s " % self.version, "dim"))
        if self.job_set_id:
            left.append(paint.style("· %s " % self.job_set_id[:10], "dim"))
        node = self.node or {}
        stats = node.get("resources") or None
        if stats:
            left.append(
                paint.style(
                    "· %s cpu %s mem "
                    % (
                        fmt_percent(stats.get("cpu_percent")),
                        fmt_percent(stats.get("mem_percent")),
                    ),
                    "dim",
                )
            )
        if self.connected:
            live = paint.style("● live ", "ok")
        else:
            live = paint.style(
                "◌ %s " % (self.conn_error or "offline"), "fail", bold=True
            )
        clock = paint.style(utc_clock() + " ", "bright")
        left_text = "".join(left)
        right_text = live + clock
        gap = cols - text_width(left_text) - text_width(right_text)
        return paint.row(left_text, paint.style(" " * max(1, gap)), right_text)

    def render_toolbar(
        self, paint: Painter, cols: int, cut: int | None = None
    ) -> str:
        filter_active = self.focus == "filter"
        filt = self.inputs["filter"]
        box = "/" + (filt if filt else ("…" if not filter_active else ""))
        if filter_active:
            box += "▌"
        spans = [
            paint.style(
                " %s " % pad_to(box, 18),
                "bright" if filter_active else "dim",
                bg="sel" if filter_active else None,
            )
        ]
        for seg in STATUS_SEGMENTS:
            active = seg == self.status_filter
            spans.append(
                paint.style(
                    " %s " % seg,
                    "bright" if active else "dim",
                    bg="sel" if active else None,
                    bold=active,
                )
            )
        spans.append(
            paint.style(
                "  sort:%s%s"
                % (self.sort_key, "↓" if self.sort_dir < 0 else "↑"),
                "dim",
            )
        )
        poll_ms = int(self.prefs["poll_ms"])
        spans.append(
            paint.style(
                "  poll:%s"
                % ("off" if not poll_ms else "%gs" % (poll_ms / 1000)),
                "dim",
            )
        )
        # per-poll fold: health() is a multi-branch walk of the payload,
        # so the counts come from _refresh_job_aggregates, not a per-frame
        # walk of every job
        counts = self.health_counts
        spans.append(paint.style("   %d jobs " % len(self.jobs), "fg"))
        for key, color in (("run", "run"), ("fail", "fail"), ("ok", "ok")):
            if counts.get(key):
                spans.append(
                    paint.style(
                        "%s %d "
                        % (
                            paint.glyph(key, bool(self.prefs["ascii"])),
                            counts[key],
                        ),
                        color,
                    )
                )
        return cut_to_width(paint.row(*spans), cols if cut is None else cut)

    def render_verdict_bar(
        self, paint: Painter, cols: int, cut: int | None = None
    ) -> str:
        v = self.verdict or {}
        color = "fail" if v.get("sev") == "crit" else "warn"
        text = " %s %s — %s" % (
            v.get("glyph", "▲"),
            v.get("head", ""),
            v.get("sub", ""),
        )
        if v.get("ago"):
            text += " · %s" % fmt_ago(v["ago"])
        text += "   (i timeline)"
        return cut_to_width(
            paint.style(pad_to(text, cols), "bright", bg=color, bold=True),
            cols if cut is None else cut,
        )

    # ---- the jobs table ---------------------------------------------
    def _column_flags(self) -> tuple[bool, bool, bool, bool]:
        """``(spread, monitored, overdue, paused)`` for the layout, as
        folded by :meth:`_refresh_job_aggregates`."""
        return self._col_flags

    def _columns(self, cols: int) -> list[tuple[str, int]]:
        """(column, width) picks that fit ``cols``, widest board first."""
        compact = bool(self.prefs["compact"])
        spread, monitored, overdue, paused = self._column_flags()
        layout: list[tuple[str, int]] = [
            ("status", 11),
            ("name", 24),
        ]
        if not compact:
            layout.append(("schedule", 14))
        layout += [("last", 10), ("next", 8), ("dur", 8)]
        if not compact:
            layout.append(("spark", 11))
        if monitored:
            layout.append(("res", 15))
        if spread:
            layout.append(("owner", 12))
        layout.append(("cmd", 20))
        drop_order = ["spark", "res", "schedule", "dur", "cmd", "owner"]
        total = sum(w for _, w in layout) + len(layout)
        for name in drop_order:
            if total <= cols:
                break
            for idx, (col, width) in enumerate(layout):
                if col == name:
                    layout.pop(idx)
                    total -= width + 1
                    break
        slack = cols - (sum(w for _, w in layout) + len(layout))
        # pay the badge/pause bonuses out of that slack, cheapest first:
        # the pause cell's content is a timestamp that only reads whole,
        # while the status cell keeps its fixed-width OVERDUE badge and
        # squeezes the label beside it, so a partial payout still aligns
        for col, want in (
            ("next", 4 if paused else 0),
            ("status", 8 if overdue else 0),
        ):
            if want <= 0 or slack <= 0:
                continue
            for idx, (c, width) in enumerate(layout):
                if c == col:
                    take = min(want, slack)
                    layout[idx] = (c, width + take)
                    slack -= take
                    break
        # the name and command columns flex into whatever is left
        if slack > 0:
            names = [
                i for i, (c, _) in enumerate(layout) if c in ("cmd", "name")
            ]
            for idx in names:
                col, width = layout[idx]
                extra = slack // len(names)
                layout[idx] = (col, width + extra)
        return layout

    def render_table(
        self,
        paint: Painter,
        cols: int,
        body_rows: int,
        cut: int | None = None,
    ) -> list[str]:
        layout = self._columns(cols)
        # the title row is a pure function of the layout and widths, so
        # it is kept in the chrome cache between frames
        head_key = ("head", tuple(layout), cols, cut)
        head_row = self._chrome_cache.get(head_key)
        if head_row is None:
            header = " ".join(pad_to(_COL_TITLES[c], w) for c, w in layout)
            head = paint.style(pad_to(" " + header, cols), "dim", bold=True)
            head_row = head if cut is None else cut_to_width(head, cut)
            self._chrome_cache[head_key] = head_row
        rows = [head_row]
        view = self.view
        self.table_offset = scroll_window(
            len(view), body_rows, self.sel, self.table_offset
        )
        visible = view[self.table_offset : self.table_offset + body_rows]
        # per-frame constants the rows share: glyph table, one clock read
        # for the ages and countdowns, and the two-state separator/marker
        frame = (
            GLYPH_ASCII if self.prefs["ascii"] else GLYPH,
            time.time(),
            time.monotonic() - self.fetched_mono,
            (paint.style(" ", "fg"), paint.style(" ", "fg", bg="sel")),
            (
                paint.style(" ", "accent", bold=True),
                paint.style("▎", "accent", bg="sel", bold=True),
            ),
        )
        for offset, job in enumerate(visible):
            idx = self.table_offset + offset
            rows.append(
                self._job_row(
                    paint, job, layout, cols, idx == self.sel, cut, frame
                )
            )
        if not view:
            hint = (
                "no jobs match the filter"
                if self.jobs
                else (
                    "waiting for the server…"
                    if not self.connected
                    else "no jobs configured"
                )
            )
            note = paint.style("   " + hint, "dim")
            rows.append(note if cut is None else cut_to_width(note, cut))
        return rows

    def _job_row(
        self,
        paint: Painter,
        job: dict[str, Any],
        layout: list[tuple[str, int]],
        cols: int,
        selected: bool,
        cut: int | None,
        frame: _RowFrame,
    ) -> str:
        glyphs, now, drift, sep, marker = frame
        key, label = health(job)
        color = HEALTH_COLOR[key]
        last = job.get("last_run") or {}
        cells: list[str] = []
        bg = "sel" if selected else None
        for col, width in layout:
            if col == "status":
                text = "%s %s" % (glyphs.get(key, "?"), label)
                overdue = sla_overdue(job)
                cell = paint.style(
                    pad_to(text, width - 8 if overdue else width),
                    color,
                    bg=bg,
                    bold=key in ("fail", "run"),
                )
                if overdue:
                    cell += paint.style(
                        pad_to(" OVERDUE", 8), "fail", bg=bg, bold=True
                    )
                cells.append(cell)
            elif col == "name":
                flash = job.get("name") in self.just_failed
                cells.append(
                    paint.style(
                        pad_to(str(job.get("name", "")), width),
                        "bright" if selected or flash else "fg",
                        bg=bg,
                        bold=flash,
                    )
                )
            elif col == "schedule":
                cells.append(
                    paint.style(
                        pad_to(oneline(job.get("schedule", "")), width),
                        "dim",
                        bg=bg,
                    )
                )
            elif col == "last":
                retry = job.get("retry")
                if retry:
                    text = "↻ try %s" % retry.get("attempt")
                    cells.append(
                        paint.style(pad_to(text, width), "warn", bg=bg)
                    )
                else:
                    cells.append(
                        paint.style(
                            pad_to(
                                fmt_ago(last.get("finished_at"), now)
                                if last
                                else "—",
                                width,
                            ),
                            "fg",
                            bg=bg,
                        )
                    )
            elif col == "next":
                paused = job.get("paused")
                if job.get("running"):
                    text = "· · ·"
                elif not job.get("enabled"):
                    text = "—"
                elif paused:
                    until = (
                        paused.get("until")
                        if isinstance(paused, dict)
                        else None
                    )
                    text = "%s %s" % (
                        glyphs.get("paused", "?"),
                        fmt_til(until),
                    )
                else:
                    # next_run_seconds, with the frame's one clock read
                    sched = job.get("scheduled_in")
                    text = fmt_in(
                        None if sched is None else float(sched) - drift
                    )
                cells.append(paint.style(pad_to(text, width), "fg", bg=bg))
            elif col == "dur":
                cells.append(
                    paint.style(
                        pad_to(
                            fmt_duration(last.get("duration"))
                            if last
                            else "—",
                            width,
                        ),
                        "dim",
                        bg=bg,
                    )
                )
            elif col == "spark":
                spark = self._spark_span(paint, job, width - 1, bg)
                pad_w = width - min(width - 1, len(job.get("history") or []))
                cells.append(
                    spark + paint.style(" " * max(0, pad_w), "fg", bg=bg)
                )
            elif col == "res":
                res = job.get("running_resources")
                if res:
                    text = "%s %s" % (
                        fmt_percent(res.get("cpu_percent")),
                        fmt_bytes(res.get("rss_bytes")),
                    )
                    cells.append(
                        paint.style(pad_to(text, width), "run", bg=bg)
                    )
                else:
                    cells.append(paint.style(pad_to("", width), "dim", bg=bg))
            elif col == "owner":
                owner = job.get("clusterOwner")
                text = (
                    str(owner)
                    if owner
                    else ("∅" if "clusterOwner" in job else "")
                )
                cells.append(paint.style(pad_to(text, width), "dim", bg=bg))
            elif col == "cmd":
                cells.append(
                    paint.style(
                        pad_to(oneline(job.get("command", "")), width),
                        "dim",
                        bg=bg,
                    )
                )
        row = marker[selected] + sep[selected].join(cells)
        return cut_to_width(paint.row(row), cols if cut is None else cut)

    def _spark_span(
        self,
        paint: Painter,
        job: dict[str, Any],
        width: int,
        bg: str | None,
        dim: bool = False,
    ) -> str:
        """The styled spark bars for ``job``, memoised until the next poll.

        The entry pins the row dict, so its id cannot be recycled.
        """
        key = (id(job), width, bg, dim)
        hit = self._spark_memo.get(key)
        if hit is not None:
            return hit[1]
        span = "".join(
            paint.style(text, "dim" if dim else ck, bg=bg)
            for text, ck in colour_runs(
                spark_cells(job.get("history") or [], width)
            )
        )
        if len(self._spark_memo) >= _SPARK_MEMO_MAX:
            self._spark_memo.clear()
        self._spark_memo[key] = (job, span)
        return span

    def render_footer(
        self, paint: Painter, cols: int, cut: int | None = None
    ) -> str:
        # the hints never change, so the padded, styled, cut row is a pure
        # function of the geometry and lives in the chrome cache
        key = ("footer", cols, cut)
        row = self._chrome_cache.get(key)
        if row is None:
            hints = (
                "j/k move · enter open · r run · x cancel · p pause · "
                "c copy · / filter · g refresh · t theme · i incident · "
                "w wallboard · ctrl+k palette · ? help · q quit"
            )
            row = cut_to_width(
                paint.style(" " + pad_to(hints, cols - 1), "dim"),
                cols if cut is None else cut,
            )
            self._chrome_cache[key] = row
        return row

    # ---- toasts ------------------------------------------------------
    def _compose_toasts(
        self, paint: Painter, rows: list[str], cols: int, lines: int
    ) -> list[str]:
        if not self.toasts:
            return rows
        colors = {"ok": "ok", "fail": "fail", "warn": "warn", "info": "accent"}
        for offset, (kind, message, _) in enumerate(self.toasts[-4:]):
            row_idx = lines - 2 - offset
            if row_idx < 0:
                break
            body = " %s " % truncate(message, max(10, cols // 2))
            toast = paint.style(
                body, "bright", bg=colors.get(kind, "accent"), bold=True
            )
            width = text_width(body)
            base = cut_to_width(rows[row_idx], cols - width - 1)
            rows[row_idx] = base + toast
        return rows

    # ---- wallboard + zen --------------------------------------------
    def render_wallboard(
        self, paint: Painter, cols: int, lines: int
    ) -> list[str]:
        ascii_mode = bool(self.prefs["ascii"])
        # health() drives the tile order, the tile ink AND the footer
        # counts; the (key, job) pairs and the counts are pure functions
        # of the poll payload, folded once per poll by
        # _refresh_job_aggregates and read here per frame.
        keyed = self._health_keyed
        counts = self.health_counts
        stale = self.stale()
        rows: list[str] = []
        if self.verdict is not None:
            rows.append(self.render_verdict_bar(paint, cols))
        if stale:
            banner = "  ◌ NO SIGNAL — data is stale  "
            rows.append(
                paint.style(
                    pad_to(banner.center(cols), cols),
                    "bright",
                    bg="fail",
                    bold=True,
                )
            )
        tile_w = max(20, min(30, cols // max(1, min(len(keyed), 4))))
        per_row = max(1, cols // (tile_w + 1))
        tile_rows = 3
        grid_top = len(rows) + 1
        avail = lines - grid_top - 1
        max_tiles = max(per_row, per_row * max(1, avail // (tile_rows + 1)))
        # only max_tiles tiles are ever painted, so the tail of a big fleet
        # never needs ordering; nsmallest is sorted()[:n], ties included.
        # The selection is a pure function of the poll fold and max_tiles
        # (which moves only with the terminal size and banner rows), so it
        # is kept until either changes.
        if self._wb_shown is not None and self._wb_shown[0] == max_tiles:
            shown = self._wb_shown[1]
        else:
            shown = heapq.nsmallest(
                max_tiles,
                keyed,
                key=lambda kj: (
                    WB_ORDER.get(kj[0], 9),
                    kj[1].get("name", ""),
                ),
            )
            self._wb_shown = (max_tiles, shown)
        for chunk_start in range(0, len(shown), per_row):
            chunk = shown[chunk_start : chunk_start + per_row]
            lines3: list[list[str]] = [[], [], []]
            for key, job in chunk:
                color = HEALTH_COLOR[key]
                last = job.get("last_run") or {}
                name = truncate(str(job.get("name", "")), tile_w - 4)
                head = "%s %s" % (paint.glyph(key, ascii_mode), name)
                if key == "run":
                    line2 = "▶ running"
                elif key in ("fail", "cancelled", "unknown"):
                    line2 = fmt_ago(last.get("finished_at"))
                    if key == "fail" and last.get("exit_code") is not None:
                        line2 += " · exit %s" % last["exit_code"]
                elif key == "paused":
                    paused = job.get("paused")
                    line2 = "%s %s" % (
                        paint.glyph("paused", ascii_mode),
                        fmt_til(
                            paused.get("until")
                            if isinstance(paused, dict)
                            else None
                        ),
                    )
                elif not job.get("enabled"):
                    line2 = "—"
                else:
                    line2 = (
                        "stale"
                        if stale
                        else fmt_in(self.next_run_seconds(job))
                    )
                if sla_overdue(job):
                    line2 += " · OVERDUE"
                dim_all = stale
                lines3[0].append(
                    paint.style(
                        pad_to(" " + head, tile_w),
                        "bright" if not dim_all else "dim",
                        bg=color if key == "fail" and not dim_all else None,
                        bold=key == "fail",
                    )
                )
                lines3[1].append(
                    paint.style(
                        pad_to("  " + line2, tile_w),
                        color if not dim_all else "dim",
                    )
                )
                spark_row = "  " + self._spark_span(
                    paint, job, tile_w - 4, None, dim_all
                )
                pad_cells = (
                    tile_w - 2 - min(tile_w - 4, len(job.get("history") or []))
                )
                lines3[2].append(spark_row + " " * max(0, pad_cells))
            for triple in lines3:
                rows.append(cut_to_width(paint.row(" ".join(triple)), cols))
            rows.append(paint.row())
        while len(rows) < lines - 1:
            rows.append(paint.row())
        rows = rows[: lines - 1]
        foot = " %d jobs · %d fail · %d run · %d ok" % (
            len(self.jobs),
            counts.get("fail", 0),
            counts.get("run", 0),
            counts.get("ok", 0),
        )
        if self.any_failing and not self.alarm_ack:
            foot += " · ◔ ALARM (a to ack)"
        right = "esc/w exit · %s " % utc_clock()
        gap = cols - text_width(foot) - text_width(right)
        rows.append(
            cut_to_width(
                paint.row(
                    paint.style(foot, "fg"),
                    paint.style(" " * max(1, gap)),
                    paint.style(right, "dim"),
                ),
                cols,
            )
        )
        return rows

    def render_zen(self, paint: Painter, cols: int, lines: int) -> list[str]:
        """The calm all-clear field: one breathing dot per job, pulsing
        on its real next fire, a terminal read of the web screensaver."""
        rows = [paint.row() for _ in range(lines)]
        # cells already filled, per row.  Measuring the accumulating styled
        # row instead made the field quadratic in the job count, on the one
        # screen the TUI paints unattended for hours.
        used = [text_width(paint.row())] * lines
        now = time.monotonic()
        phase = (now % 4) / 4  # frame-constant; the dots share one breath
        row_span = max(1, lines - 3)
        col_span = max(1, cols - 3)
        for job in self.jobs:
            seed = _zen_seed(str(job.get("name", "")))
            row_idx = 1 + seed[0] % row_span
            col_idx = 1 + seed[1] % col_span
            nxt = self.next_run_seconds(job)
            if nxt is not None and nxt < 30:
                dot, color, dot_w = _ZEN_SOON
            elif phase < 0.5:
                dot, color, dot_w = _ZEN_BREATH_IN
            else:
                dot, color, dot_w = _ZEN_BREATH_OUT
            pad_needed = col_idx - used[row_idx]
            if pad_needed >= 0:
                rows[row_idx] += " " * pad_needed + paint.style(dot, color)
                used[row_idx] = col_idx + dot_w
        label = "all clear · %s" % utc_clock()
        rows[lines - 2] = paint.style(pad_to(label.center(cols), cols), "dim")
        return rows


# ===================================================================
#  the application: rendering, part 2 (overlays + drawers)
# ===================================================================
#: The shared shortcut table (web help overlay), plus terminal extras.
HELP_ROWS = [
    ("⌘K / Ctrl+K", "Command palette"),
    ("/", "Focus filter"),
    ("j / ↓", "Next job"),
    ("k / ↑", "Previous job"),
    ("Enter", "Open selected job"),
    ("r", "Run selected job"),
    ("x", "Cancel selected (running) job"),
    ("p", "Pause or resume selected job"),
    ("c", "Copy selected command"),
    ("g", "Refresh now"),
    ("t", "Cycle theme"),
    ("T", "Light / dark theme"),
    ("i", "Incident timeline"),
    ("w", "Wallboard (TV) mode"),
    ("a", "Acknowledge failure alarm"),
    ("?", "This help"),
    ("Esc", "Close panel / drawer"),
]
HELP_EXTRA_ROWS = [
    ("q", "Quit"),
    ("s / S", "Cycle sort key / direction"),
    ("f", "Cycle status filter"),
    ("m", "Live logs"),
    ("←/→ or Tab", "Switch drawer tab"),
    ("PgUp / PgDn", "Scroll"),
    ("in logs: f/t/w", "Follow · timestamps · wrap"),
    ("in logs: / n N", "Search · next · previous"),
    ("in logs: d", "Save log to a file"),
]


#: the fleet matrix's cell label per run outcome (see render_fleet)
_FLEET_OUTCOME_LABEL = {
    "success": "ok",
    "failure": "fail",
    "cancelled": "cancel",
    "unknown": "lost",
    "skipped": "skip",
}


class AppOverlays(AppRender):
    def render_overlay(
        self, paint: Painter, top: str, cols: int, lines: int
    ) -> list[str]:
        renderer = getattr(self, "render_" + top, None)
        if renderer is None:
            return []
        return cast(list[str], renderer(paint, cols, lines))

    # ---- help --------------------------------------------------------
    def render_help(self, paint: Painter, cols: int, lines: int) -> list[str]:
        width = min(64, cols - 4)
        body = [paint.style("dashboard shortcuts", "dim")]
        for keycap, action in HELP_ROWS:
            body.append(
                paint.style(pad_to(keycap, 16), "accent", bold=True)
                + paint.style(action, "fg")
            )
        body.append(paint.style("", "fg"))
        body.append(paint.style("terminal extras", "dim"))
        for keycap, action in HELP_EXTRA_ROWS:
            body.append(
                paint.style(pad_to(keycap, 16), "pending", bold=True)
                + paint.style(action, "fg")
            )
        visible = max(4, lines - 6)
        self.panel_scroll = max(
            0, min(self.panel_scroll, max(0, len(body) - visible))
        )
        body = body[self.panel_scroll : self.panel_scroll + visible]
        return panel_frame(
            paint, "keyboard shortcuts", body, width, "esc close · j/k scroll"
        )

    # ---- palette -----------------------------------------------------
    def render_palette(
        self, paint: Painter, cols: int, lines: int
    ) -> list[str]:
        width = min(72, cols - 4)
        matches = self.palette_matches()
        self.palette_sel = min(self.palette_sel, max(0, len(matches) - 1))
        query = self.inputs["palette"]
        body = [
            paint.style("⌕ ", "accent", bold=True)
            + paint.style(query + "▌", "bright")
        ]
        visible = max(4, min(lines - 8, 14))
        start = scroll_window(len(matches), visible, self.palette_sel, 0)
        for idx, (icon, label, _action) in enumerate(
            matches[start : start + visible]
        ):
            selected = start + idx == self.palette_sel
            body.append(
                paint.style(
                    " %s %s" % (icon, pad_to(label, width - 8)),
                    "bright" if selected else "fg",
                    bg="sel" if selected else None,
                    bold=selected,
                )
            )
        if not matches:
            body.append(paint.style("  no matching command", "dim"))
        return panel_frame(
            paint,
            "command palette",
            body,
            width,
            "↑/↓ move · enter run · esc close",
        )

    # ---- settings ----------------------------------------------------
    def settings_rows(
        self,
    ) -> list[tuple[str, str, Callable[[], None]]]:
        prefs = self.prefs

        def poll_label() -> str:
            ms = int(prefs["poll_ms"])
            return "paused" if not ms else "%gs" % (ms / 1000)

        def zen_idle_cycle() -> None:
            choices = [30, 60, 90, 120, 300]
            try:
                idx = choices.index(int(prefs["zen_idle_s"]))
            except ValueError:
                idx = -1
            prefs["zen_idle_s"] = choices[(idx + 1) % len(choices)]
            self.save_prefs()

        def flip(key: str) -> Callable[[], None]:
            def action() -> None:
                prefs[key] = not bool(prefs[key])
                self.save_prefs()
                if key in ("wrap", "timestamps"):
                    setattr(self, key, bool(prefs[key]))
                if key == "motion":
                    self._sync_mark_motion()
                self.mark()

            return action

        onoff = lambda k: "on" if prefs[k] else "off"  # noqa: E731
        return [
            ("Theme", "%s" % self.theme.name, self.cycle_theme),
            (
                "Light / dark",
                "paper" if prefs["light"] else "dark",
                self.toggle_light_dark,
            ),
            ("Color vision", str(prefs["cvd"]), self.cycle_cvd),
            ("Refresh interval", poll_label(), self.cycle_poll),
            ("Wrap log lines", onoff("wrap"), flip("wrap")),
            ("Log timestamps", onoff("timestamps"), flip("timestamps")),
            ("Compact density", onoff("compact"), flip("compact")),
            ("Audible cues (bell)", onoff("sound"), flip("sound")),
            ("Zen screensaver", onoff("zen"), flip("zen")),
            ("Zen idle", "%ds" % int(prefs["zen_idle_s"]), zen_idle_cycle),
            ("Startup checks", onoff("boot"), flip("boot")),
            ("ASCII glyphs", onoff("ascii"), flip("ascii")),
            ("Living logo", onoff("motion"), flip("motion")),
        ]

    def render_settings(
        self, paint: Painter, cols: int, lines: int
    ) -> list[str]:
        width = min(56, cols - 4)
        rows = self.settings_rows()
        self.settings_sel = min(self.settings_sel, len(rows) - 1)
        body = []
        for idx, (label, value, _action) in enumerate(rows):
            selected = idx == self.settings_sel
            body.append(
                paint.style(
                    pad_to(" " + label, width - 18),
                    "bright" if selected else "fg",
                    bg="sel" if selected else None,
                    bold=selected,
                )
                + paint.style(
                    pad_to(value, 12),
                    "accent",
                    bg="sel" if selected else None,
                )
            )
        body.append(paint.style("", "fg"))
        body.append(
            paint.style(
                " prefs file: %s" % (self.prefs_file or prefs_path()), "dim"
            )
        )
        return panel_frame(
            paint,
            "settings",
            body,
            width,
            "j/k move · enter change · esc close",
        )

    # ---- token modal -------------------------------------------------
    def render_token(self, paint: Painter, cols: int, lines: int) -> list[str]:
        width = min(56, cols - 4)
        masked = "•" * len(self.inputs["token"])
        body = [
            paint.style(
                "Enter an access token to connect to this server.", "fg"
            ),
            paint.style(
                "(web.authToken; stored only for this session)", "dim"
            ),
            paint.style("", "fg"),
            paint.style("⚿ ", "accent") + paint.style(masked + "▌", "bright"),
        ]
        return panel_frame(
            paint, "access token", body, width, "enter save · esc cancel"
        )

    # ---- pair a device -----------------------------------------------
    def render_pair(self, paint: Painter, cols: int, lines: int) -> list[str]:
        """The page's Pair a device panel: the QR code over its caption.

        The symbol keeps its own black on white on every theme, as the
        page's does. In a short window the caption gives way to the code,
        and a window too small for the code says what it needs.
        """
        title = "pair a device"
        pair = self.pair
        if pair is None:
            body = [paint.style("Building the pairing code…", "dim")]
            return panel_frame(
                paint, title, body, min(64, cols - 4), "esc close"
            )
        # The layout lives in the pair state, so closing the panel drops
        # it with the token-bearing code.
        cached = pair.get("_layout")
        if cached is None or cached[0] != (cols, lines):
            cached = ((cols, lines), pair_layout(pair, cols, lines))
            pair["_layout"] = cached
        width, code, text, footer = cached[1]
        body = [paint.bg + row + paint.bg for row in code]
        body += [paint.style(segment, style) for segment, style in text]
        return panel_frame(paint, title, body, width, footer)

    # ---- incident timeline ------------------------------------------
    def timeline_entries(
        self,
    ) -> list[tuple[str, str | None, str, Any, str, Any]]:
        """(name, finished_at, outcome, exit, reason, duration), newest
        first: every job's most recent finish, like the web overlay."""
        out = []
        for job in self.jobs:
            last = job.get("last_run")
            if not last:
                continue
            outcome = str(last.get("outcome", ""))
            if self.timeline_fail_only and outcome != "failure":
                continue
            out.append(
                (
                    str(job.get("name", "")),
                    last.get("finished_at"),
                    outcome,
                    last.get("exit_code"),
                    str(last.get("fail_reason") or ""),
                    last.get("duration"),
                )
            )
        out.sort(key=lambda e: parse_iso(e[1]) or 0.0, reverse=True)
        return out

    def render_timeline(
        self, paint: Painter, cols: int, lines: int
    ) -> list[str]:
        width = min(90, cols - 4)
        entries = self._timeline_cached()
        ascii_mode = bool(self.prefs["ascii"])
        body = []
        blast = set(self.incident_set)
        visible = max(4, lines - 8)
        self.timeline_sel = min(self.timeline_sel, max(0, len(entries) - 1))
        start = scroll_window(len(entries), visible, self.timeline_sel, 0)
        for idx, entry in enumerate(entries[start : start + visible]):
            name, fin, outcome, exit_code, reason, duration = entry
            selected = start + idx == self.timeline_sel
            key = outcome_key(outcome)
            color = OUTCOME_COLOR[key]
            line = "%s %s %s" % (
                pad_to(fmt_ago(fin), 9),
                paint.glyph(key, ascii_mode),
                pad_to(name, 24),
            )
            detail = ""
            if outcome == "failure":
                detail = "exit %s" % ("?" if exit_code is None else exit_code)
                if reason:
                    detail += " · %s" % reason
            if duration is not None:
                detail += (" · " if detail else "") + fmt_duration(duration)
            if name in blast:
                detail += "  ◉ blast radius"
            body.append(
                paint.style(
                    line, color, bg="sel" if selected else None, bold=selected
                )
                + paint.style(
                    truncate(detail, max(0, width - 42)),
                    "dim",
                    bg="sel" if selected else None,
                )
            )
        if not entries:
            body.append(
                paint.style(
                    "  nothing has finished yet"
                    if not self.timeline_fail_only
                    else "  nothing failing — clear the filter (f)",
                    "dim",
                )
            )
        title = "incident timeline%s" % (
            " — failing only" if self.timeline_fail_only else ""
        )
        return panel_frame(
            paint,
            title,
            body,
            width,
            "j/k move · enter open · f fail-only · m actions · esc close",
        )

    # ---- mitigate console -------------------------------------------
    def render_mitigate(
        self, paint: Painter, cols: int, lines: int
    ) -> list[str]:
        width = min(76, cols - 4)
        body = [
            paint.style(
                " %d job%s selected — %s"
                % (
                    len(self.mitigate_names),
                    "s" if len(self.mitigate_names) != 1 else "",
                    self.mitigate_label,
                ),
                "bright",
                bold=True,
            ),
        ]
        preview = ", ".join(self.mitigate_names[:6])
        if len(self.mitigate_names) > 6:
            preview += ", +%d more" % (len(self.mitigate_names) - 6)
        body.append(paint.style(" " + preview, "dim"))
        body.append(paint.style("", "fg"))
        log_rows = max(3, min(lines - 12, 12))
        for line in self.mitigate_log[-log_rows:]:
            color = (
                "ok"
                if "✓" in line
                else "fail"
                if "✕" in line or "!" in line
                else "fg"
            )
            body.append(paint.style(" " + line, color))
        if self.mitigate_running:
            body.append(paint.style(" … sending requests (a to stop)", "warn"))
        return panel_frame(
            paint,
            "job actions",
            body,
            width,
            "s run all · x cancel all · a stop · y copy summary · esc close",
        )

    # ---- cron sandbox ------------------------------------------------
    def render_sandbox(
        self, paint: Painter, cols: int, lines: int
    ) -> list[str]:
        width = min(64, cols - 4)
        expr = self.inputs["sandbox"]
        body = [
            paint.style("◴ ", "accent") + paint.style(expr + "▌", "bright"),
            paint.style("", "fg"),
        ]
        if expr.strip():
            text = describe_cron(expr.strip())
            valid = not text.startswith("Custom schedule:")
            hashed = False
            try:
                CronTab(expr.strip())
                parses = True
            except (ValueError, KeyError):
                parses = expr.strip().lower() == "@reboot"
                if not parses:
                    # a valid H schedule parses for any NAMED job; the
                    # empty hash key is the engine's own "validate the
                    # fields only" convention (crontab sniffing uses it),
                    # so this tells real H schedules from broken ones
                    try:
                        CronTab(expr.strip(), hash_key="")
                        hashed = True
                    except (ValueError, KeyError):
                        pass
            body.append(
                paint.style(
                    " " + text,
                    "ok" if parses else ("dim" if hashed else "fail"),
                )
            )
            if parses and valid:
                fires = next_fires(expr.strip(), 6)
                if fires:
                    body.append(paint.style("", "fg"))
                    body.append(paint.style(" upcoming runs (UTC):", "dim"))
                    for when in fires:
                        body.append(
                            paint.style(
                                "   %s" % when.strftime("%Y-%m-%d %H:%M:%S"),
                                "fg",
                            )
                        )
            elif hashed:
                body.append(paint.style("", "fg"))
                body.append(
                    paint.style(
                        " H chooses a consistent time based on the job name.",
                        "dim",
                    )
                )
                body.append(
                    paint.style(
                        " Open a job's schedule tab to preview its times.",
                        "dim",
                    )
                )
            elif not parses:
                body.append(
                    paint.style(
                        "  Enter a valid cron expression or a shortcut "
                        "like @daily.",
                        "dim",
                    )
                )
            if parses:
                # advisory lint (never-fires, AND day semantics, uneven
                # steps, skipped months), same rules the daemon logs at
                # config load; the UTC frame matches the preview above.
                findings = lint_schedule(expr.strip(), timezone=datetime.UTC)
                if findings:
                    body.append(paint.style("", "fg"))
                body.extend(finding_rows(findings, paint, width, 4))
        else:
            body.append(
                paint.style(
                    " enter a cron expression, for example: "
                    "*/5 9-17 * * mon-fri",
                    "dim",
                )
            )
        return panel_frame(paint, "schedule preview", body, width, "esc close")

    # ---- DAGs index --------------------------------------------------
    def render_dags(self, paint: Painter, cols: int, lines: int) -> list[str]:
        width = min(76, cols - 4)
        body = []
        self.dags_sel = min(self.dags_sel, max(0, len(self.dags) - 1))
        for idx, dag in enumerate(self.dags):
            selected = idx == self.dags_sel
            name = str(dag.get("name", ""))
            tasks = dag.get("tasks")
            count = (
                len(tasks)
                if isinstance(tasks, (list, dict))
                else dag.get("taskCount", "?")
            )
            sched = str(dag.get("schedule", "") or "manual")
            latest = dag.get("latestRun") or {}
            lstate = str(latest.get("state", ""))
            body.append(
                paint.style(
                    pad_to(" ⧉ %s" % name, 28),
                    "bright" if selected else "fg",
                    bg="sel" if selected else None,
                    bold=selected,
                )
                + paint.style(
                    pad_to("%s tasks" % count, 12),
                    "dim",
                    bg="sel" if selected else None,
                )
                + paint.style(
                    pad_to(lstate, 11),
                    self._dag_state_color(lstate) if lstate else "dim",
                    bg="sel" if selected else None,
                )
                + paint.style(
                    truncate(sched, max(0, width - 56)),
                    "dim",
                    bg="sel" if selected else None,
                )
            )
            warnings = fleet_warnings(dag)
            if warnings:
                # the first host, and how many more the drawer lists
                more = len(warnings) - 1
                note = warnings[0] + (" (+%d more)" % more if more else "")
                body.append(
                    paint.style(
                        "   ⚠ " + truncate(note, max(0, width - 7)), "warn"
                    )
                )
        if not self.dags:
            body.append(paint.style("  no workflows configured", "dim"))
        return panel_frame(
            paint,
            "workflows",
            body,
            width,
            "enter open · t run now · r reload · esc close",
        )

    # ---- durable-state inspector ------------------------------------
    def render_state(self, paint: Painter, cols: int, lines: int) -> list[str]:
        width = min(80, cols - 4)
        data = self.state_data or {}
        body = []
        tabs = ["view", "documents", "records"]
        tab_spans = []
        for tab in tabs:
            active = tab == self.state_tab
            tab_spans.append(
                paint.style(
                    " %s " % tab,
                    "bright" if active else "dim",
                    bg="sel" if active else None,
                    bold=active,
                )
            )
        body.append("".join(tab_spans))
        body.append(paint.style("", "fg"))
        if not data.get("enabled"):
            body.append(
                paint.style(
                    " Saved state is not configured (missing state: section).",
                    "dim",
                )
            )
            return panel_frame(
                paint, "state inspector", body, width, "esc close"
            )
        if self.state_tab == "view":
            body.extend(self._render_state_view(paint, data, width))
        else:
            body.extend(self._render_state_listing(paint, width, lines))
        return panel_frame(
            paint,
            "state inspector",
            body,
            width,
            "←/→ tabs · j/k move · enter inspect · r refresh · esc close",
        )

    def _render_state_view(
        self, paint: Painter, data: dict[str, Any], width: int
    ) -> list[str]:
        body = []
        for key in ("view", "stats"):
            section = data.get(key)
            if isinstance(section, dict):
                for name, value in list(section.items())[:12]:
                    body.append(
                        paint.style(pad_to(" %s" % name, 30), "dim")
                        + paint.style(
                            truncate(
                                json.dumps(value, default=str), width - 36
                            ),
                            "fg",
                        )
                    )
        node = data.get("node")
        if isinstance(node, dict):
            retries = node.get("retries") or []
            slots = node.get("slots") or []
            body.append(
                paint.style(
                    " armed retries: %d · held slots: %d"
                    % (len(retries), len(slots)),
                    "fg",
                )
            )
        docs = data.get("documents")
        if isinstance(docs, dict):
            body.append(
                paint.style(
                    " document namespaces: %d (documents tab)" % len(docs),
                    "dim",
                )
            )
        records = data.get("records")
        if isinstance(records, dict):
            body.append(
                paint.style(
                    " record streams: %d (records tab)" % len(records), "dim"
                )
            )
        return body

    def _render_state_listing(
        self, paint: Painter, width: int, lines: int
    ) -> list[str]:
        body = []
        names = (
            self._state_namespaces()
            if self.state_tab == "documents"
            else self._state_streams()
        )
        self.state_sel = min(self.state_sel, max(0, len(names) - 1))
        visible = max(3, min(8, lines - 16))
        start = scroll_window(len(names), visible, self.state_sel, 0)
        for idx, name in enumerate(names[start : start + visible]):
            selected = start + idx == self.state_sel
            body.append(
                paint.style(
                    pad_to(" %s" % name, width - 6),
                    "bright" if selected else "fg",
                    bg="sel" if selected else None,
                    bold=selected,
                )
            )
        if not names:
            body.append(paint.style("  nothing here yet", "dim"))
        detail = self.state_detail or {}
        items = detail.get("documents") or detail.get("records") or []
        if items:
            body.append(paint.style("", "fg"))
            for item in items[: max(3, lines - 18)]:
                body.append(
                    paint.style(
                        " "
                        + truncate(json.dumps(item, default=str), width - 8),
                        "dim",
                    )
                )
        return body

    # ---- cluster panel ----------------------------------------------
    def render_cluster(
        self, paint: Painter, cols: int, lines: int
    ) -> list[str]:
        width = min(84, cols - 4)
        data = self.cluster or {}
        body = []
        if not data.get("enabled"):
            body.append(
                paint.style(" no cluster configured (single node)", "dim")
            )
            return panel_frame(paint, "cluster", body, width, "esc close")
        node_stats = data.get("node_stats") or {}
        role = (
            "leader"
            if data.get("is_leader")
            else "follower (leader: %s)" % data["leader"]
            if data.get("quorate") and data.get("leader")
            else "follower"
            if data.get("quorate")
            else "no quorum"
        )
        line = " %s · %s · %s" % (
            data.get("node_name", "?"),
            data.get("backend", "gossip"),
            role,
        )
        if node_stats:
            line += " · this node %s cpu / %s mem" % (
                fmt_percent(node_stats.get("cpu_percent")),
                fmt_percent(node_stats.get("mem_percent")),
            )
        body.append(paint.style(line, "bright", bold=True))
        alert = cluster_alert(data)
        if alert and alert.get("bad"):
            body.append(
                paint.style(" ☢ %s" % alert["reason"], "fail", bold=True)
            )
        body.append(paint.style("", "fg"))
        peers = data.get("peers") or []
        if peers:
            for peer in peers[: max(3, lines - 14)]:
                if not isinstance(peer, dict):
                    continue
                name = str(
                    peer.get("node_name")
                    or peer.get("name")
                    or peer.get("host")
                    or "?"
                )
                status = str(peer.get("status", "?"))
                agreed = peer.get("agree")
                if agreed is None:
                    agreed = peer.get("agreed")
                mark = "✓" if agreed else "✕" if agreed is not None else "·"
                color = (
                    "ok" if agreed else "fail" if agreed is not None else "dim"
                )
                extra = ""
                stats = peer.get("node_stats") or {}
                if stats:
                    extra = " · %s cpu %s mem" % (
                        fmt_percent(stats.get("cpu_percent")),
                        fmt_percent(stats.get("mem_percent")),
                    )
                owns = peer.get("owns")
                if owns is not None:
                    extra += " · owns %s" % owns
                body.append(
                    paint.style(
                        " %s %s %s%s"
                        % (mark, pad_to(name, 22), pad_to(status, 12), extra),
                        color,
                    )
                )
        lease = data.get("lease")
        if isinstance(lease, dict) and lease:
            body.append(paint.style("", "fg"))
            labels = [
                ("holder", "held by"),
                ("expiry", "expires"),
                ("fence", "fence"),
                ("electionName", "election"),
                ("identity", "node identity"),
                ("path", "store path"),
            ]
            for key, label in labels:
                if lease.get(key) is None:
                    continue
                value = str(lease[key])
                if key == "expiry":
                    secs = (parse_iso(value) or 0) - time.time()
                    value = "%s · %s" % (
                        fmt_in(secs) if secs > 0 else "expired",
                        value.replace("T", " ")[:19],
                    )
                ok_mark = (
                    key == "holder"
                    and lease.get("holder") is not None
                    and lease.get("holder") == lease.get("identity")
                )
                body.append(
                    paint.style(pad_to(" %s" % label, 16), "dim")
                    + paint.style(
                        truncate(value, width - 22), "ok" if ok_mark else "fg"
                    )
                )
        return panel_frame(
            paint, "cluster", body, width, "j/k scroll · esc close"
        )

    # ---- fleet matrix ------------------------------------------------
    def _fleet_matrix(
        self, data: dict[str, Any]
    ) -> tuple[list[dict[str, Any]], int, int, int, list[str]]:
        """``(nodes, job count, failing count, running cells, row names)``
        of the fleet payload under the current filter.

        One walk of the node x job matrix answers every question the
        header and the filter ask of it, once per payload rather than
        per frame: ``_refresh_json`` swaps the payload wholesale, and
        the slot pins the object it was built from.
        """
        fail_only = self.fleet_fail_only
        cached = self._fleet_memo
        if cached is not None and cached[0] is data and cached[1] == fail_only:
            return cached[2]
        nodes = [n for n in data.get("nodes", []) if isinstance(n, dict)]
        names: set[str] = set()
        failed: set[str] = set()
        running_cells = 0
        for node in nodes:
            for job_name, cell in (node.get("jobs") or {}).items():
                names.add(job_name)
                if not cell:
                    continue
                if cell.get("running"):
                    running_cells += 1
                elif (cell.get("last") or {}).get("outcome") == "failure":
                    failed.add(job_name)
        rows = sorted(failed) if fail_only else sorted(names)
        result = (nodes, len(names), len(failed), running_cells, rows)
        self._fleet_memo = (data, fail_only, result)
        return result

    def render_fleet(self, paint: Painter, cols: int, lines: int) -> list[str]:
        # no fixed cap: a 9-node matrix needs the room, and the per-node
        # cell width below already shrinks to fit what the terminal gives
        width = cols - 4
        data = self.fleet or {}
        body = []
        if not data.get("enabled"):
            body.append(
                paint.style(
                    " Configure cluster peer communication to see runs "
                    "from other nodes.",
                    "dim",
                )
            )
            return panel_frame(paint, "fleet", body, width, "esc close")
        nodes, job_count, fail_count, running_cells, rows = self._fleet_matrix(
            data
        )
        summary = " %d nodes · %d jobs · %d running" % (
            len(nodes),
            job_count,
            running_cells,
        )
        if fail_count:
            summary += " · %d failing" % fail_count
        if self.fleet_fail_only:
            summary += " · FAILING ONLY (f)"
        body.append(paint.style(summary, "bright", bold=True))
        cell_w = max(10, min(16, (width - 26) // max(1, len(nodes))))
        header = pad_to(" job", 24)
        for node in nodes:
            label = str(node.get("node_name") or node.get("host") or "?")
            if node.get("self"):
                label += "*"
            header += pad_to(truncate(label, cell_w - 1), cell_w)
        body.append(paint.style(header, "dim", bold=True))
        ascii_mode = bool(self.prefs["ascii"])
        visible = max(3, lines - 12)
        self.panel_scroll = max(
            0, min(self.panel_scroll, max(0, len(rows) - visible))
        )
        for job_name in rows[self.panel_scroll : self.panel_scroll + visible]:
            spans = [
                paint.style(pad_to(" " + truncate(job_name, 22), 24), "fg")
            ]
            for node in nodes:
                jobs_map = node.get("jobs")
                cell = (jobs_map or {}).get(job_name)
                if jobs_map is None:
                    text, color = "·", "dim"
                elif cell is None:
                    text, color = "—", "dim"
                elif cell.get("running"):
                    text, color = (
                        paint.glyph("run", ascii_mode) + " run",
                        "run",
                    )
                elif cell.get("last"):
                    outcome = str((cell["last"] or {}).get("outcome", ""))
                    key = outcome_key(outcome)
                    label = _FLEET_OUTCOME_LABEL.get(outcome, outcome[:6])
                    text = "%s %s %s" % (
                        paint.glyph(key, ascii_mode),
                        label,
                        ago_short((cell["last"] or {}).get("finished_at")),
                    )
                    color = OUTCOME_COLOR[key]
                elif cell.get("enabled") is False:
                    text, color = (
                        paint.glyph("disabled", ascii_mode) + " off",
                        "off",
                    )
                else:
                    text, color = paint.glyph("pending", ascii_mode), "dim"
                spans.append(
                    paint.style(
                        pad_to(truncate(text, cell_w - 1), cell_w), color
                    )
                )
            # uncut: panel_frame cuts every body row to width - 4 itself
            body.append("".join(spans))
        if not rows:
            body.append(
                paint.style(
                    "  nothing failing — clear the filter (f)"
                    if self.fleet_fail_only and job_count
                    else "  no jobs advertised yet",
                    "dim",
                )
            )
        return panel_frame(
            paint,
            "fleet — every node's runs",
            body,
            width,
            "f failing-only · j/k scroll · r refresh · esc close",
        )

    # ---- activity heatmap -------------------------------------------
    def _heat_runs(self, name: str) -> list[tuple[float, str]]:
        """``(finish epoch, outcome key)`` for one heatmap row, cached.

        The punchcard refetches at most once a minute (``_load_heat``) but
        repaints at least once a second, and the parse of a run's
        ``finished_at`` is a string replace, a datetime build and a
        ``.timestamp()`` per run per frame.  The cache is keyed on the run
        list object ``_load_heat`` swaps in, so it is exactly as large as
        the payload it mirrors and cannot outlive it.

        The clamp to :data:`HEAT_RANK`'s vocabulary lives here rather than
        at the two bare subscripts that read the key (``render_heat``'s
        precedence compare and its ``OUTCOME_COLOR`` lookup): this parse
        runs once per payload, that loop once per run per row per frame.
        A key neither map knows can only turn up when someone grows
        :data:`OUTCOME_KEY` an arm and misses a downstream map, and in the
        loop that miss is a ``KeyError`` every frame; one cell in the wrong
        shade is the cheaper failure, so an unheard-of key lands in
        "unknown", which every downstream map already carries.  The clamp
        is a fallback, not the guard: a parity test (tests/test_tui.py)
        fails the build the moment HEAT_RANK drifts from what
        ``outcome_key`` can return, so nobody has to find the drift by
        spotting a grey cell.
        """
        runs = self.heat_data.get(name) or []
        cached = self._heat_parsed.get(name)
        if cached is not None and cached[0] is runs:
            return cached[1]
        if len(self._heat_parsed) > len(self.heat_data):
            # names only ever arrive in heat_data, but a wholesale replace
            # (a fresh app state, a test fixture) can orphan entries
            self._heat_parsed = {
                key: value
                for key, value in self._heat_parsed.items()
                if key in self.heat_data
            }
        parsed: list[tuple[float, str]] = []
        for run in runs:
            epoch = parse_iso(run.get("finished_at"))
            if epoch is not None:
                key = outcome_key(str(run.get("outcome", "")))
                parsed.append((epoch, key if key in HEAT_RANK else "unknown"))
        self._heat_parsed[name] = (runs, parsed)
        return parsed

    def render_heat(self, paint: Painter, cols: int, lines: int) -> list[str]:
        width = min(96, cols - 4)
        buckets = 24
        body = [
            paint.style(
                " last %d hours, one cell per hour — worst outcome, shaded "
                "by volume" % buckets,
                "dim",
            )
        ]
        now = time.time()
        shades = " ░▒▓█"
        names = sorted(self.heat_data.keys())
        visible = max(3, lines - 10)
        self.panel_scroll = max(
            0, min(self.panel_scroll, max(0, len(names) - visible))
        )
        for name in names[self.panel_scroll : self.panel_scroll + visible]:
            cells: list[tuple[int, str]] = [
                (0, "skipped") for _ in range(buckets)
            ]
            for epoch, key in self._heat_runs(name):
                age_h = (now - epoch) / 3600
                if age_h >= buckets:
                    continue
                # a future-dated finish (remote daemon clock skew) counts
                # as age zero; a negative age would index past ``cells``
                idx = buckets - 1 - int(max(0.0, age_h))
                count, worst = cells[idx]
                if HEAT_RANK[key] >= HEAT_RANK[worst]:
                    worst = key
                cells[idx] = (count + 1, worst)
            spans = [paint.style(pad_to(" " + truncate(name, 22), 24), "fg")]
            for text, worst in colour_runs(
                [
                    (shades[min(len(shades) - 1, count)], worst)
                    for count, worst in cells
                ]
            ):
                spans.append(paint.style(text, OUTCOME_COLOR[worst]))
            body.append("".join(spans))
        if not names:
            body.append(paint.style("  gathering run history…", "dim"))
        return panel_frame(
            paint,
            "activity heatmap",
            body,
            width,
            "j/k scroll · r refresh · esc close",
        )

    # ---- schedule pressure ------------------------------------------
    def render_press(self, paint: Painter, cols: int, lines: int) -> list[str]:
        """Forward-looking fleet collision view (web pressure card port):
        the next 24h of fires by minute of hour, the hour by minute grid,
        duplicate schedule groups, and the least-loaded slot."""
        width = min(96, cols - 4)
        data = self.pressure
        if not data:
            return panel_frame(
                paint,
                "schedule load",
                [paint.style("  loading upcoming scheduled runs…", "dim")],
                width,
                "r refresh · esc close",
            )
        # The rows are a pure function of the three payload objects and
        # the width: the payloads are swapped wholesale by
        # _recompute_pressure (on its 60 s gate), so identity comparison
        # is exact and one build serves every frame in between.  The
        # cache holds the compared references, so a recycled object id
        # can never validate a stale entry; retheme clears it (the rows
        # carry theme ink).
        sug = self.press_suggest
        dups = self.press_dups
        cached = self._press_body
        if (
            cached is not None
            and cached[0] is data
            and cached[1] is sug
            and cached[2] is dups
            and cached[3] == width
        ):
            body = cached[4]
        else:
            body = self._press_rows(paint, data, sug, dups, width)
            self._press_body = (data, sug, dups, width, body)
        visible = max(6, lines - 6)
        self.panel_scroll = max(
            0, min(self.panel_scroll, max(0, len(body) - visible))
        )
        body = body[self.panel_scroll : self.panel_scroll + visible]
        return panel_frame(
            paint,
            "schedule load",
            body,
            width,
            "j/k scroll · r refresh · esc close",
        )

    def _press_rows(
        self,
        paint: Painter,
        data: dict[str, Any],
        sug: dict[str, Any] | None,
        dups: list[dict[str, Any]],
        width: int,
    ) -> list[str]:
        """Every row of the pressure panel body, unscrolled."""
        body: list[str] = []
        busiest = data["busiest_minute"]
        body.append(
            paint.style(
                " next %dh: %d scheduled runs from %d schedules"
                % (
                    data["hours"],
                    data["total_fires"],
                    data["jobs"],
                ),
                "dim",
            )
        )
        body.append(
            paint.style(
                " busiest :%02d (%d jobs) · unused minutes of the hour: %d/60"
                % (
                    busiest["minute"],
                    busiest["jobs"],
                    len(data["empty_minutes"]),
                ),
                "dim",
            )
        )
        fires = data["by_minute_fires"]
        peak = max(fires) if any(fires) else 1
        spans = [paint.style(" by min ", "dim")]
        for value in fires:
            if not value:
                spans.append(paint.style(" ", "fg"))
                continue
            idx = max(
                1,
                min(
                    len(_SPARK_BARS) - 1,
                    int(value / peak * (len(_SPARK_BARS) - 1) + 0.5),
                ),
            )
            hot = value >= max(2, peak * 0.7)
            spans.append(
                paint.style(_SPARK_BARS[idx], "fail" if hot else "run")
            )
        body.append("".join(spans))
        axis = [" "] * 60
        for minute in range(0, 60, 10):
            for offset, char in enumerate(":%02d" % minute):
                axis[minute + offset] = char
        body.append(paint.style(" " * 8 + "".join(axis), "dim"))
        if sug:
            body.append(
                paint.style(" suggest ", "dim")
                + paint.style(sug["hourly"]["expression"], "accent", bold=True)
                + paint.style(" (hourly) · ", "dim")
                + paint.style(sug["daily"]["expression"], "accent", bold=True)
                + paint.style(" (daily) · or ", "dim")
                + paint.style("H * * * *", "accent", bold=True)
                + paint.style(" to spread jobs by name", "dim")
            )
        if dups:
            body.append(paint.style("", "fg"))
            body.append(
                paint.style(
                    " duplicate schedules (%d group%s, same run "
                    "times)" % (len(dups), "" if len(dups) == 1 else "s"),
                    "dim",
                )
            )
            for group in dups[:4]:
                names = ", ".join(group["jobs"][:5])
                if len(group["jobs"]) > 5:
                    names += ", +%d more" % (len(group["jobs"]) - 5)
                body.append(
                    paint.style(
                        pad_to(" %s" % truncate(group["expression"], 18), 20),
                        "pending",
                        bold=True,
                    )
                    + paint.style("×%-3d " % group["count"], "bright")
                    + paint.style(truncate(names, width - 28), "fg")
                )
        body.append(paint.style("", "fg"))
        body.append(
            paint.style(
                " scheduled runs by hour and minute (%s)" % data["timezone"],
                "dim",
            )
        )
        grid = data["grid"]
        grid_max = max((c for row in grid for c in row), default=0) or 1
        shades = " ░▒▓█"
        for hour in range(24):
            spans = [paint.style(" %02d " % hour, "dim")]
            for count in grid[hour]:
                if not count:
                    spans.append(paint.style("·", "off"))
                    continue
                shade = shades[max(1, min(4, 1 + int(3 * count / grid_max)))]
                hot = count >= max(5, grid_max * 0.7)
                spans.append(paint.style(shade, "fail" if hot else "run"))
            body.append("".join(spans))
        return body

    # ---- week calendar ----------------------------------------------
    def render_week(self, paint: Painter, cols: int, lines: int) -> list[str]:
        """The web week calendar, terminal-shaped: a 7-day by 24-hour
        shaded fire grid, a chronological agenda of the calendar-worthy
        fires, and the background-hum summary of jobs too frequent to
        chart.  All labels UTC, the TUI's frame everywhere else."""
        width = min(96, cols - 4)
        data = self.week
        if not data:
            return panel_frame(
                paint,
                "week calendar (UTC)",
                [paint.style("  enumerating the week…", "dim")],
                width,
                "r refresh · esc close",
            )
        # The rows depend on the payload (swapped wholesale by
        # _recompute_week, so identity comparison is exact), the width and
        # the clock, which enters only through the today label and the
        # past-dimming of agenda rows; both are minute-granular in
        # display, so one build serves every frame of a minute.  The cache
        # holds the compared payload reference (a recycled object id can
        # never validate a stale entry) and retheme clears it.
        now = datetime.datetime.now(datetime.UTC)
        minute = now.replace(second=0, microsecond=0)
        cached = self._week_body
        if (
            cached is not None
            and cached[0] is data
            and cached[1] == width
            and cached[2] == minute
        ):
            body = cached[3]
        else:
            body = self._week_rows(paint, data, width, now)
            self._week_body = (data, width, minute, body)
        visible = max(6, lines - 6)
        self.panel_scroll = max(
            0, min(self.panel_scroll, max(0, len(body) - visible))
        )
        body = body[self.panel_scroll : self.panel_scroll + visible]
        return panel_frame(
            paint,
            "week calendar (UTC)",
            body,
            width,
            "j/k scroll · r refresh · esc close",
        )

    def _week_rows(
        self,
        paint: Painter,
        data: dict[str, Any],
        width: int,
        now: datetime.datetime,
    ) -> list[str]:
        """Every row of the week-calendar body, unscrolled."""
        body: list[str] = []
        items = data["items"]
        frequent = data["frequent"]
        start = data["start"]
        body.append(
            paint.style(
                " next 7 days: %d scheduled runs from %d schedules"
                % (len(items), data["schedules"])
                + (
                    " · %d frequent jobs summarized below" % len(frequent)
                    if frequent
                    else ""
                ),
                "dim",
            )
        )
        # day x hour grid, shaded like the pressure grid
        grid = data["grid"]
        grid_max = max((c for row in grid for c in row), default=0) or 1
        shades = " ░▒▓█"
        axis = [paint.style(" " * 13, "dim")]
        for hour in range(0, 24, 3):
            axis.append(paint.style("%02d " % hour, "dim"))
        body.append("".join(axis))
        today = now.date()
        for day in range(7):
            date = (start + datetime.timedelta(days=day)).date()
            label = "today" if date == today else date.strftime("%a")
            spans = [
                paint.style(
                    " %-5s %s " % (label, date.strftime("%m-%d")),
                    "accent" if date == today else "dim",
                )
            ]
            for hour in range(24):
                count = grid[day][hour]
                if not count:
                    spans.append(paint.style("·", "off"))
                    continue
                shade = shades[max(1, min(4, 1 + int(3 * count / grid_max)))]
                spans.append(paint.style(shade, "run"))
            body.append("".join(spans))
        if items:
            body.append("")
            body.append(paint.style(" upcoming runs (UTC)", "dim"))
            for when, name in items:
                past = when < now
                body.append(
                    paint.style(
                        "  %s  " % when.strftime("%a %m-%d %H:%M"),
                        "dim" if past else "accent",
                    )
                    + paint.style(
                        truncate(name, width - 24),
                        "off" if past else "fg",
                    )
                )
        elif not frequent:
            body.append("")
            body.append(
                paint.style("  no runs scheduled in the next 7 days", "dim")
            )
        if frequent:
            body.append("")
            body.append(
                paint.style(" background hum (too frequent to chart):", "dim")
            )
            for name, count, capped in frequent:
                body.append(
                    paint.style("  %s" % truncate(name, width - 16), "fg")
                    + paint.style(
                        "  x%d%s" % (count, "+" if capped else ""), "dim"
                    )
                )
        return body

    # ---- next-fire radar --------------------------------------------
    def render_radar(self, paint: Painter, cols: int, lines: int) -> list[str]:
        width = min(56, cols - 4)
        items = []
        for job in self.jobs:
            if not job.get("enabled") or job.get("running"):
                continue
            nxt = self.next_run_seconds(job)
            if nxt is None or nxt < 0:
                continue
            items.append((nxt, str(job.get("name", ""))))
        # ten rows are painted and the track below needs no order at all,
        # so the tail of a big fleet is never sorted
        body = [paint.style(" %d upcoming" % len(items), "dim")]
        for nxt, name in heapq.nsmallest(10, items):
            body.append(
                paint.style(
                    pad_to(" " + fmt_countdown(nxt), 10), "accent", bold=True
                )
                + paint.style(truncate(name, width - 16), "fg")
            )
        if not items:
            body.append(paint.style("  no upcoming runs to show", "dim"))
        # a 10-minute track with a mark per fire, like the web timeline
        track = [" "] * (width - 8)
        for nxt, _name in items:
            if nxt <= 600:
                pos = int((nxt / 600) * (len(track) - 1))
                track[pos] = "◆"
        body.append(paint.style("", "fg"))
        body.append(paint.style(" now" + "".join(track)[3:], "dim"))
        return panel_frame(paint, "upcoming runs", body, width, "esc close")

    # ---- node resources ---------------------------------------------
    def render_node(self, paint: Painter, cols: int, lines: int) -> list[str]:
        width = min(64, cols - 4)
        node = self.node or {}
        body = [
            paint.style(
                " node: %s" % node.get("node_name", "?"), "bright", bold=True
            )
        ]
        resources = node.get("resources")
        if isinstance(resources, dict):
            for key, value in resources.items():
                if isinstance(value, (int, float)):
                    if "percent" in key:
                        text = fmt_percent(float(value))
                    elif "bytes" in key or key.startswith("rss"):
                        text = fmt_bytes(value)
                    else:
                        text = "%s" % value
                else:
                    text = str(value)
                body.append(
                    paint.style(pad_to(" %s" % key, 26), "dim")
                    + paint.style(text, "fg")
                )
        else:
            body.append(paint.style(" resource sampling unavailable", "dim"))
        history = self.node_history or {}
        points = history.get("points") or []
        if points:
            tail = points[-(width - 10) :]
            cpu_bar = "".join(
                _SPARK_BARS[
                    min(
                        len(_SPARK_BARS) - 1,
                        int((p[1] / 100) * (len(_SPARK_BARS) - 1)),
                    )
                ]
                for p in tail
                if isinstance(p, (list, tuple)) and len(p) >= 3
            )
            body.append(paint.style("", "fg"))
            body.append(
                paint.style(" cpu  ", "dim") + paint.style(cpu_bar, "run")
            )
            mem_bar = "".join(
                _SPARK_BARS[
                    min(
                        len(_SPARK_BARS) - 1,
                        int((p[2] / 100) * (len(_SPARK_BARS) - 1)),
                    )
                ]
                for p in tail
                if isinstance(p, (list, tuple)) and len(p) >= 3
            )
            body.append(
                paint.style(" mem  ", "dim") + paint.style(mem_bar, "accent")
            )
        return panel_frame(paint, "node resources", body, width, "esc close")


# ===================================================================
#  the application: rendering, part 3 (the drawers + multi-tail)
# ===================================================================
class AppDrawers(AppOverlays):
    def _compose_drawer(
        self,
        paint: Painter,
        base: list[str],
        cols: int,
        lines: int,
        which: str,
    ) -> list[str]:
        """Splice a right-hand drawer over the dimmed base screen, like
        the web page's aside.

        ``base`` arrives already cut to the left gutter: :meth:`paint`
        passes :func:`drawer_widths`' gutter to ``render_base`` for the
        table and lays the wallboard out for the gutter itself, so the
        rows are walked once per frame.
        """
        drawer_w, left_w = drawer_widths(cols)
        panel = (
            self.render_drawer_panel(paint, drawer_w, lines)
            if which == "drawer"
            else self.render_dag_panel(paint, drawer_w, lines)
        )
        rows = []
        border = paint.style("│", "accent")
        blank = cut_to_width(paint.row(), left_w - 1)
        for idx in range(lines):
            left = base[idx] if idx < len(base) else blank
            row = panel[idx] if idx < len(panel) else ""
            rows.append(
                left + border + cut_to_width(paint.row(row), drawer_w - 1)
            )
        return self._compose_toasts(paint, rows, cols, lines)

    def _tabs_row(self, paint: Painter, tabs: list[str], active: str) -> str:
        spans = []
        for tab in tabs:
            is_active = tab == active
            spans.append(
                paint.style(
                    " %s " % tab,
                    "bright" if is_active else "dim",
                    bg="sel" if is_active else None,
                    bold=is_active,
                )
            )
        return " " + "".join(spans) + paint.style("  ←/→ switch", "dim")

    def _input_rows(
        self, paint: Painter, name: str, declared: Any, width: int, lines: int
    ) -> list[str]:
        """Input row ``name`` and the lines under it: why its last commit
        failed, or else the ``declared`` parameters."""
        label = INPUT_ROW_LABELS[name]
        room = max(1, width - 4)
        rows = [
            " "
            + paint.style(label, "dim")
            + paint.style(
                input_tail(self.inputs[name], max(1, room - len(label))) + "▌",
                "bright",
            )
        ]
        refusal = self.refusal
        if refusal is not None and refusal[0] == name:
            # wrapped, and cut past a quarter of the panel's height
            held = wrap_cells(refusal[2], room)
            limit = max(1, lines // 4)
            if len(held) > limit:
                held[limit - 1 :] = [
                    truncate(" ".join(held[limit - 1 :]), room)
                ]
            rows += [" " + paint.style(line, refusal[1]) for line in held]
        elif declared:
            rows.append(
                " " + paint.style(truncate(param_hint(declared), room), "dim")
            )
        return rows

    # ---- the job drawer ---------------------------------------------
    def render_drawer_panel(
        self, paint: Painter, width: int, lines: int
    ) -> list[str]:
        job = self.by_name.get(self.drawer_job or "") or {}
        key, label = health(job) if job else ("unknown", "?")
        color = HEALTH_COLOR[key]
        ascii_mode = bool(self.prefs["ascii"])
        rows = [
            " "
            + paint.style(
                "%s %s"
                % (paint.glyph(key, ascii_mode), self.drawer_job or "?"),
                color,
                bold=True,
            )
            + paint.style("  %s" % label, "dim")
            + paint.style("   r run · x cancel · esc close", "dim"),
        ]
        paused = job.get("paused")
        if paused:
            bits = [
                "paused %s"
                % fmt_til(
                    paused.get("until") if isinstance(paused, dict) else None
                )
            ]
            if isinstance(paused, dict):
                # note/by are free-form operator text straight off the API
                if paused.get("note"):
                    bits.append(oneline(paused["note"]))
                if paused.get("by"):
                    bits.append("by %s" % oneline(paused["by"]))
            rows.append(
                " "
                + paint.style(
                    "%s %s"
                    % (paint.glyph("paused", ascii_mode), " · ".join(bits)),
                    "warn",
                )
            )
        if self.focus == "jobparams":
            rows += self._input_rows(
                paint, "jobparams", job.get("params"), width, lines
            )
        rows += [
            self._tabs_row(paint, self.DRAWER_TABS, self.drawer_tab),
            paint.hline(width - 2),
        ]
        body_lines = lines - len(rows) - 1
        if self.drawer_tab == "logs":
            rows.extend(self._drawer_logs(paint, width, body_lines))
        elif self.drawer_tab == "history":
            rows.extend(self._drawer_history(paint, width, body_lines))
        elif self.drawer_tab == "resources":
            rows.extend(self._drawer_resources(paint, width, body_lines))
        else:
            rows.extend(self._drawer_schedule(paint, width, body_lines))
        return rows

    def _drawer_logs(
        self, paint: Painter, width: int, body_lines: int
    ) -> list[str]:
        tail = self.log_tail
        rows: list[str] = []
        search = self.inputs["logsearch"]
        status_bits = []
        if tail is not None:
            status_bits.append("follow %s" % ("on" if tail.follow else "off"))
        if search:
            self._log_search_recompute()
            status_bits.append(
                "%d match%s"
                % (
                    len(self.log_matches),
                    "es" if len(self.log_matches) != 1 else "",
                )
            )
        head = " ⌕ " + (
            search + "▌"
            if self.focus == "logsearch"
            else (search or "/ to search")
        )
        rows.append(
            paint.style(head, "bright" if self.focus == "logsearch" else "dim")
            + paint.style("   " + " · ".join(status_bits), "dim")
        )
        available = body_lines - len(rows)
        if tail is None:
            rows.append(paint.style("  no stream", "dim"))
            return rows
        needle = search.strip().lower()
        timestamps = self.timestamps
        wrap = self.wrap
        content_width = width - 4 - (9 if timestamps else 0)
        # per-frame constants the rows share: the two stream markers (with
        # the row's leading space already on), and the attribute lookups
        # render() needs, resolved once per frame. The memo is only ever
        # cleared or trimmed in place, so its bound get stays current.
        style = paint.style
        ansi_line = self._ansi_line
        ansi_get = self._ansi_cache.get
        mark_err = " " + style("▏", "fail")
        mark_out = " " + style("▏", "border")

        def render(stream: str, line: str, when: float) -> list[str]:
            if stream == "meta":  # inline end-of-run separator
                return [style("  ── %s ──" % line, "dim")]
            hit = ansi_get(line)
            text, plain = hit if hit is not None else ansi_line(line)
            prefix = ""
            if timestamps:
                stamp = datetime.datetime.fromtimestamp(when)
                prefix = style(stamp.strftime("%H:%M:%S "), "dim")
            marker = mark_err if stream == "stderr" else mark_out
            if needle and needle in plain.lower():
                text = style(plain, "bright", bg="sel")
            if wrap and text_width(plain) > content_width:
                chunks: list[str] = []
                start = 0
                while start < len(plain):
                    chunk = plain[start : start + content_width]
                    chunks.append(marker + prefix + style(chunk, "fg"))
                    start += content_width
                return chunks
            return [marker + prefix + text]

        suffix: list[str] = []
        if tail.error:
            suffix.append(paint.style("  ⚠ %s" % tail.error, "fail"))
        elif tail.ended == "no-output":
            # the job has no running instance and no recorded run
            suffix.append(paint.style("  ── no run recorded yet ──", "dim"))
        if wrap:
            rows.extend(
                self._wrapped_window(
                    tail, suffix, render, content_width, available
                )
            )
        else:
            # unwrapped, every buffered entry paints exactly one row:
            # clamp the scroll from counts alone and build only the
            # visible slice instead of transforming the whole buffer
            lines = tail.lines
            n = len(lines)
            total = n + len(suffix)
            max_scroll = max(0, total - available)
            self.log_scroll = min(self.log_scroll, max_scroll)
            end = total - self.log_scroll
            for idx in range(max(0, end - available), end):
                if idx < n:
                    rows.extend(render(*lines[idx]))
                else:
                    rows.append(suffix[idx - n])
        if not tail.lines and tail.ended is None and not tail.error:
            rows.append(paint.style("  waiting for output…", "dim"))
        return rows

    def _wrap_rows(
        self, entry: tuple[str, str, float], content_width: int
    ) -> int:
        """Screen rows one buffered entry occupies with wrap on.

        Memoised per line for one content width, like :meth:`_ansi_line`
        and for the same reason: :meth:`_wrap_starts` asks it of every
        entry the buffer gains, and it is a pure function of the line.
        """
        stream, line, _when = entry
        if stream == "meta":
            return 1
        if content_width != self._wrap_width:
            self._wrap_width = content_width
            self._wrap_rows_cache = {}
        cache = self._wrap_rows_cache
        rows = cache.get(line)
        if rows is None:
            plain = self._ansi_line(line)[1]
            rows = (
                1
                if text_width(plain) <= content_width
                # ceil: the chunker cuts on characters, not on cells
                else -(-len(plain) // content_width)
            )
            if len(cache) >= self.ANSI_CACHE_MAX:
                cache.clear()
            cache[line] = rows
        return rows

    def _wrap_starts(
        self, tail: "LogTail", content_width: int
    ) -> tuple[list[int], int]:
        """``(start row of every buffered entry, the row after the last)``
        with wrap on, carried from the previous frame.

        Each entry's row count is a pure function of its line, and the
        buffer has one writer (:meth:`LogTail._run`) that only appends,
        trims the head, or replaces the list, so a frame tallies only
        what the buffer gained: appends extend the list, a head trim
        (``LogTail.dropped`` moved) drops as many leading entries, and
        anything else (a replaced list, a shorter one, a pane of another
        width, a last entry that is not the one tallied) starts over.
        Rows are numbered from the first tally, trimmed rows included,
        so a trim never renumbers the survivors: the first entry's start
        is the base the window math subtracts.
        """
        lines = tail.lines
        dropped = tail.dropped
        cached = self._wrap_tally
        starts: list[int] = []
        nxt = 0
        if (
            cached is not None
            and cached[0] is lines
            and cached[1] <= dropped
            and cached[2] == content_width
        ):
            starts, nxt = cached[3], cached[4]
            del starts[: dropped - cached[1]]
            known = len(starts)
            if known > len(lines) or (
                known and lines[known - 1] is not cached[5]
            ):
                starts, nxt = [], 0
        known = len(starts)
        if known < len(lines):
            wrap_rows = self._wrap_rows
            append = starts.append
            for entry in itertools.islice(lines, known, None):
                append(nxt)
                nxt += wrap_rows(entry, content_width)
        self._wrap_tally = (
            lines,
            dropped,
            content_width,
            starts,
            nxt,
            lines[-1] if lines else None,
        )
        return starts, nxt

    def _wrapped_window(
        self,
        tail: "LogTail",
        suffix: list[str],
        render: Callable[[str, str, float], list[str]],
        content_width: int,
        available: int,
    ) -> list[str]:
        """The visible rows of a wrapped log buffer.

        A wrapped entry spans an unknown number of rows, so this branch
        cannot clamp its scroll from entry counts the way the unwrapped
        one does.  It clamps from per-entry ROW starts instead (the
        carried tally of :meth:`_wrap_starts`), finds the entry holding
        the window's first row by bisection, and styles only the entries
        the window touches.
        """
        starts, nxt = self._wrap_starts(tail, content_width)
        lines = tail.lines
        base = starts[0] if starts else nxt
        body_rows = nxt - base
        total = body_rows + len(suffix)
        max_scroll = max(0, total - available)
        self.log_scroll = min(self.log_scroll, max_scroll)
        end = total - self.log_scroll
        begin = max(0, end - available)
        window: list[str] = []
        first_row = min(begin, body_rows)
        if begin < body_rows:
            # the entry holding row `begin`, then every later one that
            # starts before `end`
            idx = bisect.bisect_right(starts, begin + base) - 1
            first_row = starts[idx] - base
            count = len(starts)
            while idx < count and starts[idx] - base < end:
                window.extend(render(*lines[idx]))
                idx += 1
        visible = window[begin - first_row : end - first_row]
        if end > body_rows:
            visible.extend(suffix[max(0, begin - body_rows) : end - body_rows])
        return visible

    def _drawer_history(
        self, paint: Painter, width: int, body_lines: int
    ) -> list[str]:
        data = self.drawer_runs
        if data is None:
            return [paint.style("  loading run history…", "dim")]
        # the stats block and every run row are a pure function of the
        # payload (swapped wholesale by _load_drawer_runs), the width and
        # the glyph set: built once, sliced per frame.  The slot pins the
        # payload, so a recycled id cannot validate a stale entry; the
        # rows carry theme ink, so _retheme() clears it.
        ascii_mode = bool(self.prefs["ascii"])
        cached = self._history_body
        if (
            cached is not None
            and cached[0] is data
            and cached[1] == width
            and cached[2] == ascii_mode
        ):
            head, run_rows = cached[3], cached[4]
        else:
            head, run_rows = self._history_rows(paint, data, width, ascii_mode)
            self._history_body = (data, width, ascii_mode, head, run_rows)
        rows = list(head)
        available = body_lines - len(rows)
        self.panel_scroll = max(
            0, min(self.panel_scroll, max(0, len(run_rows) - available))
        )
        rows.extend(
            run_rows[self.panel_scroll : self.panel_scroll + available]
        )
        if not run_rows:
            rows.append(paint.style("  no run history yet", "dim"))
        return rows

    def _history_rows(
        self,
        paint: Painter,
        data: dict[str, Any],
        width: int,
        ascii_mode: bool,
    ) -> tuple[list[str], list[str]]:
        """``(stats rows, one row per run, newest first)`` of the
        history tab."""
        rows: list[str] = []
        stats = data.get("stats") or {}
        rate = stats.get("success_rate")
        rows.append(
            " "
            + paint.style(
                "%d runs" % (stats.get("total") or 0), "bright", bold=True
            )
            + paint.style(
                "  %s ok · %s fail · %s cancelled · %s unknown"
                % (
                    stats.get("success", 0),
                    stats.get("failure", 0),
                    stats.get("cancelled", 0),
                    stats.get("unknown", 0),
                ),
                "dim",
            )
        )
        rows.append(
            " "
            + paint.style(
                "success %s"
                % ("—" if rate is None else "%d%%" % round(rate * 100)),
                "ok" if (rate or 0) >= 0.9 else "warn",
            )
            + paint.style(
                "  avg %s · min %s · max %s"
                % (
                    fmt_duration(stats.get("avg_duration")),
                    fmt_duration(stats.get("min_duration")),
                    fmt_duration(stats.get("max_duration")),
                ),
                "dim",
            )
        )
        if stats.get("avg_cpu_seconds") is not None:
            rows.append(
                paint.style(
                    "  cpu avg %.1fs · peak rss %s"
                    % (
                        stats.get("avg_cpu_seconds") or 0,
                        fmt_bytes(stats.get("max_rss_bytes")),
                    ),
                    "dim",
                )
            )
        rows.append(paint.hline(width - 2))
        runs = list(reversed(data.get("runs") or []))
        durations = [
            r.get("duration") for r in runs if r.get("duration") is not None
        ]
        top = max(durations) if durations else 0
        bar_w = 12
        # the first cap marker takes the bar's slot, which every drawer
        # width shows; a second goes before the free-form reason, which
        # the width cut trims first.  A marker longer than the bar widens
        # the slot on every row and narrows the detail to match.
        run_mark_lists = [run_marks(run) for run in runs]
        slot_w = max(
            [bar_w + 1]
            + [len(marks[0]) + 1 for marks in run_mark_lists if marks]
        )
        run_rows: list[str] = []
        for run, marks in zip(runs, run_mark_lists, strict=True):
            outcome = str(run.get("outcome", ""))
            key = outcome_key(outcome)
            color = OUTCOME_COLOR[key]
            dur = run.get("duration")
            bar = ""
            if dur is not None and top:
                filled = max(1, int((dur / top) * bar_w))
                bar = "▪" * filled
            # a skipped slot never started, so it shows its due time
            started = run.get("started_at") or run.get("finished_at")
            stamp = ""
            t = parse_iso(started)
            if t is not None:
                stamp = datetime.datetime.fromtimestamp(t).strftime(
                    "%m-%d %H:%M:%S"
                )
            slot = (
                paint.style(
                    pad_to(marks[0], slot_w), LIMIT_MARK_COLOR[marks[0]]
                )
                if marks
                else paint.style(pad_to(bar, slot_w), color)
            )
            detail = ""
            reason = None
            if outcome == "failure":
                exit_code = run.get("exit_code")
                detail = " exit %s" % ("?" if exit_code is None else exit_code)
                reason = run.get("fail_reason")
            elif outcome == "skipped":
                detail = " skipped"
                reason = run.get("skip_reason")
            for mark in marks[1:]:
                detail += " · %s" % mark
            if reason:
                detail += " · %s" % reason
            resources = run.get("resources") or {}
            if resources.get("cpu_total_seconds") is not None:
                detail += " · %.1fs cpu" % resources["cpu_total_seconds"]
            if run.get("triggeredBy"):
                # the label of the token whose manual start chose values
                detail += " · by %s" % oneline(run["triggeredBy"])
            run_rows.append(
                " "
                + paint.style(paint.glyph(key, ascii_mode), color)
                + paint.style(" %s " % stamp, "fg")
                + paint.style(pad_to(fmt_duration(dur), 8), "dim")
                + slot
                + paint.style(
                    truncate(detail, max(0, width - 31 - slot_w)), "dim"
                )
            )
        return rows, run_rows

    def _drawer_resources(
        self, paint: Painter, width: int, body_lines: int
    ) -> list[str]:
        data = self.drawer_res
        if data is None:
            return [paint.style("  loading resource data…", "dim")]
        # the caps and live lines, the column header and every run's rows
        # are a pure function of the payload (swapped wholesale by
        # _load_drawer_resources) and the width: built once, scrolled per
        # frame, cleared by _retheme() like _history_body
        cached = self._res_body
        if cached is not None and cached[0] is data and cached[1] == width:
            head, entries = cached[2], cached[3]
        else:
            head, entries = self._resource_rows(paint, data, width)
            self._res_body = (data, width, head, entries)
        return list(head) + self._scrolled_entries(
            entries, body_lines - len(head)
        )

    def _scrolled_entries(
        self, entries: list[list[str]], available: int
    ) -> list[str]:
        """The rows of ``entries`` from entry ``panel_scroll`` on that fit
        in ``available`` rows.  An entry shows whole or not at all; only a
        first entry taller than ``available`` shows cut.  The scroll stops
        once the last entry shows."""
        # the first entry of the longest tail that fits whole
        tail = len(entries)
        used = 0
        while tail and used + len(entries[tail - 1]) <= available:
            tail -= 1
            used += len(entries[tail])
        self.panel_scroll = max(
            0, min(self.panel_scroll, tail, len(entries) - 1)
        )
        rows: list[str] = []
        for entry in entries[self.panel_scroll :]:
            if len(rows) + len(entry) > available:
                if not rows:
                    rows.extend(entry[: max(0, available)])
                break
            rows.extend(entry)
        return rows

    def _resource_rows(
        self, paint: Painter, data: dict[str, Any], width: int
    ) -> tuple[list[str], list[list[str]]]:
        """``(head rows, one entry of rows per run, newest first)`` of
        the resources tab."""
        rows: list[str] = []
        caps = caps_text(data.get("limits"))
        if caps:
            rows.append(
                " "
                + paint.style("caps  ", "dim")
                + paint.style(truncate(caps, max(0, width - 9)), "accent")
            )
        runs = list(reversed(data.get("runs") or []))
        if not data.get("monitored"):
            return self._unmonitored_rows(paint, rows, runs, width)
        live = data.get("live") or []
        if live:
            rows.append(self._live_row(paint, live))
        # a run's limits sit in the limits column when they fit there
        # whole, else on their own row under the run, 20 cells wider
        cells = [
            limit_cells(run["limits"])
            if isinstance(run.get("limits"), dict)
            else None
            for run in runs
        ]
        column = any(
            c is not None and cells_width(c) <= width - 40 for c in cells
        )
        rows.append(
            paint.style(
                pad_to(" started", 18)
                + pad_to("cpu", 10)
                + (
                    pad_to("peak rss", 10) + "limits" if column else "peak rss"
                ),
                "dim",
                bold=True,
            )
        )
        entries: list[list[str]] = []
        for run, run_cells in zip(runs, cells, strict=True):
            usage = run.get("resources") or run
            cpu = usage.get("cpu_total_seconds")
            rss = fmt_bytes(usage.get("max_rss_bytes"))
            row = paint.style(
                pad_to(" " + short_stamp(run.get("started_at")), 18), "fg"
            ) + paint.style(
                pad_to("—" if cpu is None else "%.1fs" % cpu, 10), "dim"
            )
            if run_cells is None:
                entries.append([row + paint.style(rss, "dim")])
            elif cells_width(run_cells) <= width - 40:
                entries.append(
                    [
                        row
                        + paint.style(pad_to(rss, 10), "dim")
                        + paint_cells(paint, run_cells, width - 40)
                    ]
                )
            else:
                entries.append(
                    [
                        row + paint.style(rss, "dim"),
                        " " * 18 + paint_cells(paint, run_cells, width - 20),
                    ]
                )
        return rows, entries

    def _live_row(self, paint: Painter, live: Any) -> str:
        """The resources tab's live line, from the newest instance."""
        snap = live[-1] if isinstance(live, list) else {}
        # the daemon nests the reading under "current"; a flat entry reads
        # as is
        current = snap.get("current", snap) if isinstance(snap, dict) else {}
        if not isinstance(current, dict):
            current = {}
        return " " + paint.style(
            "live: %s cpu · %s rss"
            % (
                fmt_percent(current.get("cpu_percent")),
                fmt_bytes(current.get("rss_bytes")),
            ),
            "run",
            bold=True,
        )

    def _unmonitored_rows(
        self, paint: Painter, rows: list[str], runs: list[Any], width: int
    ) -> tuple[list[str], list[list[str]]]:
        """The resources tab of an unmonitored job: the hint, then each
        run's limits record."""
        rows.append(
            paint.style("  this job has no resource monitoring", "dim")
        )
        rows.append(
            paint.style("  (set monitorResources: true on the job)", "dim")
        )
        capped = [run for run in runs if isinstance(run.get("limits"), dict)]
        if not capped:
            return rows, []
        rows.append(paint.style("", "fg"))
        rows.append(
            paint.style(pad_to(" started", 18) + "limits", "dim", bold=True)
        )
        return rows, [
            [
                paint.style(
                    pad_to(" " + short_stamp(run.get("started_at")), 18), "fg"
                )
                + paint_cells(paint, limit_cells(run["limits"]), width - 20)
            ]
            for run in capped
        ]

    def _drawer_schedule(
        self, paint: Painter, width: int, body_lines: int
    ) -> list[str]:
        job = self.by_name.get(self.drawer_job or "") or {}
        schedule = str(job.get("schedule", ""))
        resolved = str(job.get("schedule_resolved") or "").strip()
        name = str(job.get("name", "")) or None
        # an H schedule: analyze the daemon's resolved spelling when the
        # payload carries it; hashing locally with the job's name is the
        # identical fallback (same salt) against an older daemon
        text = resolved or schedule
        frame, zone = _job_frame(job)
        tz, described, fires = self._schedule_facts(
            text, name, frame, zone or LOCAL_ZONE
        )
        rows = [
            " " + paint.style(schedule, "accent", bold=True),
            " " + paint.style(described, "bright"),
        ]
        if resolved and resolved != schedule:
            rows.append(" " + paint.style("resolves to %s" % resolved, "dim"))
        rows.append(paint.style("", "fg"))
        rows.append(paint.style(" time zone: %s" % frame, "dim"))
        if fires:
            rows.append(paint.style("", "fg"))
            rows.append(paint.style(" next runs:", "dim"))
            for when in fires:
                rows.append(
                    " "
                    + paint.style(when.strftime("%Y-%m-%d %H:%M:%S %Z"), "fg")
                )
        elif schedule.strip().lower() == "@reboot":
            rows.append(
                paint.style(" runs once, when cronstable starts", "dim")
            )
        # the daemon computed the findings at config load in the job's own
        # frame; render those when the payload ships them (an empty list
        # means "linted clean"), and lint locally with the same rules only
        # against an older daemon whose /jobs lacks the key.
        shipped = job.get("schedule_findings")
        if isinstance(shipped, list):
            findings = [
                Finding(
                    str(f.get("code", "")),
                    str(f.get("level", "note")),
                    str(f.get("message", "")),
                )
                for f in shipped
                if isinstance(f, dict)
            ]
        else:
            # the daemon lints a local-clock job in the host clock; mirror it
            findings = lint_schedule(text, timezone=tz, hash_key=name)
        if findings:
            rows.append(paint.style("", "fg"))
        rows.extend(finding_rows(findings, paint, width, 3))
        sched_in = self.next_run_seconds(job)
        if sched_in is not None:
            rows.append(paint.style("", "fg"))
            rows.append(
                " "
                + paint.style(
                    "server reports: next run %s" % fmt_in(sched_in), "ok"
                )
            )
        return rows

    def _schedule_facts(
        self,
        text: str,
        name: str | None,
        frame: str,
        tz: datetime.tzinfo,
    ) -> tuple[datetime.tzinfo, str, list[datetime.datetime]]:
        """``(zone, prose, upcoming fires)`` for the schedule tab, parsed
        once per ``(text, name, frame)`` rather than per paint.

        ``frame`` is the reference-frame label :func:`_job_frame` pairs
        with ``tz``, the zone the fires are walked in (LOCAL_ZONE for the
        host clock, the scheduler's own frame).  The prose is a pure
        function of the inputs.  The fire list is the engine's first
        eight occurrences
        strictly after the moment it was built, so it is exact until its
        first entry is due; it is rebuilt from the held parse then.  Both
        clocks are read for "due" (the instant, and the zone's civil time
        the engine compares in) so a fold hour cannot hold the list late.
        """
        cached = self._sched_facts
        if (
            cached is not None
            and cached[0] == text
            and cached[1] == name
            and cached[2] == frame
        ):
            tab, tz, described, fires = cached[3:]
            if fires and (
                time.time() >= fires[0].timestamp()
                or datetime.datetime.now(tz) >= fires[0]
            ):
                fires = next_fires(text, 8, tz, hash_key=name, tab=tab)
                self._sched_facts = cached[:6] + (fires,)
            return tz, described, fires
        # the parse next_fires would make; describe_cron takes it as its
        # engine verdict and next_fires enumerates from it
        try:
            tab = CronTab(text.strip(), hash_key=name)
        except (ValueError, KeyError):
            tab = None
        described = describe_cron(text, hash_key=name, tab=tab)
        fires = next_fires(text, 8, tz, hash_key=name, tab=tab)
        self._sched_facts = (text, name, frame, tab, tz, described, fires)
        return tz, described, fires

    # ---- the DAG drawer ---------------------------------------------
    def render_dag_panel(
        self, paint: Painter, width: int, lines: int
    ) -> list[str]:
        dag = next(
            (d for d in self.dags if str(d.get("name", "")) == self.dag_name),
            {},
        )
        rows = [
            " "
            + paint.style("⧉ %s" % (self.dag_name or "?"), "accent", bold=True)
            + paint.style("  t run now · b backfill · esc close", "dim"),
            self._tabs_row(paint, self.DAG_TABS, self.dag_tab),
            paint.hline(width - 2),
        ]
        if self.focus in ("backfill", "params"):
            rows[2:2] = self._input_rows(
                paint, self.focus, dag.get("params"), width, lines
            )
        # under the title: each live host below the run engine level the
        # workflow needs, wrapped and cut past a quarter of the height
        held = [
            line
            for text in fleet_warnings(dag)
            for line in wrap_cells("⚠ " + text, max(1, width - 4))
        ]
        limit = max(1, lines // 4)
        if len(held) > limit:
            held[limit - 1 :] = [
                truncate(" ".join(held[limit - 1 :]), max(1, width - 4))
            ]
        rows[1:1] = [" " + paint.style(line, "warn") for line in held]
        body_lines = lines - len(rows) - 1
        if self.dag_tab == "runs":
            rows.extend(self._dag_runs_tab(paint, width, body_lines))
        elif self.dag_tab == "graph":
            rows.extend(self._dag_graph_tab(paint, dag, width, body_lines))
        elif self.dag_tab == "tasks":
            rows.extend(self._dag_tasks_tab(paint, width, body_lines))
        elif self.dag_tab == "xcom":
            rows.extend(self._dag_xcom_tab(paint, width, body_lines))
        else:
            rows.extend(self._dag_logs_tab(paint, width, body_lines))
        return rows

    def _dag_runs_tab(
        self, paint: Painter, width: int, body_lines: int
    ) -> list[str]:
        rows: list[str] = []
        self.dag_sel = min(self.dag_sel, max(0, len(self.dag_runs) - 1))
        start = scroll_window(len(self.dag_runs), body_lines, self.dag_sel, 0)
        for idx, run in enumerate(self.dag_runs[start : start + body_lines]):
            selected = start + idx == self.dag_sel
            run_key = str(run.get("runKey") or run.get("run_key") or "?")
            state = str(run.get("state", "?"))
            when = (
                run.get("started_at")
                or run.get("createdAt")
                or run.get("created_at")
            )
            rows.append(
                paint.style(
                    pad_to(" " + truncate(run_key, 28), 30),
                    "bright" if selected else "fg",
                    bg="sel" if selected else None,
                    bold=selected,
                )
                + paint.style(
                    pad_to(state, 12),
                    self._dag_state_color(state),
                    bg="sel" if selected else None,
                )
                + paint.style(
                    fmt_ago_any(when),
                    "dim",
                    bg="sel" if selected else None,
                )
            )
        if not self.dag_runs:
            rows.append(paint.style("  no runs yet — t to trigger one", "dim"))
        return rows

    def _dag_graph_layout(self, tasks: Any) -> list[_DagGraphLayer]:
        """Cache each layer's depth, sorted task keys, and dependencies."""
        cached = self._dag_graph_memo
        if cached is not None and cached[0] is tasks:
            return cached[1]
        if isinstance(tasks, dict):
            task_list = [
                dict(v, key=k) if isinstance(v, dict) else {"key": k}
                for k, v in tasks.items()
            ]
        elif isinstance(tasks, list):
            task_list = [t for t in tasks if isinstance(t, dict)]
        else:
            task_list = []
        # config entries name a task "id" (see dags_payload); run docs
        # key their tasks dict by the same string
        by_key = {
            str(t.get("id") or t.get("key") or t.get("name", "")): t
            for t in task_list
        }
        dependencies: dict[str, list[str]] = {}
        for key, task in by_key.items():
            deps = task.get("dependsOn") or task.get("depends_on") or []
            if isinstance(deps, str):
                deps = [deps]
            dependencies[key] = [str(dep) for dep in deps]

        # Enter and finish tasks on an explicit stack. Active ancestors
        # break malformed cycles at depth zero; missing dependencies also
        # have depth zero. Traversal visits each task and edge a constant
        # number of times.
        depth_cache: dict[str, int] = {}
        active: set[str] = set()
        for root in by_key:
            if root in depth_cache:
                continue
            stack = [(root, False)]
            while stack:
                key, expanded = stack.pop()
                if key in depth_cache:
                    continue
                deps = dependencies.get(key, [])
                if expanded:
                    depth_cache[key] = max(
                        (depth_cache.get(dep, 0) + 1 for dep in deps),
                        default=0,
                    )
                    active.remove(key)
                elif key not in active:
                    active.add(key)
                    stack.append((key, True))
                    stack.extend(
                        (dep, False)
                        for dep in reversed(deps)
                        if dep not in active and dep not in depth_cache
                    )

        layers: dict[int, list[str]] = {}
        for key in by_key:
            layers.setdefault(depth_cache[key], []).append(key)
        layout: list[_DagGraphLayer] = []
        for level in sorted(layers):
            names = sorted(layers[level])
            # A wide root layer can skip all its empty edge lists on paint.
            incoming = []
            for name in names:
                when = by_key[name].get("when")
                if when:
                    when = when_text(when)
                if not dependencies[name] and not when:
                    continue
                rule = str(by_key[name].get("triggerRule") or "")
                note = "" if rule == "all_success" else rule
                if when:
                    note += (" · " if note else "") + "when " + when
                incoming.append((name, dependencies[name], note))
            layout.append((level, names, incoming))
        self._dag_graph_memo = (tasks, layout)
        return layout

    def _dag_graph_tab(
        self,
        paint: Painter,
        dag: dict[str, Any],
        width: int,
        body_lines: int,
    ) -> list[str]:
        """Render the task graph within the visible rows and columns."""
        content_width = width - 4
        if body_lines <= 0 or content_width <= 0:
            return []
        layout = self._dag_graph_layout(dag.get("tasks"))
        if not layout:
            return [paint.style("  no task metadata", "dim")]

        run_tasks = (self.dag_run or {}).get("tasks")
        if isinstance(run_tasks, list):
            cached = self._dag_graph_run_memo
            if cached is None or cached[0] is not run_tasks:
                cached = (
                    run_tasks,
                    {
                        str(task.get("key", "")): task
                        for task in run_tasks
                        if isinstance(task, dict)
                    },
                )
                self._dag_graph_run_memo = cached
            run_lookup = cached[1]
        else:
            self._dag_graph_run_memo = None
            run_lookup = run_tasks if isinstance(run_tasks, dict) else {}

        rows: list[str] = []
        ascii_mode = bool(self.prefs["ascii"])
        arrow = "->" if ascii_mode else "─▶"
        for level, names, incoming in layout:
            if len(rows) >= body_lines:
                break
            label = " %d " % level
            used = len(label)
            spans = [paint.style(label, "dim")]
            for name in names:
                if used >= content_width:
                    break
                task = run_lookup.get(name)
                state = (
                    str(task.get("state", ""))
                    if isinstance(task, dict)
                    else ""
                )
                color = self._dag_state_color(state) if state else "fg"
                label = "[%s%s]" % (name, (" " + state) if state else "")
                spans.append(paint.style(label, color, bold=bool(state)))
                spans.append(paint.style(" ", "fg"))
                used += text_width(label) + 1
            rows.append(cut_to_width("".join(spans), content_width))
            for name, deps, note in incoming:
                # the task's first edge carries its trigger rule and its
                # `when:` comparisons; a root task has no edge, so its
                # comparisons get a row of their own
                note = " · " + note if note else ""
                if not deps:
                    if len(rows) >= body_lines:
                        return rows
                    rows.append(
                        cut_to_width(
                            paint.style("     " + name + note, "dim"),
                            content_width,
                        )
                    )
                    continue
                for dep in deps:
                    if len(rows) >= body_lines:
                        return rows
                    rows.append(
                        cut_to_width(
                            paint.style(
                                "     %s %s %s%s" % (dep, arrow, name, note),
                                "dim",
                            ),
                            content_width,
                        )
                    )
                    note = ""
        return rows

    def _dag_tasks_tab(
        self, paint: Painter, width: int, body_lines: int
    ) -> list[str]:
        tasks = self.dag_run_tasks()
        rows: list[str] = []
        if not self.dag_run_key:
            rows.append(
                paint.style(
                    "  select a run in the Runs tab and press Enter", "dim"
                )
            )
            return rows
        head = " run %s" % self.dag_run_key
        stored = (self.dag_run or {}).get("params")
        if isinstance(stored, dict) and stored:
            # the values the run stores, which its tasks read
            head += " · " + "  ".join(
                "%s=%s" % (name, run_params.env_text(value))
                for name, value in stored.items()
            )
        rows.append(paint.style(truncate(head, max(1, width - 2)), "dim"))
        self.dag_sel = min(self.dag_sel, max(0, len(tasks) - 1))
        start = scroll_window(len(tasks), body_lines - 1, self.dag_sel, 0)
        for idx, task in enumerate(tasks[start : start + body_lines - 1]):
            selected = start + idx == self.dag_sel
            key = str(task.get("key", "?"))
            state = str(task.get("state", "?"))
            # a parked approval gate reports state "running" with an
            # awaitingApproval flag riding along (see the dagrun docs)
            awaiting = bool(task.get("awaitingApproval")) or (
                state.lower() == "awaiting"
            )
            if awaiting:
                state = "awaiting"
            attempts = task.get("attempts") or task.get("attempt")
            extra = ""
            if attempts:
                extra += " · try %s" % attempts
            skip_why = skip_reason_text(task.get("skipReason"))
            if skip_why:
                extra += " · " + skip_why
            if awaiting:
                extra += "  ► a approve · R reject"
            rows.append(
                paint.style(
                    pad_to(" " + truncate(key, 26), 28),
                    "bright" if selected else "fg",
                    bg="sel" if selected else None,
                    bold=selected,
                )
                + paint.style(
                    pad_to(state, 11),
                    self._dag_state_color(state),
                    bg="sel" if selected else None,
                )
                + paint.style(
                    truncate(extra, max(0, width - 44)),
                    "dim",
                    bg="sel" if selected else None,
                )
            )
        if not tasks:
            rows.append(paint.style("  loading run detail…", "dim"))
        return rows

    def _dag_xcom_tab(
        self, paint: Painter, width: int, body_lines: int
    ) -> list[str]:
        data = self.dag_xcom
        if not self.dag_run_key:
            return [
                paint.style(
                    "  select a run in the Runs tab and press Enter", "dim"
                )
            ]
        if data is None:
            return [paint.style("  loading task outputs…", "dim")]
        entries = data.get("xcom") if isinstance(data, dict) else None
        if entries is None and isinstance(data, dict):
            entries = {
                k: v
                for k, v in data.items()
                if k not in ("dag", "runKey", "run_key")
            }
        rows: list[str] = []
        if isinstance(entries, dict) and entries:
            for key, value in list(entries.items())[:body_lines]:
                rows.append(
                    paint.style(pad_to(" %s" % key, 24), "accent")
                    + paint.style(
                        truncate(
                            json.dumps(value, default=str), max(0, width - 30)
                        ),
                        "fg",
                    )
                )
        else:
            rows.append(paint.style("  no task outputs", "dim"))
        return rows

    def _dag_logs_tab(
        self, paint: Painter, width: int, body_lines: int
    ) -> list[str]:
        tail = self.dag_task_tail
        if tail is None:
            return [
                paint.style(
                    "  to read logs, select a task in the Tasks tab "
                    "and press Enter",
                    "dim",
                )
            ]
        rows = [paint.style(" task: %s" % tail.label, "dim")]
        suffix: list[str] = []
        if tail.error:
            suffix.append(paint.style("  ⚠ %s" % tail.error, "fail"))
        elif tail.ended == "no-output":
            suffix.append(paint.style("  ── no output ──", "dim"))
        available = body_lines - 1
        # no wrapping here, so one buffered entry is one row: clamp the
        # scroll from counts and transform only the visible slice
        lines = tail.lines
        n = len(lines)
        total = n + len(suffix)
        max_scroll = max(0, total - available)
        self.panel_scroll = min(self.panel_scroll, max_scroll)
        end = total - self.panel_scroll
        # the two stream markers (leading space included) are per-frame
        # constants, not per-row
        mark_err = " " + paint.style("▏", "fail")
        mark_out = " " + paint.style("▏", "border")
        for idx in range(max(0, end - available), end):
            if idx >= n:
                rows.append(suffix[idx - n])
                continue
            stream, line, _when = lines[idx]
            if stream == "meta":
                rows.append(paint.style("  ── end of log ──", "dim"))
                continue
            marker = mark_err if stream == "stderr" else mark_out
            rows.append(marker + self._ansi_line(line)[0])
        return rows

    # ---- multi-tail console -----------------------------------------
    def render_tail(self, paint: Painter, cols: int, lines: int) -> list[str]:
        width = min(cols - 4, 110)
        identity = ["run", "ok", "pending", "warn"]
        head_spans = []
        for idx, tail in enumerate(self.tails):
            selected = idx == self.tail_sel
            head_spans.append(
                paint.style(
                    " %s " % tail.label,
                    identity[idx % len(identity)],
                    bg="sel" if selected else None,
                    bold=selected,
                )
            )
        if not self.tails:
            head_spans.append(paint.style(" empty — a to add a job ", "dim"))
        body = ["".join(head_spans)]
        if self.focus == "tailadd":
            body.append(
                paint.style(" add: ", "dim")
                + paint.style(self.inputs["tailadd"] + "▌", "bright")
            )
        available = max(3, lines - 10)
        total = sum(len(tail.lines) for tail in self.tails)
        max_scroll = max(0, total - available)
        self.panel_scroll = min(self.panel_scroll, max_scroll)
        # the painted window is the last (available + panel_scroll) rows
        # of the merged stream, and each tail's buffer is already time
        # ordered, so merging only that many entries per tail yields the
        # exact same window: an entry in the last K of the union is
        # necessarily within the last K of its own tail.  Sorting stays
        # stable across the trim (tuples are built in the same order),
        # so ties on the timestamp render identically too.
        window = available + self.panel_scroll
        merged: list[tuple[float, int, str, str]] = []
        for idx, tail in enumerate(self.tails):
            for stream, line, when in tail.lines[-window:]:
                if stream == "meta":
                    line = "── %s ──" % line
                merged.append((when, idx, stream, line))
        merged.sort(key=lambda item: item[0])
        # a tail's label prefix is the same on every one of its rows:
        # styled once per tail per frame and picked by tail index below
        prefixes = [
            paint.style(
                pad_to(tail.label, 14) + "▏", identity[idx % len(identity)]
            )
            for idx, tail in enumerate(self.tails)
        ]
        timestamps = self.timestamps
        end = len(merged) - self.panel_scroll
        for when, idx, stream, line in merged[max(0, end - available) : end]:
            prefix = prefixes[idx]
            stamp = ""
            if timestamps:
                stamp = paint.style(
                    datetime.datetime.fromtimestamp(when).strftime(
                        "%H:%M:%S "
                    ),
                    "dim",
                )
            if stream == "meta":
                body.append(" " + prefix + stamp + paint.style(line, "dim"))
            else:
                body.append(" " + prefix + stamp + self._ansi_line(line)[0])
        if self.tails and not merged:
            body.append(paint.style("  waiting for output…", "dim"))
        return panel_frame(
            paint,
            "live logs (%d/%d)" % (len(self.tails), TAIL_MAX),
            body,
            width,
            "a add · x remove · j/k pick · t timestamps · w wrap · "
            "pgup/pgdn scroll · esc close",
        )


# ===================================================================
#  the application: boot self-test + concrete class
# ===================================================================
class TuiApp(AppDrawers):
    """The concrete application class the CLI (and the tests) drive."""

    async def _boot_sequence(self) -> None:
        """The BIOS-style power-on self-test, with real probes behind
        each line.  Any key skips; runs at most every 12 hours (like the
        web page's boot POST) unless forced with --boot."""
        self.booting = True
        paint = Painter(self.theme)
        self.boot_rows = []
        skip = asyncio.get_running_loop().create_task(self.keys.get())

        async def type_line(text: str, style: str = "fg") -> bool:
            """Type one line; True when the user skipped."""
            for idx in range(0, len(text) + 1, 3):
                self.boot_rows = self.boot_rows[:-1] + [
                    paint.style(text[:idx] + "▌", style)
                ]
                self.paint()
                if skip.done():
                    return True
                await asyncio.sleep(0.012)
            self.boot_rows[-1] = paint.style(text, style)
            self.paint()
            return skip.done()

        def push() -> None:
            self.boot_rows.append("")

        try:
            push()
            if await type_line(
                " CRONSTABLE TUI — POWER-ON SELF-TEST", "accent"
            ):
                return
            push()
            push()
            start = time.monotonic()
            ok = True
            version = ""
            try:
                version = (
                    await _race_skip(self.api.get_text("/version"), skip, "")
                ).strip()
            except Unauthorized:
                version = "locked (token needed)"
            except Exception:  # noqa: BLE001 - reported on the line
                ok = False
            latency = (time.monotonic() - start) * 1000
            if await type_line(
                " link ........ %s"
                % (
                    "OK %s (%dms)" % (self.api.url, latency)
                    if ok
                    else "FAIL %s unreachable" % self.api.url
                ),
                "ok" if ok else "fail",
            ):
                return
            push()
            if await type_line(
                " firmware .... %s" % (version or "unknown"),
                "fg",
            ):
                return
            jobs: list[dict[str, Any]] = []
            with contextlib.suppress(Exception):
                data = await _race_skip(self.api.get_json("/jobs"), skip, None)
                if isinstance(data, list):
                    jobs = data
            job_set = ""
            with contextlib.suppress(Exception):
                job_set = (
                    await _race_skip(
                        self.api.get_text("/job-set-id"), skip, ""
                    )
                ).strip()[:12]
            push()
            if await type_line(
                " job set ..... %d job%s%s"
                % (
                    len(jobs),
                    "s" if len(jobs) != 1 else "",
                    (" · %s" % job_set) if job_set else "",
                ),
                "fg",
            ):
                return
            soonest: float | None = None
            for job in jobs:
                sched = job.get("scheduled_in")
                if sched is not None and (soonest is None or sched < soonest):
                    soonest = float(sched)
            push()
            if await type_line(
                " schedules ... %s"
                % (
                    "next run %s" % fmt_in(soonest)
                    if soonest is not None
                    else "nothing scheduled"
                ),
                "fg",
            ):
                return
            cluster_line = "standalone"
            with contextlib.suppress(Exception):
                cluster = await _race_skip(
                    self.api.get_json("/cluster"), skip, {}
                )
                if cluster.get("enabled"):
                    cluster_line = "%s · %s" % (
                        cluster.get("backend", "gossip"),
                        "quorate" if cluster.get("quorate") else "NO QUORUM",
                    )
            push()
            if await type_line(" cluster ..... %s" % cluster_line, "fg"):
                return
            push()
            if await type_line(
                " gravity ..... 9.81 m/s² · breeze on the ~ key", "dim"
            ):
                return
            failing = sum(1 for j in jobs if health(j)[0] == "fail")
            push()
            push()
            verdictline = (
                " ALL CHECKS PASSED"
                if ok and not failing
                else " %d JOB%s FAILING — review failing jobs"
                % (failing, "S" if failing != 1 else "")
                if ok
                else " DISCONNECTED — server unreachable"
            )
            if await type_line(
                verdictline, "ok" if ok and not failing else "warn"
            ):
                return
        finally:
            if not skip.done():
                skip.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await skip
            self.booting = False
            self.prefs["boot_last"] = time.time()
            self.save_prefs()
            self.term.invalidate()
            self.mark()
        await asyncio.sleep(0.35)


# ===================================================================
#  CLI plumbing (registered from cronstable.__main__, mcpcli-style)
# ===================================================================
async def _race_skip(
    coro: Coroutine[Any, Any, Any],
    skip: "asyncio.Task[Any]",
    default: Any,
) -> Any:
    """Await a boot-probe API call, but let the skip key win the race:
    a hung daemon must not hold the keyboard hostage during boot."""
    task = asyncio.get_running_loop().create_task(coro)
    try:
        await asyncio.wait({task, skip}, return_when=asyncio.FIRST_COMPLETED)
        return task.result() if task.done() else default
    finally:
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task


# The `cronstable tui` parser definition lives in cronstable._cliargs so
# __main__ registers the subcommand without importing this module (its
# ~7000-line body plus unicodedata, ~50ms) until the dashboard is actually
# dispatched; re-exported under its original name.
add_tui_command = _cliargs.add_tui_command


def dispatch(args: Any) -> int:
    """Run the TUI; returns a process exit code."""
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        print(
            "cronstable tui needs an interactive terminal "
            "(stdin/stdout are not a tty)",
            file=sys.stderr,
        )
        return 2
    # Imported here, like aiohttp: only a session that runs pays for the
    # transport that the MCP bridge and `cronstable pair` share.
    from cronstable import webclient

    try:
        token = webclient.resolve_token(args)
        ssl_context = webclient.resolve_tls(args)
    except webclient.ClientError as err:
        # A token that no header can carry, an unreadable file, or a
        # malformed PEM. Resolved here, before the terminal is put into
        # raw mode, so the operator reads a plain line on an intact screen
        # instead of a traceback painted over a half-drawn dashboard.
        print("cronstable tui: %s" % err, file=sys.stderr)
        return 2
    prefs = load_prefs()
    if getattr(args, "theme", None):
        theme = str(args.theme)
        prefs["light"] = theme.endswith("-light")
        prefs["theme"] = theme.replace("-light", "")
    if getattr(args, "ascii", False):
        prefs["ascii"] = True
    if getattr(args, "poll", None) is not None:
        prefs["poll_ms"] = max(0, int(float(args.poll) * 1000))
    boot: bool | None = None
    if getattr(args, "no_boot", False):
        boot = False
    elif getattr(args, "boot", False):
        boot = True

    async def _amain() -> int:
        loop = asyncio.get_running_loop()
        keys: Any
        if sys.platform == "win32":  # pragma: no cover (windows)
            keys = WindowsKeyReader(loop)
        else:  # pragma: no cover (posix) - PosixKeyReader
            keys = PosixKeyReader(loop, sys.stdin.fileno())
        try:
            app = TuiApp(
                Api(str(args.url), token, ssl_context),
                Term(),
                keys,
                prefs,
                start_wallboard=bool(getattr(args, "tv", False)),
                start_job=getattr(args, "job", None),
                boot=boot,
            )
            try:
                await app.run()
            except (KeyboardInterrupt, asyncio.CancelledError):
                pass
        finally:
            # The Windows reader holds the console in raw input mode until
            # it closes, and App.run closes it only when its own cleanup
            # gets that far.
            with contextlib.suppress(Exception):
                keys.close()
        return 0

    try:
        return asyncio.run(_amain())
    except KeyboardInterrupt:  # pragma: no cover - direct SIGINT race
        return 0


def _use_native_ports() -> None:
    """Use the Rust port of :func:`cut_to_width` when it is built.

    ``native/build.py`` builds the optional ``cronstable._native`` module.
    The port cuts rows of exact ``str`` to an exact ``int`` width, measures
    non-ASCII characters with :func:`char_width`, and hands any other input
    to the Python function, so its rows match the Python code byte for
    byte. ``CRONSTABLE_NATIVE=0`` keeps the Python function.
    """
    if os.environ.get("CRONSTABLE_NATIVE") == "0":
        return
    try:
        from cronstable import _native
    except ImportError:
        return
    _bind_native_ports(_native)  # pragma: no cover - needs native/ built


def _bind_native_ports(native: Any) -> None:  # pragma: no cover - as above
    try:
        cutter = native.RowCutter(cut_to_width, char_width, RESET)
    except (AttributeError, ValueError):
        # a build from an older native/
        return
    globals()["cut_to_width"] = functools.partial(native.cut_to_width, cutter)


_use_native_ports()

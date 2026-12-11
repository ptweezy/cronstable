"""Schedule descriptions and analysis shared by the CLI, API, and dashboards.

:func:`describe_cron` describes schedules in plain English,
:func:`next_fires` previews run times, and :func:`lint_schedule` reports
potential problems. They use :mod:`cronstable.cronexpr`, the scheduler's
expression engine, so each interface produces consistent results. The TUI
re-exports its existing public names, including
``cronstable.tui.describe_cron``.

:func:`schedule_preview` combines the three into one payload for one
expression. The daemon serves it as ``GET /schedule/preview``, the MCP
server returns it from its schedule tools, and ``cronstable explain``
prints it with no daemon running.

Descriptions fall back to "Custom schedule" for invalid expressions so the
TUI can display them while you type. The linter requires a valid expression
and returns :class:`Finding` objects: ``warning`` for a probable mistake,
or ``note`` for behavior to consider. Configuration loading logs findings
for each job, and status responses include them for the dashboards.

:func:`why_no_run` checks one timestamp against each schedule field using
:meth:`CronTab.test`. For example, it can explain why a schedule didn't
match at 09:00. The daemon exposes it as ``GET /schedule/why`` and the MCP
server exposes it as ``cron_why_no_run``.

Fleet analysis uses one :class:`ScheduleEntry` per scheduled job:

* :func:`schedule_pressure` groups upcoming runs by hour and minute.
* :func:`duplicate_schedules` groups schedules that match the same times.
* :func:`suggest_slot` finds a minute or hour and minute with the fewest
  scheduled runs for a new job.

The daemon serves these results at ``GET /schedule/pressure``,
``/schedule/duplicates``, and ``/schedule/suggest``. The TUI computes the
same results locally from its ``/jobs`` snapshot.
"""

import datetime
import functools
import itertools
import re
import time
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from typing import (
    Any,
    NamedTuple,
)

from cronstable.cronexpr import (
    _DOW_NAMES,
    _MACROS,
    _MONTH_NAMES,
    _ONE_SECOND,
    LOCAL_ZONE,
    CronTab,
    LocalZone,
    _local_civil,
    _month_end,
    expand_field,
)

__all__ = [
    "Finding",
    "ScheduleEntry",
    "describe_cron",
    "duplicate_schedules",
    "lint_schedule",
    "next_fires",
    "pad2",
    "schedule_pressure",
    "schedule_preview",
    "suggest_slot",
    "why_no_run",
    "zone_from_name",
]


def pad2(n: int) -> str:
    return "%02d" % n


# ===================================================================
#  plain-English descriptions (ports of the web page's describeCron)
# ===================================================================
_MONTHS = [
    "",
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
]
_DOWN = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
]
#: One sentence per nickname in the engine's ``_MACROS`` table.
_MACRO_TEXT = {
    "@yearly": "Once a year, at midnight on 1 January",
    "@annually": "Once a year, at midnight on 1 January",
    "@monthly": "At midnight on the 1st of every month",
    "@weekly": "At midnight every Sunday",
    "@daily": "Every day at midnight",
    "@midnight": "Every day at midnight",
    "@hourly": "Every hour, on the hour",
}


def _ordinal(n: int) -> str:
    suffix = ["th", "st", "nd", "rd"]
    v = n % 100
    if 20 <= v or v < 10:
        return "%d%s" % (n, suffix[v % 10] if v % 10 < 4 else "th")
    return "%dth" % n


def _list_join(items: Sequence[str]) -> str:
    parts = list(items)
    if len(parts) <= 1:
        return "".join(parts)
    if len(parts) == 2:
        return "%s and %s" % (parts[0], parts[1])
    return "%s and %s" % (", ".join(parts[:-1]), parts[-1])


def _finish_split(
    spec: str, plain: list[str], phrases: list[str]
) -> tuple[str, list[str]]:
    """Shared epilogue of the two special-form splitters below.

    Rejects splits :func:`describe_cron` cannot phrase honestly, and
    dedupes repeated phrases (``L0-7`` folds both ends to Sunday; the
    engine's sets dedupe, so the prose must too).
    """
    if phrases:
        if any(p in ("*", "?") for p in plain):
            # "*,L" (or a star hiding among values, "1,*,L") is legal but
            # the star already covers every day; the phrases would
            # overstate the restriction, so punt to Custom
            raise ValueError("special forms beside a star: %s" % spec)
    elif not plain:
        raise ValueError("no usable items: %s" % spec)
    deduped: list[str] = []
    for phrase in phrases:
        if phrase not in deduped:
            deduped.append(phrase)
    return ",".join(plain), deduped


def _split_special_dom(spec: str) -> tuple[str, list[str]]:
    """Partition a day-of-month field into plain items and L/W phrases.

    Returns the comma-joined plain items (possibly empty when only
    special forms remain) and one prose phrase per ``L``/``L-n``/``nW``/
    ``LW`` item, shaped to read after "on ".  Malformed or pointless
    forms raise, so :func:`describe_cron` degrades to its Custom line,
    matching the engine's own rejections.
    """
    plain: list[str] = []
    phrases: list[str] = []
    for item in spec.strip().lower().split(","):
        if item == "l":
            phrases.append("the last day of the month")
        elif item == "lw":
            phrases.append("the last weekday of the month")
        elif item.startswith("l-"):
            offset_text = item[2:]
            if not offset_text.isdigit() or not 1 <= int(offset_text) <= 30:
                raise ValueError("bad L- offset: %s" % item)
            offset = int(offset_text)
            # "N days before the last day", never an ordinal: "3rd-to-last"
            # invites an off-by-one reading (is the last day itself the
            # 1st-to-last?), and this phrase cannot be miscounted
            phrases.append(
                "the day before the last day of the month"
                if offset == 1
                else "%d days before the last day of the month" % offset
            )
        elif len(item) > 1 and item.endswith("w") and item[:-1].isdigit():
            day = int(item[:-1])
            if not 1 <= day <= 31:
                raise ValueError("bad W day: %s" % item)
            phrases.append("the weekday nearest the %s" % _ordinal(day))
        else:
            plain.append(item)
    return _finish_split(spec, plain, phrases)


def _split_special_dow(spec: str) -> tuple[str, list[str]]:
    """Partition a day-of-week field into plain items and L/# phrases.

    The mirror of :func:`_split_special_dom` for ``L<n>`` (and its
    range form) and ``<d>#<n>`` items.
    """
    plain: list[str] = []
    phrases: list[str] = []
    for item in spec.strip().lower().split(","):
        if item.startswith("l") and len(item) > 1:
            a, dash, b = item[1:].partition("-")
            if not a.isdigit() or (dash and not b.isdigit()):
                raise ValueError("bad L day-of-week: %s" % item)
            lo, hi = int(a), int(b) if dash else int(a)
            if not (0 <= lo <= 7 and 0 <= hi <= 7):
                raise ValueError("out of range: %s" % item)
            phrases.extend(
                "the last %s of the month" % _DOWN[d % 7]
                for d in range(lo, hi + 1)
            )
        elif "#" in item:
            day_text, _, nth_text = item.partition("#")
            if day_text in _DOW_NAMES:
                day = _DOW_NAMES[day_text]
            elif day_text.isdigit() and 0 <= int(day_text) <= 7:
                day = int(day_text) % 7
            else:
                raise ValueError("bad '#' weekday: %s" % item)
            if not nth_text.isdigit() or not 1 <= int(nth_text) <= 5:
                raise ValueError("bad '#' ordinal: %s" % item)
            phrases.append(
                "the %s %s of the month"
                % (_ordinal(int(nth_text)), _DOWN[day])
            )
        else:
            plain.append(item)
    return _finish_split(spec, plain, phrases)


#: cheap gate for "does this expression use the H hash form?": an ``h``
#: opening an item (start of a field or after a comma) followed by one of
#: the delimiters an H item can continue with.  Weekday and month names
#: never OPEN with an h, so this cannot fire on ``thu``.
_HASH_HINT = re.compile(r"(?i)(?:^|[\s,])h(?:[\s,/(]|$)")


def _engine_accepts(expr: str, hash_key: str | None) -> bool:
    """True when the scheduling engine parses ``expr`` as-is.

    The tolerant parsers the describers lean on (the splitters below and
    :func:`cronstable.cronexpr.expand_field`) deliberately accept a
    superset of the engine (wrap-around ranges like ``fri-mon``, steps
    whose first stride escapes the field).  Without this gate, the prose
    would stay affirmative for text the daemon refuses to load.  The
    confident phrasing is gated on the engine's own verdict instead, per
    the module contract: what the engine rejects reads as a Custom line.
    The web page's ``describeCron`` gates on the same rules
    (``cronRejected``); the two must move together, and the Playwright
    differential in tests/test_web_engine_parity.py pins them.
    """
    try:
        if hash_key is None:
            CronTab(expr)
        else:
            CronTab(expr, hash_key=hash_key)
    except (ValueError, KeyError):
        return False
    return True


#: The ``*/n`` step form of a time field, shared by the time and seconds
#: describers.
_STAR_STEP = re.compile(r"^\*/(\d+)$")


def _star_step(spec: str) -> int | None:
    """The step of a ``*/n`` time field as a number, or ``None``.

    The prose prints this number rather than the typed digits, so
    ``*/05`` reads as "Every 5 minutes".
    """
    match = _STAR_STEP.match(spec)
    return None if match is None else int(match.group(1))


def describe_cron(
    expr: str, hash_key: str | None = None, tab: CronTab | None = None
) -> str:
    """Plain-English schedule text, a port of the web ``describeCron``.

    Handles the 5-field core plus the 6-/7-field (year / second) forms the
    daemon accepts; anything it cannot phrase, and anything the engine
    itself rejects, degrades to ``Custom schedule: <expr>`` rather than
    raising.  With a ``hash_key`` (the job name), Jenkins-style ``H``
    items are resolved through the engine and the prose describes the
    hashed slot, marked as such.

    ``tab`` is the same escape hatch :func:`lint_schedule` takes: a caller
    that already parsed ``expr`` passes the result, and the engine gate
    reuses it instead of parsing a second time.  Every hot caller (the
    schedule preview, the job payload, the calendar feed) holds one
    already, so the default path parses once per request.  The tab MUST
    be the parse of ``expr`` under ``hash_key``; a mismatched one would
    describe a schedule the daemon does not run.
    """
    low = (expr or "").strip().lower()
    if low == "@reboot":
        return "Once, when cronstable starts (@reboot)"
    if low in _MACRO_TEXT:
        return _MACRO_TEXT[low]
    if hash_key is not None and _HASH_HINT.search(expr or ""):
        try:
            tab = CronTab(expr, hash_key=hash_key) if tab is None else tab
        except (ValueError, KeyError):
            return "Custom schedule: %s" % expr
        if tab.resolved_differs:
            # the engine wrote resolved_source, so this parse is also the
            # engine gate's verdict on it
            return "%s (H slots hashed from the job name)" % describe_cron(
                tab.resolved_source, tab=tab
            )
    fields = expr.split()
    try:
        sec_spec, year_spec = "0", "*"
        if len(fields) == 5:
            core = fields
        elif len(fields) == 6:
            core, year_spec = fields[:5], fields[5]
        elif len(fields) == 7:
            sec_spec, core, year_spec = fields[0], fields[1:6], fields[6]
        else:
            return "Custom schedule: %s" % expr
        mi, hr, dom, mon, dow = core
        # a step of 1 selects every value, the same set as "*", so a time
        # field spelled "*/1" reads as "*" does ("Every minute")
        sec_spec, mi, hr = (
            "*" if _star_step(spec) == 1 else spec
            for spec in (sec_spec, mi, hr)
        )
        dom_plain, dom_phrases = _split_special_dom(dom)
        dow_plain, dow_phrases = _split_special_dow(dow)
        minutes = expand_field(mi, 0, 59)
        hours = expand_field(hr, 0, 23)
        # an empty plain remainder means the field held ONLY special
        # forms: restricted, but with no plain values to enumerate
        doms = expand_field(dom_plain, 1, 31) if dom_plain else []
        months = expand_field(mon, 1, 12, _MONTH_NAMES)
        dows = expand_field(dow_plain, 0, 6, _DOW_NAMES) if dow_plain else []
        seconds = expand_field(sec_spec, 0, 59)
        years = (
            expand_field(year_spec, 1970, 2099) if year_spec != "*" else None
        )
    except (ValueError, KeyError):
        return "Custom schedule: %s" % expr

    # a caller-supplied tab IS the engine's verdict (it parsed), so the
    # gate reuses it rather than parsing the same text a second time
    if tab is None and not _engine_accepts(expr, hash_key):
        # tolerantly phraseable but engine-rejected (a wrap-around range,
        # a step whose stride escapes the field): never describe it as if
        # the daemon would run it.
        return "Custom schedule: %s" % expr

    time_part = _describe_time(mi, hr, minutes, hours)

    day_clauses = []
    if dows or dow_phrases:
        day_clauses.append(
            "on " + _list_join([_DOWN[d] for d in dows or []] + dow_phrases)
        )
    if doms or dom_phrases:
        if dom_phrases:
            day_clauses.append(
                "on "
                + _list_join(
                    ["the " + _ordinal(d) for d in doms or []] + dom_phrases
                )
            )
        else:
            day_clauses.append(
                "on the "
                + _list_join([_ordinal(d) for d in doms or []])
                + (" of the month" if not (dows or dow_phrases) else "")
            )
    clauses = []
    if len(day_clauses) == 2:
        # dom and dow must BOTH match when both are restricted: the
        # daemon's engine (cronexpr._day_matches) deliberately keeps
        # parse-crontab's AND rule ("0 0 13 * 5" is Friday the 13th),
        # unlike std cron's OR, so the prose must say so too.
        clauses.append("%s, and only %s" % (day_clauses[1], day_clauses[0]))
    elif day_clauses:
        clauses.append(day_clauses[0])
    if months is not None:
        clauses.append("in " + _list_join([_MONTHS[m] for m in months]))
    elif not day_clauses:
        clauses.append("every day")
    if years is not None:
        clauses.append("in " + _list_join([str(y) for y in years]))
    base = ", ".join([time_part] + clauses)

    if seconds != [0] and len(fields) == 7:
        top_free = (
            minutes is None
            and hours is None
            and doms is None
            and months is None
            and dows is None
            and years is None
        )
        return _describe_seconds(sec_spec, seconds, base, top_free)
    return base


def _describe_time(
    mi: str,
    hr: str,
    minutes: list[int] | None,
    hours: list[int] | None,
) -> str:
    """The leading time-of-day phrase of :func:`describe_cron`."""
    step_m = _star_step(mi)
    step_h = _star_step(hr)
    # "*/n" only reads as a true fixed interval when n divides the span;
    # otherwise the pre-boundary gap is shorter, so enumerate instead.
    step_m_ok = step_m is not None and 60 % step_m == 0
    step_h_ok = step_h is not None and 24 % step_h == 0
    if minutes is None and hours is None:
        return "Every minute"
    if step_m_ok and hours is None:
        assert step_m is not None
        return "Every %d minutes" % step_m
    if minutes is None and step_h_ok:
        assert step_h is not None
        return "Every minute, every %d hours" % step_h
    if minutes is not None and hours is None and mi.isdigit():
        return "Every hour at :%s" % pad2(int(mi))
    if step_h_ok and mi.isdigit():
        assert step_h is not None
        return "At :%s every %d hours" % (pad2(int(mi)), step_h)
    if mi.isdigit() and hr.isdigit():
        return "At %s:%s" % (pad2(int(hr)), pad2(int(mi)))
    mp = (
        "every minute"
        if minutes is None
        else "minute%s %s"
        % (
            "s" if len(minutes) > 1 else "",
            ", ".join(pad2(x) for x in minutes),
        )
    )
    hp = (
        "every hour"
        if hours is None
        else "hour%s %s"
        % ("s" if len(hours) > 1 else "", ", ".join(pad2(x) for x in hours))
    )
    return "At %s past %s" % (mp, hp)


def _describe_seconds(
    sec_spec: str,
    seconds: list[int] | None,
    base: str,
    top_free: bool,
) -> str:
    """The seconds clause of :func:`describe_cron` (7-field forms).

    A standalone cadence phrase ("Every N seconds") is only true when
    nothing above the seconds column is restricted; otherwise the seconds
    merely sub-select within the matched minutes, so they append as a
    qualifying clause instead of overstating the frequency.
    """
    step_s = _star_step(sec_spec)
    step_s_ok = step_s is not None and 60 % step_s == 0
    if top_free:
        if seconds is None:
            return "Every second"
        if step_s_ok:
            assert step_s is not None
            return "Every %d seconds" % step_s
        return "At second%s %s" % (
            "s" if len(seconds) > 1 else "",
            ", ".join(pad2(x) for x in seconds),
        )
    if seconds is None:
        return base + ", every second"
    return base + ", at second%s %s" % (
        "s" if len(seconds) > 1 else "",
        ", ".join(pad2(x) for x in seconds),
    )


# ===================================================================
#  fire previews
# ===================================================================
def next_fires(
    schedule: str,
    count: int,
    tz: datetime.tzinfo | None = None,
    start: datetime.datetime | None = None,
    hash_key: str | None = None,
    tab: CronTab | None = None,
) -> list[datetime.datetime]:
    """The next ``count`` fire times of a schedule, straight from the
    daemon's own engine (:meth:`CronTab.occurrences`), so the preview
    always agrees with what the scheduler will actually do.  Returns
    ``[]`` for @reboot, for an expression the engine rejects, and for a
    schedule with no remaining occurrence.  ``tz`` picks the frame when
    ``start`` is omitted (UTC by default); with an aware start the
    returned datetimes are aware in that frame.  ``hash_key`` (the job
    name) resolves ``H`` items; without it an ``H`` schedule previews as
    ``[]``, like any other text the engine rejects.
    """
    text = (schedule or "").strip()
    if text.lower() == "@reboot":
        return []
    if tab is None:
        try:
            tab = CronTab(text, hash_key=hash_key)
        except (ValueError, KeyError):
            return []
    zone = tz or datetime.UTC
    current = start if start is not None else datetime.datetime.now(zone)
    return list(itertools.islice(tab.occurrences(current), count))


# ===================================================================
#  the advisory schedule linter
# ===================================================================
class Finding(NamedTuple):
    """One advisory lint result for a schedule."""

    #: stable machine identifier, kebab-case (dashboards key styling on it)
    code: str
    #: ``"warning"`` (probable mistake) or ``"note"`` (behavior worth
    #: knowing about)
    level: str
    #: one line of plain text, self-contained enough for a log line
    message: str


LEVEL_WARNING = "warning"
LEVEL_NOTE = "note"

_FULL_DOM = frozenset(range(1, 32))
_FULL_DOW = frozenset(range(7))
#: spans for the uneven-step rule: values wrap modulo the span, so a star
#: step that does not divide it leaves one short interval at the wrap.
#: Day-of-month is handled separately (month lengths vary) and the year
#: column does not wrap at all.
_STEP_SPANS = {
    "second": (60, "seconds"),
    "minute": (60, "minutes"),
    "hour": (24, "hours"),
    "month": (12, "months"),
    "day-of-week": (7, "days"),
}
#: the longest length each month can have (February counts its leap 29th)
_MONTH_MAX = {
    1: 31,
    2: 29,
    3: 31,
    4: 30,
    5: 31,
    6: 30,
    7: 31,
    8: 31,
    9: 30,
    10: 31,
    11: 30,
    12: 31,
}


def lint_schedule(
    expression: str | None = None,
    timezone: datetime.tzinfo | None = None,
    now: datetime.datetime | None = None,
    hash_key: str | None = None,
    tab: CronTab | None = None,
) -> list[Finding]:
    """Advisory findings for a schedule the engine accepts.

    Returns ``[]`` for ``@reboot`` and for text that does not parse:
    rejecting bad syntax is the parser's job, the linter only flags legal
    schedules that probably do not mean what the author thinks.
    ``timezone`` is the job's resolved zone and enables the DST checks
    (skipped when ``None``, since the daemon's local zone rules are not
    knowable here, and for fixed-offset zones, which never transition).
    ``now`` fixes the reference instant for determinism in tests; it
    defaults to the current time in ``timezone`` (or UTC).  ``hash_key``
    (the job name) resolves ``H`` items; a schedule that uses them gains
    a note naming the concrete slots they hashed to.

    Pass an already-parsed ``tab`` (with ``expression``/``hash_key``
    unset) to lint the very :class:`CronTab` the caller holds instead of
    re-parsing its text: :class:`~cronstable.config.JobConfig` builds the
    schedule once for the scheduler and would otherwise pay a second,
    identical parse here on every load and reload.
    """
    if tab is None:
        text = (expression or "").strip()
        if text.lower() == "@reboot":
            return []
        try:
            tab = CronTab(text, hash_key=hash_key)
        except (ValueError, KeyError):
            return []
    else:
        # the canonical text the step/day-field linters read, identical to
        # str(tab) the re-parsing branch would have produced from it
        text = str(tab)
    if now is None:
        now = datetime.datetime.now(timezone or datetime.UTC)
    findings: list[Finding] = []
    # resolved_differs compares against the canonical str(tab), NOT `text`:
    # on the re-parsing branch above, `text` is the caller's RAW expression,
    # which differs from the canonical form whenever the author used
    # non-single-space separators ("0  0 * * *"). Comparing against `text`
    # there would report a spurious "hashed-slot" finding for a schedule
    # that contains no H item at all.
    if tab.resolved_differs:
        findings.append(
            Finding(
                "hashed-slot",
                LEVEL_NOTE,
                "'H' resolves to '{}' based on this job's name. The "
                "schedule stays the same after restarts and reloads; "
                "renaming the job may change its run times".format(
                    tab.resolved_source
                ),
            )
        )
    dead = tab.next(now=now, default_utc=True) is None
    if dead:
        findings.append(
            Finding("never-fires", LEVEL_WARNING, _never_fires_message(tab))
        )
    findings.extend(_lint_day_fields(tab))
    findings.extend(_lint_steps(text))
    if not dead:
        # pointless refinements of "it never fires at all"
        findings.extend(_lint_month_lengths(tab))
        if timezone is not None:
            findings.extend(_lint_dst(tab, timezone, now))
    return findings


def _never_fires_message(tab: CronTab) -> str:
    years = tab.years
    if years is not None:
        # Blame the year column only when it is actually the culprit: a
        # probe from before the year floor tells an exhausted column ("0 0
        # 1 1 * 2020" did fire once) apart from a date that never exists
        # in ANY listed year ("0 0 30 2 * 2099" is dead because February
        # 30 is, not because 2099 is).
        rewound = tab.next(
            now=datetime.datetime(1969, 12, 31), default_utc=True
        )
        if rewound is not None:
            return (
                "no future runs: the last year in this schedule is {}".format(
                    max(years)
                )
            )
    return (
        "no future runs: no calendar date matches the selected day, "
        "month and weekday"
    )


def _lint_day_fields(tab: CronTab) -> list[Finding]:
    """Warn when both day fields are restricted under AND matching.

    This dialect requires a day to satisfy BOTH fields (deliberately, see
    cronexpr), while classic Vixie cron fires when EITHER matches, so a
    schedule imported from a system crontab fires less often than it did
    there.  Say so whenever the combination appears.
    """
    # a field whose plain values already cover the whole range matches
    # every day whatever else (an L or W form) rides along, so only the
    # subset test decides restriction; a field of only special forms
    # leaves the plain set empty, which the same test correctly reads
    # as restricted.
    dom_restricted = not (_FULL_DOM <= tab.days_of_month)
    dow_restricted = not (_FULL_DOW <= tab.days_of_week)
    if dom_restricted and dow_restricted:
        return [
            Finding(
                "day-fields-both-restricted",
                LEVEL_WARNING,
                "dates must match both day-of-month and day-of-week "
                "('0 0 13 * 5' means Friday the 13th). Classic Vixie cron "
                "accepts either field, so an imported schedule may run "
                "less often in cronstable",
            )
        ]
    return []


def _lint_steps(expression: str) -> list[Finding]:
    """Star steps that do not divide their field's span run unevenly.

    ``*/7`` in the minute field fires at :56 and then :00 four minutes
    later, because the values restart at the wrap.  Only ``*/n`` and the
    hashed ``H/n`` (which spans the same full field) are flagged: an
    explicit range with a step reads as deliberate.  Day-of-month gets
    its own note (steps restart at day 1 each month and month lengths
    differ), and the year column never wraps.
    """
    low = expression.strip().lower()
    fields = _MACROS.get(low, low).split()
    labels: Sequence[str]
    if len(fields) == 7:
        labels = (
            "second",
            "minute",
            "hour",
            "day-of-month",
            "month",
            "day-of-week",
        )
    else:
        # 5 fields, or 6 where the extra trailing column is the year;
        # zip() drops it either way
        labels = ("minute", "hour", "day-of-month", "month", "day-of-week")
    findings: list[Finding] = []
    # 6-field forms have one more field (the year) than labels; the year
    # column never wraps, so non-strict zip dropping it is the point
    for label, field in zip(labels, fields, strict=False):
        for item in field.split(","):
            head, slash, step_text = item.partition("/")
            if not slash or head not in ("*", "h") or not step_text.isdigit():
                continue
            step = int(step_text)
            if step <= 1:
                continue
            if label == "day-of-month":
                findings.append(
                    Finding(
                        "uneven-step",
                        LEVEL_NOTE,
                        "'{}' in the day-of-month field restarts at day 1 "
                        "every month, and month lengths differ, so the "
                        "interval between runs varies at month "
                        "boundaries".format(item),
                    )
                )
                continue
            span, unit = _STEP_SPANS[label]
            if span % step:
                gap = span - ((span - 1) // step) * step
                findings.append(
                    Finding(
                        "uneven-step",
                        LEVEL_WARNING,
                        "'{}' in the {} field produces uneven intervals: "
                        "a step of {} does not divide evenly into {}. "
                        "When the field starts over, the gap is only {}"
                        " {}".format(
                            item,
                            label,
                            step,
                            span,
                            gap,
                            unit if gap != 1 else unit[:-1],
                        ),
                    )
                )
    return findings


def _lint_month_lengths(tab: CronTab) -> list[Finding]:
    """Selected days that no selected month is long enough to reach.

    Plain days and ``nW`` targets miss any month shorter than the day
    they name; an ``L-n`` offset misses any month whose final day it
    counts back past (``L-30`` reaches day 1 only in 31-day months).
    A bare ``L`` and ``LW`` land in every month, so they exempt the
    whole check.
    """
    if tab.last_day_of_month or tab.last_weekday_of_month:
        return []
    dom = tab.days_of_month
    if _FULL_DOM <= dom:
        return []  # an unrestricted day column reaches every month
    nearest = tab.nearest_weekday_days
    day_like = dom | nearest if nearest else dom
    offsets = tab.last_day_offsets
    # the parser never leaves a day column empty, so this cannot fire
    if not day_like and not offsets:  # pragma: no cover - defensive
        return []
    findings: list[Finding] = []
    dmin = min(day_like) if day_like else None
    omin = min(offsets) if offsets else None

    def reachable(month: int) -> bool:
        longest = _MONTH_MAX[month]
        if dmin is not None and dmin <= longest:
            return True
        return omin is not None and omin <= longest - 1

    skipped = [m for m in sorted(tab.months) if not reachable(m)]
    if skipped:
        reasons = []
        if dmin is not None:
            reasons.append(
                "the smallest selected day of month is {}".format(dmin)
            )
        if omin is not None:
            reasons.append(
                "the smallest 'L-' offset counts back {} days".format(omin)
            )
        findings.append(
            Finding(
                "skipped-months",
                LEVEL_WARNING,
                "{}, which never lands in {}; {} skipped entirely".format(
                    " and ".join(reasons),
                    _list_join([_MONTHS[m] for m in skipped]),
                    "that month is"
                    if len(skipped) == 1
                    else "those months are",
                ),
            )
        )
    if 2 in tab.months and 2 not in skipped:
        # fires in a leap February but never a common one: day 29, and
        # L-28 (which needs a 29th to count back from)
        fires_common = (dmin is not None and dmin <= 28) or (
            omin is not None and omin <= 27
        )
        if not fires_common:
            findings.append(
                Finding(
                    "leap-day-only",
                    LEVEL_NOTE,
                    "this schedule runs in February only during leap "
                    "years, when February has 29 days",
                )
            )
    return findings


def _lint_dst(
    tab: CronTab,
    timezone: datetime.tzinfo,
    now: datetime.datetime,
) -> list[Finding]:
    """DST transition notes for schedules with restricted hours.

    Scans the coming year for utcoffset changes in the zone; for each
    transition, reports the first scheduled wall time that falls in the
    skipped (nonexistent) or repeated (ambiguous) window.  Schedules with
    unrestricted hours are skipped: they fire right through a transition
    and have no single anomalous wall time worth calling out.
    """
    if len(tab.hours) >= 24:
        return []
    if isinstance(timezone, datetime.timezone):
        return []  # fixed-offset zones (UTC included) never transition
    if now.tzinfo is not None:
        day0 = now.astimezone(timezone).date()
    else:
        day0 = now.date()
    # The transition days in the coming year are a pure function of
    # (zone, calendar year), independent of this job's `now` or hours, so
    # the ~365-probe offset scan is memoized per (zone, year) and shared
    # across every zoned job in the parse (and every later reload) instead
    # of being re-walked once per job.  `_dst_finding` then runs only on
    # the handful of real transitions (typically two a year), and the
    # two-finding cap below is preserved exactly.
    lo = day0.toordinal()  # exclusive: the walk started at day0 + 1 day
    hi = (day0 + datetime.timedelta(days=366)).toordinal()  # inclusive
    findings: list[Finding] = []
    for ordinal in _zone_transitions_in_range(timezone, lo, hi):
        day = datetime.date.fromordinal(ordinal)
        # the offset changed somewhere in the 24h before `day` 00:00;
        # _dst_finding scans both civil dates the window can touch
        finding = _dst_finding(tab, timezone, day - datetime.timedelta(days=1))
        if finding is not None:
            findings.append(finding)
            if len(findings) >= 2:
                break
    return findings


def _offset_at(
    timezone: datetime.tzinfo, day: datetime.date
) -> datetime.timedelta | None:
    return (
        datetime.datetime.combine(day, datetime.time(0))
        .replace(tzinfo=timezone)
        .utcoffset()
    )


class _HostZoneKey:
    """What :data:`LOCAL_ZONE` keys the lint memos with: the host's current
    zone name and offset, plus its offset on the first of each month of
    the current year.  The singleton itself would serve one host's
    transitions to another once the host's zone changes, or a test pins a
    different one; this key misses instead.  The monthly samples tell
    apart two zones that agree today but transition differently (New York
    and Cancun are both EST in January), which name and offset alone
    would key alike.
    """

    __slots__ = ("name", "offset", "samples")

    def __init__(self) -> None:
        now = datetime.datetime.now(datetime.UTC)
        civil = _local_civil(now)
        self.name = civil.tzname()
        self.offset = civil.utcoffset()
        self.samples = tuple(
            _local_civil(
                datetime.datetime(now.year, month, 1, tzinfo=datetime.UTC)
            ).utcoffset()
            for month in range(1, 13)
        )

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _HostZoneKey) and (
            self.name,
            self.offset,
            self.samples,
        ) == (other.name, other.offset, other.samples)

    def __hash__(self) -> int:
        return hash((self.name, self.offset, self.samples))


_MemoZone = datetime.tzinfo | _HostZoneKey

#: How long one reading of the host's zone keys the lint memos: the same
#: span :class:`LocalZone` trusts a sampled frame for.
_HOST_KEY_TTL = 60.0
_host_key: tuple[float, _HostZoneKey] | None = None


def _host_zone_key() -> _HostZoneKey:
    """The current :class:`_HostZoneKey`, re-read after :data:`_HOST_KEY_TTL`
    not on every memo lookup (a lint asks several times per job)."""
    global _host_key
    now = time.monotonic()
    if _host_key is None or now - _host_key[0] >= _HOST_KEY_TTL:
        _host_key = (now, _HostZoneKey())
    return _host_key[1]


def _memo_key(timezone: datetime.tzinfo) -> _MemoZone:
    return _host_zone_key() if isinstance(timezone, LocalZone) else timezone


def _memo_zone(key: _MemoZone) -> datetime.tzinfo:
    return LOCAL_ZONE if isinstance(key, _HostZoneKey) else key


@functools.lru_cache(maxsize=512)
def _zone_transition_ordinals(key: _MemoZone, year: int) -> tuple[int, ...]:
    """Proleptic-Gregorian ordinals of every day in ``year`` whose 00:00
    UTC offset differs from the previous day's, for the zone ``key``
    stands for (:func:`_memo_key`).

    This is the step-function boundary detection :func:`_lint_dst` relies
    on (``offset(d) != offset(d - 1 day)``), computed once per (zone,
    year) and cached.  A calendar year has at most a handful of
    transitions, so the returned tuple is tiny; the cache is bounded and
    keyed on the ``ZoneInfo`` (hashable, and interned by the ``zoneinfo``
    module, so equal zones share an entry) or on the host's current zone
    for :data:`LOCAL_ZONE`.
    """
    timezone = _memo_zone(key)
    one = datetime.timedelta(days=1)
    day = datetime.date(year, 1, 1)
    end = datetime.date(year, 12, 31)
    prev = _offset_at(timezone, day - one)
    days: list[int] = []
    while day <= end:
        offset = _offset_at(timezone, day)
        if offset != prev:
            days.append(day.toordinal())
        prev = offset
        day += one
    return tuple(days)


def _zone_transitions_in_range(
    timezone: datetime.tzinfo, lo: int, hi: int
) -> list[int]:
    """Ascending transition ordinals ``d`` with ``lo < d <= hi``.

    Gathers the memoized per-year scans for every calendar year the
    (lo, hi] window can touch, matching a day-for-day forward walk over
    ``day0 + 1 .. day0 + 366``.  Falls back to an uncached scan for the
    (vanishingly rare) unhashable ``tzinfo`` that cannot key the cache.
    """
    first_year = datetime.date.fromordinal(lo + 1).year
    last_year = datetime.date.fromordinal(hi).year
    key = _memo_key(timezone)
    out: list[int] = []
    for year in range(first_year, last_year + 1):
        try:
            ordinals = _zone_transition_ordinals(key, year)
        except TypeError:  # unhashable tzinfo: skip the cache, still correct
            ordinals = _zone_transition_ordinals.__wrapped__(key, year)
        out.extend(d for d in ordinals if lo < d <= hi)
    out.sort()
    return out


@functools.lru_cache(maxsize=4096)
def _affected_hours(key: _MemoZone, ordinal: int) -> frozenset[int]:
    """Hours of the civil date ``ordinal`` that a transition disturbs.

    The 48-probe scan (24 hours, on the hour and the half hour, for the
    zones that transition at :30) depends only on the zone and the date,
    never on the schedule being linted, so it is memoized on the same key
    discipline as :func:`_zone_transition_ordinals`: every zoned job in a
    parse shares one scan of a given transition date instead of repeating
    it per job.
    """
    timezone = _memo_zone(key)
    day = datetime.date.fromordinal(ordinal)
    affected: set[int] = set()
    for hour in range(24):
        for minute in (0, 30):
            civil = datetime.datetime.combine(day, datetime.time(hour, minute))
            if _classify(timezone, civil) is not None:
                affected.add(hour)
    return frozenset(affected)


def _dst_finding(
    tab: CronTab, timezone: datetime.tzinfo, first_day: datetime.date
) -> Finding | None:
    """The first scheduled wall time a transition around ``first_day``
    skips or repeats, as a Finding, or ``None`` when the schedule misses
    the anomalous window (or the day fields exclude the date)."""
    second = min(tab.seconds)
    zone_name = (
        "the host's local time"
        if isinstance(timezone, LocalZone)
        else str(timezone)
    )
    minutes = sorted(tab.minutes)
    key = _memo_key(timezone)
    for offset in (0, 1):
        day = first_day + datetime.timedelta(days=offset)
        ordinal = day.toordinal()
        try:
            affected = _affected_hours(key, ordinal)
        except TypeError:  # unhashable tzinfo: skip the cache, still correct
            affected = _affected_hours.__wrapped__(key, ordinal)
        for hour in sorted(affected & tab.hours):
            for minute in minutes:
                civil = datetime.datetime.combine(
                    day, datetime.time(hour, minute, second)
                )
                if not tab.test(civil):
                    continue  # day fields or year exclude this date
                kind = _classify(timezone, civil)
                if kind == "gap":
                    return Finding(
                        "dst-skipped-time",
                        LEVEL_NOTE,
                        "on {}, clocks move forward past {:02d}:{:02d} "
                        "in {}. Cronstable moves this run forward by "
                        "the clock change instead of skipping it".format(
                            day.isoformat(), hour, minute, zone_name
                        ),
                    )
                if kind == "fold":
                    return Finding(
                        "dst-repeated-time",
                        LEVEL_NOTE,
                        "on {}, {:02d}:{:02d} occurs twice in {} when "
                        "clocks move back. Cronstable runs the job only "
                        "at the first occurrence".format(
                            day.isoformat(), hour, minute, zone_name
                        ),
                    )
    return None


def _classify(
    timezone: datetime.tzinfo, civil: datetime.datetime
) -> str | None:
    """``"gap"`` (nonexistent), ``"fold"`` (ambiguous) or ``None``."""
    off0 = civil.replace(tzinfo=timezone, fold=0).utcoffset()
    off1 = civil.replace(tzinfo=timezone, fold=1).utcoffset()
    if off0 == off1:
        return None
    aware = civil.replace(tzinfo=timezone)
    roundtrip = aware.astimezone(datetime.UTC).astimezone(timezone)
    if roundtrip.replace(tzinfo=None, fold=0) == civil:
        return "fold"
    return "gap"


# ===================================================================
#  the schedule preview
# ===================================================================
#: How many upcoming runs a schedule preview lists when its caller names
#: no count.
PREVIEW_COUNT_DEFAULT = 12
#: Most upcoming runs a schedule preview lists per request.
PREVIEW_COUNT_MAX = 60


def zone_from_name(tz_name: str | None) -> datetime.tzinfo:
    """An IANA zone name as a tzinfo (UTC when absent).

    Raises ValueError for an unknown name. The message holds the
    requested name and nothing from the lookup's own exception, whose
    text can carry a zoneinfo filesystem path.
    """
    if not tz_name:
        return datetime.UTC
    # Imported at the point of use: the terminal dashboard imports this
    # module at startup and needs zoneinfo only for a job that names a
    # zone.
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

    try:
        return ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, ValueError, KeyError, OSError):
        # ZoneInfo maps its key onto a filesystem path, so an over-long
        # (ENAMETOOLONG) or otherwise unopenable key surfaces as OSError
        # rather than ZoneInfoNotFoundError: still just an unknown name.
        raise ValueError("unknown timezone: {}".format(tz_name)) from None


def schedule_preview(
    expr: str,
    tz_name: str | None = None,
    count: int = PREVIEW_COUNT_DEFAULT,
    seed: str | None = None,
) -> dict[str, Any]:
    """Parse, describe, preview, and lint one schedule expression.

    The payload of ``GET /schedule/preview``, the MCP schedule tools, and
    ``cronstable explain --json``, computed by the same engine, describer,
    and linter the scheduler runs, so a preview cannot disagree with the
    daemon. Raises ValueError for an unknown timezone. ``seed`` is the
    hash key for the ``H`` form; without it an ``H`` expression comes back
    invalid.
    """
    zone = zone_from_name(tz_name)
    text = (expr or "").strip()
    payload: dict[str, Any] = {
        "expression": text,
        "timezone": str(zone),
    }
    if seed is not None:
        payload["seed"] = seed
    if text.lower() == "@reboot":
        payload.update(
            {
                "valid": True,
                "reboot": True,
                "description": describe_cron(text),
                "fires": [],
                "never_fires": False,
                "lint": [],
            }
        )
        return payload
    try:
        tab = CronTab(text, hash_key=seed)
    except (ValueError, KeyError) as err:
        payload.update({"valid": False, "error": str(err)})
        return payload
    # the preview walk and the describer share `tab`, the parse of
    # this text under `seed` above
    fires = next_fires(text, count, tz=zone, hash_key=seed, tab=tab)
    payload.update(
        {
            "valid": True,
            "reboot": False,
            "normalized": str(tab),
            "description": describe_cron(text, hash_key=seed, tab=tab),
            "fires": [when.isoformat() for when in fires],
            "never_fires": not fires,
            "lint": [
                # the linter reparses deliberately: its tab branch
                # lints the canonical spelling instead of the raw text
                finding._asdict()
                for finding in lint_schedule(
                    text, timezone=zone, hash_key=seed
                )
            ],
        }
    )
    if tab.resolved_differs:
        payload["resolved"] = tab.resolved_source
    return payload


# ===================================================================
#  the no-run explainer
# ===================================================================
def _value_runs(
    values: Iterable[int], names: Sequence[str] | None = None
) -> list[str]:
    """Sorted values with consecutive runs collapsed to ``a-b`` ranges.

    ``[1, 2, 3, 7]`` becomes ``["1-3", "7"]``; with ``names`` (the
    weekday or month table), ``[1, 2, 3, 4, 5]`` becomes
    ``["Monday-Friday"]``.  Runs of two stay listed ("1", "2"), a range
    of two would obscure more than it saves.
    """

    def label(value: int) -> str:
        return names[value] if names is not None else str(value)

    ordered = sorted(values)
    runs: list[str] = []
    i = 0
    while i < len(ordered):
        j = i
        while j + 1 < len(ordered) and ordered[j + 1] == ordered[j] + 1:
            j += 1
        if j - i >= 2:
            runs.append("{}-{}".format(label(ordered[i]), label(ordered[j])))
        else:
            runs.extend(label(value) for value in ordered[i : j + 1])
        i = j + 1
    return runs


def _compact_values(
    values: Iterable[int], names: Sequence[str] | None = None
) -> str:
    """:func:`_value_runs` as prose: "0, 15, 30 and 45", "1-3 and 7"."""
    return _list_join(_value_runs(values, names))


def _allowed_dom(tab: CronTab) -> str:
    """The day-of-month constraint as prose (explicit days plus L/W)."""
    if _FULL_DOM <= tab.days_of_month:
        return "any"
    parts = _value_runs(tab.days_of_month)
    parts.extend(
        "the weekday nearest day {0} ({0}W)".format(target)
        for target in sorted(tab.nearest_weekday_days)
    )
    for offset in sorted(tab.last_day_offsets):
        if offset == 0:
            parts.append("the month's last day (L)")
        else:
            parts.append(
                "{0} day{1} before the month's last (L-{0})".format(
                    offset, "" if offset == 1 else "s"
                )
            )
    if tab.last_weekday_of_month:
        parts.append("the month's last weekday (LW)")
    return _list_join(parts)


def _allowed_dow(tab: CronTab) -> str:
    """The day-of-week constraint as prose (plain days plus L<n>/#)."""
    if _FULL_DOW <= tab.days_of_week:
        return "any"
    parts = _value_runs(tab.days_of_week, _DOWN)
    parts.extend(
        "the month's last {}".format(_DOWN[dow])
        for dow in sorted(tab.last_days_of_week)
    )
    parts.extend(
        "the month's {} {}".format(_ordinal(nth), _DOWN[dow])
        for dow, nth in sorted(tab.nth_days_of_week)
    )
    return _list_join(parts)


def why_no_run(
    tab: CronTab,
    when: datetime.datetime,
    timezone: datetime.tzinfo | None = None,
) -> dict[str, Any]:
    """Field-by-field verdict on whether ``tab`` selects the instant
    ``when``, decomposing exactly what :meth:`CronTab.test` computes.

    ``when`` is a CIVIL wall-clock instant in the schedule's own frame
    (naive; callers convert an aware timestamp into the job's zone
    first; microseconds are ignored, as the engine ignores them).  The
    result is JSON-ready: ``matches`` agrees with ``tab.test(when)`` by
    construction, ``checks`` holds one row per cron field with the
    probed ``value``, its human ``label``, the field's accepted values
    as prose (``allowed``, "any" for an unrestricted field) and whether
    it ``matched``; ``failed`` lists the failing field names in field
    order.

    ``notes`` (Finding-shaped dicts) spells out the two semantics that
    make a no-run or an odd run genuinely surprising: the dialect's
    day-field AND rule, reported when it is the SOLE blocker (both day
    fields restricted, exactly one matched, every other field matched:
    classic Vixie cron fires when EITHER day field matches, so an
    imported schedule WOULD have run there), and, for a matching wall
    time probed with a real ``timezone``, a DST transition that skips
    (the run fires at the shifted label) or repeats it (the run fires on
    the first occurrence only).
    """
    month_end = _month_end(when.year, when.month)
    dow = (when.weekday() + 1) % 7
    # the engine's own per-side predicates, so this decomposition can
    # never disagree with what the scheduler computes
    dom_ok = tab._dom_matches(when.year, when.month, when.day, month_end)
    dow_ok = tab._dow_matches(dow, when.day, month_end)
    checks = [
        {
            "field": "second",
            "value": when.second,
            "label": str(when.second),
            "allowed": (
                "any"
                if len(tab.seconds) >= 60
                else _compact_values(tab.seconds)
            ),
            "matched": when.second in tab.seconds,
        },
        {
            "field": "minute",
            "value": when.minute,
            "label": str(when.minute),
            "allowed": (
                "any"
                if len(tab.minutes) >= 60
                else _compact_values(tab.minutes)
            ),
            "matched": when.minute in tab.minutes,
        },
        {
            "field": "hour",
            "value": when.hour,
            "label": str(when.hour),
            "allowed": (
                "any" if len(tab.hours) >= 24 else _compact_values(tab.hours)
            ),
            "matched": when.hour in tab.hours,
        },
        {
            "field": "day-of-month",
            "value": when.day,
            "label": str(when.day),
            "allowed": _allowed_dom(tab),
            "matched": dom_ok,
        },
        {
            "field": "month",
            "value": when.month,
            "label": _MONTHS[when.month],
            "allowed": (
                "any"
                if len(tab.months) >= 12
                else _compact_values(tab.months, _MONTHS)
            ),
            "matched": when.month in tab.months,
        },
        {
            "field": "day-of-week",
            "value": dow,
            "label": _DOWN[dow],
            "allowed": _allowed_dow(tab),
            "matched": dow_ok,
        },
        {
            "field": "year",
            "value": when.year,
            "label": str(when.year),
            "allowed": (
                "any" if tab.years is None else _compact_values(tab.years)
            ),
            "matched": tab.years is None or when.year in tab.years,
        },
    ]
    matches = all(check["matched"] for check in checks)
    notes: list[Finding] = []
    dom_restricted = not (_FULL_DOM <= tab.days_of_month)
    dow_restricted = not (_FULL_DOW <= tab.days_of_week)
    # the "Vixie would have fired" claim is only true when the day-field
    # AND rule is the SOLE blocker, so every non-day field must match too.
    others_ok = all(
        check["matched"]
        for check in checks
        if check["field"] not in ("day-of-month", "day-of-week")
    )
    if dom_restricted and dow_restricted and dom_ok != dow_ok and others_ok:
        ok_field, bad_field = (
            ("day-of-month", "day-of-week")
            if dom_ok
            else ("day-of-week", "day-of-month")
        )
        notes.append(
            Finding(
                "day-fields-and-rule",
                LEVEL_NOTE,
                "dates must match both day-of-month and day-of-week: "
                "{} matched but {} did not. Classic Vixie cron accepts "
                "either field and would schedule a run at this time".format(
                    ok_field, bad_field
                ),
            )
        )
    if (
        matches
        and timezone is not None
        and not isinstance(timezone, datetime.timezone)
    ):
        civil = when.replace(microsecond=0)
        kind = _classify(timezone, civil)
        if kind == "gap":
            shifted = (
                civil.replace(tzinfo=timezone)
                .astimezone(datetime.UTC)
                .astimezone(timezone)
            )
            notes.append(
                Finding(
                    "dst-skipped-time",
                    LEVEL_NOTE,
                    "the local time {} does not exist on {} in {} because "
                    "clocks move forward. Cronstable schedules this run "
                    "at {} instead".format(
                        civil.time().isoformat(),
                        civil.date().isoformat(),
                        timezone,
                        shifted.time().isoformat(),
                    ),
                )
            )
        elif kind == "fold":
            notes.append(
                Finding(
                    "dst-repeated-time",
                    LEVEL_NOTE,
                    "the local time {} occurs twice on {} in {} because "
                    "clocks move back. Cronstable schedules a run at "
                    "the first occurrence only".format(
                        civil.time().isoformat(),
                        civil.date().isoformat(),
                        timezone,
                    ),
                )
            )
    return {
        "matches": matches,
        "checks": checks,
        "failed": [c["field"] for c in checks if not c["matched"]],
        "notes": [note._asdict() for note in notes],
    }


# ===================================================================
#  fleet-level schedule analysis
# ===================================================================
class ScheduleEntry(NamedTuple):
    """One scheduled job, as the fleet analyzers see it.

    ``timezone`` is the job's RESOLVED zone (``JobConfig.timezone``):
    ``None`` means the daemon's local wall clock, exactly as it does
    there.  Rows are built by the daemon from its live job set and by the
    TUI from its ``/jobs`` snapshot; @reboot jobs and disabled jobs never
    become entries, they cannot collide with anything.
    """

    name: str
    tab: CronTab
    timezone: datetime.tzinfo | None = None


#: job names carried per grid cell and per duplicate group before the
#: payload switches to a count: keeps the pressure payload bounded when
#: hundreds of jobs share one cell.
_NAME_CAP = 10

#: the window schedule_pressure scans by default, in hours (one day)
PRESSURE_DEFAULT_HOURS = 24
#: the longest window schedule_pressure scans, in hours (one week)
PRESSURE_MAX_HOURS = 168

#: what a fire walk actually depends on: the resolved schedule text and
#: the resolved zone.  Everything else about an entry (its name above
#: all) only decides which bucket the walk's result lands in.
_WalkKey = tuple[str, datetime.tzinfo]


def _minute_tab(tab: CronTab) -> tuple[CronTab, int]:
    """A minute-granular twin of ``tab``, plus its fires per minute.

    A 7-field schedule can fire many times inside one minute; walking
    every second-level occurrence of a ``*/5``-seconds job across 24
    hours would be 17280 engine steps for information the field sets
    already hold.  Re-parse the resolved source (always plain dialect,
    so no hash key is needed) with the seconds column pinned to 0 and
    weight each matched minute by how many seconds it fires on.
    """
    fields = tab.resolved_source.split()
    if len(fields) == 7:
        return (
            CronTab(" ".join(["0"] + fields[1:])),
            len(tab.seconds),
        )
    return tab, 1


def _local_tzinfo() -> datetime.tzinfo:
    """The scheduler's frame for an entry on the local clock."""
    return LOCAL_ZONE


def _walk_frame(
    zone: datetime.tzinfo, start: datetime.datetime, end: datetime.datetime
) -> datetime.tzinfo:
    """``zone`` for a fire walk over ``[start, end)``.

    The host clock becomes the fixed offset :meth:`LocalZone.fixed_frame`
    vouches for through ``end``: no gap or fold can then touch the walk,
    so the engine's fixed-offset path answers the same instants at a
    fraction of the cost.  Any other zone passes through.
    """
    if not isinstance(zone, LocalZone):
        return zone
    fixed, good_to = zone.fixed_frame(start, until=end)
    return zone if fixed is None or good_to < end else fixed


def _walk_fires(
    tab: CronTab,
    zone: datetime.tzinfo,
    probe: datetime.datetime,
    end: datetime.datetime,
) -> Iterator[datetime.datetime]:
    """Every fire of ``tab`` in ``zone`` strictly after ``probe`` and
    before ``end``, in order: :meth:`CronTab.occurrences` cut at ``end``.

    The host clock is walked frame by frame: each stretch
    :meth:`LocalZone.fixed_frame` vouches for takes the engine's
    fixed-offset path, and only the bracket around a transition walks
    aware, so a window holding one pays the aware path for that bracket
    alone rather than for the whole window.  Each segment resumes one
    second before the previous one's cut, so a fire exactly on the cut
    is yielded once.  A fire's ``tzinfo`` is the frame it was found in.
    """
    if not isinstance(zone, LocalZone):
        for when in tab.occurrences(probe.astimezone(zone)):
            if when >= end:
                return
            yield when
        return
    seed, at = probe, probe
    while True:
        fixed, good_to = zone.fixed_frame(at, until=end)
        stop = min(good_to, end) if good_to > at else end
        frame = zone if fixed is None else fixed
        for when in tab.occurrences(seed.astimezone(frame)):
            if when >= stop:
                break
            yield when
        if stop >= end:
            return
        at, seed = stop, stop - _ONE_SECOND


def _fire_cells(
    entries: Sequence[ScheduleEntry],
    start: datetime.datetime,
    hours: int,
    tz: datetime.tzinfo,
    names: bool = True,
) -> tuple[
    list[list[int]],
    dict[tuple[int, int], list[str]],
    list[set[str]],
]:
    """Walk every entry's fires over ``[start, start+hours)``.

    Returns the 24x60 grid of fire counts keyed by the DISPLAY zone's
    civil (hour, minute) label, the per-cell job names (capped at
    ``_NAME_CAP``), and the set of jobs firing at each minute-of-hour.
    Enumerates real instants through the engine's own
    :meth:`CronTab.occurrences`, so DST behavior matches the scheduler:
    on a fall-back day both real fires of a repeated wall time land in
    (and truthfully double-count at) the same cell.

    ``names=False`` returns the grid alone, with an empty ``cell_jobs``
    and empty per-minute sets, for the callers that read only the grid
    (:func:`suggest_slot`): the per-cell name bookkeeping is most of the
    work and none of their answer.
    """
    end = start + datetime.timedelta(hours=hours)
    local_tz = _local_tzinfo()
    tz = _walk_frame(tz, start, end)
    grid = [[0] * 60 for _ in range(24)]
    cell_jobs: dict[tuple[int, int], list[str]] = {}
    minute_jobs: list[set[str]] = [set() for _ in range(60)]
    cap = hours * 60 + 2  # backstop; a minute-granular walk cannot exceed it
    # A fleet duplicates schedules heavily (the whole reason this heatmap
    # exists), and the occurrence walk depends only on the schedule and the
    # zone, never the job name.  So walk each distinct (resolved_source,
    # zone) once into a list of civil (hour, minute) labels, and group
    # the replay too: every entry sharing a walk contributes the same fire
    # to the same cell, so one pass adding `weight * members` per fire is
    # exact, order-independent and O(distinct schedules x fires) rather
    # than O(jobs x fires).  ``unwalkable`` marks a schedule that failed
    # :func:`_minute_tab`, so its entries are skipped without re-raising.
    # Everything here is per call: no cross-request state.
    walk_cache: dict[_WalkKey, tuple[list[tuple[int, int]], int]] = {}
    unwalkable: set[_WalkKey] = set()
    members: dict[_WalkKey, list[str]] = {}
    keys: list[_WalkKey] = []
    for entry in entries:
        zone = entry.timezone or local_tz
        # the slot, not the property (one Python call per entry at scale)
        key = (entry.tab._resolved, zone)
        keys.append(key)  # kept aligned with ``entries``, skips included
        # ``members`` and ``walk_cache`` hold the same keys, so one probe
        # answers both
        group = members.get(key)
        if group is not None:
            group.append(entry.name)
            continue
        if key in unwalkable:  # pragma: no cover - defensive
            continue
        try:
            mtab, weight = _minute_tab(entry.tab)
        except (ValueError, KeyError):  # pragma: no cover - defensive
            unwalkable.add(key)
            continue
        cells: list[tuple[int, int]] = []
        walked = 0
        for when in _walk_fires(mtab, zone, start, end):
            if walked >= cap:  # pragma: no cover - backstop
                break
            walked += 1
            label = when.astimezone(tz)
            cells.append((label.hour, label.minute))
        walk_cache[key] = (cells, weight)
        members[key] = [entry.name]
    for key, group in members.items():
        cells, weight = walk_cache[key]
        share = weight * len(group)
        for hour, minute in cells:
            grid[hour][minute] += share
        if names:
            for minute in {minute for _hour, minute in cells}:
                minute_jobs[minute].update(group)
    if names:
        _fill_cell_jobs(entries, keys, walk_cache, cell_jobs)
    return grid, cell_jobs, minute_jobs


def _fill_cell_jobs(
    entries: Sequence[ScheduleEntry],
    keys: Sequence[_WalkKey],
    walk_cache: dict[_WalkKey, tuple[list[tuple[int, int]], int]],
    cell_jobs: dict[tuple[int, int], list[str]],
) -> None:
    """Fill the per-cell name samples, in the caller's entry order.

    Unlike the grid and the per-minute sets, this one cannot be grouped
    by schedule: each list is insertion-ordered and truncated at
    ``_NAME_CAP``, so replaying a whole group at a time would reorder the
    sample of any cell two DIFFERENT schedules share, which is exactly
    the "who collides here" answer the panel shows.  The pass stays per
    entry over each schedule's DISTINCT cells, and drops those cells as
    they fill: once every cell a schedule touches is capped, its
    remaining entries cannot change any list and are skipped outright,
    which is what keeps a fleet of per-minute jobs from paying 1440
    lookups per entry.
    """
    pending = {
        key: list(dict.fromkeys(cells))
        for key, (cells, _weight) in walk_cache.items()
    }
    for entry, key in zip(entries, keys, strict=True):
        remaining = pending.get(key)
        if not remaining:
            continue
        name = entry.name
        keep = None  # rebuilt only once a cell of this schedule fills up
        for index, cell in enumerate(remaining):
            at_cell = cell_jobs.setdefault(cell, [])
            if len(at_cell) < _NAME_CAP:
                if name not in at_cell:
                    at_cell.append(name)
                if len(at_cell) < _NAME_CAP:
                    if keep is not None:
                        keep.append(cell)
                    continue
            if keep is None:
                keep = remaining[:index]
        if keep is not None:
            pending[key] = keep


def schedule_pressure(
    entries: Sequence[ScheduleEntry],
    start: datetime.datetime | None = None,
    hours: int = PRESSURE_DEFAULT_HOURS,
    tz: datetime.tzinfo | None = None,
) -> dict[str, Any]:
    """The fleet's collision heatmap: every fire over the next 24 hours.

    Enumerates each entry's fire instants over ``[start, start+hours)``
    with the scheduler's own engine and buckets them by the civil
    (hour, minute) label in ``tz`` (UTC by default), answering "37 jobs
    fire at :00 and minute 23 is empty" with data instead of vibes.

    The payload is JSON-ready: ``grid`` is 24 rows (hour of day) of 60
    fire counts (minute), ``by_minute_jobs``/``by_minute_fires`` collapse
    it to the 60-bin histogram the dashboards draw, ``top_cells`` names
    the worst offenders (job names capped at ``_NAME_CAP`` per cell) and
    ``empty_minutes`` lists the minutes nothing fires on.  Fire COUNTS
    weigh sub-minute schedules by their fires per matched minute; the
    per-minute JOB counts stay distinct job names.
    """
    zone = tz or datetime.UTC
    if start is None:
        start = datetime.datetime.now(datetime.UTC)
    hours = max(1, min(int(hours), PRESSURE_MAX_HOURS))
    grid, cell_jobs, minute_jobs = _fire_cells(entries, start, hours, zone)
    # zip(*grid) walks the 24x60 grid once, one column tuple per minute
    by_minute_fires = [sum(column) for column in zip(*grid, strict=True)]
    by_minute_jobs = [len(minute_jobs[minute]) for minute in range(60)]
    by_hour = [sum(row) for row in grid]
    busiest = max(
        range(60), key=lambda m: (by_minute_jobs[m], by_minute_fires[m])
    )
    empty = [m for m in range(60) if by_minute_fires[m] == 0]
    ranked = sorted(
        cell_jobs,
        key=lambda cell: (-grid[cell[0]][cell[1]], cell),
    )
    top_cells = [
        {
            "hour": hour,
            "minute": minute,
            "fires": grid[hour][minute],
            "jobs": cell_jobs[(hour, minute)],
        }
        for hour, minute in ranked[:6]
    ]
    return {
        "start": start.astimezone(zone).isoformat(),
        "hours": hours,
        "timezone": str(zone),
        "jobs": len(entries),
        "total_fires": sum(by_hour),
        "grid": grid,
        "by_minute_fires": by_minute_fires,
        "by_minute_jobs": by_minute_jobs,
        "by_hour": by_hour,
        "busiest_minute": {
            "minute": busiest,
            "jobs": by_minute_jobs[busiest],
            "fires": by_minute_fires[busiest],
        },
        "empty_minutes": empty,
        "top_cells": top_cells,
    }


def _tz_label(timezone: datetime.tzinfo | None) -> str:
    return str(timezone) if timezone is not None else "local"


def _semantic_key(tab: CronTab, tz_label: str) -> tuple[Any, ...]:
    """A hashable stand-in for the engine's semantic ``==``, per zone.

    Two CronTabs are equal exactly when every parsed field set matches
    (see :meth:`CronTab.__eq__`); this tuple lists the same twelve fields
    in the same order, so grouping by it groups by "fires on the
    identical instants".  The zone label rides along in the one tuple
    rather than being concatenated by the caller, because two identical
    schedules in different zones never fire together anyway.

    The fields are read off the slots, the way ``__eq__`` compares them,
    rather than through the twelve property accessors that hand the same
    objects back: at fleet scale those are twelve Python calls per entry.
    A renamed slot fails loudly here (and in every duplicate-schedule
    test) rather than drifting.
    """
    return (
        tab._seconds,
        tab._minutes,
        tab._hours,
        tab._dom,
        tab._dom_last_offsets,
        tab._dom_nearest,
        tab._dom_last_weekday,
        tab._months,
        tab._dow,
        tab._dow_last,
        tab._dow_nth,
        tab._years,
        tz_label,
    )


def duplicate_schedules(
    entries: Sequence[ScheduleEntry],
) -> list[dict[str, Any]]:
    """Groups of jobs whose schedules fire on the identical instants.

    Grouping is SEMANTIC, by the engine's own equality, so ``*/5``,
    ``0-59/5`` and an ``H`` slot that happens to resolve to the same set
    all land in one group; and it includes the resolved timezone, so two
    ``0 0 * * *`` jobs in different zones (which never fire together) do
    NOT count as duplicates.  Each group reports the most common source
    spelling, a description of the shared schedule, and the member job
    names; groups of one are omitted.  Sorted largest first.
    """
    groups: dict[tuple[Any, ...], list[ScheduleEntry]] = {}
    for entry in entries:
        key = _semantic_key(entry.tab, _tz_label(entry.timezone))
        groups.setdefault(key, []).append(entry)
    out: list[dict[str, Any]] = []
    for members in groups.values():
        if len(members) < 2:
            continue
        # the slots, as in _semantic_key: str() and the property return
        # the same strings at a call each
        sources = Counter(entry.tab._source for entry in members)
        resolved = Counter(entry.tab._resolved for entry in members)
        out.append(
            {
                "expression": sources.most_common(1)[0][0],
                "description": describe_cron(resolved.most_common(1)[0][0]),
                "timezone": _tz_label(members[0].timezone),
                "count": len(members),
                "jobs": sorted(entry.name for entry in members),
            }
        )
    out.sort(key=lambda group: (-group["count"], group["expression"]))
    return out


def _circular_distance(a: int, b: int, span: int) -> int:
    return min((a - b) % span, (b - a) % span)


def suggest_slot(
    entries: Sequence[ScheduleEntry],
    period: str = "hourly",
    start: datetime.datetime | None = None,
    tz: datetime.tzinfo | None = None,
    grid: list[list[int]] | None = None,
) -> dict[str, Any]:
    """The least-loaded slot for a new job, from the fleet's real fires.

    ``period="hourly"`` picks a minute (a ``<m> * * * *`` schedule),
    ``period="daily"`` a minute and hour (``<m> <h> * * *``), scored on
    the same 24-hour fire walk as :func:`schedule_pressure`.  Ties break
    toward the slot circularly FARTHEST from the busiest one (on an idle
    fleet that lands mid-hour, away from the :00 stampede the outside
    world defaults to), then toward the earliest slot, so the answer is
    deterministic.  ``alternatives`` lists the two runners-up, and
    ``hash_hint`` names the ``H`` spelling that would keep spreading
    future jobs without anyone picking slots by hand.

    ``grid`` skips the walk: pass the 24x60 ``grid`` of a
    :func:`schedule_pressure` payload computed for the SAME entries, zone
    and a 24-hour window, so a caller wanting the heatmap plus both
    suggestions pays for one enumeration instead of three.
    """
    if period not in ("hourly", "daily"):
        raise ValueError(
            "period must be 'hourly' or 'daily', got {!r}".format(period)
        )
    zone = tz or datetime.UTC
    if start is None:
        start = datetime.datetime.now(datetime.UTC)
    if grid is None:
        # only the grid is scored below, so the walk skips the per-cell
        # and per-minute name bookkeeping entirely
        grid, _cells, _minute_jobs = _fire_cells(
            entries, start, 24, zone, names=False
        )
    if period == "hourly":
        loads = [sum(column) for column in zip(*grid, strict=True)]
        busiest = max(range(60), key=lambda m: (loads[m], -m))
        order = sorted(
            range(60),
            key=lambda m: (
                loads[m],
                -_circular_distance(m, busiest, 60),
                m,
            ),
        )
        slots = [
            {
                "minute": minute,
                "expression": "{} * * * *".format(minute),
                "fires_in_window": loads[minute],
            }
            for minute in order[:3]
        ]
        busiest_out: dict[str, Any] = {
            "minute": busiest,
            "fires_in_window": loads[busiest],
        }
        hash_hint = "H * * * *"
    else:
        loads_by_cell = {
            (hour, minute): grid[hour][minute]
            for hour in range(24)
            for minute in range(60)
        }
        busiest_cell = max(
            loads_by_cell,
            key=lambda cell: (loads_by_cell[cell], -cell[0], -cell[1]),
        )
        busiest_of_day = busiest_cell[0] * 60 + busiest_cell[1]
        order_cells = sorted(
            loads_by_cell,
            key=lambda cell: (
                loads_by_cell[cell],
                -_circular_distance(
                    cell[0] * 60 + cell[1], busiest_of_day, 1440
                ),
                cell,
            ),
        )
        slots = [
            {
                "hour": hour,
                "minute": minute,
                "expression": "{} {} * * *".format(minute, hour),
                "fires_in_window": loads_by_cell[(hour, minute)],
            }
            for hour, minute in order_cells[:3]
        ]
        busiest_out = {
            "hour": busiest_cell[0],
            "minute": busiest_cell[1],
            "fires_in_window": loads_by_cell[busiest_cell],
        }
        hash_hint = "H H * * *"
    suggestion = slots[0]
    return {
        "period": period,
        "timezone": str(zone),
        "based_on": {
            "jobs": len(entries),
            "start": start.astimezone(zone).isoformat(),
            "hours": 24,
        },
        **suggestion,
        "busiest": busiest_out,
        "alternatives": slots[1:],
        "hash_hint": hash_hint,
    }

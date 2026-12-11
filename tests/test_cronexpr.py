"""The in-house cron engine matches the library it replaced, vector by vector.

``tests/data/cron_golden.json`` records what the legacy ``crontab``
(parse-crontab) package did for every expression in the corpus: whether it
parsed, ``next()`` from fixed naive and timezone-aware instants, ``test()``
over fixed datetimes, and semantic-equality verdicts.  These tests replay
every vector against :mod:`cronstable.cronexpr` -- a full compatibility proof
that needs no copy of the old package (the vectors are program OUTPUT, not
code).  Two deliberate exceptions: the ``aware_next`` vectors pin the
in-house engine's real-instant DST policy, because at a DST edge the legacy
library can answer a NEGATIVE delay; and entries flagged ``"extension"``
hold the ``L-n``, ``nW``/``LW`` and ``d#n`` day forms and the ``@midnight``
nickname, all of which the legacy library rejected, their vectors recorded
from the in-house engine, so the replay pins the extended dialect the same
way.  Regenerate/extend the vectors with ``tests/gen_cron_golden.py``.

If the old package happens to be importable (a dev machine, never CI), a live
differential test ALSO cross-checks every vector directly, so corpus edits
that predate a regeneration still get caught.
"""

import datetime
import json
import os
from zoneinfo import ZoneInfo

import pytest

from cronstable import cronexpr
from cronstable.cronexpr import CronTab
from tests._helpers import _pin_host_zone

UTC = datetime.UTC

# next() deltas are compared to a nanosecond: the legacy library computed
# its float seconds along a different arithmetic path, so a microsecond
# `now` can disagree in the last bits (1.999999 vs 1.9999989999999999).
# Real divergences are at least one whole microsecond.
_TOL = 1e-9


def _close(got, expected):
    if got is None or expected is None:
        return got is None and expected is None
    return abs(got - expected) < _TOL


GOLDEN = os.path.join(os.path.dirname(__file__), "data", "cron_golden.json")

with open(GOLDEN, encoding="utf-8") as _f:
    _G = json.load(_f)

_EXPRS = sorted(_G["exprs"])


def _aware(spec):
    dt = datetime.datetime.fromisoformat(spec["dt"])
    return dt.replace(tzinfo=ZoneInfo(spec["tz"]), fold=spec["fold"])


@pytest.mark.parametrize("expr", _EXPRS)
def test_golden(expr):
    entry = _G["exprs"][expr]
    if not entry["ok"]:
        with pytest.raises(ValueError):
            CronTab(expr)
        return
    ct = CronTab(expr)
    for now_s, expected in zip(
        _G["naive_next_nows"], entry["next"], strict=True
    ):
        got = ct.next(
            now=datetime.datetime.fromisoformat(now_s), default_utc=True
        )
        assert _close(got, expected), "next({}) for {!r}: {} != {}".format(
            now_s, expr, got, expected
        )
    for spec, expected in zip(
        _G["aware_next_nows"], entry["aware_next"], strict=True
    ):
        got = ct.next(now=_aware(spec), default_utc=False)
        assert _close(got, expected), "next({}) for {!r}: {} != {}".format(
            spec, expr, got, expected
        )
    for dt_s, expected in zip(_G["test_dts"], entry["test"], strict=True):
        got = ct.test(datetime.datetime.fromisoformat(dt_s))
        assert got is expected, "test({}) for {!r}".format(dt_s, expr)


def test_golden_equality():
    for pair in _G["equality"]:
        got = CronTab(pair["a"]) == CronTab(pair["b"])
        assert got is pair["equal"], "{a!r} == {b!r}".format(**pair)


def test_next_returns_float_and_none():
    ct = CronTab("* * * * *")
    value = ct.next(
        now=datetime.datetime(2026, 1, 7, 12, 0, 30), default_utc=True
    )
    assert isinstance(value, float) and value == 30.0
    gone = CronTab("0 0 1 1 * 2020")
    assert (
        gone.next(now=datetime.datetime(2026, 1, 7), default_utc=True) is None
    )


def test_unhashable_like_the_old_class():
    with pytest.raises(TypeError):
        hash(CronTab("* * * * *"))


def test_eq_against_other_types():
    assert (CronTab("* * * * *") == "* * * * *") is False
    assert (CronTab("* * * * *") != "* * * * *") is True


def test_str_is_stable_and_normalized():
    # The dag scheduler embeds str(schedule) in its reload signature; two
    # parses of the same expression must stringify identically.
    assert str(CronTab("*/5  *   * * *")) == "*/5 * * * *"
    assert str(CronTab("*/5 * * * *")) == str(CronTab("*/5 * * * *"))
    assert str(CronTab("@daily")) == "@daily"
    assert repr(CronTab("@daily")) == "CronTab('@daily')"


def test_every_nickname_parses_to_its_five_field_expansion():
    # the table is the whole grammar of the @ forms: each key, in any
    # letter case and with outer whitespace, is the schedule its
    # expansion spells, and its lowercased name is the source
    assert sorted(cronexpr._MACROS) == [
        "@annually",
        "@daily",
        "@hourly",
        "@midnight",
        "@monthly",
        "@weekly",
        "@yearly",
    ]
    for nickname, fields in cronexpr._MACROS.items():
        tab = CronTab(nickname)
        assert tab == CronTab(fields), nickname
        assert str(tab) == nickname
        for spelling in (nickname.upper(), "  %s\n" % nickname.title()):
            other = CronTab(spelling)
            assert other == tab, spelling
            assert str(other) == nickname, spelling


def test_midnight_is_a_synonym_of_daily():
    # man 5 crontab lists @midnight beside @daily: one schedule under two
    # names, each keeping its own spelling as the source text
    midnight, daily = CronTab("@midnight"), CronTab("@daily")
    assert midnight == daily
    assert midnight == CronTab("0 0 * * *")
    assert (str(midnight), str(daily)) == ("@midnight", "@daily")
    assert repr(midnight) == "CronTab('@midnight')"
    assert midnight.resolved_source == "@midnight"
    assert midnight.resolved_differs is False
    assert (midnight.minutes, midnight.hours) == (
        frozenset({0}),
        frozenset({0}),
    )
    now = datetime.datetime(2026, 1, 7, 12, 0, 30)
    assert midnight.next(now=now, default_utc=True) == 43170.0
    assert midnight.prev(now=now, default_utc=True) == 43230.0
    ny = ZoneInfo("America/New_York")
    start = datetime.datetime(2026, 3, 7, 12, 0, tzinfo=ny)
    fires = [next(iter(tab.occurrences(start))) for tab in (midnight, daily)]
    assert fires[0] == fires[1] == datetime.datetime(2026, 3, 8, tzinfo=ny)
    assert midnight.test(datetime.datetime(2026, 1, 8)) is True
    assert midnight.test(datetime.datetime(2026, 1, 8, 0, 1)) is False


def test_midnight_carries_no_hash_item():
    # the h in the name follows a g, so it never opens an H item: the
    # nickname parses the same with a hash key, without one, and with
    # the empty key the crontab sniffer passes
    plain = CronTab("@midnight")
    for key in ("a-job", ""):
        keyed = CronTab("@midnight", hash_key=key)
        assert keyed == plain
        assert keyed.resolved_source == "@midnight"
        assert keyed.resolved_differs is False


def test_unknown_nicknames_stay_errors():
    # only the table's names are nicknames; a near miss, a nickname with
    # trailing fields, and @reboot (the scheduler's own word, which never
    # reaches this parser) all fail the field count
    for text in (
        "@midnite",
        "@noon",
        "@midnight *",
        "@midnight @midnight",
        "@reboot",
        "@",
    ):
        with pytest.raises(ValueError, match="@-nickname"):
            CronTab(text)


def test_aware_test_reads_civil_fields():
    ny = ZoneInfo("America/New_York")
    ct = CronTab("30 2 * * *")
    assert ct.test(datetime.datetime(2026, 1, 7, 2, 30, tzinfo=ny))
    assert not ct.test(datetime.datetime(2026, 1, 7, 7, 30, tzinfo=ny))


def test_now_omitted_uses_wall_clock():
    # Not covered by the (deterministic) goldens: with no `now`, the engine
    # reads the current wall clock -- UTC when default_utc says so.
    value = CronTab("* * * * *").next(default_utc=True)
    assert value is not None and 0 < value <= 60
    value = CronTab("* * * * *").next(default_utc=False)
    assert value is not None and 0 < value <= 60


def test_live_differential_against_old_library():
    """Compare every golden test case with the original cron library.

    The legacy package is a development dependency in pyproject.toml.
    tests/test_dev_deps_parity.py fails if it is missing, so a skipped
    comparison cannot produce a successful CI result.
    """
    old = pytest.importorskip("crontab")
    for expr in _EXPRS:
        entry = _G["exprs"][expr]
        try:
            old_ct = old.CronTab(expr)
        except ValueError:
            # The old library must reject exactly the entries recorded as
            # errors PLUS the flagged dialect extensions (whose vectors
            # came from the in-house engine; test_golden covers them).
            assert not entry["ok"] or entry.get("extension"), expr
            continue
        assert entry["ok"] and not entry.get("extension"), expr
        new_ct = CronTab(expr)
        for now_s in _G["naive_next_nows"]:
            now = datetime.datetime.fromisoformat(now_s)
            assert _close(
                new_ct.next(now=now, default_utc=True),
                old_ct.next(now=now, default_utc=True),
            ), (expr, now_s)
        for spec, pinned in zip(
            _G["aware_next_nows"], entry["aware_next"], strict=True
        ):
            now = _aware(spec)
            old_value = old_ct.next(now=now, default_utc=False)
            if not _close(old_value, pinned):
                # Intentional divergence: at a DST edge the legacy library
                # answers with civil arithmetic (even a negative delay);
                # the aware vectors pin the in-house real-instant policy,
                # and test_golden already holds the engine to them.
                continue
            assert _close(
                new_ct.next(now=now, default_utc=False), old_value
            ), (expr, spec)
        for dt_s in _G["test_dts"]:
            dt = datetime.datetime.fromisoformat(dt_s)
            assert new_ct.test(dt) is bool(old_ct.test(dt)), (expr, dt_s)


# ---------------------------------------------------------------------------
# prev(): the backward mirror of next()
# ---------------------------------------------------------------------------


def test_prev_basic_and_strictly_before():
    ct = CronTab("30 9 * * *")
    ago = ct.prev(
        now=datetime.datetime(2026, 7, 18, 12, 0), default_utc=True
    )
    assert ago == 2.5 * 3600
    # an instant that matches "now" yields the PREVIOUS occurrence, the
    # mirror of next()'s strictly-future rule
    ago = ct.prev(now=datetime.datetime(2026, 7, 18, 9, 30), default_utc=True)
    assert ago == 86400.0


def test_prev_microseconds_round_toward_the_match():
    ct = CronTab("* * * * *")
    # 12:00:00.5 is strictly after 12:00:00, so :00 is the previous match
    ago = ct.prev(
        now=datetime.datetime(2026, 7, 18, 12, 0, 0, 500000),
        default_utc=True,
    )
    assert ago == 0.5


def test_prev_none_when_nothing_earlier():
    assert (
        CronTab("0 0 1 1 * 2030").prev(
            now=datetime.datetime(2026, 1, 1), default_utc=True
        )
        is None
    )
    # nothing strictly before the 1970 floor
    assert (
        CronTab("* * * * *").prev(
            now=datetime.datetime(1970, 1, 1, 0, 0, 0), default_utc=True
        )
        is None
    )


def test_prev_past_year_column_is_reachable():
    ago = CronTab("0 0 1 1 * 2020").prev(
        now=datetime.datetime(2020, 1, 2), default_utc=True
    )
    assert ago == 86400.0


def test_prev_aware_returns_true_elapsed_across_fall_back():
    ny = ZoneInfo("America/New_York")
    # 2026-11-01: 01:30 EDT fired at 05:30Z; from 03:00 EST (08:00Z) the
    # civil gap is 1.5h but the true elapsed time is 2.5h
    ago = CronTab("30 1 * * *").prev(
        now=datetime.datetime(2026, 11, 1, 3, 0, tzinfo=ny)
    )
    assert ago == 2.5 * 3600


def test_prev_aware_past_horizon_is_bounded_and_correct():
    # No occurrence lives past the 2099 horizon, so an aware ``now`` far
    # beyond it must NOT step the backward scan one fire at a time from
    # ``now`` down to 2099 (~1.8s of CPU per year for a per-minute schedule
    # -- hours of event-loop starvation for at=9999, reachable via a
    # schema-valid MCP/web ``at`` argument): the scan starts at the
    # horizon's edge instead.
    import time as _time

    ny = ZoneInfo("America/New_York")
    ct = CronTab("* * * * *")
    started = _time.perf_counter()
    ago = ct.prev(now=datetime.datetime(9999, 1, 1, tzinfo=ny))
    assert _time.perf_counter() - started < 2.0
    # the answer is the real fire set's last member: 2099-12-31 23:59 local
    now_utc = datetime.datetime(9999, 1, 1, tzinfo=ny).astimezone(datetime.UTC)
    last = (now_utc - datetime.timedelta(seconds=ago)).astimezone(ny)
    assert last.replace(tzinfo=None) == datetime.datetime(2099, 12, 31, 23, 59)


def test_prev_next_round_trip():
    ct = CronTab("*/15 2-4 * * mon-fri")
    now = datetime.datetime(2026, 7, 15, 13, 37, 21)
    delay = ct.next(now=now, default_utc=True)
    fire = now + datetime.timedelta(seconds=delay)
    assert ct.test(fire)
    # one second past the fire, prev() finds it again
    ago = ct.prev(
        now=fire + datetime.timedelta(seconds=1), default_utc=True
    )
    assert ago == 1.0


# ---------------------------------------------------------------------------
# occurrences(): iteration that matches the scheduler's own stepping
# ---------------------------------------------------------------------------


def _accumulate(ct, start, count):
    """The pre-occurrences() algorithm: step an aware now through next()."""
    fires = []
    current = start
    for _ in range(count):
        delay = ct.next(current)
        if delay is None:
            break
        current = (
            current.astimezone(datetime.UTC)
            + datetime.timedelta(seconds=delay)
        ).astimezone(current.tzinfo)
        fires.append(current)
    return fires


@pytest.mark.parametrize(
    "expr",
    ["*/5 * * * *", "30 2 * * *", "0 0 l * *", "15 14 1 * *", "30 1 * * 0"],
)
def test_occurrences_equals_stepping_next_across_dst(expr):
    ny = ZoneInfo("America/New_York")
    ct = CronTab(expr)
    start = datetime.datetime(2026, 3, 1, 12, 0, tzinfo=ny)
    got = []
    for when in ct.occurrences(start):
        got.append(when)
        if len(got) >= 120:
            break
    assert got == _accumulate(ct, start, 120)


def test_occurrences_spring_forward_fires_once_at_shifted_label():
    ny = ZoneInfo("America/New_York")
    ct = CronTab("30 2 * * *")
    start = datetime.datetime(2026, 3, 7, 12, 0, tzinfo=ny)
    it = ct.occurrences(start)
    first, second = next(it), next(it)
    # 02:30 does not exist on 2026-03-08; the fire lands at 07:30Z, whose
    # wall label is 03:30 EDT, and the day yields exactly one fire
    assert first.astimezone(datetime.UTC) == datetime.datetime(
        2026, 3, 8, 7, 30, tzinfo=datetime.UTC
    )
    assert (first.hour, first.minute) == (3, 30)
    assert second.astimezone(datetime.UTC) == datetime.datetime(
        2026, 3, 9, 6, 30, tzinfo=datetime.UTC
    )


def test_occurrences_fall_back_first_occurrence_only():
    ny = ZoneInfo("America/New_York")
    ct = CronTab("30 1 * * *")
    start = datetime.datetime(2026, 10, 31, 12, 0, tzinfo=ny)
    it = ct.occurrences(start)
    first, second = next(it), next(it)
    utc = datetime.UTC
    # 01:30 EDT (05:30Z), and NOT again at 01:30 EST (06:30Z); the next
    # fire is the following day, 25 real hours later
    assert first.astimezone(utc) == datetime.datetime(
        2026, 11, 1, 5, 30, tzinfo=utc
    )
    assert second.astimezone(utc) == datetime.datetime(
        2026, 11, 2, 6, 30, tzinfo=utc
    )


def test_occurrences_naive_and_exhaustion():
    fires = list(
        CronTab("0 0 1 1 * 2027").occurrences(datetime.datetime(2026, 6, 1))
    )
    assert fires == [datetime.datetime(2027, 1, 1)]
    assert (
        list(CronTab("0 0 30 2 *").occurrences(datetime.datetime(2026, 6, 1)))
        == []
    )


def test_occurrences_matches_test_and_is_strictly_future():
    ct = CronTab("*/20 6,18 * * *")
    start = datetime.datetime(2026, 7, 18, 6, 0)
    fires = []
    for when in ct.occurrences(start):
        fires.append(when)
        if len(fires) >= 12:
            break
    assert all(ct.test(when) for when in fires)
    assert fires[0] > start
    assert fires == sorted(fires)


# ---------------------------------------------------------------------------
# '?' (Quartz) day fields and dialect hints
# ---------------------------------------------------------------------------


def test_question_mark_reads_as_star_in_day_fields():
    assert CronTab("0 12 ? * ?") == CronTab("0 12 * * *")
    assert CronTab("0 12 ? * mon") == CronTab("0 12 * * mon")
    # a 7-field Quartz layout (identical column order) parses verbatim
    assert CronTab("0 0 12 ? * mon *") == CronTab("0 0 12 * * mon *")


def test_question_mark_rejected_outside_day_fields():
    with pytest.raises(ValueError, match="day-of-month"):
        CronTab("? 0 * * *")
    with pytest.raises(ValueError, match="day-of-month"):
        CronTab("0 ? * * *")
    # not accepted inside a list either
    with pytest.raises(ValueError):
        CronTab("0 0 1,? * *")


def test_quartz_six_field_layout_gets_a_conversion_hint():
    with pytest.raises(ValueError, match="Quartz"):
        CronTab("0 */5 * * * ?")
    with pytest.raises(ValueError, match="append a trailing"):
        CronTab("0 15 10 ? * *")


def test_wrong_field_hash_and_w_raise_with_wrong_field_hints():
    # '#' and 'W' are dialect now, but each is valid in exactly one field;
    # anywhere else the error names the right one
    with pytest.raises(ValueError, match="day-of-week field"):
        CronTab("0 0 1#2 * *")
    with pytest.raises(ValueError, match="day-of-week field"):
        CronTab("1#2 0 * * *")
    with pytest.raises(ValueError, match="day-of-month field"):
        CronTab("0 0 * * 15w")
    with pytest.raises(ValueError, match="day-of-month field"):
        CronTab("0 0 * * lw")
    with pytest.raises(ValueError, match="day-of-month field"):
        CronTab("0 0 * 15w *")


def test_quartz_trailing_l_gets_a_spelling_hint():
    with pytest.raises(ValueError, match=r"L<n>"):
        CronTab("0 0 * * 5L")
    # 'jul' is a month name, not a trailing-L weekday; no hint noise
    with pytest.raises(ValueError) as excinfo:
        CronTab("0 0 * * jul")
    assert "last-weekday" not in str(excinfo.value)


def test_weekday_names_do_not_trip_the_w_hint():
    ct = CronTab("0 0 * * wed")
    assert ct.days_of_week == frozenset({3})
    with pytest.raises(ValueError) as excinfo:
        CronTab("0 0 * * wde")  # a typo, not Quartz
    assert "Quartz" not in str(excinfo.value)


# ---------------------------------------------------------------------------
# the extension day forms: L-<n>, <n>W / LW, <d>#<n>
# ---------------------------------------------------------------------------
# Fixed 2026 anchors: Jan 1 is a Thursday, so Jan has Fridays 2/9/16/23/30
# and its 31st is a Saturday; Feb 1 is a Sunday; May 31 and Aug 1 fall on
# Sunday and Saturday.  The golden extension vectors sweep the grids; these
# spell out the semantics on hand-checked dates.


def _matches(expr, *ymd):
    return CronTab(expr).test(datetime.datetime(*ymd))


def test_nth_weekday_matches_only_that_occurrence():
    assert _matches("0 0 * * 5#3", 2026, 1, 16)  # third Friday
    assert not _matches("0 0 * * 5#3", 2026, 1, 9)
    assert not _matches("0 0 * * 5#3", 2026, 1, 23)
    assert _matches("0 0 * * 1#2", 2026, 1, 12)  # second Monday
    assert _matches("0 0 * * fri#3", 2026, 1, 16)  # names resolve too


def test_nth_weekday_fifth_occurrence_and_fold():
    # five Sundays in Mar 2026 (1/8/15/22/29); Jan has only four
    assert _matches("0 0 * * 0#5", 2026, 3, 29)
    assert not _matches("0 0 * * 0#5", 2026, 1, 25)
    assert CronTab("0 0 * * 7#1") == CronTab("0 0 * * 0#1")
    assert CronTab("0 0 * * fri#3") == CronTab("0 0 * * 5#3")


def test_nearest_weekday_stays_put_on_weekdays():
    assert _matches("0 0 15W * *", 2026, 1, 15)  # a Thursday
    assert not _matches("0 0 15W * *", 2026, 1, 14)


def test_nearest_weekday_saturday_resolves_to_friday():
    assert _matches("0 0 17W * *", 2026, 1, 16)  # Sat 17th -> Fri 16th
    assert not _matches("0 0 17W * *", 2026, 1, 17)


def test_nearest_weekday_sunday_resolves_to_monday():
    assert _matches("0 0 1W 2 *", 2026, 2, 2)  # Sun the 1st -> Mon the 2nd
    assert not _matches("0 0 1W 2 *", 2026, 2, 1)


def test_nearest_weekday_flips_inward_at_month_edges():
    # Sat Aug 1: backward would leave the month, so Monday the 3rd
    assert _matches("0 0 1W 8 *", 2026, 8, 3)
    assert not _matches("0 0 1W 8 *", 2026, 8, 1)
    # Sun May 31 is the final day: forward would leave, so Friday the 29th
    assert _matches("0 0 31W 5 *", 2026, 5, 29)
    assert not _matches("0 0 31W 5 *", 2026, 5, 31)


def test_nearest_weekday_day_beyond_month_never_fires():
    assert (
        CronTab("0 0 31W 4 *").next(
            now=datetime.datetime(2026, 1, 1), default_utc=True
        )
        is None
    )


def test_last_weekday_of_month():
    assert _matches("0 0 LW * *", 2026, 1, 30)  # Jan 31 is a Saturday
    assert not _matches("0 0 LW * *", 2026, 1, 31)
    assert _matches("0 0 LW 8 *", 2026, 8, 31)  # a Monday, stays put
    assert _matches("0 0 LW 5 *", 2026, 5, 29)  # May 31 is a Sunday


def test_last_day_offsets():
    assert _matches("0 0 L-3 * *", 2026, 1, 28)
    assert _matches("0 0 L-3 2 *", 2026, 2, 25)
    assert _matches("0 0 L-30 * *", 2026, 1, 1)
    # 28 - 30 < 1: no such day in February
    assert not any(
        CronTab("0 0 L-30 2 *").test(datetime.datetime(2026, 2, d))
        for d in range(1, 29)
    )


def test_extension_forms_are_ordinary_list_items():
    assert _matches("0 0 1,15W,L * *", 2026, 1, 1)
    assert _matches("0 0 1,15W,L * *", 2026, 1, 15)
    assert _matches("0 0 1,15W,L * *", 2026, 1, 31)
    assert _matches("0 0 * * mon#1,L5", 2026, 1, 5)
    assert _matches("0 0 * * mon#1,L5", 2026, 1, 30)


def test_extension_forms_respect_the_day_and_rule():
    # 15W AND Friday: first hit from Jan 2026 is Fri May 15
    fires = CronTab("0 0 15W * fri").occurrences(
        datetime.datetime(2026, 1, 1)
    )
    assert next(fires) == datetime.datetime(2026, 5, 15)


def test_extension_prev_and_occurrences_agree():
    tab = CronTab("0 0 * * 5#3")
    ago = tab.prev(now=datetime.datetime(2026, 2, 1), default_utc=True)
    assert ago == (
        datetime.datetime(2026, 2, 1) - datetime.datetime(2026, 1, 16)
    ).total_seconds()
    first = next(iter(tab.occurrences(datetime.datetime(2026, 1, 1))))
    assert first == datetime.datetime(2026, 1, 16)


def test_extension_properties_expose_parsed_forms():
    ct = CronTab("0 0 1,15W,L,l-3,LW * mon#1,L5,tue")
    assert ct.days_of_month == frozenset({1})
    assert ct.last_day_offsets == frozenset({0, 3})
    assert ct.last_day_of_month is True
    assert ct.nearest_weekday_days == frozenset({15})
    assert ct.last_weekday_of_month is True
    assert ct.nth_days_of_week == frozenset({(1, 1)})
    assert ct.last_days_of_week == frozenset({5})
    assert ct.days_of_week == frozenset({2})
    # legacy spellings unchanged
    assert CronTab("0 0 l * *").last_day_offsets == frozenset({0})
    assert CronTab("0 0 1 * *").last_day_of_month is False


def test_extension_errors():
    for bad in (
        "0 0 * * 5#0",
        "0 0 * * 5#6",
        "0 0 * * 1-2#3",
        "0 0 * * #3",
        "0 0 * * 5#",
        "0 0 * * 5#3#4",
        "0 0 * * 5#3/2",
        "0 0 * * mon#fri",
        "0 0 L-0 * *",
        "0 0 L-31 * *",
        "0 0 0W * *",
        "0 0 32W * *",
        "0 0 W * *",
        "0 0 15W/2 * *",
        "0 0 1-15W * *",
        "0 0 LW-3 * *",
        "0 0 l-x * *",
    ):
        with pytest.raises(ValueError):
            CronTab(bad)


# ---------------------------------------------------------------------------
# introspection properties
# ---------------------------------------------------------------------------


def test_field_set_properties():
    ct = CronTab("*/15 9-17 1,15,l * mon-fri")
    assert ct.seconds == frozenset({0})
    assert ct.minutes == frozenset({0, 15, 30, 45})
    assert ct.hours == frozenset(range(9, 18))
    assert ct.days_of_month == frozenset({1, 15})
    assert ct.last_day_of_month is True
    assert ct.months == frozenset(range(1, 13))
    assert ct.days_of_week == frozenset({1, 2, 3, 4, 5})
    assert ct.last_days_of_week == frozenset()
    assert ct.years is None


def test_field_set_properties_seconds_year_and_l_dow():
    ct = CronTab("*/10 0 0 * * l5 2027")
    assert ct.seconds == frozenset({0, 10, 20, 30, 40, 50})
    assert ct.last_days_of_week == frozenset({5})
    assert ct.years == frozenset({2027})
    # 7 (Sunday) folds to 0 in the exposed set, like matching itself
    assert CronTab("0 0 * * 7").days_of_week == frozenset({0})


# ---------------------------------------------------------------------------
# the H (hashed slot) form
# ---------------------------------------------------------------------------


def test_hash_slot_is_stable_and_semantic():
    a = CronTab("H * * * *", hash_key="backup-db")
    b = CronTab("H * * * *", hash_key="backup-db")
    assert len(a.minutes) == 1
    assert a.minutes == b.minutes
    (minute,) = a.minutes
    assert 0 <= minute <= 59
    # semantic equality against the plain spelling of the same instants,
    # which is what the scheduler's reload path compares
    assert a == CronTab("{} * * * *".format(minute))


def test_hash_algorithm_is_pinned():
    # The slot is part of the product contract: a job's hashed minute must
    # never move across releases, restarts or hosts (that predictability is
    # the whole point vs random jitter).  These literals freeze the
    # sha256 over "<field label> newline <key>"; if this test breaks, the
    # H slots of every deployed fleet just moved.
    tab = CronTab("H H H H H", hash_key="report-gen")
    assert tab.resolved_source == "43 9 21 8 6"
    assert CronTab("H * * * * * *", hash_key="tick").seconds == {9}
    assert CronTab("H/15 * * * *", hash_key="x").resolved_source == (
        "1,16,31,46 * * * *"
    )


def test_hash_step_and_range_forms():
    stepped = CronTab("H/15 * * * *", hash_key="x")
    (phase,) = {m % 15 for m in stepped.minutes}
    assert stepped.minutes == {phase, phase + 15, phase + 30, phase + 45}
    ranged = CronTab("H(0-29) * * * *", hash_key="x")
    (minute,) = ranged.minutes
    assert 0 <= minute <= 29
    both = CronTab("H(10-49)/10 * * * *", hash_key="x")
    assert len(both.minutes) == 4
    assert all(10 <= m <= 49 for m in both.minutes)


def test_hash_fields_are_salted_per_field():
    # the same key hashed in different fields draws from per-field-salted
    # values; pin one witness pair rather than asserting on distributions
    tab = CronTab("H H * * *", hash_key="report-gen")
    assert (tab.resolved_source.split()[:2]) == ["43", "9"]
    # 43 % 24 == 19 != 9: the hour is NOT the minute reduced mod 24
    assert next(iter(tab.hours)) != next(iter(tab.minutes)) % 24


def test_hash_bare_dom_stays_within_short_months():
    for key in ("a", "b", "c", "backup", "report-gen", "x7"):
        (day,) = CronTab("0 0 H * *", hash_key=key).days_of_month
        assert 1 <= day <= 28


def test_hash_resolved_source_reparses_without_a_key():
    tab = CronTab("H H(2-6) * * H", hash_key="etl")
    again = CronTab(tab.resolved_source)
    assert tab == again
    # non-H expressions resolve to themselves, byte-identical
    plain = CronTab("*/5 10-12 * * MON", hash_key="x")
    assert plain.resolved_source == str(plain) == "*/5 10-12 * * MON"
    assert CronTab("@daily", hash_key="x").resolved_source == "@daily"


def test_hash_key_does_not_change_plain_expressions():
    assert CronTab("*/5 * * * *", hash_key="a") == CronTab("*/5 * * * *")


def test_hash_next_and_occurrences_work():
    tab = CronTab("H * * * *", hash_key="backup-db")
    (minute,) = tab.minutes
    now = datetime.datetime(2026, 7, 18, 0, 0, 0)
    delay = tab.next(now=now)
    assert delay == minute * 60 or delay == (minute + 60) * 60
    first = next(iter(tab.occurrences(now)))
    assert first.minute == minute


def test_hash_errors():
    with pytest.raises(ValueError, match="hash key"):
        CronTab("H * * * *")
    with pytest.raises(ValueError, match="year field"):
        CronTab("* * * * * H", hash_key="x")
    with pytest.raises(ValueError, match="forms"):
        CronTab("H-5 * * * *", hash_key="x")
    with pytest.raises(ValueError, match="exceeds"):
        CronTab("H(0-3)/6 * * * *", hash_key="x")
    with pytest.raises(ValueError, match="start 9 > end 2"):
        CronTab("H(9-2) * * * *", hash_key="x")
    with pytest.raises(ValueError, match="out of range"):
        CronTab("H(0-99) * * * *", hash_key="x")
    # a '#' in a failed H item still carries the Quartz hint
    with pytest.raises(ValueError, match="Quartz"):
        CronTab("H#3 * * * *", hash_key="x")


# ---------------------------------------------------------------------------
# the backward walk and iteration internals: prev() / _prev_civil /
# _last_time / occurrences, plus two parse-error edges
# ---------------------------------------------------------------------------


# _prev_civil: year and month rollback branches


def test_prev_rolls_back_through_year_column():
    # base year 2026 is not in the year set {2020}; the walk drops to the
    # previous listed year, then finds Jan 1 2020 as the fire.
    ct = CronTab("0 0 1 1 * 2020")
    ago = ct.prev(now=datetime.datetime(2026, 1, 1), default_utc=True)
    assert ago == (
        datetime.datetime(2026, 1, 1) - datetime.datetime(2020, 1, 1)
    ).total_seconds()


@pytest.mark.parametrize(
    ("expr", "probe", "expected"),
    [
        # months set is {6}; from March the current-year scan finds no month
        # at or before June-that-is-<=-March, so it steps to the prior year.
        pytest.param(
            "0 0 1 6 *",
            datetime.datetime(2026, 3, 1),
            datetime.datetime(2025, 6, 1),
            id="month-rollback-crosses-year-boundary",
        ),
        # rolling back into February (every day of it) with the day sentinel
        # at 31 must clamp to the real month end (28) before scanning days.
        pytest.param(
            "0 0 * 2 *",
            datetime.datetime(2026, 3, 15),
            datetime.datetime(2026, 2, 28),
            id="month-end-clamps-the-rollback-sentinel",
        ),
        # day 15 is absent from the days below March 9, so the walk
        # decrements the month and finds Feb 15.
        pytest.param(
            "0 0 15 * *",
            datetime.datetime(2026, 3, 10),
            datetime.datetime(2026, 2, 15),
            id="scans-back-across-months-for-a-dom",
        ),
        # only January fires; from Jan 10 the same-month scan fails, month
        # decrements below 1 and wraps to December of the prior year.
        pytest.param(
            "0 0 15 1 *",
            datetime.datetime(2026, 1, 10),
            datetime.datetime(2025, 1, 15),
            id="single-month-wraps-month-below-one",
        ),
        # the seed day is the only listed day, but 08:00 sits before its
        # one fire time: the seed is spent, no earlier listed day exists,
        # and the walk moves to the previous month.
        pytest.param(
            "0 12 15 * *",
            datetime.datetime(2026, 7, 15, 8, 0),
            datetime.datetime(2026, 6, 15, 12, 0),
            id="spent-seed-day-with-no-earlier-listed-day",
        ),
    ],
)
def test_prev_civil_rollback_branches(expr, probe, expected):
    ct = CronTab(expr)
    got = ct._prev_civil(probe)
    assert got == expected


# _prev_in


def test_prev_in_returns_none_below_the_floor():
    ct = CronTab("* * * * *")
    assert CronTab._prev_in((6,), 3) is None
    assert CronTab._prev_in((2, 6, 9), 7) == 6
    # nothing strictly before the 1970 floor: the walk exhausts its years
    # and returns None.
    assert ct._prev_civil(datetime.datetime(1970, 1, 1, 0, 0, 0)) is None


# _last_time: earlier-minute selection within a matching hour


def test_prev_picks_earlier_minute_in_the_same_hour():
    # at 09:45 the most recent same-day fire of 0/30 past 9 is 09:30, which
    # forces _last_time down the minute < target branch.
    ct = CronTab("0,30 9 * * *")
    got = ct._prev_civil(datetime.datetime(2026, 7, 18, 9, 45))
    assert got == datetime.datetime(2026, 7, 18, 9, 30)


def test_last_time_earlier_hour_and_second_branches():
    ct = CronTab("0,30 8,12 * * * *")
    # target hour 10 has no matching hour; the latest hour below it (8) is
    # returned at its own last minute/second, as an (h, m, s) triple.
    assert ct._last_time(datetime.time(10, 5, 0)) == (8, 30, 0)


# prev(): now omitted, and the aware DST-gap anchor walk


def test_prev_naive_none_when_year_column_has_nothing_earlier():
    # base year 2025 is not in {2030} and no listed year precedes it, so the
    # naive walk returns None straight from the year column.
    ct = CronTab("0 0 1 1 * 2030")
    assert ct.prev(now=datetime.datetime(2026, 1, 1), default_utc=True) is None


def test_prev_aware_none_when_nothing_earlier():
    ny = ZoneInfo("America/New_York")
    ct = CronTab("0 0 1 1 * 2030")
    now = datetime.datetime(2026, 1, 1, tzinfo=ny)
    assert ct.prev(now=now) is None


def test_prev_now_omitted_uses_wall_clock():
    ct = CronTab("* * * * *")
    ago_utc = ct.prev(default_utc=True)
    ago_local = ct.prev(default_utc=False)
    assert ago_utc is not None and 0 < ago_utc <= 60
    assert ago_local is not None and 0 < ago_local <= 60


def test_prev_aware_walks_past_a_spring_forward_gap_anchor():
    ny = ZoneInfo("America/New_York")
    ct = CronTab("30 2 * * *")
    # On 2026-03-08 the 02:30 label is skipped; the fire lands at 03:30 EDT
    # (07:30Z).  From 04:00 EDT (08:00Z) the most recent real fire is that
    # shifted-label instant, 30 minutes earlier.  The backward anchor first
    # lands in the gap and must be re-walked to an anchor the zone keeps.
    now = datetime.datetime(2026, 3, 8, 4, 0, tzinfo=ny)
    ago = ct.prev(now=now)
    assert ago == 30 * 60


def test_prev_aware_true_elapsed_matches_forward_iteration():
    ny = ZoneInfo("America/New_York")
    ct = CronTab("*/30 * * * *")
    now = datetime.datetime(2026, 7, 18, 15, 47, tzinfo=ny)
    ago = ct.prev(now=now)
    # 15:30 EDT is 17 minutes back; result is the true elapsed seconds.
    assert ago == 17 * 60


# occurrences(): start omitted


def test_occurrences_start_omitted_utc_and_local():
    ct = CronTab("* * * * *")
    before_utc = datetime.datetime.now(UTC).replace(tzinfo=None)
    first_utc = next(iter(ct.occurrences(default_utc=True)))
    assert (
        isinstance(first_utc, datetime.datetime) and first_utc.tzinfo is None
    )
    assert 0 <= (first_utc - before_utc).total_seconds() <= 120

    before_local = datetime.datetime.now()
    first_local = next(iter(ct.occurrences(default_utc=False)))
    assert 0 <= (first_local - before_local).total_seconds() <= 120


# parse-error edges


def test_non_integer_step_is_rejected():
    with pytest.raises(ValueError, match="step"):
        CronTab("*/x * * * *")


def test_hash_step_must_be_positive():
    with pytest.raises(ValueError, match="positive"):
        CronTab("H/0 * * * *", hash_key="x")


# ---------------------------------------------------------------------------
# fuzzing findings: fold-aware occurrences(), and the spring-forward-shifted
# fire next()/occurrences() used to lose
# ---------------------------------------------------------------------------


def test_occurrences_honours_start_fold_no_past_fires_replayed():
    # datetime.now(zone) returns fold=1 for one hour every autumn.  The old
    # occurrences() dropped start.fold and resolved every candidate at
    # fold=0 (the FIRST leg), so from 01:30 fold=1 (06:30Z) it yielded
    # 05:45Z -- 45 minutes in the PAST -- while next() correctly said
    # 07:00Z: the dashboard preview showed a "next" fire that had already
    # happened, and missed-run detection reported a run the scheduler never
    # performed.
    utc = datetime.UTC
    ny = ZoneInfo("America/New_York")
    ct = CronTab("*/15 * * * *")
    start = datetime.datetime(2026, 11, 1, 1, 30, tzinfo=ny, fold=1)
    start_utc = start.astimezone(utc)
    first = next(iter(ct.occurrences(start)))
    assert first.astimezone(utc) > start_utc
    assert first.astimezone(utc) == datetime.datetime(
        2026, 11, 1, 7, 0, tzinfo=utc
    )
    # the cross-entry-point identity: first yield == start + next(start)
    delay = ct.next(now=start)
    assert start_utc + datetime.timedelta(seconds=delay) == first.astimezone(
        utc
    )
    # fold=0 at the same wall time is one real hour earlier and still sees
    # the remaining first-leg fires
    start0 = start.replace(fold=0)
    first0 = next(iter(ct.occurrences(start0))).astimezone(utc)
    assert first0 == datetime.datetime(2026, 11, 1, 5, 45, tzinfo=utc)


def test_next_finds_gap_shifted_fire_after_spring_forward():
    # "59 2 * * *" in New York on 2015-03-08: the 02:59 label does not
    # exist; the fire really happens at 07:59Z (wall label 03:59 EDT).
    # next() used to abandon the day as soon as now's civil label (03:00)
    # passed the schedule's label (02:59), silently dropping a fire that
    # was 59 minutes in the future -- while prev() afterwards reported it
    # as having happened.  Any daemon start or reload inside the window
    # [gap end, shifted label) lost that day's run.
    utc = datetime.UTC
    ny = ZoneInfo("America/New_York")
    ct = CronTab("59 2 * * *")
    fire_utc = datetime.datetime(2015, 3, 8, 7, 59, tzinfo=utc)

    now = datetime.datetime(2015, 3, 8, 7, 0, tzinfo=utc).astimezone(ny)
    assert now.fold == 0  # this is the gap defect, not the fold defect
    delay = ct.next(now=now)
    assert delay == 3540.0
    assert now.astimezone(utc) + datetime.timedelta(seconds=delay) == fire_utc
    # occurrences agrees with next ...
    assert next(iter(ct.occurrences(now))).astimezone(utc) == fire_utc
    # ... and prev one second after the fire reports exactly that fire, so
    # all three entry points now describe one fire set (now converted into
    # the schedule's zone: prev() evaluates in now.tzinfo)
    ago = ct.prev(
        now=(fire_utc + datetime.timedelta(seconds=1)).astimezone(ny)
    )
    assert ago == 1.0
    # past the shifted label the fire is genuinely over: tomorrow is next
    later = datetime.datetime(2015, 3, 8, 8, 0, tzinfo=utc).astimezone(ny)
    landed = later.astimezone(utc) + datetime.timedelta(
        seconds=ct.next(now=later)
    )
    assert landed == datetime.datetime(2015, 3, 9, 6, 59, tzinfo=utc)


@pytest.mark.parametrize(
    "expr", ["*/15 * * * *", "30 2 * * *", "59 2 * * *", "30 1 * * 0"]
)
@pytest.mark.parametrize("fold", [0, 1])
def test_next_first_occurrence_prev_agree_across_dst_edges(expr, fold):
    # the invariant the two DST defects broke, swept over both transition
    # days and both folds: next(now) == the first occurrences(now) yield,
    # every yield is strictly future, and prev() one second after a fire
    # finds it.
    utc = datetime.UTC
    ny = ZoneInfo("America/New_York")
    ct = CronTab(expr)
    for base in (
        datetime.datetime(2026, 3, 8),  # spring forward
        datetime.datetime(2026, 11, 1),  # fall back
    ):
        for hour in (0, 1, 2, 3, 4):
            now = base.replace(hour=hour, minute=10, tzinfo=ny, fold=fold)
            delay = ct.next(now=now)
            if delay is None:
                continue
            want = now.astimezone(utc) + datetime.timedelta(seconds=delay)
            got = next(iter(ct.occurrences(now))).astimezone(utc)
            assert got == want, (expr, now, got, want)
            assert got > now.astimezone(utc)
            ago = ct.prev(
                now=(want + datetime.timedelta(seconds=1)).astimezone(ny)
            )
            assert ago == 1.0, (expr, now, ago)


# The two plain-day walks: bisected day-of-month when the day-of-week
# column is unrestricted, weekday-carrying scan when it is not.


def test_prev_plain_walk_steps_back_over_a_restricted_weekday():
    # A restricted day-of-week column keeps _prev_civil on the scanning
    # walk (no bisect), and Sunday the 19th forces it to step back two
    # calendar days to Friday the 17th.
    ct = CronTab("0 9 * * 1-5")
    got = ct._prev_civil(datetime.datetime(2026, 7, 19, 10, 0))
    assert got == datetime.datetime(2026, 7, 17, 9, 0)
    # ... and from Saturday the 1st the whole of August is spent, so the
    # scan exhausts the month and the walk falls back into July.
    got = ct._prev_civil(datetime.datetime(2026, 8, 1, 8, 0))
    assert got == datetime.datetime(2026, 7, 31, 9, 0)


def test_next_plain_walk_steps_forward_over_a_restricted_weekday():
    # the forward mirror: Saturday the 18th walks to Monday the 20th, and
    # a spent month rolls into the next one.
    ct = CronTab("0 9 * * 1-5")
    assert ct._next_civil(
        datetime.datetime(2026, 7, 18, 10, 0)
    ) == datetime.datetime(2026, 7, 20, 9, 0)
    assert ct._next_civil(
        datetime.datetime(2026, 8, 30, 10, 0)
    ) == datetime.datetime(2026, 8, 31, 9, 0)


def test_field_caches_are_bounded_and_keep_parsing(monkeypatch):
    # The interning caches must never grow without bound: past the cap a
    # parse still answers, it just stops sharing.  Pinned because an
    # unbounded cache would be strictly worse than no cache at all for a
    # config whose field text churns on every reload.
    monkeypatch.setattr(cronexpr, "_FIELD_CACHE_MAX", 0)
    for cache in (
        cronexpr._PLAIN_CACHE,
        cronexpr._DOM_CACHE,
        cronexpr._DOW_CACHE,
        cronexpr._SORTED_CACHE,
    ):
        cache.clear()
    a = CronTab("7 3 5 2 1")
    b = CronTab("7 3 5 2 1")
    assert a == b
    assert a.minutes == frozenset({7}) and a.days_of_week == frozenset({1})
    assert a.next(now=datetime.datetime(2026, 1, 1), default_utc=True) == (
        b.next(now=datetime.datetime(2026, 1, 1), default_utc=True)
    )
    assert not cronexpr._PLAIN_CACHE
    assert not cronexpr._DOM_CACHE
    assert not cronexpr._DOW_CACHE
    assert not cronexpr._SORTED_CACHE


def test_field_cache_shares_values_between_tabs(monkeypatch):
    # Empty caches: the shared ones stop interning at the cap, which a
    # Hypothesis run earlier in a randomized order can reach.
    for name in ("_PLAIN_CACHE", "_DOM_CACHE", "_DOW_CACHE", "_SORTED_CACHE"):
        monkeypatch.setattr(cronexpr, name, {})
    a = CronTab("*/5 8-18 1,15 * *")
    b = CronTab("*/5 8-18 1,15 * *")
    # identity, not just equality: this is the whole point of the cache
    assert a.minutes is b.minutes
    assert a.hours is b.hours
    assert a.days_of_month is b.days_of_month
    assert a._minutes_sorted is b._minutes_sorted
    # an invalid field is never cached, so it keeps failing the same way
    for _ in range(2):
        with pytest.raises(ValueError, match="minute value 61"):
            CronTab("61 * * * *")


# ---------------------------------------------------------------------------
# LOCAL_ZONE: the host clock as a tzinfo
# ---------------------------------------------------------------------------
_LOCAL_DST_SCHEDULES = (
    "0 9 * * *",
    "30 2 * * *",
    "30 1 * * *",
    "*/30 * * * *",
    "0 * * * *",
)
_LOCAL_DST_DAYS = (
    ("America/New_York", datetime.date(2027, 3, 14)),
    ("America/New_York", datetime.date(2027, 11, 7)),
    ("Europe/Berlin", datetime.date(2027, 3, 28)),
    ("Europe/Berlin", datetime.date(2027, 10, 31)),
)


def test_local_zone_reads_gap_and_fold_like_zoneinfo(monkeypatch):
    # Pinned to New York, LOCAL_ZONE must agree with ZoneInfo on both
    # readings of the spring gap and of the fall repeat, and fromutc must
    # set fold on the second leg so the offset round-trips.
    ny = _pin_host_zone(monkeypatch, "America/New_York")
    zone = cronexpr.LOCAL_ZONE
    for civil, fold in (
        (datetime.datetime(2027, 3, 14, 2, 30), 0),
        (datetime.datetime(2027, 3, 14, 2, 30), 1),
        (datetime.datetime(2027, 11, 7, 1, 30), 0),
        (datetime.datetime(2027, 11, 7, 1, 30), 1),
        (datetime.datetime(2027, 7, 1, 12, 0), 0),
    ):
        mine = civil.replace(tzinfo=zone, fold=fold)
        twin = civil.replace(tzinfo=ny, fold=fold)
        assert mine.utcoffset() == twin.utcoffset(), (civil, fold)
        assert mine.astimezone(UTC) == twin.astimezone(UTC), (civil, fold)
        assert mine.tzname() == twin.astimezone(UTC).astimezone(ny).tzname()
    for hour, fold in ((5, 0), (6, 1)):
        when = datetime.datetime(2027, 11, 7, hour, 30, tzinfo=UTC)
        local = when.astimezone(zone)
        assert local.replace(tzinfo=None) == datetime.datetime(
            2027, 11, 7, 1, 30
        )
        assert local.fold == fold
        assert local.astimezone(UTC) == when
    assert zone.utcoffset(None) is None
    assert zone.dst(datetime.datetime(2027, 7, 1)) is None
    assert zone.tzname(None) == "local"
    assert str(zone) == "local"
    assert repr(zone) == "LocalZone()"


def test_fixed_frame_verdicts_around_a_transition(monkeypatch):
    # pinned to New York: a June instant gets the fixed EDT offset good for
    # a month; two days before the spring transition the frame ends at the
    # last hourly sample before it; five hours after, the look-back holds
    # the transition and the verdict is None until it clears; thirty
    # hours after, fixed again
    _pin_host_zone(monkeypatch, "America/New_York")
    zone = cronexpr.LOCAL_ZONE
    june = datetime.datetime(2027, 6, 1, 12, 0, tzinfo=UTC)
    fixed, good_to = zone.fixed_frame(june)
    assert type(fixed) is datetime.timezone
    assert fixed.utcoffset(None) == datetime.timedelta(hours=-4)
    assert fixed.tzname(None) == "EDT"
    assert good_to == june + cronexpr._FRAME_SPAN
    assert len(zone._frames) == 1
    zone.fixed_frame(june + datetime.timedelta(days=20))  # served, not built
    assert len(zone._frames) == 1
    spring = datetime.datetime(2027, 3, 14, 7, 0, tzinfo=UTC)
    before = spring - datetime.timedelta(days=2)
    fixed, good_to = zone.fixed_frame(before)
    assert fixed.utcoffset(None) == datetime.timedelta(hours=-5)
    assert before < good_to <= spring
    soon = spring + datetime.timedelta(hours=5)
    fixed, good_to = zone.fixed_frame(soon)
    assert fixed is None
    assert good_to == spring + cronexpr._GAP_PROBE
    later = spring + datetime.timedelta(hours=30)
    fixed, good_to = zone.fixed_frame(later)
    assert fixed.utcoffset(None) == datetime.timedelta(hours=-4)
    # ``until`` extends an open frame past the span, and a transition
    # inside the extension closes it there
    sept = datetime.datetime(2027, 9, 1, 12, 0, tzinfo=UTC)
    fixed, good_to = zone.fixed_frame(
        sept, until=sept + datetime.timedelta(days=40)
    )
    assert good_to == sept + datetime.timedelta(days=40)
    fall = datetime.datetime(2027, 11, 7, 6, 0, tzinfo=UTC)
    fixed, good_to = zone.fixed_frame(
        sept, until=sept + datetime.timedelta(days=90)
    )
    assert fixed is not None and good_to <= fall
    fixed, good_to = zone.fixed_frame(
        sept, until=sept + datetime.timedelta(days=90)
    )
    assert good_to <= fall  # a closed frame stays closed
    # frames are re-sampled after their TTL, so a host whose zone changes
    # under the daemon is followed within a minute
    built = zone._frames[0].built
    monkeypatch.setattr(
        cronexpr.time, "monotonic", lambda: built + cronexpr._FRAME_TTL + 1
    )
    zone.fixed_frame(june)
    assert zone._frames[0].built > built
    assert len(zone._frames) == 1  # the expired ones are gone


@pytest.mark.parametrize(
    "expr",
    [
        "0 9 * * *",
        "30 2 * * *",
        "30 1 * * *",
        "*/15 * * * *",
        "0 9 * * 1",
        "0 0 1 1 *",
    ],
)
def test_next_local_matches_the_aware_path(monkeypatch, expr):
    # hour by hour across both 2027 US transitions, and on plain days, the
    # shortcut answers exactly what the aware walk in LOCAL_ZONE does
    _pin_host_zone(monkeypatch, "America/New_York")
    tab = cronexpr.CronTab(expr)
    for day in (
        datetime.datetime(2027, 3, 14, tzinfo=UTC),
        datetime.datetime(2027, 11, 7, tzinfo=UTC),
        datetime.datetime(2027, 6, 1, tzinfo=UTC),
    ):
        for hour in range(-30, 54):
            at = day + datetime.timedelta(hours=hour, minutes=7)
            assert tab.next_local(at) == tab.next(
                now=at.astimezone(cronexpr.LOCAL_ZONE)
            ), (expr, at)


def test_next_local_takes_the_fixed_path_only_when_vouched(monkeypatch):
    # away from a transition a daily schedule is answered on a fixed
    # offset; a yearly one answers past the frame's reach and walks aware,
    # as does anything inside a transition's reach
    _pin_host_zone(monkeypatch, "America/New_York")
    frames = []
    real = cronexpr.CronTab.next

    def recording(self, now=None, default_utc=False):
        frames.append(type(now.tzinfo))
        return real(self, now=now, default_utc=default_utc)

    monkeypatch.setattr(cronexpr.CronTab, "next", recording)
    june = datetime.datetime(2027, 6, 1, 12, 0, tzinfo=UTC)
    cronexpr.CronTab("0 9 * * *").next_local(june)
    assert frames == [datetime.timezone]
    del frames[:]
    cronexpr.CronTab("0 0 1 1 *").next_local(june)
    assert frames == [datetime.timezone, cronexpr.LocalZone]
    del frames[:]
    soon = datetime.datetime(2027, 3, 14, 12, 0, tzinfo=UTC)
    cronexpr.CronTab("0 9 * * *").next_local(soon)
    assert frames == [cronexpr.LocalZone]
    del frames[:]
    # a dead schedule is dead in either frame: answered once
    assert cronexpr.CronTab("0 0 1 1 * 2020").next_local(june) is None
    assert frames == [datetime.timezone]


def test_local_zone_is_the_host_clock():
    # unpinned: for one instant the host's own conversion and LOCAL_ZONE
    # agree on label, offset and zone name, whatever zone the host is in
    when = datetime.datetime(2027, 7, 1, 12, 0, tzinfo=UTC)
    host = when.astimezone()
    mine = when.astimezone(cronexpr.LOCAL_ZONE)
    assert mine.replace(tzinfo=None) == host.replace(tzinfo=None)
    assert mine.utcoffset() == host.utcoffset()
    assert mine.tzname() == host.tzname()


@pytest.mark.parametrize("zone_name, day", _LOCAL_DST_DAYS)
@pytest.mark.parametrize("expr", _LOCAL_DST_SCHEDULES)
def test_local_zone_next_and_occurrences_match_zoneinfo(
    monkeypatch, zone_name, day, expr
):
    # Across the 2027 US and EU transitions a schedule framed in
    # LOCAL_ZONE (pinned to the zone) fires at exactly the instants the
    # explicit ZoneInfo frame does: a gap label once at its shifted time,
    # a repeated label on the first leg only.
    zone = _pin_host_zone(monkeypatch, zone_name)
    ct = CronTab(expr)
    start = datetime.datetime.combine(
        day - datetime.timedelta(days=1), datetime.time(), tzinfo=UTC
    )
    end = start + datetime.timedelta(days=3)

    def fires(tz):
        out = []
        for when in ct.occurrences(start.astimezone(tz)):
            instant = when.astimezone(UTC)
            if instant >= end:
                break
            out.append(instant)
        return out

    expected = fires(zone)
    assert expected
    assert fires(cronexpr.LOCAL_ZONE) == expected
    for hour in range(72):
        now = start + datetime.timedelta(hours=hour)
        assert ct.next(now.astimezone(cronexpr.LOCAL_ZONE)) == ct.next(
            now.astimezone(zone)
        ), now


def test_local_zone_is_total_outside_the_c_library_range(monkeypatch):
    # Pinned to New York with the MS CRT's shape (a refusal before 1971
    # and after 2999), a label or instant outside that range resolves by
    # the proxy year sharing its calendar layout, so the rules land on
    # the same dates: 1969 reads as 2025 (a repeat on 2 November), a leap
    # day keeps its date, and datetime's own ceiling still overflows.
    _pin_host_zone(monkeypatch, "America/New_York", years=(1971, 2999))
    zone = cronexpr.LOCAL_ZONE
    for civil, fold, hours in (
        (datetime.datetime(1969, 6, 1, 0, 0), 0, -4),
        (datetime.datetime(1970, 1, 1, 0, 0), 0, -5),
        (datetime.datetime(1969, 11, 2, 1, 30), 0, -4),
        (datetime.datetime(1969, 11, 2, 1, 30), 1, -5),
        (datetime.datetime(1968, 2, 29, 12, 0), 0, -5),
        (datetime.datetime(3500, 7, 1, 12, 0), 0, -4),
    ):
        offset = datetime.timedelta(hours=hours)
        mine = civil.replace(tzinfo=zone, fold=fold)
        assert mine.utcoffset() == offset, (civil, fold)
        assert mine.astimezone(UTC) == (civil - offset).replace(tzinfo=UTC)
    for when, label, fold in (
        (
            datetime.datetime(1960, 1, 1, 0, 0),
            datetime.datetime(1959, 12, 31, 19, 0),
            0,
        ),
        (
            datetime.datetime(1969, 11, 2, 5, 30),
            datetime.datetime(1969, 11, 2, 1, 30),
            0,
        ),
        (
            datetime.datetime(1969, 11, 2, 6, 30),
            datetime.datetime(1969, 11, 2, 1, 30),
            1,
        ),
    ):
        local = when.replace(tzinfo=UTC).astimezone(zone)
        assert local.replace(tzinfo=None) == label
        assert local.fold == fold
        assert local.astimezone(UTC) == when.replace(tzinfo=UTC)
    assert zone.tzname(datetime.datetime(1969, 6, 1)) == "EDT"
    with pytest.raises(OverflowError):
        datetime.datetime(9999, 12, 31, 23, 59).replace(
            tzinfo=zone
        ).astimezone(UTC)

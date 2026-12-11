"""The shared schedule-intelligence module: previews and the linter.

``describe_cron``/``next_fires`` moved here from the TUI (their behaviour
is pinned by ``test_tui.py`` through the re-exports, which this file also
asserts); the advisory linter is new and covered rule by rule.  ``now`` is
always pinned so the DST findings land on known transition dates.
"""

import datetime
from zoneinfo import ZoneInfo

from cronstable import cronexpr, croninfo
from cronstable.cronexpr import LOCAL_ZONE, LocalZone
from cronstable.croninfo import (
    Finding,
    _fire_cells,
    _local_tzinfo,
    _walk_frame,
    describe_cron,
    lint_schedule,
    next_fires,
)
from tests._helpers import _pin_host_zone

_UTC = datetime.UTC
_NY = ZoneInfo("America/New_York")
#: a fixed reference instant: July 2026, between the US transitions
_NOW = datetime.datetime(2026, 7, 18, 12, 0, tzinfo=_UTC)


def _codes(expr, tz=None):
    return [f.code for f in lint_schedule(expr, timezone=tz, now=_NOW)]


def _by_code(expr, code, tz=None):
    for finding in lint_schedule(expr, timezone=tz, now=_NOW):
        if finding.code == code:
            return finding
    raise AssertionError("no {} finding for {!r}".format(code, expr))


# ---------------------------------------------------------------------------
# module plumbing
# ---------------------------------------------------------------------------


def test_tui_still_reexports_the_moved_names():
    from cronstable import tui

    assert tui.describe_cron is describe_cron
    assert tui.next_fires is next_fires


def test_findings_are_json_shaped():
    finding = _by_code("0 0 30 2 *", "never-fires")
    assert finding._asdict() == {
        "code": "never-fires",
        "level": "warning",
        "message": finding.message,
    }
    assert isinstance(finding, Finding)


# ---------------------------------------------------------------------------
# never-fires
# ---------------------------------------------------------------------------


def test_never_fires_impossible_date():
    finding = _by_code("0 0 30 2 *", "never-fires")
    assert finding.level == "warning"
    assert "no future runs" in finding.message


def test_never_fires_past_year_names_the_year():
    finding = _by_code("0 0 1 1 * 2020", "never-fires")
    assert "2020" in finding.message


def test_never_fires_suppresses_month_refinements():
    # "it never fires at all" beats "it skips February"
    assert _codes("0 0 30 2 *") == ["never-fires"]


def test_live_schedules_do_not_warn():
    assert _codes("*/15 * * * *") == []
    assert _codes("@daily") == []
    assert _codes("@reboot", tz=_NY) == []
    assert _codes("not a schedule") == []


# ---------------------------------------------------------------------------
# both day fields restricted (AND semantics)
# ---------------------------------------------------------------------------


def test_both_day_fields_restricted_warns():
    finding = _by_code("0 0 13 * 5", "day-fields-both-restricted")
    assert finding.level == "warning"
    assert "Vixie" in finding.message


def test_one_day_field_alone_is_fine():
    assert "day-fields-both-restricted" not in _codes("0 0 13 * *")
    assert "day-fields-both-restricted" not in _codes("0 0 * * 5")
    # L forms count as restrictions too
    assert "day-fields-both-restricted" in _codes("0 0 l * 5")
    assert "day-fields-both-restricted" in _codes("0 0 13 * l5")


# ---------------------------------------------------------------------------
# uneven steps
# ---------------------------------------------------------------------------


def test_uneven_minute_step_names_the_wrap_gap():
    finding = _by_code("*/7 * * * *", "uneven-step")
    assert finding.level == "warning"
    assert "4 minutes" in finding.message


def test_uneven_hour_month_dow_and_second_steps():
    assert "uneven-step" in _codes("0 */5 * * *")
    assert "uneven-step" in _codes("0 0 1 */5 *")
    assert "uneven-step" in _codes("0 0 * * */2")
    assert "uneven-step" in _codes("*/7 * * * * * *")
    # the singular gap reads grammatically
    finding = _by_code("0 0 * * */2", "uneven-step")
    assert "only 1 day" in finding.message
    assert "1 days" not in finding.message


def test_dividing_steps_are_clean():
    assert _codes("*/15 * * * *") == []
    assert _codes("0 */6 * * *") == []
    assert _codes("0 0 * * * 2030/5") == []  # year steps never flagged


def test_day_of_month_step_is_a_note():
    finding = _by_code("0 0 */2 * *", "uneven-step")
    assert finding.level == "note"
    assert "month lengths differ" in finding.message


def test_explicit_range_steps_read_as_deliberate():
    assert _codes("10-40/7 * * * *") == []


# ---------------------------------------------------------------------------
# month lengths
# ---------------------------------------------------------------------------


def test_day_31_in_a_30_day_month_warns():
    finding = _by_code("0 0 31 1,4 *", "skipped-months")
    assert finding.level == "warning"
    assert "April" in finding.message and "January" not in finding.message


def test_day_31_every_month_lists_all_short_months():
    message = _by_code("0 0 31 * *", "skipped-months").message
    for name in ("February", "April", "June", "September", "November"):
        assert name in message


def test_a_reachable_smaller_day_keeps_months_alive():
    # the 1st fires in April; only unreachable-everywhere months warn
    assert "skipped-months" not in _codes("0 0 1,31 * *")


def test_leap_day_only_note():
    finding = _by_code("0 0 29 2 *", "leap-day-only")
    assert finding.level == "note"
    assert "leap years" in finding.message
    # day 29 in ALL months: February still only matches in leap years
    assert "leap-day-only" in _codes("0 0 29 * *")


def test_last_day_covers_every_month():
    assert _codes("0 0 l 2 *") == []


# ---------------------------------------------------------------------------
# DST notes (job timezone required)
# ---------------------------------------------------------------------------


def test_dst_gap_note_names_the_transition_date():
    finding = _by_code("30 2 * * *", "dst-skipped-time", tz=_NY)
    assert finding.level == "note"
    assert "2027-03-14" in finding.message
    assert "02:30" in finding.message
    assert "America/New_York" in finding.message


def test_dst_fold_note_names_the_transition_date():
    finding = _by_code("30 1 * * *", "dst-repeated-time", tz=_NY)
    assert "2026-11-01" in finding.message
    assert "first occurrence" in finding.message


def test_dst_notes_only_with_restricted_hours_and_a_real_zone():
    # every-hour schedules fire through transitions; nothing to call out
    assert _codes("30 * * * *", tz=_NY) == []
    # no zone, or a fixed-offset zone: the scan cannot / need not run
    assert _codes("30 2 * * *") == []
    assert _codes("30 2 * * *", tz=_UTC) == []


def test_dst_notes_cover_the_host_clock(monkeypatch):
    # a local-clock job lints against the host's zone, the frame the
    # scheduler fires it in, and names that frame rather than a zone
    _pin_host_zone(monkeypatch, "America/New_York")
    finding = _by_code("30 2 * * *", "dst-skipped-time", tz=LOCAL_ZONE)
    assert "2027-03-14" in finding.message
    assert "the host's local time" in finding.message
    # the memos key on the host's current zone, so a host pinned
    # elsewhere lints afresh instead of inheriting New York's transitions
    _pin_host_zone(monkeypatch, "UTC")
    assert _codes("30 2 * * *", tz=LOCAL_ZONE) == []
    _pin_host_zone(monkeypatch, "America/New_York")
    assert "dst-skipped-time" in _codes("30 2 * * *", tz=LOCAL_ZONE)


def test_dst_notes_respect_the_day_fields():
    # 02:30 only on the 1st of the month: the 2027-03-14 gap never hits it,
    # and the 2026-11-01 fold is not a gap, so no skipped-time note appears
    codes = _codes("30 2 1 * *", tz=_NY)
    assert "dst-skipped-time" not in codes


# ---------------------------------------------------------------------------
# next_fires on the occurrences iterator
# ---------------------------------------------------------------------------


def test_next_fires_series_and_degenerate_inputs():
    start = datetime.datetime(2026, 7, 18, 11, 50, tzinfo=_UTC)
    fires = next_fires("*/15 * * * *", 3, start=start)
    assert [f.minute for f in fires] == [0, 15, 30]
    assert all(f.tzinfo is _UTC for f in fires)
    assert next_fires("@reboot", 3) == []
    assert next_fires("garbage", 3) == []
    assert next_fires("0 0 30 2 *", 3) == []


def test_next_fires_dst_gap_keeps_the_wall_clock_label():
    start = datetime.datetime(2026, 3, 7, 12, 0, tzinfo=_NY)
    fires = next_fires("30 2 * * *", 2, tz=_NY, start=start)
    assert fires[0].astimezone(_UTC) == datetime.datetime(
        2026, 3, 8, 7, 30, tzinfo=_UTC
    )
    # the label is the clock that actually exists at that instant
    assert (fires[0].hour, fires[0].minute) == (3, 30)


def test_describe_cron_question_mark_matches_star():
    assert describe_cron("0 12 ? * ?") == describe_cron("0 12 * * *")


# ---------------------------------------------------------------------------
# H threading through the describers and linter
# ---------------------------------------------------------------------------


def test_describe_cron_resolves_h_with_a_key():
    from cronstable.cronexpr import CronTab

    resolved = CronTab("H H * * *", hash_key="report-gen").resolved_source
    assert describe_cron("H H * * *", hash_key="report-gen") == (
        describe_cron(resolved) + " (H slots hashed from the job name)"
    )
    # without a key the tolerant fallback stays
    assert describe_cron("H * * * *").startswith("Custom schedule")


def test_lint_hashed_slot_note_and_uneven_h_step():
    findings = lint_schedule("H * * * *", hash_key="spread")
    codes = [f.code for f in findings]
    assert "hashed-slot" in codes
    note = next(f for f in findings if f.code == "hashed-slot")
    assert note.level == "note"
    assert "renaming the job may change its run times" in note.message
    # H/7 spans the whole minute field like */7, so the uneven-step
    # warning applies to it too
    uneven = lint_schedule("H/7 * * * *", hash_key="spread")
    assert "uneven-step" in [f.code for f in uneven]
    # a plain schedule with a key gains no hashed-slot note
    assert "hashed-slot" not in [
        f.code for f in lint_schedule("*/5 * * * *", hash_key="spread")
    ]


def test_next_fires_uses_the_hash_key():
    fires = next_fires("H * * * *", 2, tz=_UTC, hash_key="backup-db")
    assert len(fires) == 2
    assert fires[0].minute == fires[1].minute
    assert next_fires("H * * * *", 2, tz=_UTC) == []


# ---------------------------------------------------------------------------
# fleet analyzers: pressure, duplicates, suggest
# ---------------------------------------------------------------------------
from cronstable.cronexpr import CronTab  # noqa: E402
from cronstable.croninfo import (  # noqa: E402
    ScheduleEntry,
    duplicate_schedules,
    schedule_pressure,
    suggest_slot,
)

#: aligned to a midnight so every civil label is predictable
_P_START = datetime.datetime(2026, 7, 20, 0, 0, tzinfo=_UTC)


def _entry(name, expr, tz=_UTC, key=None):
    return ScheduleEntry(name, CronTab(expr, hash_key=key), tz)


def test_schedule_pressure_counts_the_herd():
    entries = [_entry("herd-%02d" % i, "0 * * * *") for i in range(37)] + [
        _entry("mid", "30 3 * * *")
    ]
    payload = schedule_pressure(entries, start=_P_START)
    # occurrences are strictly after start, and the window end is
    # exclusive, so an hourly job fires 23 times in an aligned 24h window
    assert payload["jobs"] == 38
    assert payload["by_minute_jobs"][0] == 37
    assert payload["by_minute_fires"][0] == 37 * 23
    assert payload["grid"][3][30] == 1
    assert payload["busiest_minute"]["minute"] == 0
    assert payload["busiest_minute"]["jobs"] == 37
    # 58 empty minutes: only :00 and :30 see fires
    assert len(payload["empty_minutes"]) == 58
    assert 23 not in [payload["busiest_minute"]["minute"]]
    top = payload["top_cells"][0]
    assert top["minute"] == 0 and top["fires"] == 37
    assert len(top["jobs"]) == 10  # capped names


def test_schedule_pressure_weighs_subminute_and_frames_timezones():
    entries = [
        _entry("ticker", "*/15 30 3 * * * *"),  # 4 fires inside 03:30
        _entry("ny", "0 0 * * *", tz=ZoneInfo("America/New_York")),
    ]
    payload = schedule_pressure(entries, start=_P_START)
    assert payload["grid"][3][30] == 4
    # NY midnight in July is 04:00 UTC
    assert payload["grid"][4][0] == 1


def test_duplicate_schedules_semantic_and_tz_aware():
    entries = [
        _entry("a", "*/5 * * * *"),
        _entry("b", "0-59/5 * * * *"),
        _entry("c", "@hourly"),
        _entry("d", "0 * * * *"),
        _entry("e", "0 * * * *", tz=ZoneInfo("America/New_York")),
        _entry("f", "17 4 * * *"),
        _entry("hashed", "H * * * *", key="hashed"),
    ]
    groups = duplicate_schedules(entries)
    assert len(groups) == 2
    exprs = {g["expression"]: g for g in groups}
    assert exprs["*/5 * * * *"]["jobs"] == ["a", "b"]
    assert exprs["@hourly"]["jobs"] == ["c", "d"]
    # e shares d's instants only textually: its zone differs, so it is
    # NOT a duplicate; f and the hashed job are singletons
    for g in groups:
        assert "e" not in g["jobs"]
    assert groups[0]["count"] == 2
    assert "description" in groups[0] and groups[0]["description"]


def test_suggest_slot_prefers_quiet_minutes_far_from_the_herd():
    herd = [_entry("h%d" % i, "0 * * * *") for i in range(10)]
    got = suggest_slot(herd, "hourly", start=_P_START)
    assert got["minute"] != 0
    assert got["fires_in_window"] == 0
    assert got["expression"].endswith(" * * * *")
    # ties break circularly FARTHEST from the busiest minute (:00 herd)
    assert got["minute"] == 30
    assert got["hash_hint"] == "H * * * *"
    assert len(got["alternatives"]) == 2


def test_suggest_slot_daily_and_empty_fleet():
    empty = suggest_slot([], "hourly", start=_P_START)
    assert empty["expression"] == "30 * * * *"
    daily = suggest_slot(
        [_entry("h%d" % i, "0 0 * * *") for i in range(3)],
        "daily",
        start=_P_START,
    )
    assert "hour" in daily
    assert daily["fires_in_window"] == 0
    assert daily["expression"].split()[2:] == ["*", "*", "*"]
    assert daily["hash_hint"] == "H H * * *"
    import pytest

    with pytest.raises(ValueError, match="period"):
        suggest_slot([], "weekly")


# ---------------------------------------------------------------------------
# why_no_run: the per-instant, per-field no-run explainer
# ---------------------------------------------------------------------------
from cronstable.croninfo import why_no_run  # noqa: E402


def _why(expr, when, tz=None, key=None):
    return why_no_run(CronTab(expr, hash_key=key), when, timezone=tz)


def test_why_agrees_with_the_engine_everywhere():
    # the explainer is a DECOMPOSITION of CronTab.test, so on any instant
    # its verdict must equal the engine's own answer, bit for bit
    schedules = [
        "* * * * *",
        "0 9 * * mon,fri",
        "0 0 13 * 5",
        "*/7 * * * *",
        "0 0 L * *",
        "0 12 * * L5",
        "0 0 1 1 * 2030",
        "15 0 9 * * mon-fri *",
        "0 0 29 2 *",
        "5,10 8-10 1-15 mar,jun 1-5",
        # the extension day forms: the decomposition must track the
        # engine through W shifts, L offsets and nth-weekday ordinals
        "0 0 LW * *",
        "0 0 15W * *",
        "0 0 1W,31W * *",
        "0 0 L-3 * *",
        "0 0 * * 5#3",
        "0 0 15W * fri",
        "0 0 1,15W,L * mon#1,L5",
    ]
    base = datetime.datetime(2026, 1, 1)
    probes = [
        base + datetime.timedelta(hours=7 * i, minutes=13 * i % 60)
        for i in range(300)
    ] + [
        datetime.datetime(2028, 2, 29),
        datetime.datetime(2026, 1, 31, 23, 59, 59),
        datetime.datetime(2030, 1, 1),
    ]
    for expr in schedules:
        tab = CronTab(expr)
        for probe in probes:
            got = why_no_run(tab, probe)
            assert got["matches"] == tab.test(probe), (expr, probe)
            assert got["matches"] == (not got["failed"])


def test_why_names_the_failing_field():
    # Tuesday 2026-07-14 against a Monday/Friday schedule: every other
    # field matched, and the verdict says who did not and what it wanted
    got = _why("0 9 * * mon,fri", datetime.datetime(2026, 7, 14, 9, 0))
    assert got["matches"] is False
    assert got["failed"] == ["day-of-week"]
    dow = got["checks"][5]
    assert dow["field"] == "day-of-week"
    assert dow["value"] == 2
    assert dow["label"] == "Tuesday"
    assert dow["allowed"] == "Monday and Friday"
    assert dow["matched"] is False


def test_why_checks_are_ordered_and_json_shaped():
    got = _why("0 9 * * mon,fri", datetime.datetime(2026, 7, 17, 9, 0))
    assert got["matches"] is True
    assert [c["field"] for c in got["checks"]] == [
        "second",
        "minute",
        "hour",
        "day-of-month",
        "month",
        "day-of-week",
        "year",
    ]
    for check in got["checks"]:
        assert set(check) == {"field", "value", "label", "allowed", "matched"}
    # unrestricted fields read "any"; month labels are month names
    assert got["checks"][3]["allowed"] == "any"
    assert got["checks"][4]["label"] == "July"


def test_why_seconds_field_of_a_five_field_schedule():
    # a 5-field schedule fires at second 0 only; probing :30s says so
    got = _why("0 9 * * mon,fri", datetime.datetime(2026, 7, 17, 9, 0, 30))
    assert got["failed"] == ["second"]
    assert got["checks"][0]["allowed"] == "0"


def test_why_year_column():
    got = _why("0 0 1 1 * 2030,2031,2032", datetime.datetime(2026, 1, 1))
    assert got["failed"] == ["year"]
    assert got["checks"][6]["allowed"] == "2030-2032"


def test_why_and_rule_note_fires_when_exactly_one_day_field_matched():
    # 2026-07-13 is a Monday the 13th: dom matched, dow did not, and in
    # Vixie cron (either-field) this WOULD have run; the note says so
    got = _why("0 0 13 * 5", datetime.datetime(2026, 7, 13, 0, 0))
    assert got["failed"] == ["day-of-week"]
    codes = [n["code"] for n in got["notes"]]
    assert codes == ["day-fields-and-rule"]
    assert "Vixie" in got["notes"][0]["message"]
    # both matched (a real Friday the 13th): no note, it fires
    got = _why("0 0 13 * 5", datetime.datetime(2026, 3, 13, 0, 0))
    assert got["matches"] is True
    assert got["notes"] == []
    # neither matched: no note, Vixie would not have fired either
    got = _why("0 0 13 * 5", datetime.datetime(2026, 7, 14, 0, 0))
    assert [n["code"] for n in got["notes"]] == []
    # only one day field restricted: the AND rule cannot be the story
    got = _why("0 9 * * mon,fri", datetime.datetime(2026, 7, 14, 9, 0))
    assert got["notes"] == []
    # another field failed too: Vixie would NOT have fired at this
    # instant either, so the note must not overclaim
    got = _why("0 0 13 * 5", datetime.datetime(2026, 7, 13, 0, 30))
    assert got["failed"] == ["minute", "day-of-week"]
    assert got["notes"] == []


def test_why_last_day_forms():
    # bare L in day-of-month
    got = _why("0 0 L * *", datetime.datetime(2026, 7, 30, 0, 0))
    assert got["failed"] == ["day-of-month"]
    assert got["checks"][3]["allowed"] == "the month's last day (L)"
    assert _why("0 0 L * *", datetime.datetime(2026, 7, 31))["matches"]
    # L5 in day-of-week: only the month's LAST Friday
    got = _why("0 12 * * L5", datetime.datetime(2026, 7, 24, 12, 0))
    assert got["failed"] == ["day-of-week"]
    assert got["checks"][5]["allowed"] == "the month's last Friday"
    assert _why("0 12 * * L5", datetime.datetime(2026, 7, 31, 12, 0))[
        "matches"
    ]
    # mixed spellings list every accepted form
    got = _why("0 9 1,15,L * *", datetime.datetime(2026, 7, 2, 9, 0))
    assert got["checks"][3]["allowed"] == "1, 15 and the month's last day (L)"
    got = _why("0 9 * * mon,L5", datetime.datetime(2026, 7, 14, 9, 0))
    assert got["checks"][5]["allowed"] == "Monday and the month's last Friday"


def test_why_allowed_prose_compacts_runs():
    base = datetime.datetime(2026, 1, 1)
    assert _why("1,2,3,7 * * * *", base)["checks"][1]["allowed"] == "1-3 and 7"
    assert (
        _why("0 9 * * mon-fri", base)["checks"][5]["allowed"]
        == "Monday-Friday"
    )


def test_why_hashed_schedule_reports_the_resolved_slot():
    got = _why("H * * * *", datetime.datetime(2026, 7, 18, 3, 0), key="hashed")
    minute = CronTab("H * * * *", hash_key="hashed").resolved_source.split()[0]
    assert got["failed"] == ["minute"]
    assert got["checks"][1]["allowed"] == minute


def test_why_dst_gap_note_on_a_matching_skipped_wall_time():
    # 2026-03-08 02:30 does not exist in America/New_York
    got = _why("30 2 * * *", datetime.datetime(2026, 3, 8, 2, 30), tz=_NY)
    assert got["matches"] is True
    assert [n["code"] for n in got["notes"]] == ["dst-skipped-time"]
    assert "03:30:00" in got["notes"][0]["message"]


def test_why_dst_fold_note_on_a_matching_repeated_wall_time():
    # 2026-11-01 01:30 occurs twice in America/New_York
    got = _why("30 1 * * *", datetime.datetime(2026, 11, 1, 1, 30), tz=_NY)
    assert got["matches"] is True
    assert [n["code"] for n in got["notes"]] == ["dst-repeated-time"]
    assert "first occurrence" in got["notes"][0]["message"]


def test_why_dst_notes_skip_fixed_offset_zones_and_misses():
    # UTC never transitions, so a matching instant carries no DST note
    got = _why("30 2 * * *", datetime.datetime(2026, 3, 8, 2, 30), tz=_UTC)
    assert got["matches"] is True and got["notes"] == []
    # a NON-matching instant in the gap explains the fields, not the zone
    got = _why("0 5 * * *", datetime.datetime(2026, 3, 8, 2, 30), tz=_NY)
    assert got["matches"] is False
    assert got["notes"] == []


# ---------------------------------------------------------------------------
# the extension day forms (L-<n>, <n>W / LW, <d>#<n>) across the surfaces
# ---------------------------------------------------------------------------


def test_describe_extension_forms():
    assert describe_cron("0 0 L * *") == (
        "At 00:00, on the last day of the month"
    )
    assert describe_cron("0 0 LW * *") == (
        "At 00:00, on the last weekday of the month"
    )
    assert describe_cron("0 0 15W * *") == (
        "At 00:00, on the weekday nearest the 15th"
    )
    assert describe_cron("0 0 L-3 * *") == (
        "At 00:00, on 3 days before the last day of the month"
    )
    assert describe_cron("0 0 L-1 * *") == (
        "At 00:00, on the day before the last day of the month"
    )
    assert describe_cron("0 0 * * 5#3") == (
        "At 00:00, on the 3rd Friday of the month"
    )
    assert describe_cron("0 0 * * L5") == (
        "At 00:00, on the last Friday of the month"
    )
    assert describe_cron("0 0 1,15W,L * *") == (
        "At 00:00, on the 1st, the weekday nearest the 15th and the last "
        "day of the month"
    )
    # the AND rule keeps its "and only" phrasing with special forms
    assert describe_cron("0 0 15W * fri") == (
        "At 00:00, on the weekday nearest the 15th, and only on Friday"
    )
    # plain-day prose is untouched
    assert describe_cron("0 0 1,15 * *") == (
        "At 00:00, on the 1st and 15th of the month"
    )


def test_describe_extension_forms_degrade_to_custom_when_malformed():
    for expr in ("0 0 L-0 * *", "0 0 32W * *", "0 0 * * 5#6"):
        assert describe_cron(expr).startswith("Custom schedule"), expr


def test_lint_nearest_weekday_targets_month_lengths():
    finding = _by_code("0 0 31W 1,4 *", "skipped-months")
    assert finding.level == "warning"
    assert "April" in finding.message and "January" not in finding.message
    # LW and bare L land in every month: exempt
    assert _codes("0 0 LW 2 *") == []


def test_lint_l_offsets_month_lengths():
    # L-30 reaches day 1 only in 31-day months; Feb and Apr are skipped
    message = _by_code("0 0 L-30 2,4,5 *", "skipped-months").message
    assert "February" in message and "April" in message
    assert "May" not in message
    # L-28 in February lands only when the leap 29th exists
    finding = _by_code("0 0 L-28 2 *", "leap-day-only")
    assert finding.level == "note"
    assert "leap years" in finding.message
    assert "leap-day-only" not in _codes("0 0 L-27 2 *")


def test_lint_day_fields_and_rule_with_extension_forms():
    codes = _codes("0 0 15W * fri")
    assert "day-fields-both-restricted" in codes
    codes = _codes("0 0 * * 5#3")
    assert "day-fields-both-restricted" not in codes


def test_why_allowed_prose_for_extension_forms():
    got = _why("0 0 15W * *", datetime.datetime(2026, 1, 16))
    dom = got["checks"][3]
    assert dom["allowed"] == "the weekday nearest day 15 (15W)"
    assert dom["matched"] is False  # the 15th is a Thursday, in place
    got = _why("0 0 L-3,LW * *", datetime.datetime(2026, 1, 28))
    assert got["checks"][3]["allowed"] == (
        "3 days before the month's last (L-3) and the month's last "
        "weekday (LW)"
    )
    assert got["matches"] is True
    got = _why("0 0 * * 5#3", datetime.datetime(2026, 1, 9))
    dow = got["checks"][5]
    assert dow["allowed"] == "the month's 3rd Friday"
    assert dow["matched"] is False
    assert got["failed"] == ["day-of-week"]


def test_duplicate_schedules_distinguish_extension_forms():
    entries = [
        _entry("a", "0 0 LW * *"),
        _entry("b", "0 0 lw * *"),
        _entry("c", "0 0 L-1 * *"),
        _entry("d", "0 0 * * 5#3"),
        _entry("e", "0 0 * * fri#3"),
    ]
    groups = duplicate_schedules(entries)
    grouped = {g["jobs"][0]: g["jobs"] for g in groups}
    assert grouped == {"a": ["a", "b"], "d": ["d", "e"]}


# ---------------------------------------------------------------------------
# tolerant parser rejections, special-form splitter errors, and extra
# describe_cron / linter step + DST edges
# ---------------------------------------------------------------------------
import pytest  # noqa: E402
from cronstable.cronexpr import expand_field as _field_values  # noqa: E402
from cronstable.croninfo import (  # noqa: E402
    _DOW_NAMES,
    _finish_split,
    _split_special_dow,
)


# --- _field_values: the tolerant parser's rejection and wrap-around branches


@pytest.mark.parametrize(
    ("field", "match"),
    [
        # a non-dividing '/' step whose text is not a positive integer
        pytest.param("*/0", "bad step", id="bad-step-zero"),
        pytest.param("*/x", "bad step", id="bad-step-non-integer"),
        # a range whose endpoints are neither digits nor known names
        pytest.param("x-y", "bad field", id="unresolvable-range"),
        # "1-2000000000" must degrade (raise, caught upstream as Custom
        # prose) rather than build list(range(...)) of billions of ints.
        # The lazy iteration raises on the first out-of-range value, so this
        # returns at once instead of exhausting memory -- if it ever
        # materialized the list the test would hang/OOM rather than fail.
        pytest.param(
            "1-2000000000",
            "out of range",
            id="huge-range-not-materialized",
        ),
    ],
)
def test_field_values_rejections(field, match):
    with pytest.raises(ValueError, match=match):
        _field_values(field, 0, 59)


def test_field_values_wraps_a_descending_range():
    # fri-mon crosses the week boundary: Fri, Sat, Sun, Mon
    assert _field_values("fri-mon", 0, 6, _DOW_NAMES) == [0, 1, 5, 6]


def test_field_values_stepped_range_over_ceiling_stays_accepted():
    # a stepped range whose declared end exceeds the field ceiling but whose
    # only in-step value is within range stays accepted: lazy iteration must
    # preserve the exact accept/reject decision the list(range(...)) form had.
    assert _field_values("1-100/1000", 0, 59) == [1]


# --- the special-form splitters degrade malformed input to Custom prose


def test_finish_split_rejects_special_forms_beside_a_star():
    # "*,L": the star already covers every day, so the L phrase would
    # overstate the restriction
    with pytest.raises(ValueError, match="beside a star"):
        _finish_split("*,l", ["*"], ["the last day of the month"])
    # and end to end through describe_cron
    assert describe_cron("0 0 *,l * *").startswith("Custom schedule")


@pytest.mark.parametrize(
    ("token", "match", "expr"),
    [
        pytest.param(
            "lx", "bad L day-of-week", "0 0 * * lx", id="bad-last-weekday"
        ),
        pytest.param(
            "l8", "out of range", "0 0 * * l8", id="out-of-range-last-weekday"
        ),
        pytest.param(
            "9#2", "bad '#' weekday", "0 0 * * 9#2", id="bad-hash-weekday"
        ),
    ],
)
def test_split_special_dow_rejections_degrade_to_custom(token, match, expr):
    with pytest.raises(ValueError, match=match):
        _split_special_dow(token)
    # and end to end through describe_cron
    assert describe_cron(expr).startswith("Custom schedule")


# --- describe_cron prose branches


def test_describe_cron_hash_resolution_failure_degrades_to_custom():
    # the H hint fires, but the engine rejects the step, so the tolerant
    # describer catches it rather than raising
    assert describe_cron("H/0 * * * *", hash_key="report") == (
        "Custom schedule: H/0 * * * *"
    )


def test_describe_time_fixed_minute_every_n_hours():
    # minute is a literal and the hour is an evenly dividing star-step
    assert describe_cron("5 */6 * * *") == "At :05 every 6 hours, every day"


def test_describe_seconds_unrestricted_seconds_append_clause():
    # a 7-field schedule with a restricted minute but an unrestricted
    # seconds column: the seconds sub-select, they do not set the cadence
    assert describe_cron("* 30 4 * * * *") == (
        "At 04:30, every day, every second"
    )


# --- linter step and DST edges


def test_lint_step_of_one_is_not_uneven():
    # '*/1' is every value, so there is no wrap gap to warn about
    assert "uneven-step" not in _codes("*/1 * * * *")


def test_lint_dst_accepts_a_naive_reference_instant():
    # now is naive here, so _lint_dst falls back to now.date() for its
    # scan origin and still lands the spring-forward gap note
    naive = datetime.datetime(2026, 7, 18, 12, 0)
    finding = next(
        f
        for f in lint_schedule("30 2 * * *", timezone=_NY, now=naive)
        if f.code == "dst-skipped-time"
    )
    assert finding.level == "note"
    assert "2027-03-14" in finding.message


def test_lint_dst_stops_after_two_findings():
    # a schedule whose restricted hours straddle both yearly transitions
    # produces two DST notes and the scan breaks at the cap
    codes = _codes("30 1,2 * * *", tz=_NY)
    assert codes.count("dst-repeated-time") == 1
    assert codes.count("dst-skipped-time") == 1


# ---------------------------------------------------------------------------
# extra tolerant-parser, splitter and describe_cron/_describe_time/_seconds
# edges that the surface-level suites do not exercise
# ---------------------------------------------------------------------------
from cronstable.croninfo import _finish_split  # noqa: E402,F811


def test_field_values_dow_range_ending_in_sunday_reads_end_as_seven():
    # a day-of-week range ending in 0/sun reads its end as Sunday-as-7,
    # exactly like the engine, so fri-sun spans Fri, Sat, Sun (folded to 0)
    assert _field_values("fri-sun", 0, 6, _DOW_NAMES) == [0, 5, 6]
    # the numeric spelling reaches the same branch: 5-0 is fri..sun
    assert _field_values("5-0", 0, 6, _DOW_NAMES) == [0, 5, 6]


def test_finish_split_rejects_when_nothing_usable_remains():
    # neither plain items nor phrases: the split has nothing to phrase
    with pytest.raises(ValueError, match="no usable items"):
        _finish_split("", [], [])


def test_describe_cron_six_field_form_names_the_year():
    # a 6-field expression: the trailing column is the year, so the prose
    # gains an "in <year>" clause (exercises both the 6-field split and the
    # year clause)
    assert describe_cron("0 0 * * * 2030") == "At 00:00, every day, in 2030"


def test_describe_time_every_minute_every_n_hours():
    # minute is an unrestricted star and the hour is an evenly dividing
    # star-step: "Every minute, every N hours"
    assert describe_cron("* */6 * * *") == (
        "Every minute, every 6 hours, every day"
    )


def test_describe_seconds_every_second_and_explicit_second_list():
    # a fully unrestricted 7-field schedule fires every second
    assert describe_cron("* * * * * * *") == "Every second"
    # top-free but an explicit (non-step) seconds list: a plain cadence of
    # named seconds rather than "every second"
    assert describe_cron("5,10 * * * * * *") == "At seconds 05, 10"
    # not top-free (minute and hour restricted): the seconds append as a
    # qualifying clause instead of setting the frequency
    assert describe_cron("5,10 30 4 * * * *") == (
        "At 04:30, every day, at seconds 05, 10"
    )


def test_describe_degrades_when_the_engine_rejects():
    # the tolerant field parsers accept a superset of the engine
    # (wrap-around ranges, steps whose first stride escapes the field);
    # the confident prose is gated on the engine's own verdict, per the
    # module contract ("text the engine rejects degrades to a Custom
    # schedule phrase").  It used to affirm every one of these while the
    # daemon refused to load them.
    for expr in (
        "0 0 * * fri-mon",  # wrap-around range
        "0 0 1 */12 *",  # month step escapes [1, 12]
        "*/60 0 * * *",  # step larger than the field
        "59/1 * * * *",  # first stride escapes the field
        "0 0 31-1 * *",
        "0 0 * nov-feb *",
    ):
        with pytest.raises(ValueError):
            CronTab(expr)
        assert describe_cron(expr) == "Custom schedule: %s" % expr, expr
    # ...while every engine-legal quirk keeps its prose
    for expr in (
        "0 0 * * sat-sun",  # dow range ending in 0: end reads as 7
        "0 0 * * 0-0",  # the preserved every-day quirk
        "30/20 * * * *",  # bare start with a step, in range
        "0 0 * * */7",
        "@daily",
        "@midnight",
    ):
        CronTab(expr)  # engine-valid by definition of this arm
        assert not describe_cron(expr).startswith("Custom schedule"), expr


def test_describe_steps_print_the_parsed_number():
    # the prose prints the step as a number, so zero padding drops out
    assert describe_cron("*/05 * * * *") == "Every 5 minutes, every day"
    assert describe_cron("* */02 * * *") == (
        "Every minute, every 2 hours, every day"
    )
    assert describe_cron("5 */06 * * *") == "At :05 every 6 hours, every day"
    assert describe_cron("*/015 * * * * * *") == "Every 15 seconds"


@pytest.mark.parametrize(
    "stepped, starred, text",
    [
        ("*/1 * * * *", "* * * * *", "Every minute, every day"),
        ("*/01 * * * *", "* * * * *", "Every minute, every day"),
        ("0 */1 * * *", "0 * * * *", "Every hour at :00, every day"),
        ("* */1 * * *", "* * * * *", "Every minute, every day"),
        ("*/1 */1 * * *", "* * * * *", "Every minute, every day"),
        (
            "*/1 5 * * *",
            "* 5 * * *",
            "At every minute past hour 05, every day",
        ),
        ("*/1 * * * * * *", "* * * * * * *", "Every second"),
        ("5 */1 * * * * *", "5 * * * * * *", "At second 05"),
        (
            "*/1 30 4 * * * *",
            "* 30 4 * * * *",
            "At 04:30, every day, every second",
        ),
    ],
)
def test_describe_reads_a_time_step_of_one_as_a_star(stepped, starred, text):
    # a step of 1 selects every value, the same set as "*", so the two
    # spellings share one sentence, never "Every 1 minutes"
    assert describe_cron(stepped) == describe_cron(starred) == text


def test_describe_seconds_clause_follows_the_parsed_values():
    # a seconds column that parses to second 0 alone is the 5- and 6-field
    # default however it is spelled, so it adds no seconds clause
    for sec in ("0", "00", "0,0", "0-0"):
        assert describe_cron(sec + " 0 0 * * * *") == "At 00:00, every day"
        assert describe_cron(sec + " * * * * * *") == (
            "Every minute, every day"
        )


def test_describe_star_beside_l_ranges_that_name_no_day():
    # a reversed L range (L6-3) is legal and matches no day, so beside a
    # star the field still covers every day: it adds no day clause, and
    # the seconds phrase stands alone, as it does for a plain "*"
    assert describe_cron("0 0 * * *,L6-3") == "At 00:00, every day"
    assert describe_cron("0 0 1 * *,L7-3") == (
        "At 00:00, on the 1st of the month"
    )
    assert describe_cron("5 * * * * *,L6-3 *") == "At second 05"
    # alone, a reversed L range leaves no day to describe
    assert describe_cron("0 0 * * L6-3") == "Custom schedule: 0 0 * * L6-3"


def test_every_engine_nickname_has_its_own_sentence():
    # describe_cron answers a nickname from _MACRO_TEXT and reads anything
    # else as fields, so a nickname the engine parses without a sentence
    # here would describe as a Custom line.  The two tables hold the same
    # keys.
    assert set(croninfo._MACRO_TEXT) == set(cronexpr._MACROS)
    for nickname, sentence in croninfo._MACRO_TEXT.items():
        tab = CronTab(nickname)
        for spelling in (nickname, nickname.upper(), "  %s\n" % nickname):
            assert describe_cron(spelling) == sentence, spelling
        # the prebuilt-tab and hash-key paths answer the same sentence
        assert describe_cron(nickname, tab=tab) == sentence
        assert describe_cron(nickname, hash_key="a-job") == sentence
    # a name outside the table is an engine error, so it reads as Custom
    with pytest.raises(ValueError):
        CronTab("@fortnightly")
    assert describe_cron("@fortnightly") == "Custom schedule: @fortnightly"


def test_midnight_describes_previews_and_lints_as_daily():
    # @midnight is man 5 crontab's synonym of @daily: one schedule, so
    # one sentence, one set of fire times and one (empty) lint verdict
    assert describe_cron("@midnight") == "Every day at midnight"
    assert describe_cron("@midnight") == describe_cron("@daily")
    start = datetime.datetime(2026, 7, 18, 12, 0, tzinfo=_UTC)
    fires = next_fires("@midnight", 3, start=start)
    assert fires == next_fires("@daily", 3, start=start)
    assert [f.isoformat() for f in fires] == [
        "2026-07-19T00:00:00+00:00",
        "2026-07-20T00:00:00+00:00",
        "2026-07-21T00:00:00+00:00",
    ]
    assert _codes("@midnight") == _codes("@daily") == []
    # a zone with transitions: midnight is outside both moved hours, so
    # the DST notes stay away from the nickname as they do from @daily
    assert _codes("@midnight", tz=_NY) == _codes("@daily", tz=_NY) == []


def test_duplicate_schedules_group_midnight_with_daily():
    entries = [
        _entry("a", "@midnight"),
        _entry("b", "@MIDNIGHT"),
        _entry("c", "@daily"),
        _entry("d", "0 0 * * *"),
        _entry("elsewhere", "@midnight", tz=_NY),
        _entry("hourly", "@hourly"),
    ]
    groups = duplicate_schedules(entries)
    assert len(groups) == 1
    group = groups[0]
    assert group["jobs"] == ["a", "b", "c", "d"]
    assert group["count"] == 4
    # the most common spelling names the group, and its sentence is the
    # nickname's own: a Custom line here would mean the describer refuses
    # text the engine parses
    assert group["expression"] == "@midnight"
    assert group["description"] == "Every day at midnight"
    assert group["timezone"] == "UTC"


# --- describe_cron's prebuilt-tab escape hatch ------------------------------


def _golden_exprs():
    import json
    import os

    path = os.path.join(os.path.dirname(__file__), "data", "cron_golden.json")
    with open(path, encoding="utf-8") as fobj:
        return sorted(json.load(fobj)["exprs"])


@pytest.mark.parametrize("expr", _golden_exprs())
def test_describe_cron_prebuilt_tab_matches_the_reparse(expr):
    # The engine gate used to build a throwaway CronTab on every call, so
    # the two hot web endpoints and the calendar feed parsed the same
    # expression twice per request. Callers that already hold the parse
    # now pass it, the same escape hatch lint_schedule has. Passing it
    # must be a pure cost change: identical prose for every expression the
    # engine accepts, hashed and unhashed.
    from cronstable.cronexpr import CronTab
    from cronstable.croninfo import describe_cron

    try:
        tab = CronTab(expr)
    except (ValueError, KeyError):
        return  # engine-rejected: no tab exists to hand in
    assert describe_cron(expr, tab=tab) == describe_cron(expr)
    hashed = CronTab(expr, hash_key="a-job")
    assert describe_cron(expr, hash_key="a-job", tab=hashed) == describe_cron(
        expr, hash_key="a-job"
    )


def test_local_tzinfo_is_the_shared_host_zone(monkeypatch):
    # every view frames a local-clock entry in LOCAL_ZONE, the scheduler's
    # own frame, so a spring-gap label previews at its shifted time
    assert _local_tzinfo() is LOCAL_ZONE
    ny = _pin_host_zone(monkeypatch, "America/New_York")
    start = datetime.datetime(2027, 3, 14, 5, 0, tzinfo=_UTC)
    local = next_fires(
        "30 2 * * *", 2, start=start.astimezone(_local_tzinfo())
    )
    twin = next_fires("30 2 * * *", 2, start=start.astimezone(ny))
    assert [w.astimezone(_UTC) for w in local] == [
        w.astimezone(_UTC) for w in twin
    ]
    assert local[0].replace(tzinfo=None) == datetime.datetime(
        2027, 3, 14, 3, 30
    )


def _aware_walk(tab, zone, probe, end):
    """The plain aware walk ``_walk_fires`` must match fire for fire."""
    for when in tab.occurrences(probe.astimezone(zone)):
        if when >= end:
            return
        yield when


def test_walk_fires_splits_the_window_at_a_transition(monkeypatch):
    # a window holding the spring-forward gap: the stretches either side
    # walk on fixed offsets (a fire's tzinfo says which frame found it)
    # and the bracket around the transition walks aware; the fires are
    # the aware walk's, none dropped or doubled at the cuts
    _pin_host_zone(monkeypatch, "America/New_York")
    start = datetime.datetime(2027, 3, 12, 12, 0, tzinfo=_UTC)
    end = start + datetime.timedelta(days=4)
    tab = CronTab("*/20 * * * *")
    fast = list(croninfo._walk_fires(tab, LOCAL_ZONE, start, end))
    aware = list(_aware_walk(tab, LOCAL_ZONE, start, end))
    assert fast == aware
    assert len(fast) == len(set(fast))
    kinds = [type(w.tzinfo) for w in fast]
    assert datetime.timezone in kinds and LocalZone in kinds
    # a fire exactly on a segment cut is yielded once
    assert fast[0] > start and fast[-1] < end
    # a zoned walk is the plain walk
    assert list(croninfo._walk_fires(tab, _NY, start, end)) == list(
        _aware_walk(tab, _NY, start, end)
    )


def test_walk_frame_is_a_fixed_offset_away_from_a_transition(monkeypatch):
    # a window whose host offset is constant, the engine's 26h look-back
    # included, walks on the fixed-offset path; a transition inside either
    # keeps LOCAL_ZONE, and any other zone passes through untouched
    _pin_host_zone(monkeypatch, "America/New_York")
    two_days = datetime.timedelta(hours=48)
    plain = datetime.datetime(2027, 6, 1, 12, 0, tzinfo=_UTC)
    frame = _walk_frame(LOCAL_ZONE, plain, plain + two_days)
    assert type(frame) is datetime.timezone
    assert frame.utcoffset(None) == datetime.timedelta(hours=-4)
    assert frame.tzname(None) == "EDT"
    # the spring-forward (2027-03-14 07:00 UTC) inside the window
    inside = datetime.datetime(2027, 3, 13, 12, 0, tzinfo=_UTC)
    assert _walk_frame(LOCAL_ZONE, inside, inside + two_days) is LOCAL_ZONE
    # five hours after it: inside the look-back, so the gap's shifted
    # fires still walk aware
    soon = datetime.datetime(2027, 3, 14, 12, 0, tzinfo=_UTC)
    assert _walk_frame(LOCAL_ZONE, soon, soon + two_days) is LOCAL_ZONE
    # thirty hours after it: clear of the look-back
    later = datetime.datetime(2027, 3, 15, 13, 0, tzinfo=_UTC)
    assert (
        type(_walk_frame(LOCAL_ZONE, later, later + two_days))
        is datetime.timezone
    )
    assert _walk_frame(_NY, plain, plain + two_days) is _NY


def test_fire_cells_fixed_frame_matches_the_aware_walk(monkeypatch):
    # the fixed-offset walk is a pure shortcut: on any window it takes, the
    # grid, the cell names and the per-minute sets equal the aware walk's
    _pin_host_zone(monkeypatch, "America/New_York")
    entries = [
        ScheduleEntry("gap", CronTab("30 2 * * *"), None),
        ScheduleEntry("q", CronTab("*/20 * * * *"), None),
        ScheduleEntry("z", CronTab("15 9 * * *"), _NY),
    ]
    for start in (
        datetime.datetime(2027, 6, 1, 12, 0, tzinfo=_UTC),
        datetime.datetime(2027, 3, 15, 13, 0, tzinfo=_UTC),
    ):
        end = start + datetime.timedelta(hours=48)
        fast = _fire_cells(entries, start, 48, LOCAL_ZONE)
        assert type(_walk_frame(LOCAL_ZONE, start, end)) is datetime.timezone
        with monkeypatch.context() as m:
            m.setattr(croninfo, "_walk_frame", lambda zone, s, e: zone)
            m.setattr(croninfo, "_walk_fires", _aware_walk)
            aware = _fire_cells(entries, start, 48, LOCAL_ZONE)
        assert fast == aware
        # occurrences are strictly after start: 143 twenty-minute slots
        assert sum(map(sum, fast[0])) == 2 + 143 + 2


# ---------------------------------------------------------------------------
# the schedule preview: one payload for the API, the MCP tools, and the
# explain command
# ---------------------------------------------------------------------------
from cronstable.croninfo import (  # noqa: E402
    PREVIEW_COUNT_DEFAULT,
    schedule_preview,
    zone_from_name,
)


def test_zone_from_name_reads_an_absent_name_as_utc():
    assert zone_from_name(None) is _UTC
    assert zone_from_name("") is _UTC
    assert zone_from_name("America/New_York").key == "America/New_York"


@pytest.mark.parametrize(
    "name",
    [
        "Not/AZone",
        " UTC",
        # these fail inside zoneinfo as a ValueError or an OSError
        "../../etc/passwd",
        "/etc/localtime",
        "America/New_York\x00",
        "x" * 5000,
    ],
)
def test_zone_from_name_error_holds_the_requested_name_alone(name):
    with pytest.raises(ValueError) as failure:
        zone_from_name(name)
    assert str(failure.value) == "unknown timezone: " + name
    # the lookup's exception, whose text can hold a path, stays out of it
    assert failure.value.__cause__ is None
    assert failure.value.__suppress_context__ is True


def test_schedule_preview_describes_previews_and_lints():
    payload = schedule_preview("0 12 1 7 * 2098", "Asia/Kolkata", 3)
    assert payload == {
        "expression": "0 12 1 7 * 2098",
        "timezone": "Asia/Kolkata",
        "valid": True,
        "reboot": False,
        "normalized": "0 12 1 7 * 2098",
        "description": "At 12:00, on the 1st of the month, in July, in 2098",
        # the year holds one run, so three were asked for and one came back
        "fires": ["2098-07-01T12:00:00+05:30"],
        "never_fires": False,
        "lint": [],
    }
    # clients print the payload as it is, so the order of the keys is fixed
    assert list(payload) == [
        "expression",
        "timezone",
        "valid",
        "reboot",
        "normalized",
        "description",
        "fires",
        "never_fires",
        "lint",
    ]


def test_schedule_preview_lists_the_default_count_of_runs_in_utc():
    payload = schedule_preview("* * * * *")
    assert payload["timezone"] == "UTC"
    assert len(payload["fires"]) == PREVIEW_COUNT_DEFAULT == 12
    assert len(schedule_preview("* * * * *", count=5)["fires"]) == 5


def test_schedule_preview_resolves_the_hash_form_under_the_seed():
    payload = schedule_preview("  h h 1 7 * 2098 ", None, 2, "backup")
    assert payload == {
        # the text without the space around it
        "expression": "h h 1 7 * 2098",
        "timezone": "UTC",
        "seed": "backup",
        "valid": True,
        "reboot": False,
        "normalized": "h h 1 7 * 2098",
        "description": (
            "At 06:19, on the 1st of the month, in July, in 2098 "
            "(H slots hashed from the job name)"
        ),
        "fires": ["2098-07-01T06:19:00+00:00"],
        "never_fires": False,
        "lint": [
            {
                "code": "hashed-slot",
                "level": "note",
                "message": (
                    "'H' resolves to '19 6 1 7 * 2098' based on this "
                    "job's name. The schedule stays the same after "
                    "restarts and reloads; renaming the job may change "
                    "its run times"
                ),
            }
        ],
        "resolved": "19 6 1 7 * 2098",
    }
    assert list(payload)[2] == "seed" and list(payload)[-1] == "resolved"
    # a seed that the expression never reads is echoed and changes nothing
    plain = schedule_preview("0 12 1 7 * 2098", seed="backup")
    assert plain["seed"] == "backup" and "resolved" not in plain


def test_schedule_preview_of_a_rejected_expression_holds_the_reason():
    assert schedule_preview("61 * * * *", "Asia/Tokyo") == {
        "expression": "61 * * * *",
        "timezone": "Asia/Tokyo",
        "valid": False,
        "error": "minute value 61 out of range [0, 59]",
    }
    # the hash form has no slot without a job name
    unseeded = schedule_preview("H H * * *")
    assert unseeded["valid"] is False and "seed" not in unseeded
    assert "needs a hash key (the job name)" in unseeded["error"]
    assert schedule_preview(None)["error"].endswith(", got 0")


def test_schedule_preview_of_reboot_has_no_runs_and_no_findings():
    assert schedule_preview("@reboot", "Asia/Tokyo", 5, "boot") == {
        "expression": "@reboot",
        "timezone": "Asia/Tokyo",
        "seed": "boot",
        "valid": True,
        "reboot": True,
        "description": "Once, when cronstable starts (@reboot)",
        "fires": [],
        "never_fires": False,
        "lint": [],
    }


def test_schedule_preview_flags_a_schedule_with_no_future_runs():
    payload = schedule_preview("0 0 1 1 * 2020")
    assert payload["valid"] is True
    assert (payload["fires"], payload["never_fires"]) == ([], True)
    assert payload["lint"] == [
        {
            "code": "never-fires",
            "level": "warning",
            "message": (
                "no future runs: the last year in this schedule is 2020"
            ),
        }
    ]


def test_schedule_preview_rejects_an_unknown_zone_before_the_expression():
    with pytest.raises(ValueError, match="^unknown timezone: Not/AZone$"):
        schedule_preview("61 * * * *", "Not/AZone")

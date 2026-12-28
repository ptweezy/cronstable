"""Tests for the terminal dashboard (cronstable.tui).

Two layers, mirroring the module's own split:

* pure-logic tests for the ports of the web dashboard's client-side
  brain (health/verdict/fuzzy/describeCron/formatting) and for the
  terminal plumbing (key decoding, ANSI measurement, themes, prefs);
  these must agree with the web page, so several fixtures are lifted
  verbatim from ``cronstable/web/index.html``;
* end-to-end app tests that boot the real :class:`TuiApp` headless
  against a fake daemon served by aiohttp on a loopback port, drive it
  with a scripted key queue, and assert on the painted frames.

Everything here is tty-free on purpose: the same suite runs on POSIX
CI and on a Windows checkout.
"""

import asyncio
import datetime
import json
import math
import re
import sys
import time
from typing import Any, Optional

import pytest
from aiohttp import web

from cronstable import _cliargs, pairlink, tui, webclient
from cronstable.tui import (
    Api,
    HeadlessTerm,
    KeyDecoder,
    PendulumMark,
    ScriptedKeys,
    Theme,
    TuiApp,
    compute_view,
    correlate,
    cut_to_width,
    describe_cron,
    fmt_ago,
    fmt_bytes,
    fmt_countdown,
    fmt_duration,
    fmt_in,
    fmt_til,
    fuzzy,
    health,
    load_prefs,
    next_fires,
    oneline,
    pad_to,
    rewrite_sgr,
    sanitize_log_line,
    save_prefs,
    scrub_non_sgr,
    sla_overdue,
    spark_cells,
    strip_ansi,
    text_width,
    truncate,
    verdict_info,
)


# ===================================================================
#  helpers
# ===================================================================
def _job(
    name: str,
    *,
    enabled: bool = True,
    running: bool = False,
    outcome: Optional[str] = None,
    exit_code: Optional[int] = 0,
    fail_reason: Optional[str] = None,
    finished_ago: float = 60.0,
    duration: float = 1.0,
    schedule: str = "* * * * *",
    command: str = "echo hi",
    scheduled_in: Optional[float] = 30.0,
    history: Optional[list[dict[str, Any]]] = None,
    paused: Any = None,
    late: bool = False,
) -> dict[str, Any]:
    last_run = None
    if outcome is not None:
        finished = datetime.datetime.now(datetime.UTC) - datetime.timedelta(
            seconds=finished_ago
        )
        last_run = {
            "outcome": outcome,
            "exit_code": exit_code,
            "started_at": (
                finished - datetime.timedelta(seconds=duration)
            ).isoformat(),
            "finished_at": finished.isoformat(),
            "duration": duration,
            "fail_reason": fail_reason,
            "resources": None,
        }
    # paused=True synthesizes a fresh one-hour record; a dict is used
    # verbatim (the daemon's shape: since/until/note/by/channel)
    if paused is True:
        now = datetime.datetime.now(datetime.UTC)
        paused = {
            "since": now.isoformat(),
            "until": (now + datetime.timedelta(hours=1)).isoformat(),
            "note": "",
            "by": "tests",
            "channel": "api",
        }
    job = {
        "name": name,
        "enabled": enabled,
        "schedule": schedule,
        "command": command,
        "captureStdout": True,
        "captureStderr": True,
        "utc": True,
        "timezone": None,
        "running": running,
        "pids": [1] if running else [],
        "scheduled_in": scheduled_in,
        "last_run": last_run,
        "history": history if history is not None else [],
        "paused": paused or None,
    }
    if late:
        job["sla"] = {
            "thresholds": {"lateAfterSeconds": 60},
            "state": "late",
            "breaches": [
                {
                    "check": "lateAfter",
                    "since": datetime.datetime.now(datetime.UTC).isoformat(),
                    "observed_seconds": 120.0,
                    "threshold_seconds": 60,
                }
            ],
        }
    return job


# ===================================================================
#  the client-brain ports
# ===================================================================
def test_health_matches_the_web_classifier():
    assert health(_job("a", enabled=False))[0] == "disabled"
    assert health(_job("a", running=True))[0] == "run"
    assert health(_job("a", outcome="failure"))[0] == "fail"
    assert health(_job("a", outcome="cancelled"))[0] == "cancelled"
    assert health(_job("a", outcome="unknown"))[0] == "unknown"
    assert health(_job("a", outcome="success"))[0] == "ok"
    assert health(_job("a"))[0] == "pending"
    # disabled wins over a recorded run; running wins over last_run
    assert health(_job("a", enabled=False, outcome="failure"))[0] == (
        "disabled"
    )
    assert health(_job("a", running=True, outcome="failure"))[0] == "run"
    # paused sits after disabled and before the run/outcome checks, but
    # never masks a live run (web branch order)
    assert health(_job("a", paused=True))[0] == "paused"
    assert health(_job("a", paused=True, outcome="failure"))[0] == "paused"
    assert health(_job("a", paused=True, running=True))[0] == "run"
    assert health(_job("a", paused=True, enabled=False))[0] == "disabled"
    # a pause-skipped slot never ran, so it must not read as a success once
    # the pause lifts and the row becomes the job's last_run
    assert health(_job("a", outcome="skipped")) == ("pending", "Skipped")


def test_fmt_til_is_the_pause_expiry_clock():
    assert fmt_til("2026-12-31T23:45:00+00:00") == "til 23:45"
    assert fmt_til("2026-12-31T22:45:00-01:00") == "til 23:45"  # UTC frame
    assert fmt_til(None) == "til ?"
    assert fmt_til("not a stamp") == "til ?"


def test_sla_overdue_reads_the_payload_flag():
    assert not sla_overdue(_job("a", outcome="success"))
    assert sla_overdue(_job("a", outcome="success", late=True))
    assert not sla_overdue({"sla": {"state": "ok"}})
    assert not sla_overdue({"sla": "late"})  # foreign shape stays False


def test_fuzzy_is_the_web_scorer():
    # substring: 100 - index
    assert fuzzy("run", "run all failing") == 100
    assert fuzzy("all", "run all failing") == 96
    # scattered subsequence scores exactly 1
    assert fuzzy("rlf", "run all failing") == 1
    # no match scores 0; empty query scores 1
    assert fuzzy("zzz", "run all failing") == 0
    assert fuzzy("", "anything") == 1
    # case-insensitive
    assert fuzzy("RUN", "Run all") == 100


def test_compute_view_filters_and_sorts():
    jobs = [
        _job("charlie", command="echo delta"),
        _job("alpha", outcome="failure", duration=9.0),
        _job("bravo", running=True, scheduled_in=None),
    ]
    # text filter matches name OR command, lowercased
    assert [
        j["name"] for j in compute_view(jobs, "DELT", "all", "name", 1)
    ] == ["charlie"]
    # status segments; "off" = disabled
    assert [j["name"] for j in compute_view(jobs, "", "fail", "name", 1)] == [
        "alpha"
    ]
    # status sort: run < fail < ... ; ties break on name
    by_status = compute_view(jobs, "", "all", "status", 1)
    assert [j["name"] for j in by_status] == ["bravo", "alpha", "charlie"]
    # duration sort puts the longest run first
    by_dur = compute_view(jobs, "", "all", "duration", 1)
    assert by_dur[0]["name"] == "alpha"
    # direction flip reverses
    assert compute_view(jobs, "", "all", "name", -1)[0]["name"] == ("charlie")


def test_compute_view_name_sort_matches_web_locale_collation():
    # The web sorts with a.name.localeCompare(b.name): CLDR root collation,
    # case-insensitive at the primary level, lowercase before uppercase on
    # a pure case tie.  The TUI's raw str compare was code-point order --
    # every uppercase-initial name first -- so the DEFAULT first screen of
    # the two frontends disagreed for any mixed-case fleet.  These fleets
    # (and expected orders) are cross-checked against localeCompare under
    # node for the default locale and en-US/en-GB/de-DE/fr-FR/ja-JP.
    jobs = [_job(n) for n in ("backup", "Backup")]
    got = [j["name"] for j in compute_view(jobs, "", "all", "name", 1)]
    assert got == ["backup", "Backup"]  # lowercase first on a case tie

    jobs = [_job(n) for n in ("Backup", "apple", "Deploy", "zeta")]
    got = [j["name"] for j in compute_view(jobs, "", "all", "name", 1)]
    assert got == ["apple", "Backup", "Deploy", "zeta"]
    # descending is the same order reversed wholesale (the web's r * dir)
    got_desc = [j["name"] for j in compute_view(jobs, "", "all", "name", -1)]
    assert got_desc == ["zeta", "Deploy", "Backup", "apple"]

    # the bare name is also the trailing tie-break of EVERY other sort key,
    # so a fleet tying on the primary key (all "ok" here) must collate the
    # same way in the status column
    jobs = [_job(n, outcome="success") for n in ("Zeta", "alpha", "Beta")]
    got = [j["name"] for j in compute_view(jobs, "", "all", "status", 1)]
    assert got == ["alpha", "Beta", "Zeta"]


def test_verdict_single_failure_is_a_warn():
    jobs = [
        _job("ok-1", outcome="success"),
        _job("bad-1", outcome="failure", exit_code=69, fail_reason="boom"),
    ]
    verdict, incident = verdict_info(jobs, None)
    assert verdict is not None
    assert verdict["sev"] == "warn"
    assert "JOB FAILING — bad-1" in verdict["head"]
    assert "exit 69" in verdict["sub"]
    assert "boom" in verdict["sub"]
    assert incident == ["bad-1"]


def test_verdict_correlates_a_shared_signature():
    jobs = [
        _job("a", outcome="failure", exit_code=69, finished_ago=10),
        _job("b", outcome="failure", exit_code=69, finished_ago=20),
        _job("c", outcome="failure", exit_code=1, finished_ago=15),
    ]
    verdict, incident = verdict_info(jobs, None)
    assert verdict is not None
    assert verdict["sev"] == "crit"
    assert "MULTIPLE FAILURES — 3 jobs failing" in verdict["head"]
    assert "×2 share exit code 69" in verdict["sub"]
    assert "may share a cause" in verdict["sub"]
    # the blast radius is the correlated pair, not all three
    assert sorted(incident) == ["a", "b"]


def test_verdict_uncorrelated_failures():
    jobs = [
        _job("a", outcome="failure", exit_code=2),
        _job("b", outcome="failure", exit_code=3),
    ]
    verdict, incident = verdict_info(jobs, None)
    assert verdict is not None
    assert verdict["sub"] == "no two share an exit code and reason"
    assert sorted(incident) == ["a", "b"]


def test_verdict_cluster_alert_outranks_everything():
    jobs = [_job("a", outcome="failure")]
    alert = {
        "bad": True,
        "reason": "no quorum — Leader jobs paused",
        "node": "n1",
    }
    verdict, _ = verdict_info(jobs, alert)
    assert verdict is not None
    assert verdict["sev"] == "crit"
    assert verdict["glyph"] == "☢"
    assert "CLUSTER ALERT" in verdict["head"]
    assert "this node: n1" in verdict["sub"]


def test_verdict_healthy_is_none():
    verdict, incident = verdict_info([_job("a", outcome="success")], None)
    assert verdict is None
    assert incident == []


def test_correlate_ignores_singletons():
    jobs = [
        _job("a", outcome="failure", exit_code=1),
        _job("b", outcome="failure", exit_code=2),
    ]
    assert correlate(jobs) is None


# ===================================================================
#  schedule intelligence
# ===================================================================
def test_describe_cron_common_shapes():
    assert describe_cron("@reboot") == (
        "Once, when cronstable starts (@reboot)"
    )
    assert describe_cron("@daily") == "Every day at midnight"
    assert describe_cron("* * * * *") == "Every minute, every day"
    assert describe_cron("*/5 * * * *") == "Every 5 minutes, every day"
    assert describe_cron("0 3 * * *") == "At 03:00, every day"
    assert describe_cron("30 * * * *") == "Every hour at :30, every day"
    assert describe_cron("0 0 * * 0") == "At 00:00, on Sunday"
    assert describe_cron("0 12 1 * *") == ("At 12:00, on the 1st of the month")
    # dom + dow must BOTH match: the engine's deliberate AND rule
    # ("0 0 13 * 5" is Friday the 13th), unlike standard cron's OR
    text = describe_cron("0 0 1 * 1")
    assert "on the 1st, and only on Monday" in text
    # out-of-range fields degrade to prose instead of raising
    assert describe_cron("* * * 13 *") == "Custom schedule: * * * 13 *"
    assert describe_cron("* * * * 8") == "Custom schedule: * * * * 8"
    # a step that does not divide 60 is enumerated, not phrased
    assert "Every 7 minutes" not in describe_cron("*/7 * * * *")
    # seconds column (7-field): true cadence only when top is free
    assert describe_cron("*/10 * * * * * *") == "Every 10 seconds"
    assert describe_cron("bogus") == "Custom schedule: bogus"


def test_next_fires_agrees_with_the_engine():
    start = datetime.datetime(2026, 7, 17, 11, 59, 30, tzinfo=datetime.UTC)
    fires = next_fires("0 12 * * *", 2, start=start)
    assert [f.strftime("%H:%M") for f in fires] == ["12:00", "12:00"]
    assert fires[0].date().isoformat() == "2026-07-17"
    assert fires[1].date().isoformat() == "2026-07-18"
    assert next_fires("@reboot", 3) == []
    assert next_fires("not a schedule", 3) == []


def test_next_fires_steps_in_absolute_time_across_dst():
    from zoneinfo import ZoneInfo

    tz = ZoneInfo("America/New_York")
    # spring forward (2026-03-08): exactly one 06:00 fire per day, no
    # phantom 05:00 fire on the transition day
    start = datetime.datetime(2026, 3, 7, 12, 0, tzinfo=tz)
    fires = next_fires("0 6 * * *", 3, tz=tz, start=start)
    assert [f.strftime("%m-%d %H:%M") for f in fires] == [
        "03-08 06:00",
        "03-09 06:00",
        "03-10 06:00",
    ]
    # fall back (2026-11-01): the first fire after the transition is
    # still at 06:00 wall time, not shifted an hour
    start = datetime.datetime(2026, 10, 31, 12, 0, tzinfo=tz)
    fires = next_fires("0 6 * * *", 2, tz=tz, start=start)
    assert [f.strftime("%m-%d %H:%M") for f in fires] == [
        "11-01 06:00",
        "11-02 06:00",
    ]


# ===================================================================
#  formatting
# ===================================================================
def test_format_helpers():
    assert fmt_in(None) == "—"
    assert fmt_in(0) == "now"
    assert fmt_in(42) == "in 42s"
    assert fmt_in(90) == "in 1m"
    assert fmt_in(7200) == "in 2h"
    assert fmt_duration(0.85) == "850ms"
    assert fmt_duration(4.2) == "4.2s"
    assert fmt_duration(190) == "3m10s"
    assert fmt_duration(7440) == "2h04m"
    assert fmt_countdown(65) == "01:05"
    assert fmt_countdown(7199) == "2h00m"  # rounds minutes first
    assert fmt_bytes(512) == "512B"
    assert fmt_bytes(2048) == "2.0KiB"
    now = time.time()
    iso = datetime.datetime.fromtimestamp(
        now - 90, tz=datetime.UTC
    ).isoformat()
    assert fmt_ago(iso, now) == "1m ago"
    assert fmt_ago(None) == "—"
    assert fmt_ago("garbage") == "—"


# ===================================================================
#  terminal plumbing
# ===================================================================
def test_key_decoder_basics():
    dec = KeyDecoder()
    assert dec.feed(b"j") == ["j"]
    assert dec.feed(b"\x1b[A") == ["up"]
    assert dec.feed(b"\x1b[B\x1b[D") == ["down", "left"]
    assert dec.feed(b"\x1bOA") == ["up"]
    assert dec.feed(b"\x1b[5~") == ["pgup"]
    assert dec.feed(b"\x1b[Z") == ["shift+tab"]
    assert dec.feed(b"\r") == ["enter"]
    assert dec.feed(b"\t") == ["tab"]
    assert dec.feed(b"\x7f") == ["backspace"]
    assert dec.feed(b"\x0b") == ["ctrl+k"]
    assert dec.feed(b"\x10") == ["ctrl+p"]
    assert dec.feed(b"\x03") == ["ctrl+c"]


def test_key_decoder_modified_and_split_sequences():
    dec = KeyDecoder()
    # a modifier-carrying arrow collapses to the plain key
    assert dec.feed(b"\x1b[1;5A") == ["up"]
    # sequences split across reads reassemble
    assert dec.feed(b"\x1b[") == []
    assert dec.feed(b"6~") == ["pgdn"]
    # a lone Esc resolves via the quiet-gap flush
    assert dec.feed(b"\x1b") == []
    assert dec.flush_escape() == ["esc"]
    # utf-8 text split across reads survives too
    assert dec.feed("é".encode("utf-8")[:1]) == []
    assert dec.feed("é".encode("utf-8")[1:]) == ["é"]


def _pasted(keys):
    """Which of ``keys`` the decoder marked as pasted text."""
    return [isinstance(key, tui._Pasted) for key in keys]


def test_key_decoder_delivers_a_bracketed_paste_as_text():
    """The text between the paste markers comes out as pasted characters
    with its line breaks dropped. The keys around the paste stay keys."""
    dec = KeyDecoder()
    paste = tui.PASTE_START + "db-\r\nprod\texport é\n" + tui.PASTE_END
    keys = dec.feed(b"/" + paste.encode("utf-8") + b"\rj")
    assert keys == ["/", *"db-prodexport é", "enter", "j"]
    assert _pasted(keys) == [False] + [True] * 15 + [False, False]
    # a second paste, and an end marker with no paste open
    again = tui.PASTE_START + "x" + tui.PASTE_END + tui.PASTE_END + "y"
    keys = dec.feed(again.encode("utf-8"))
    assert keys == ["x", "y"] and _pasted(keys) == [True, False]


def test_key_decoder_paste_markers_split_across_reads():
    """The markers and the text may arrive in any number of reads, and
    the quiet-gap flush between two of them ends no paste. The flush
    keeps the head of a start marker from its third character on. An Esc
    typed right before a paste is its own key."""
    data = (tui.PASTE_START + "a\rb" + tui.PASTE_END + "c\r").encode("utf-8")
    for cut in range(len(data) + 1):
        dec = KeyDecoder()
        keys = dec.feed(data[:cut])
        if cut > 2:
            keys += dec.flush_escape()
        keys += dec.feed(data[cut:])
        assert keys == ["a", "b", "c", "enter"], cut
        assert _pasted(keys) == [True, True, False, False], cut
    dec = KeyDecoder()
    keys = [key for byte in data for key in dec.feed(bytes([byte]))]
    assert keys == ["a", "b", "c", "enter"]
    assert _pasted(keys) == [True, True, False, False]
    for cut in (1, 2, len(data)):
        dec = KeyDecoder()
        keys = dec.feed(b"\x1b" + data[:cut]) + dec.feed(data[cut:])
        assert keys == ["esc", "a", "b", "c", "enter"], cut
        assert _pasted(keys) == [False, True, True, False, False], cut
    # the flush ends the head of any other sequence
    dec = KeyDecoder()
    assert dec.feed(b"\x1b[") == [] and dec.flush_escape() == []
    assert dec.feed(b"\x1b[5") == [] and dec.flush_escape() == []
    assert dec.feed(b"~j") == ["~", "j"]
    # a head that the flush kept takes no other key
    for head in (b"\x1b[2", b"\x1b[20", b"\x1b[200"):
        dec = KeyDecoder()
        assert dec.feed(head) == [] and dec.flush_escape() == []
        assert dec.feed(b"q\x1b[A") == ["q", "up"]


def test_key_decoder_keeps_an_escape_inside_a_paste_out_of_the_keys():
    """An Esc in pasted text that starts no end marker is dropped like
    any control character, and the characters behind it are text."""
    dec = KeyDecoder()
    paste = "a\x1bb\x1b[2x\x1b[A\x03\x7f\x1b" + tui.PASTE_START + "z\x1b"
    keys = dec.feed((tui.PASTE_START + paste + tui.PASTE_END + "q").encode())
    assert keys == [*"ab[2x[A[200~z", "q"]
    assert _pasted(keys) == [True] * 13 + [False]


def test_key_decoder_ctrl_c_after_a_quiet_gap_ends_a_paste():
    """A paste that lost its end marker takes every later key as text.
    A Ctrl+C byte that follows a quiet gap ends it and comes out as
    ``ctrl+c``. The same byte inside a burst is pasted text and is
    dropped."""
    dec = KeyDecoder()
    start = tui.PASTE_START.encode()
    assert dec.feed(start + b"ab\x03c") == [*"abc"] and dec._pasting
    # with no end marker, q, Esc and Enter are text
    assert dec.flush_escape() == []
    keys = dec.feed(b"q\x1b\r")
    assert keys == ["q"] and _pasted(keys) == [True] and dec._pasting
    # a character after the gap puts the byte back inside a burst
    assert dec.flush_escape() == []
    assert dec.feed(b"x\x03") == ["x"] and dec._pasting
    assert dec.flush_escape() == []
    keys = dec.feed(b"\x03j")
    assert keys == ["ctrl+c", "j"] and _pasted(keys) == [False, False]
    assert not dec._pasting
    # half an end marker that waits is dropped with the paste
    assert dec.feed(start + b"z\x1b[20") == ["z"] and dec._pasting
    assert dec.flush_escape() == []
    assert dec.feed(b"\x031~") == ["ctrl+c", "1", "~"]
    # outside a paste the flush marks nothing
    assert dec.flush_escape() == []
    assert dec.feed(start + b"\x03") == [] and dec._pasting


def test_key_decoder_reads_an_escape_prefixed_key_as_the_plain_key():
    """A terminal that sends Alt as an ``Esc`` prefix puts it in front of
    the key's own sequence, and the key decodes as it does without the
    prefix."""
    cases = [("[" + tail, name) for tail, name in tui._CSI_KEYS.items()]
    cases += [("O" + tail, name) for tail, name in tui._SS3_KEYS.items()]
    # a modifier parameter, then keys that the tables do not hold
    cases += [("[1;5A", "up"), ("[5;3~", "pgup"), ("[2;5~", "insert")]
    cases += [("[20~", None), ("[1;3P", None), ("OP", None)]
    for tail, name in cases:
        want = [name] if name else []
        data = ("\x1b\x1b" + tail).encode()
        dec = KeyDecoder()
        assert dec.feed(data) == want, tail
        assert dec.flush_escape() == [], tail
        assert KeyDecoder().feed(data[1:]) == want, tail
    # the keys around a prefixed key stay keys
    dec = KeyDecoder()
    assert dec.feed(b"j\x1b\x1b[B\x1b\x1bOA\x1b\x1b[6~k") == [
        "j", "down", "up", "pgdn", "k"
    ]


def test_key_decoder_double_escape_waits_for_the_byte_behind_it():
    """Two ``Esc`` bytes in a row wait for the byte behind them. The
    quiet-gap flush makes both keys, and a byte that starts no CSI or SS3
    sequence makes the first one a key."""
    dec = KeyDecoder()
    assert dec.feed(b"\x1b\x1b") == []
    assert dec.flush_escape() == ["esc", "esc"]
    assert dec.flush_escape() == []
    # the flush parts the pair from a tail that arrives late
    assert dec.feed(b"\x1b") == [] and dec.feed(b"\x1b") == []
    assert dec.flush_escape() == ["esc", "esc"]
    assert dec.feed(b"[B") == ["[", "B"]
    # a third Esc is one press ahead of the pair
    assert dec.feed(b"\x1b\x1b\x1b") == ["esc"]
    assert dec.feed(b"[B") == ["down"]
    assert dec.feed(b"\x1b\x1b\x1b") == ["esc"]
    assert dec.flush_escape() == ["esc", "esc"]
    # Esc, then Alt and a character
    assert dec.feed(b"\x1b\x1bx") == ["esc"]
    assert dec.feed(b"\x1b\x1b\r") == ["esc"]
    assert dec.feed(b"\x1b\x1b]0;title\x07") == ["esc"]
    # the flush ends the head of a sequence behind the first Esc
    for head in (b"\x1b\x1b[", b"\x1b\x1bO", b"\x1b\x1b[5", b"\x1b\x1b[1;"):
        assert dec.feed(head) == [], head
        assert dec.flush_escape() == ["esc"], head
        assert dec.flush_escape() == [], head
    assert dec.feed(b"j") == ["j"]


def test_key_decoder_takes_a_paste_behind_an_escape():
    """An ``Esc`` in front of a start marker is the Esc key, and the
    paste is text. The flush takes that Esc and keeps the head of the
    marker from its third character on."""
    data = (tui.PASTE_START + "a\rb" + tui.PASTE_END + "j").encode()
    for lead in (1, 2, 3):
        dec = KeyDecoder()
        keys = dec.feed(b"\x1b" * lead + data)
        assert keys == ["esc"] * lead + ["a", "b", "j"], lead
        assert _pasted(keys) == [False] * lead + [True, True, False], lead
        assert dec.flush_escape() == [], lead
    for cut in (3, 4, 5):
        dec = KeyDecoder()
        assert dec.feed(b"\x1b" + data[:cut]) == [], cut
        assert dec.flush_escape() == ["esc"], cut
        assert dec.flush_escape() == [], cut
        keys = dec.feed(data[cut:])
        assert keys == ["a", "b", "j"], cut
        assert _pasted(keys) == [True, True, False], cut
    # a kept head takes no other key, and the Esc ahead of it came out
    dec = KeyDecoder()
    assert dec.feed(b"\x1b\x1b[20") == []
    assert dec.flush_escape() == ["esc"]
    assert dec.feed(b"q\x1b\x1b[A") == ["q", "up"]


def _decode_reads(reads):
    """The keys of ``reads`` fed in turn with one quiet-gap flush at the
    end, each with its pasted mark."""
    dec = KeyDecoder()
    keys = [key for read in reads for key in dec.feed(read)]
    keys += dec.flush_escape()
    return list(zip(keys, _pasted(keys), strict=True))


def test_key_decoder_chunking_changes_no_key():
    """A stream decodes to the same keys whole, cut in two at any byte,
    and one byte at a time, when no quiet-gap flush falls between the
    reads."""
    text = [tui._Pasted(ch) for ch in "ab é"]
    paste = tui.PASTE_START + "a\rb é\n" + tui.PASTE_END
    streams = {
        "j\x1b[A\x1bOB\x1b[5~\x1b[1;5C\x1b[Zé\U0001f600\r\t\x7f\x03": [
            "j", "up", "down", "pgup", "right", "shift+tab", "é",
            "\U0001f600", "enter", "tab", "backspace", "ctrl+c",
        ],
        "\x1b\x1b[A": ["up"],
        "\x1b\x1b[B\x1b\x1bOD\x1b\x1b[5~\x1b\x1b[3~q": [
            "down", "left", "pgup", "delete", "q",
        ],
        "\x1b\x1b[1;3H\x1b\x1b[20~\x1b\x1bOP\x1b\x1b[Zk": [
            "home", "shift+tab", "k",
        ],
        "\x1b\x1b": ["esc", "esc"],
        "\x1b\x1b\x1b": ["esc", "esc", "esc"],
        "\x1b\x1b\x1b[F\x1b": ["esc", "end", "esc"],
        "\x1bx\x1b\x1by\x1b\x1b\rz\x1b": ["esc", "esc", "z", "esc"],
        "\x1b]0;t\x07k\x1b\x1b]0;t\x1b\\\x1b\x1bOH": ["k", "esc", "home"],
        "\x1b[99~\x1b[2~\x1b\x1b[": ["insert", "esc"],
        "/" + paste + "\x1b\x1b[B": ["/", *text, "down"],
        "\x1b" + paste + "\x1b" + paste + "j": [
            "esc", *text, "esc", *text, "j",
        ],
        "\x1b\x1b" + paste + "\x1b\x1b": ["esc", "esc", *text, "esc", "esc"],
        "x" + tui.PASTE_START + "a\x1b\x1b[A\x1b[20": [
            "x", *map(tui._Pasted, "a[A"),
        ],
    }
    for stream, want in streams.items():
        data = stream.encode("utf-8")
        whole = _decode_reads([data])
        marks = _pasted(want)
        assert whole == list(zip(want, marks, strict=True)), stream
        for cut in range(1, len(data)):
            reads = [data[:cut], data[cut:]]
            assert _decode_reads(reads) == whole, (stream, cut)
        reads = [data[at : at + 1] for at in range(len(data))]
        assert _decode_reads(reads) == whole, stream


def test_windows_key_events_decode_to_key_names():
    """One console key event names one key: the character it types, or
    the key's own name when it types none."""
    from cronstable.tui import _win_key

    shift, ctrl, alt, enhanced = 0x10, 0x08, 0x02, 0x100

    def down(vk=0, ch="", state=0):
        return _win_key(True, vk, ord(ch) if ch else 0, state)

    # characters, U+00E0 and U+0000 among them, whatever key typed them
    assert down(0x41, "a") == "a" and down(0, "一") == "一"
    assert down(0, "\xe0") == "\xe0" and down(0x41, "\xe0", shift) == "\xe0"
    assert down(0x32, "", ctrl) is None  # Ctrl+2 types U+0000: no key
    assert down(0x51, "@", ctrl | 0x01) == "@"  # AltGr types a character
    # control characters
    assert down(0x0D, "\r") == "enter" and down(0x1B, "\x1b") == "esc"
    assert down(0x08, "\x08") == "backspace" and down(0x09, "\t") == "tab"
    assert down(0x43, "\x03", ctrl) == "ctrl+c"
    assert down(0x4B, "\x0b", ctrl) == "ctrl+k"
    assert down(0x09, "\t", shift) == "shift+tab"
    assert down(0x09, "", shift) == "shift+tab"
    # keys that type nothing: the navigation cluster, either keypad
    names = {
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
    for vk, name in names.items():
        assert down(vk, "", enhanced) == name
        assert down(vk) == name and down(vk, "", shift | enhanced) == name
        assert down(vk, "", alt | enhanced) is None
        arrow = name in ("left", "up", "right", "down")
        assert down(vk, "", ctrl | enhanced) == (name if arrow else None)
    # function keys, modifiers on their own, and every key release
    for vk in (0x70, 0x7B, 0x10, 0x11, 0x12, 0x14, 0x5B, 0x60):
        assert down(vk) is None
    assert _win_key(False, 0x41, ord("a"), 0) is None
    assert _win_key(False, 0x26, 0, enhanced) is None
    # Alt+numpad entry: the digits are no keys, and the character
    # arrives as Alt is released
    assert down(0x12, "", alt) is None and down(0x61, "", alt) is None
    assert _win_key(False, 0x12, ord("€"), 0) == "€"
    assert _win_key(False, 0x12, 0, 0) is None
    # a control character entered that way is the key it names
    assert _win_key(False, 0x12, 0x7F, 0) == "backspace"
    assert _win_key(False, 0x12, 0x0D, 0) == "enter"
    assert _win_key(False, 0x12, 0x1B, 0) == "esc"


def test_ansi_measurement_and_cutting():
    theme = Theme("carolina", light=False)
    styled = theme.fg("ok") + "hello" + "\x1b[0m" + " world"
    assert strip_ansi(styled) == "hello world"
    assert text_width(styled) == 11
    assert truncate("hello world", 8) == "hello w…"
    assert pad_to("hi", 5) == "hi   "
    cut = cut_to_width(styled, 7)
    assert strip_ansi(cut).rstrip() == "hello w"
    # wide characters count as two cells
    assert text_width("日本") == 4
    assert strip_ansi(cut_to_width("日本語", 5)).rstrip() == "日本"


def test_rewrite_sgr_reinks_log_colors():
    theme = Theme("carolina", light=False)
    out = rewrite_sgr("\x1b[31mred\x1b[0m plain", theme)
    assert "red" in strip_ansi(out)
    assert theme.fg("fail") in out  # 31 -> the theme's fail ink
    assert "\x1b[31m" not in out  # raw palette gone
    # OSC and other non-SGR escapes are stripped entirely
    assert strip_ansi(rewrite_sgr("\x1b]0;title\x07text", theme)) == "text"
    # 256-color foregrounds collapse to the bright ink, not garbage
    out = rewrite_sgr("\x1b[38;5;196mX", theme)
    assert strip_ansi(out) == "X"
    assert theme.fg("bright") in out
    # background requests (256-color and truecolor) are dropped whole:
    # the TUI owns the background
    for bg in ("\x1b[48;5;196mX", "\x1b[48;2;1;2;3mX"):
        out = rewrite_sgr(bg, theme)
        assert strip_ansi(out) == "X"
        assert theme.fg("bright") not in out
        assert "48;" not in out
    # an unknown code emits nothing
    assert rewrite_sgr("\x1b[5mX", theme) == "X"
    # a trailing 38 with no colour spec after it emits nothing
    assert rewrite_sgr("\x1b[38mX", theme) == "X"


def test_oneline_flattens_multiline_commands():
    # grand-tour-style multi-line shell commands must not break rows
    assert oneline("set -eu\ntoken=$(get)\ncurl x") == (
        "set -eu token=$(get) curl x"
    )
    assert oneline("  spaced\t\tout  ") == "spaced out"


def test_sanitize_log_line_defuses_control_chars():
    # cmd.exe CRLF tail: the stray \r must not reach a painted row
    assert sanitize_log_line("heartbeat ok\r") == "heartbeat ok"
    # mid-line \r gets log-viewer overwrite semantics (progress bars)
    assert sanitize_log_line("10%\r55%\r100%") == "100%"
    assert sanitize_log_line("busy\r") == "busy"
    assert sanitize_log_line("\ttabbed") == "    tabbed"
    assert sanitize_log_line("a\x00b\x07c") == "abc"
    # ESC survives so rewrite_sgr can re-ink colours
    assert "\x1b[31m" in sanitize_log_line("\x1b[31mred")


def test_hostile_escapes_never_reach_a_frame():
    """Every non-SGR escape family must die in every paint path: a job
    name or log line is attacker-influenced (under clustering it comes
    from other machines over gossip), and a survivor could reset the
    terminal, rewrite the clipboard (OSC 52), or retitle the window."""
    theme = Theme("carolina", light=False)
    hostile = [
        "a\x1bcb",  # RIS hard reset
        "a\x1b(0b",  # DEC line-drawing charset
        "a\x1bP1;2|payload\x1b\\b",  # DCS
        "a\x1b_apc payload\x1b\\b",  # APC
        "a\x1b]52;c;cHduZWQ=\x07b",  # OSC 52 clipboard write
        "a\x1b]0;title\x07b",  # OSC 0 window title
        "a\x1b[<0;3;4Myb",  # CSI private-param mouse report
        "a\x1b7\x1b8b",  # cursor save/restore
        "a\x1b",  # bare trailing ESC
    ]
    for text in hostile:
        for out in (
            rewrite_sgr(sanitize_log_line(text), theme),
            scrub_non_sgr(text),
            pad_to(text, 24),
            truncate(text, 24),
            cut_to_width(text, 24),
            oneline(text),
        ):
            for pos in range(len(out)):
                if out[pos] == "\x1b":
                    # any surviving ESC must open an SGR token
                    assert out[pos : pos + 2] == "\x1b[", repr((text, out))
                    end = out.find("m", pos)
                    body = out[pos + 2 : end]
                    assert end > 0 and all(
                        c.isdigit() or c in ";:" for c in body
                    ), repr((text, out))
        # visible payload text still renders
        assert "a" in strip_ansi(scrub_non_sgr(text))
    # the painter's own SGR styling survives the same paths
    styled = "\x1b[31mred\x1b[0m plain"
    assert "\x1b[31m" in cut_to_width(styled, 30)
    assert "\x1b[31m" in scrub_non_sgr(styled)
    assert "\x1b[31m" in pad_to(styled, 30)


def test_c1_controls_never_reach_a_frame():
    """The 8-bit C1 range (\\u0080-\\u009f) aliases the ESC-introduced
    sequences (\\u009b is CSI, \\u009d is OSC) and needs no ESC, so a
    terminal that honours C1 in UTF-8 mode would clear the screen or
    write the clipboard from bytes the ESC-anchored scrubbers never
    see; both the log path and the name path must drop the range."""
    theme = Theme("carolina", light=False)
    c1 = {chr(cp) for cp in range(0x80, 0xA0)}
    log = "wipe\u009b2Jout"  # C1 CSI 2J: erase display
    name = "job\u009d52;c;AAAA\x07x"  # C1 OSC 52: clipboard write
    for out in (
        sanitize_log_line(log),
        sanitize_log_line("nel\u0085glued"),  # NEL is C1 like the rest
        rewrite_sgr(sanitize_log_line(log), theme),
        scrub_non_sgr(name),
        oneline(name),
        pad_to(name, 32),
        truncate(name, 32),
    ):
        assert not c1 & set(out), repr(out)
    # the payload renders as inert text once the introducer is gone
    assert sanitize_log_line(log) == "wipe2Jout"
    # printable non-ASCII is not collateral: accents and box drawing
    assert sanitize_log_line("café │ naïve") == "café │ naïve"
    assert scrub_non_sgr("café │ naïve") == "café │ naïve"


def test_spark_cells_scale_and_color():
    history = [
        {"outcome": "success", "duration": 1.0},
        {"outcome": "failure", "duration": 4.0},
        {"outcome": "success", "duration": 2.0},
    ]
    cells = spark_cells(history, 10)
    assert len(cells) == 3
    assert cells[1][1] == "fail"
    assert cells[0][1] == "ok"
    # the longest run gets the tallest bar
    bars = "▁▂▃▄▅▆▇█"
    assert bars.index(cells[1][0]) > bars.index(cells[0][0])


def test_theme_lookup_and_cvd():
    dark = Theme("carolina", light=False)
    light = Theme("carolina", light=True)
    assert dark.colors["bg"] != light.colors["bg"]
    deutan = Theme("carolina", light=False, cvd="deutan")
    assert deutan.colors["ok"] != dark.colors["ok"]
    # unknown hue falls back rather than raising
    assert Theme("nope", light=False).hue == "standard"


def test_prefs_roundtrip(tmp_path):
    path = str(tmp_path / "tui.json")
    prefs = load_prefs(path)  # missing file -> defaults
    assert prefs["theme"] == "standard"
    prefs["theme"] = "amber"
    prefs["poll_ms"] = 5000
    save_prefs(prefs, path)
    again = load_prefs(path)
    assert again["theme"] == "amber"
    assert again["poll_ms"] == 5000
    # corrupt file -> defaults, no raise
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("{nope")
    assert load_prefs(path)["theme"] == "standard"
    # a bad stored theme falls back
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"theme": "plaid"}, fh)
    assert load_prefs(path)["theme"] == "standard"


def test_help_overlay_carries_the_web_table():
    """Keyboard parity is the feature: the help overlay must list the
    web dashboard's shortcut table verbatim, parsed out of the real
    ``fillHelp()`` in ``cronstable/web/index.html``, so a web-side edit
    fails here instead of silently drifting the two frontends apart."""
    import pathlib
    import re

    web_html = (
        pathlib.Path(tui.__file__).parent / "web" / "index.html"
    ).read_text(encoding="utf-8")
    block = re.search(
        r"function fillHelp\(\)\s*\{\s*const rows = \[(.*?)\];",
        web_html,
        re.S,
    )
    assert block, "fillHelp() rows array not found in web/index.html"
    web_rows = re.findall(
        r'\[\s*"((?:[^"\\]|\\.)*)"\s*,\s*"((?:[^"\\]|\\.)*)"\s*\]',
        block.group(1),
    )
    # a parse regression must fail loudly, never pass as [] == []
    assert len(web_rows) >= 10, "fillHelp parse found %d rows" % len(web_rows)
    assert tui.HELP_ROWS == web_rows


def test_help_rows_pin_the_pause_row_after_cancel():
    """The pause row's strings are pinned byte-for-byte for web parity,
    directly after the cancel row (both surfaces insert at that index)."""
    idx = tui.HELP_ROWS.index(("p", "Pause or resume selected job"))
    assert tui.HELP_ROWS[idx - 1] == ("x", "Cancel selected (running) job")


# ===================================================================
#  the living mark (the header wordmark's l)
# ===================================================================
def _mark_run(mark, seconds, dt=0.1, probe=None):
    """Advance in app-sized steps; a single ``step`` call clamps its
    elapsed time (a suspended laptop must not fast-forward physics)."""
    for _ in range(int(seconds / dt)):
        mark.step(dt)
        if probe is not None:
            probe(mark)


def test_mark_balances_the_letter_in_the_breeze():
    """Live daemon: the mark reads as the letter.  Ten minutes at the
    ambient 1 Hz cadence never tips the glyph, the cart stays in the
    l's cell, and the wind shivers the ink now and then."""
    mark = PendulumMark(seed=7, connected=True)
    inks = []
    for _ in range(600):
        mark.step(1.0)
        glyph, ink = mark.frame()
        assert glyph == "l"
        assert mark.mode == "balance"
        inks.append(ink)
    assert abs(mark.x) < 0.1
    assert inks.count("accent") >= 3  # the breeze is visible...
    assert inks.count(None) > 540  # ...and mostly resting


def test_mark_collapse_strives_then_rests():
    """Signal loss cuts the motor: the letter goes over, swings hard
    but is held short of the top (a dead daemon can never look
    balanced), then tires into a resting dangle that 1 Hz serves."""
    mark = PendulumMark(seed=5, connected=True)
    _mark_run(mark, 5)
    assert mark.set_connected(False)
    stats = {"glyphs": set(), "inks": set(), "stood": False,
             "apex": math.pi}

    def probe(m):
        glyph, ink = m.frame()
        stats["glyphs"].add(glyph)
        stats["inks"].add(ink)
        stats["stood"] = stats["stood"] or m.mode == "balance"
        if 8.0 < m.t < 31.0:  # the striving window, settled
            stats["apex"] = min(stats["apex"], abs(tui._mark_wrap(m.th)))

    _mark_run(mark, 120, probe=probe)
    assert stats["inks"] == {"fail"}
    assert "_" in stats["glyphs"]
    assert not stats["stood"]
    assert 0.4 < stats["apex"] < 1.2  # strives close, denied the top
    assert mark.quiescent()  # long-dead: resting
    assert mark.frame() == ("_", "fail")


def test_mark_swings_back_up_when_the_signal_returns():
    mark = PendulumMark(seed=3, connected=True)
    _mark_run(mark, 3)
    mark.set_connected(False)
    _mark_run(mark, 40)
    assert mark.quiescent()
    assert mark.frame() == ("_", "fail")
    assert mark.set_connected(True)
    caught_at = None
    saw_ok = False
    start = mark.t
    while mark.t - start < 30.0:
        mark.step(0.05)
        saw_ok = saw_ok or mark.frame()[1] == "ok"
        if caught_at is None and mark.mode == "balance":
            caught_at = mark.t - start
    assert caught_at is not None and caught_at < 20.0
    assert saw_ok  # the catch flash
    _mark_run(mark, 5)
    assert mark.mode == "balance"
    assert mark.frame()[0] == "l"  # the letter, home again


def test_mark_launch_ritual_from_cold():
    """A fresh mark is born hanging and signal-less; the first good
    poll is what stands it up, so every launch opens on a swing-up."""
    mark = PendulumMark(seed=3000)
    assert mark.frame() == ("_", "fail")
    _mark_run(mark, 1)
    mark.set_connected(True)
    start = mark.t
    while mark.t - start < 30.0 and mark.mode != "balance":
        mark.step(0.05)
    assert mark.mode == "balance"
    _mark_run(mark, 3)
    assert mark.frame()[0] == "l"


def test_mark_poke_staggers_and_a_mash_knocks_it_over():
    calm = PendulumMark(seed=1000, connected=True)
    _mark_run(calm, 3)
    calm.poke()
    _mark_run(calm, 6)
    assert calm.mode == "balance"  # one gust is only a stagger
    assert not calm.consume_knockover()
    assert calm.frame()[0] == "l"

    mashed = PendulumMark(seed=2000, connected=True)
    _mark_run(mashed, 3)
    knocked = False
    for _ in range(6):
        mashed.poke()
        mashed.step(0.25)
        knocked = knocked or mashed.consume_knockover()
    assert knocked  # escalation wins the battle...
    start = mashed.t
    while mashed.t - start < 60.0 and mashed.mode != "balance":
        mashed.step(0.05)
    assert mashed.mode == "balance"  # ...and loses the war


def test_mark_park_is_a_still_honest_pose():
    mark = PendulumMark(seed=1)
    mark.park(True)
    assert mark.frame() == ("l", None)
    assert mark.quiescent()
    mark.park(False)
    assert mark.frame() == ("_", "fail")


def test_mark_frames_are_plain_ascii():
    """--ascii swaps the status glyph tables; the mark needs no entry
    there because every frame it can draw is already ASCII."""
    mark = PendulumMark(seed=11, connected=True)
    seen = set()

    def probe(m):
        seen.add(m.frame()[0])

    _mark_run(mark, 4, probe=probe)
    mark.set_connected(False)
    _mark_run(mark, 45, probe=probe)
    mark.set_connected(True)
    _mark_run(mark, 20, probe=probe)
    assert seen == {"l", "/", "\\", "_"}
    assert all(len(g) == 1 and ord(g) < 128 for g in seen)


def test_prefs_carry_the_motion_toggle(tmp_path):
    path = str(tmp_path / "prefs.json")
    assert load_prefs(path)["motion"] is True
    save_prefs({**tui.PREF_DEFAULTS, "motion": False}, path)
    assert load_prefs(path)["motion"] is False


# ===================================================================
#  the app, headless against a fake daemon
# ===================================================================
class FakeDaemon:
    """A loopback daemon: the endpoints the TUI touches, scriptable.

    Every payload attribute defaults to the feature-off shape, so tests
    opt panels in by assigning the richer fixtures (see test_tui_tour
    for the full-fleet ones, whose shapes were verified against a live
    grand-tour daemon).
    """

    def __init__(self) -> None:
        self.jobs: list[dict[str, Any]] = []
        self.token: Optional[str] = None
        self.posts: list[str] = []
        self.post_bodies: list[Any] = []
        self.log_lines: dict[str, list[dict[str, str]]] = {}
        self.fail_logs_for: set = set()  # names whose SSE 500s
        self.cluster: dict[str, Any] = {"enabled": False, "peers": []}
        self.fleet: dict[str, Any] = {"enabled": False, "nodes": []}
        self.dags_list: list[dict[str, Any]] = []
        self.dag_runs: dict[str, list[dict[str, Any]]] = {}
        self.dag_docs: dict[str, dict[str, Any]] = {}  # runKey -> doc
        self.dag_xcom: dict[str, dict[str, Any]] = {}  # runKey -> body
        self.state: dict[str, Any] = {"enabled": False}
        self.state_documents: dict[str, list[Any]] = {}
        self.state_records: dict[str, list[Any]] = {}
        self.node: dict[str, Any] = {
            "node_name": "test-node",
            "resources": None,
        }
        self.node_history: dict[str, Any] = {
            "node_name": "test-node",
            "enabled": False,
            "interval": None,
            "points": [],
        }
        self.job_resources: dict[str, dict[str, Any]] = {}
        # GET /whoami for a token-less daemon, the feature-off shape
        self.whoami: dict[str, Any] = {
            "authenticated": False,
            "label": None,
            "scopes": ["approve", "control", "view"],
            "allScopes": True,
            "pairLinkBase": "https://relay.cronstable.com/pair",
            "sealableSuites": ["x25519"],
        }
        # the ID on every reply, which the pair panel's address check reads
        self.instance = "fake-daemon-instance"
        self.runner: Optional[web.AppRunner] = None
        self.url = ""

    async def start(self) -> None:
        app = web.Application(middlewares=[self._auth])
        app.on_response_prepare.append(self._stamp)
        app.router.add_get("/whoami", self._whoami)
        app.router.add_get("/version", self._version)
        app.router.add_get("/job-set-id", self._job_set_id)
        app.router.add_get("/jobs", self._jobs)
        app.router.add_get("/cluster", self._cluster)
        app.router.add_get("/fleet", self._fleet)
        app.router.add_get("/node", self._node)
        app.router.add_get("/node/history", self._node_history)
        app.router.add_get("/dags", self._dags)
        app.router.add_get("/dags/{name}/runs", self._dag_runs)
        app.router.add_get("/dags/{name}/runs/{rk}", self._dag_doc)
        app.router.add_get("/dags/{name}/runs/{rk}/xcom", self._dag_xcom)
        app.router.add_get(
            "/dags/{name}/runs/{rk}/tasks/{task}/logs", self._task_logs
        )
        app.router.add_post("/dags/{name}/trigger", self._dag_trigger)
        app.router.add_post("/dags/{name}/backfill", self._dag_backfill)
        app.router.add_post(
            "/dags/{name}/runs/{rk}/tasks/{task}/decision",
            self._dag_decision,
        )
        app.router.add_get("/state", self._state)
        app.router.add_get("/state/documents", self._state_documents)
        app.router.add_get("/state/records", self._state_records)
        app.router.add_get("/jobs/{name}/runs", self._runs)
        app.router.add_get("/jobs/{name}/resources", self._resources)
        app.router.add_get("/jobs/{name}/logs", self._logs)
        app.router.add_post("/jobs/{name}/{verb}", self._verb)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]  # noqa: SLF001
        self.url = "http://127.0.0.1:%d" % port

    async def stop(self) -> None:
        if self.runner is not None:
            await self.runner.cleanup()

    @web.middleware
    async def _auth(self, request, handler):
        if self.token is not None:
            got = request.headers.get("Authorization", "")
            if got != "Bearer %s" % self.token:
                return web.Response(
                    status=401,
                    headers={"WWW-Authenticate": 'Bearer realm="cronstable"'},
                )
        return await handler(request)

    async def _stamp(self, request, response):
        response.headers[pairlink.INSTANCE_HEADER] = self.instance

    async def _whoami(self, request):
        # the listener is the loopback one the fake binds; a test that
        # needs another gives ``whoami`` its own ``listeners``
        identity = {"instance": self.instance, "listeners": [self.url]}
        return web.json_response({**identity, **self.whoami})

    async def _version(self, request):
        return web.Response(text="9.9-test")

    async def _job_set_id(self, request):
        return web.Response(text="cafebabe12")

    async def _jobs(self, request):
        return web.json_response(self.jobs)

    async def _cluster(self, request):
        return web.json_response(self.cluster)

    async def _fleet(self, request):
        return web.json_response(self.fleet)

    async def _node(self, request):
        return web.json_response(self.node)

    async def _node_history(self, request):
        return web.json_response(self.node_history)

    async def _dags(self, request):
        return web.json_response(self.dags_list)

    async def _dag_runs(self, request):
        name = request.match_info["name"]
        if not any(d.get("name") == name for d in self.dags_list):
            return web.Response(status=404)
        return web.json_response(
            {"dag": name, "runs": self.dag_runs.get(name, [])}
        )

    async def _dag_doc(self, request):
        doc = self.dag_docs.get(request.match_info["rk"])
        if doc is None:
            return web.Response(status=404)
        return web.json_response(doc)

    async def _dag_xcom(self, request):
        return web.json_response(
            self.dag_xcom.get(request.match_info["rk"], {})
        )

    async def _task_logs(self, request):
        task = request.match_info["task"]
        resp = web.StreamResponse(
            headers={"Content-Type": "text/event-stream"}
        )
        await resp.prepare(request)
        frame = "event: line\ndata: %s\n\n" % json.dumps(
            {"stream": "stdout", "line": "task %s says hi" % task}
        )
        await resp.write(frame.encode("utf-8"))
        await resp.write(b"event: end\ndata: {}\n\n")
        return resp

    async def _dag_trigger(self, request):
        name = request.match_info["name"]
        self.posts.append("dag/%s/trigger" % name)
        return web.json_response({"dag": name, "runKey": "manual-new"})

    async def _dag_backfill(self, request):
        name = request.match_info["name"]
        self.posts.append("dag/%s/backfill" % name)
        self.post_bodies.append(await request.json())
        return web.json_response(
            {
                "ok": True,
                "created": 2,
                "existing": 0,
                "runKeys": ["2026-01-01T00:00:00_00:00", "2026-01-02T00:00:00_00:00"],
                "existingRunKeys": [],
            }
        )

    async def _dag_decision(self, request):
        self.posts.append(
            "dag/%s/%s/%s/decision"
            % (
                request.match_info["name"],
                request.match_info["rk"],
                request.match_info["task"],
            )
        )
        self.post_bodies.append(await request.json())
        return web.json_response({"ok": True})

    async def _state(self, request):
        return web.json_response(self.state)

    async def _state_documents(self, request):
        ns = request.query.get("ns", "")
        return web.json_response(
            {
                "namespace": ns,
                "documents": self.state_documents.get(ns, []),
            }
        )

    async def _state_records(self, request):
        stream = request.query.get("stream", "")
        return web.json_response(
            {"stream": stream, "records": self.state_records.get(stream, [])}
        )

    async def _resources(self, request):
        name = request.match_info["name"]
        payload = self.job_resources.get(name)
        if payload is None:
            return web.json_response(
                {
                    "name": name,
                    "monitored": False,
                    "interval": None,
                    "limits": None,
                    "live": [],
                    "runs": [],
                }
            )
        return web.json_response(payload)

    async def _runs(self, request):
        name = request.match_info["name"]
        job = next((j for j in self.jobs if j["name"] == name), None)
        if job is None:
            return web.Response(status=404)
        runs = [job["last_run"]] if job.get("last_run") else []
        stats = {
            "total": len(runs),
            "success": sum(1 for r in runs if r["outcome"] == "success"),
            "failure": sum(1 for r in runs if r["outcome"] == "failure"),
            "cancelled": 0,
            "unknown": 0,
            "success_rate": 1.0 if runs else None,
            "avg_duration": 1.0,
            "min_duration": 1.0,
            "max_duration": 1.0,
            "last_duration": 1.0,
        }
        return web.json_response({"name": name, "runs": runs, "stats": stats})

    async def _logs(self, request):
        name = request.match_info["name"]
        if name in self.fail_logs_for:
            return web.Response(status=500)
        resp = web.StreamResponse(
            headers={
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
            }
        )
        await resp.prepare(request)
        for line in self.log_lines.get(name, []):
            frame = "event: line\ndata: %s\n\n" % json.dumps(line)
            await resp.write(frame.encode("utf-8"))
        await resp.write(b"event: end\ndata: {}\n\n")
        return resp

    async def _verb(self, request):
        name = request.match_info["name"]
        verb = request.match_info["verb"]
        self.posts.append("%s/%s" % (name, verb))
        # mirror the daemon's semantics: 404 unknown job, 409 for a
        # disabled start or a cancel with nothing running
        job = next((j for j in self.jobs if j["name"] == name), None)
        if job is None:
            return web.Response(status=404)
        if verb == "start" and not job.get("enabled"):
            return web.Response(status=409)
        if verb == "cancel" and not job.get("running"):
            return web.Response(status=409)
        if verb == "pause":
            # the daemon's pause is an idempotent overwrite: re-pausing
            # a paused job answers 200 with the fresh record, never 409
            now = datetime.datetime.now(datetime.UTC)
            job["paused"] = {
                "since": now.isoformat(),
                "until": (now + datetime.timedelta(hours=1)).isoformat(),
                "note": "",
                "by": "tui",
                "channel": "api",
            }
            return web.json_response({"paused": job["paused"]})
        if verb == "resume":
            # resuming an unpaused job is a 200 no-op, not a 409
            job["paused"] = None
            return web.json_response({"paused": None})
        return web.Response(status=200)


async def _wait_for(predicate, timeout=5.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(interval)
    raise AssertionError("condition not met within %ss" % timeout)


class Harness:
    def __init__(self) -> None:
        self.daemon = FakeDaemon()
        self.term = HeadlessTerm(110, 32)
        self.keys = ScriptedKeys()
        self.app: Optional[TuiApp] = None
        self._task: Optional[asyncio.Task] = None

    async def start(self, tmp_path, token=None, **app_kwargs):
        await self.daemon.start()
        prefs = dict(tui.PREF_DEFAULTS)
        prefs["poll_ms"] = 200
        prefs["boot"] = False
        self.app = TuiApp(
            Api(self.daemon.url, token),
            self.term,
            self.keys,
            prefs,
            boot=False,
            prefs_file=str(tmp_path / "prefs.json"),
            **app_kwargs,
        )
        self._task = asyncio.get_running_loop().create_task(self.app.run())
        return self.app

    async def settle(self):
        """Wait for the next painted frame after pending work."""
        await asyncio.sleep(0.08)
        await _wait_for(lambda: bool(self.term.frames))

    async def stop(self):
        if self.app is not None and self._task is not None:
            self.app.quit = True
            self.keys.send("q")  # unblock the input loop
            try:
                await asyncio.wait_for(self._task, 5)
            except TimeoutError:
                self._task.cancel()
        await self.daemon.stop()


async def test_app_boots_and_paints_the_board(tmp_path):
    h = Harness()
    h.daemon.jobs = [
        _job("heartbeat", outcome="success"),
        _job(
            "north-beacon",
            outcome="failure",
            exit_code=69,
            fail_reason="exited with code 69",
        ),
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 2)
        await h.settle()
        screen = h.term.screen()
        assert "heartbeat" in screen
        assert "north-beacon" in screen
        assert "9.9-test" in screen  # version chip
        assert "2 jobs" in screen
        assert "JOB FAILING — north-beacon" in screen  # verdict bar
        assert "live" in screen  # connection dot
    finally:
        await h.stop()


async def test_the_wordmark_lives_in_the_header(tmp_path):
    """The header's l is the living mark: the app launches it hanging
    (the first good poll starts the swing-up, so early frames may read
    mid-recovery), it reads whole once balanced, and the ~ key lands
    a gust on it."""
    import re

    h = Harness()
    h.daemon.jobs = [_job("heartbeat", outcome="success")]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: app.connected)
        assert app.mark_sim.connected
        await h.settle()
        assert re.search(r"cronstab[l/\\_]e", h.term.screen())
        app.mark_sim.park(True)  # pin the pose: the word must read whole
        app.mark()
        await h.settle()
        assert "cronstable" in h.term.screen()
        h.keys.send("~")
        await _wait_for(lambda: app.mark_sim._poke_heat > 0)
    finally:
        await h.stop()


async def test_selection_run_and_cancel_keys(tmp_path):
    h = Harness()
    h.daemon.jobs = [
        _job("alpha", outcome="success"),
        _job("bravo", outcome="success"),
        _job("runner", running=True, scheduled_in=None),
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 3)
        # j moves; r runs the selected (eligible) job
        h.keys.send("j")
        await _wait_for(lambda: app.sel == 1)
        assert app.selected_job()["name"] == "bravo"
        h.keys.send("r")
        await _wait_for(lambda: "bravo/start" in h.daemon.posts)
        # x cancels only a running job
        h.keys.send("j")  # -> runner
        await _wait_for(lambda: app.sel == 2)
        h.keys.send("x")
        await _wait_for(lambda: "runner/cancel" in h.daemon.posts)
        # r on a running job is a no-op (web guard: enabled && !running)
        h.keys.send("r")
        await asyncio.sleep(0.1)
        assert "runner/start" not in h.daemon.posts
        # selection wraps at the bottom, like the web table
        h.keys.send("j")
        await _wait_for(lambda: app.sel == 0)
    finally:
        await h.stop()


async def test_selection_pause_and_resume_key(tmp_path):
    h = Harness()
    h.daemon.jobs = [
        _job("alpha", outcome="success"),
        _job("bravo", outcome="success", paused=True),
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 2)
        assert app.selected_job()["name"] == "alpha"
        # p pauses the selected (unpaused) job...
        h.keys.send("p")
        await _wait_for(lambda: "alpha/pause" in h.daemon.posts)
        # ...and once the forced re-poll delivers the record, the same
        # key resumes it
        await _wait_for(
            lambda: bool((app.by_name.get("alpha") or {}).get("paused"))
        )
        h.keys.send("p")
        await _wait_for(lambda: "alpha/resume" in h.daemon.posts)
        # a job that arrives already paused resumes on the first press
        h.keys.send("j")
        await _wait_for(lambda: app.sel == 1)
        assert app.selected_job()["name"] == "bravo"
        h.keys.send("p")
        await _wait_for(lambda: "bravo/resume" in h.daemon.posts)
    finally:
        await h.stop()


async def test_pause_key_is_inert_against_an_older_daemon(tmp_path):
    """A /jobs payload without the "paused" key (an older daemon) makes
    p a silent no-op instead of POSTing an endpoint that is not there."""
    h = Harness()
    legacy = _job("legacy", outcome="success")
    legacy.pop("paused")
    h.daemon.jobs = [legacy]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        h.keys.send("p")
        await asyncio.sleep(0.1)
        assert not any(p.startswith("legacy/") for p in h.daemon.posts)
    finally:
        await h.stop()


async def test_drawer_logs_and_esc_priority(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("tailme", outcome="success")]
    h.daemon.log_lines["tailme"] = [
        {"stream": "stdout", "line": "hello from the job"},
        {"stream": "stderr", "line": "\x1b[31ma red warning\x1b[0m"},
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        h.keys.send("enter")
        await _wait_for(lambda: app.is_open("drawer"))
        await _wait_for(
            lambda: app.log_tail is not None and len(app.log_tail.lines) >= 2
        )
        await h.settle()
        screen = h.term.screen()
        assert "hello from the job" in screen
        assert "a red warning" in screen
        assert "end of run output" in screen
        # tab cycles to the history tab
        h.keys.send("tab")
        await _wait_for(lambda: app.drawer_tab == "history")
        # esc closes the drawer (nothing else is open)
        h.keys.send("esc")
        await _wait_for(lambda: not app.is_open("drawer"))
        assert app.log_tail is None  # stream torn down
    finally:
        await h.stop()


async def test_filter_focus_and_typing(tmp_path):
    h = Harness()
    h.daemon.jobs = [
        _job("north-beacon"),
        _job("south-beacon"),
        _job("pulse-check"),
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 3)
        h.keys.send("/", "b", "e", "a", "c")
        await _wait_for(lambda: app.filter_text == "beac")
        assert [j["name"] for j in app.view] == [
            "north-beacon",
            "south-beacon",
        ]
        # while the field is focused, list keys type instead of acting
        h.keys.send("j")
        await _wait_for(lambda: app.filter_text == "beacj")
        h.keys.send("backspace")
        await _wait_for(lambda: app.filter_text == "beac")
        # enter commits + blurs; j moves the selection again
        h.keys.send("enter")
        await _wait_for(lambda: app.focus is None)
        h.keys.send("j")
        await _wait_for(lambda: app.sel == 1)
    finally:
        await h.stop()


async def test_palette_runs_a_job_action(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("deploy", outcome="success")]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        h.keys.send("ctrl+k")
        await _wait_for(lambda: app.is_open("palette"))
        for ch in "run: dep":
            h.keys.send(ch)
        await _wait_for(
            lambda: (
                app.palette_matches()
                and app.palette_matches()[0][1] == "Run: deploy"
            )
        )
        h.keys.send("enter")
        await _wait_for(lambda: "deploy/start" in h.daemon.posts)
        assert not app.is_open("palette")
    finally:
        await h.stop()


async def test_wallboard_and_stale_banner(tmp_path):
    h = Harness()
    h.daemon.jobs = [
        _job("tile-a", outcome="success"),
        _job("tile-b", outcome="failure"),
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 2)
        h.keys.send("w")
        await _wait_for(lambda: app.wallboard)
        await h.settle()
        screen = h.term.screen()
        assert "tile-a" in screen
        assert "tile-b" in screen
        assert "esc/w exit" in screen
        assert "NO SIGNAL" not in screen
        # age the data past the stale floor: the banner must appear.
        # Pause polling FIRST and let any in-flight cycle drain, so a
        # late poll cannot re-stamp fetched_mono under the assertion.
        app.prefs["poll_ms"] = 0
        await asyncio.sleep(0.35)
        app.fetched_mono -= 120
        app.mark()
        await h.settle()
        assert "NO SIGNAL" in h.term.screen()
        # w toggles back off even while the wallboard is up
        h.keys.send("w")
        await _wait_for(lambda: not app.wallboard)
    finally:
        await h.stop()


async def test_incident_timeline_overlay(tmp_path):
    h = Harness()
    h.daemon.jobs = [
        _job("bad-a", outcome="failure", exit_code=69, finished_ago=30),
        _job("ok-b", outcome="success", finished_ago=300),
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 2)
        h.keys.send("i")
        await _wait_for(lambda: app.is_open("timeline"))
        await h.settle()
        screen = h.term.screen()
        assert "incident timeline" in screen
        assert "bad-a" in screen
        assert "ok-b" in screen  # every job's most recent finish
        # f narrows to failures only
        h.keys.send("f")
        await _wait_for(lambda: app.timeline_fail_only)
        assert [e[0] for e in app.timeline_entries()] == ["bad-a"]
        h.keys.send("esc")
        await _wait_for(lambda: not app.is_open("timeline"))
    finally:
        await h.stop()


async def test_token_modal_on_401(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("secret-job")]
    h.daemon.token = "s3cr3t"
    try:
        app = await h.start(tmp_path)  # no token -> 401s
        await _wait_for(lambda: app.is_open("token"))
        await h.settle()
        assert "access token" in h.term.screen()
        for ch in "s3cr3t":
            h.keys.send(ch)
        h.keys.send("enter")
        await _wait_for(lambda: not app.is_open("token"))
        await _wait_for(lambda: len(app.jobs) == 1, timeout=8)
        assert app.connected
    finally:
        await h.stop()


async def test_token_modal_on_401_over_the_wallboard(tmp_path):
    """``cronstable tui --tv`` against a daemon that wants a token."""
    h = Harness()
    h.daemon.jobs = [_job("secret-tile", outcome="success")]
    h.daemon.token = "s3cr3t"
    try:
        app = await h.start(tmp_path, start_wallboard=True)  # no token
        await _wait_for(lambda: app.is_open("token"))
        # the prompt is drawn over the board
        await _wait_for(lambda: "access token" in h.term.screen())
        assert "esc/w exit" in h.term.screen()
        # the keys reach the prompt, and Enter saves them as the token
        for ch in "s3cr3t":
            h.keys.send(ch)
        h.keys.send("enter")
        await _wait_for(lambda: app.api.token == "s3cr3t")
        # the board fills in with its tiles, with no key to return to it
        await _wait_for(lambda: len(app.jobs) == 1, timeout=8)
        await _wait_for(lambda: "secret-tile" in h.term.screen())
        assert app.wallboard and "esc/w exit" in h.term.screen()
    finally:
        await h.stop()


async def test_theme_cycling_persists(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("a")]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        assert app.theme.hue == "standard"
        h.keys.send("t")
        await _wait_for(lambda: app.theme.hue == "carolina")
        h.keys.send("T")
        await _wait_for(lambda: app.theme.light)
        saved = load_prefs(str(tmp_path / "prefs.json"))
        assert saved["theme"] == "carolina"
        assert saved["light"] is True
    finally:
        await h.stop()


async def test_help_overlay_lists_every_key(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("a")]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        h.keys.send("?")
        await _wait_for(lambda: app.is_open("help"))
        await h.settle()
        screen = h.term.screen()
        assert "Command palette" in screen
        assert "Wallboard (TV) mode" in screen
        assert "terminal extras" in screen
        h.keys.send("?")
        await _wait_for(lambda: not app.is_open("help"))
    finally:
        await h.stop()


async def test_quit_key_ends_the_app(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("a")]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        h.keys.send("q")
        await asyncio.wait_for(h._task, 5)  # noqa: SLF001
        assert app.quit
    finally:
        await h.stop()


@pytest.mark.parametrize("shutdown", ["quit", "cancel", "crash"])
@pytest.mark.parametrize(
    "work", ["startup", "poll", "action", "drawer", "dag", "tail"]
)
async def test_app_shutdown_waits_for_background_work(
    tmp_path, monkeypatch, shutdown, work
):
    app = _bare_app(tmp_path)
    started = asyncio.Event()
    finished = asyncio.Event()
    closed_after_work = []
    owned_tasks = set()

    async def background_work():
        owned_tasks.add(asyncio.current_task())
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            finished.set()

    async def idle():
        owned_tasks.add(asyncio.current_task())
        await asyncio.Event().wait()

    async def close_api():
        closed_after_work.append(finished.is_set())

    async def tail_work(self):
        await background_work()

    async def fail_on_key(key):
        raise RuntimeError("input failed")

    monkeypatch.setattr(
        app, "_startup", background_work if work == "startup" else idle
    )
    monkeypatch.setattr(
        app, "_poll_loop", background_work if work == "poll" else idle
    )
    monkeypatch.setattr(app, "_load_drawer_runs", idle)
    monkeypatch.setattr(app.api, "close", close_api)
    monkeypatch.setattr(tui.LogTail, "_run", tail_work)
    run = asyncio.create_task(app.run())
    try:
        if work == "action":
            app._spawn(background_work())
        elif work == "drawer":
            app.open_drawer("job")
        elif work == "dag":
            app.dag_name = "dag"
            app.dag_run_key = "run"
            app._open_dag_task_logs("task")
        elif work == "tail":
            app.by_name = {"job": _job("job")}
            app.add_tail("job")
        await asyncio.wait_for(started.wait(), 5)
        if shutdown == "quit":
            app.keys.send("ctrl+c")
            await asyncio.wait_for(run, 5)
        elif shutdown == "cancel":
            run.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(run, 5)
        else:
            monkeypatch.setattr(app, "handle_key", fail_on_key)
            app.keys.send("x")
            with pytest.raises(RuntimeError, match="input failed"):
                await asyncio.wait_for(run, 5)
        assert closed_after_work == [True]
        assert all(task.done() for task in owned_tasks)
    finally:
        tasks = [run, *app._tasks, *owned_tasks]
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_manual_refresh_works_while_paused(tmp_path):
    """--poll 0 is a first-class mode: g (and every post-action
    refresh) must still fetch exactly once per press."""
    h = Harness()
    h.daemon.jobs = [_job("alpha")]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        app.prefs["poll_ms"] = 0
        await asyncio.sleep(0.05)  # let the poll loop park itself
        h.daemon.jobs = [_job("alpha"), _job("bravo")]
        h.keys.send("g")
        await _wait_for(lambda: len(app.jobs) == 2)
    finally:
        await h.stop()


async def test_wallboard_keeps_the_palette_closed(tmp_path):
    """Ctrl-K on the TV board must stay inert: the board is a display,
    so the palette and its job actions stay out of reach until the
    operator leaves it."""
    h = Harness()
    h.daemon.jobs = [_job("alpha", outcome="success")]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        h.keys.send("w")
        await _wait_for(lambda: app.wallboard)
        h.keys.send("ctrl+k")
        await asyncio.sleep(0.1)
        assert not app.is_open("palette")
        h.keys.send("w")  # and w still leaves the board
        await _wait_for(lambda: not app.wallboard)
    finally:
        await h.stop()


async def test_log_search_cycles_and_esc_blurs_first(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("tailme", outcome="success")]
    h.daemon.log_lines["tailme"] = [
        {"stream": "stdout", "line": "alpha error"},
        {"stream": "stdout", "line": "quiet middle"},
        {"stream": "stdout", "line": "beta error"},
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        h.keys.send("enter")
        await _wait_for(
            lambda: app.log_tail is not None and len(app.log_tail.lines) >= 3
        )
        for ch in "/error":
            h.keys.send(ch)
        await _wait_for(lambda: app.inputs["logsearch"] == "error")
        # Enter releases the input and lands on the FIRST match
        h.keys.send("enter")
        await _wait_for(lambda: app.focus is None)
        assert app.log_matches == [0, 2]
        assert app.log_match_idx == 0
        # n / N cycle with wrap-around instead of pinning
        h.keys.send("n")
        await _wait_for(lambda: app.log_match_idx == 1)
        h.keys.send("n")
        await _wait_for(lambda: app.log_match_idx == 0)
        h.keys.send("N")
        await _wait_for(lambda: app.log_match_idx == 1)
        # Esc while typing blurs the search; the drawer survives
        h.keys.send("/")
        await _wait_for(lambda: app.focus == "logsearch")
        h.keys.send("esc")
        await _wait_for(lambda: app.focus is None)
        assert app.is_open("drawer")
        h.keys.send("esc")
        await _wait_for(lambda: not app.is_open("drawer"))
    finally:
        await h.stop()


async def test_log_tail_does_not_duplicate_a_finished_run(
    tmp_path, monkeypatch
):
    """The daemon replays a finished run's whole buffer on every SSE
    re-attach; the tail must show that run once, not once per 5s."""
    monkeypatch.setattr(tui, "TAIL_RETRY_MS", 20)
    h = Harness()
    h.daemon.jobs = [_job("tailme", outcome="success")]
    h.daemon.log_lines["tailme"] = [
        {"stream": "stdout", "line": "one"},
        {"stream": "stdout", "line": "two"},
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 1)
        h.keys.send("enter")
        await _wait_for(
            lambda: app.log_tail is not None and len(app.log_tail.lines) >= 3
        )
        # sit through several re-attach cycles of the finished run
        await asyncio.sleep(0.5)
        texts = [line for _, line, _ in app.log_tail.lines]
        assert texts == ["one", "two", "end of run output"]
    finally:
        await h.stop()


async def test_log_tail_shows_a_run_once_after_a_cut_stream(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(tui, "TAIL_RETRY_MS", 20)
    app = _bare_app(tmp_path)
    attempts = []

    async def stream(path):
        # an edit of web: ends the first stream without an end event
        attempts.append(path)
        yield "line", {"stream": "stdout", "line": "one"}
        if len(attempts) > 1:
            yield "line", {"stream": "stdout", "line": "two"}
            yield "end", {}

    app.api.stream = stream
    tail = tui.LogTail(app.api, "/jobs/x/logs", "x", app.mark)
    tail.start()
    await _wait_for(lambda: tail.ended == "")
    tail.stop()
    texts = [line for _, line, _ in tail.lines]
    assert texts == ["one", "two", "end of run output"]


async def test_race_skip_lets_the_skip_key_win():
    loop = asyncio.get_running_loop()

    async def slow():
        await asyncio.sleep(5)
        return "late"

    skip = loop.create_task(asyncio.sleep(0.01))
    assert await tui._race_skip(slow(), skip, "skipped") == "skipped"
    # a finished probe wins while the skip key is still pending
    pending = loop.create_task(asyncio.sleep(5))

    async def fast():
        return "value"

    assert await tui._race_skip(fast(), pending, "skipped") == "value"
    pending.cancel()


async def test_cancelling_boot_waits_for_the_probe():
    started = asyncio.Event()
    finished = asyncio.Event()

    async def probe():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            finished.set()

    skip = asyncio.create_task(asyncio.Event().wait())
    boot = asyncio.create_task(tui._race_skip(probe(), skip, None))
    try:
        await asyncio.wait_for(started.wait(), 5)
        boot.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(boot, 5)
        assert finished.is_set()
    finally:
        skip.cancel()
        boot.cancel()
        await asyncio.gather(skip, boot, return_exceptions=True)


def test_dispatch_refuses_without_a_tty(monkeypatch):
    class NotATty:
        def isatty(self):
            return False

    monkeypatch.setattr("sys.stdin", NotATty())
    monkeypatch.setattr("sys.stdout", NotATty())

    class Args:
        url = tui.DEFAULT_URL
        token = None
        token_env = _cliargs.WEB_ENV_TOKEN

    assert tui.dispatch(Args()) == 2


async def test_schedule_pressure_overlay(tmp_path):
    h = Harness()
    h.daemon.jobs = [
        _job("herd-a", schedule="0 * * * *", outcome="success"),
        _job("herd-b", schedule="0 * * * *", outcome="success"),
        _job("spread", schedule="H * * * *", outcome="success"),
    ]
    # the daemon resolves H before serving /jobs; emulate that field
    h.daemon.jobs[2]["schedule_resolved"] = "58 * * * *"
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 3)
        app._toggle("press")
        await _wait_for(lambda: app.pressure is not None)
        await h.settle()
        screen = h.term.screen()
        assert "schedule load" in screen
        assert "duplicate schedules" in screen
        assert "0 * * * *" in screen          # the herd's group
        assert "suggest" in screen
        assert "busiest :00" in screen
        # the H job counted via its resolved schedule: 2 herd + 1 spread
        assert "3 schedules" in screen
        # esc closes the overlay again
        h.keys.send("esc")
        await h.settle()
        assert not app.is_open("press")
    finally:
        await h.stop()


async def test_week_calendar_overlay(tmp_path):
    # the TUI sibling of the web week calendar: business-day fires make
    # the agenda, a minutely job summarizes into the background hum
    h = Harness()
    h.daemon.jobs = [
        _job("monthly-close", schedule="30 1 LW * *", outcome="success"),
        _job("daily-report", schedule="0 6 * * *", outcome="success"),
        _job("heartbeat", schedule="* * * * *", outcome="success"),
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 3)
        app._toggle("week")
        await _wait_for(lambda: app.week is not None)
        await h.settle()
        screen = h.term.screen()
        assert "week calendar (UTC)" in screen
        assert "upcoming runs" in screen
        assert "daily-report" in screen
        # the minutely job is hum, not agenda: named once, in the strip
        assert "background hum" in screen
        assert "heartbeat" in screen
        data = app.week
        agenda_names = {name for _when, name in data["items"]}
        assert "daily-report" in agenda_names
        assert "heartbeat" not in agenda_names
        assert any(name == "heartbeat" for name, _n, _c in data["frequent"])
        # the LW job's fire (if this 7-day window holds one) matches the
        # engine's own answer exactly
        from cronstable.cronexpr import CronTab
        import datetime as _dt

        start = data["start"]
        probe = start - _dt.timedelta(seconds=1)
        expected = [
            when
            for when in __import__("itertools").islice(
                CronTab("30 1 LW * *").occurrences(probe), 3
            )
            if when < start + _dt.timedelta(days=7)
        ]
        got = [when for when, name in data["items"] if name == "monthly-close"]
        assert got == expected
        h.keys.send("esc")
        await h.settle()
        assert not app.is_open("week")
    finally:
        await h.stop()


# ===================================================================
#  paint-path performance plumbing: the ANSI memo + scan gating
# ===================================================================
def _bare_app(tmp_path, **app_kwargs) -> TuiApp:
    """An app instance with no daemon and no run loop, for driving the
    pure render helpers directly."""
    prefs = dict(tui.PREF_DEFAULTS)
    return TuiApp(
        Api("http://127.0.0.1:1", None),
        HeadlessTerm(110, 32),
        ScriptedKeys(),
        prefs,
        boot=False,
        prefs_file=str(tmp_path / "prefs.json"),
        **app_kwargs,
    )


def _stub_tail(app: TuiApp, lines) -> "tui.LogTail":
    tail = tui.LogTail(app.api, "/jobs/x/logs", "x", app.mark)
    tail.lines = list(lines)
    return tail


async def test_ansi_memo_repaint_is_identical_and_regex_free(
    tmp_path, monkeypatch
):
    """A repaint of an unchanged buffer must render the same rows from
    the memo without re-running rewrite_sgr on any line."""
    app = _bare_app(tmp_path)
    paint = tui.Painter(app.theme)
    lines = [("stdout", "plain %03d" % i, 100.0 + i) for i in range(30)]
    lines.append(("stderr", "\x1b[31mred alert\x1b[0m", 200.0))
    app.log_tail = _stub_tail(app, lines)
    calls: list[str] = []
    real = tui.rewrite_sgr
    monkeypatch.setattr(
        tui,
        "rewrite_sgr",
        lambda line, theme: calls.append(line) or real(line, theme),
    )
    first = app._drawer_logs(paint, 100, 20)
    warm = len(calls)
    assert warm > 0
    assert "red alert" in strip_ansi("\n".join(first))
    second = app._drawer_logs(paint, 100, 20)
    assert second == first
    assert len(calls) == warm  # every visible line was a cache hit
    # the memo hands back the same entry object on a hit
    assert app._ansi_line("plain 005") is app._ansi_line("plain 005")
    # a theme change invalidates the memo: entries carry theme ink
    app.prefs["light"] = not app.prefs["light"]
    app._retheme()
    assert app._ansi_cache == {}
    app._drawer_logs(tui.Painter(app.theme), 100, 20)
    assert len(calls) > warm


async def test_ansi_memo_is_bounded(tmp_path):
    app = _bare_app(tmp_path)
    app.ANSI_CACHE_MAX = 8
    for i in range(50):
        app._ansi_line("line %d" % i)
        assert len(app._ansi_cache) <= 8
    # still serves correct transforms after a clear-and-refill
    assert app._ansi_line("\x1b[31mx\x1b[0m")[1] == "x"


async def test_drawer_log_slice_matches_the_full_walk(tmp_path):
    """The unwrapped drawer clamps its scroll window from counts and
    transforms only the visible slice.  With every line narrower than
    the pane, the wrap path (which still walks and renders the whole
    buffer) must paint the identical rows at every scroll position."""
    app = _bare_app(tmp_path)
    paint = tui.Painter(app.theme)
    lines = [
        ("stderr" if i % 7 == 0 else "stdout", "row %03d" % i, 50.0 + i)
        for i in range(40)
    ]
    lines.insert(20, ("meta", "end of run output", 70.5))
    tail = _stub_tail(app, lines)
    tail.error = "stream lost"
    app.log_tail = tail
    app.inputs["logsearch"] = "row 03"
    for scroll in (0, 3, 17, 999):
        app.wrap = False
        app.log_scroll = scroll
        sliced = app._drawer_logs(paint, 90, 12)
        app.wrap = True
        app.log_scroll = scroll
        walked = app._drawer_logs(paint, 90, 12)
        assert sliced == walked


async def test_log_search_recompute_skips_unchanged_inputs(tmp_path):
    app = _bare_app(tmp_path)
    app.log_tail = _stub_tail(
        app,
        [
            ("stdout", "alpha error", 1.0),
            ("stdout", "quiet", 2.0),
            ("stdout", "beta error", 3.0),
        ],
    )
    app.inputs["logsearch"] = "error"
    app._log_search_recompute(reset=True)
    assert app.log_matches == [0, 2]
    # unchanged needle + buffer: the per-paint call must not rescan
    app.log_matches = [999]
    app._log_search_recompute()
    assert app.log_matches == [999]
    # reset (the needle-edit path) always forces the rescan
    app._log_search_recompute(reset=True)
    assert app.log_matches == [0, 2]
    # an append at a constant line count (the MAX_LINES trim case)
    # still re-arms the scan
    tail = app.log_tail
    tail.lines.append(("stdout", "gamma error", 4.0))
    del tail.lines[0]
    app._log_search_recompute()
    assert app.log_matches == [1, 2]
    # n/N navigation state survives further appends: the cursor stays
    # on the same match while the list grows
    app.log_match_idx = 1  # on "gamma error" (buffer index 2)
    tail.lines.append(("stderr", "delta error", 5.0))
    app._log_search_recompute()
    assert app.log_matches == [1, 2, 3]
    assert app.log_match_idx == 1


async def test_render_tail_window_matches_the_full_merge(tmp_path):
    """The console merges only the last (visible + scroll) entries of
    each tail; the painted window must equal a naive sort of all lines
    from all tails, including timestamp ties across tails."""
    app = _bare_app(tmp_path)
    specs = (
        ("aa", 0.0, 3.0, 40),
        ("bb", 1.0, 3.0, 25),
        ("cc", 0.0, 3.0, 40),  # ties with aa on every stamp
        ("dd", 2.0, 100.0, 2),  # short tail, one ancient entry
    )
    for name, base, step, count in specs:
        tail = tui.LogTail(app.api, "/jobs/%s/logs" % name, name, app.mark)
        tail.lines = [
            ("stdout", "%s line %03d" % (name, i), base + i * step)
            for i in range(count)
        ]
        app.tails.append(tail)
    paint = tui.Painter(app.theme)

    def naive(scroll: int, lines: int) -> list[str]:
        merged = []
        for idx, tail in enumerate(app.tails):
            for _stream, line, when in tail.lines:
                merged.append((when, idx, line))
        merged.sort(key=lambda item: item[0])
        available = max(3, lines - 10)
        scroll = min(scroll, max(0, len(merged) - available))
        end = len(merged) - scroll
        return [line for _, _, line in merged[max(0, end - available) : end]]

    for scroll in (0, 5, 37, 10_000):
        app.panel_scroll = scroll
        body = [strip_ansi(row) for row in app.render_tail(paint, 110, 24)]
        expect = naive(scroll, 24)
        joined = "\n".join(body)
        # every expected line appears, in order, and nothing else does
        pos = -1
        for line in expect:
            pos = joined.index(line, pos + 1)
        assert sum(" line " in row for row in body) == len(expect)


async def test_dag_logs_tab_transforms_only_the_visible_slice(tmp_path):
    app = _bare_app(tmp_path)
    lines = [("stdout", "row %02d" % i, float(i)) for i in range(20)]
    lines.append(("meta", "done", 20.0))
    tail = tui.LogTail(app.api, "/dag/t/logs", "task", app.mark)
    tail.lines = lines
    app.dag_task_tail = tail
    paint = tui.Painter(app.theme)
    app.panel_scroll = 0
    rows = [strip_ansi(r) for r in app._dag_logs_tab(paint, 80, 6)]
    assert rows == [
        " task: task",
        " ▏row 16",
        " ▏row 17",
        " ▏row 18",
        " ▏row 19",
        "  ── end of log ──",
    ]
    app.panel_scroll = 3
    rows = [strip_ansi(r) for r in app._dag_logs_tab(paint, 80, 6)]
    assert rows[1:] == [" ▏row %d" % n for n in (13, 14, 15, 16, 17)]
    # the error suffix rides at the very end of the scrollback
    tail.error = "boom"
    app.panel_scroll = 0
    rows = [strip_ansi(r) for r in app._dag_logs_tab(paint, 80, 6)]
    assert rows[-1] == "  ⚠ boom"
    assert rows[-2] == "  ── end of log ──"
    # over-scroll clamps to the oldest rows
    app.panel_scroll = 999
    rows = [strip_ansi(r) for r in app._dag_logs_tab(paint, 80, 6)]
    assert rows[1:] == [" ▏row %02d" % n for n in range(5)]


# ===================================================================
#  pause / SLA surfaces: table layout, drawer text, web parity
# ===================================================================
def test_pause_and_overdue_widths_never_cost_the_command_column(tmp_path):
    """The OVERDUE badge and the "til HH:MM" pause cell are fleet-wide
    column widths driven by a single job's transient state. They are
    bonuses paid out of leftover slack: at a narrow terminal one paused
    job must not shed the whole command column for the other 39."""
    app = _bare_app(tmp_path)
    app.jobs = [_job("job-%02d" % i, outcome="success") for i in range(40)]
    app._refresh_job_aggregates()
    plain = app._columns(80)
    assert "cmd" in [c for c, _ in plain]
    app.jobs[3]["paused"] = _job("x", paused=True)["paused"]
    app.jobs[4].update(_job("y", late=True))
    app._refresh_job_aggregates()
    mixed = app._columns(80)
    assert [c for c, _ in mixed] == [c for c, _ in plain]
    assert dict(mixed)["cmd"] >= 20
    # with room to spare the bonuses are actually paid out
    wide = dict(app._columns(160))
    assert wide["status"] == 19 and wide["next"] == 12
    assert dict(_bare_app(tmp_path)._columns(160))["status"] == 11


def test_drawer_pause_note_cannot_smuggle_control_chars(tmp_path):
    """``note``/``by`` are operator free text that the daemon stores and
    serves verbatim; a bare CR in the drawer line would yank the cursor
    back to column 1 and let the note overwrite cronstable's own row."""
    job = _job(
        "nightly",
        paused={
            "since": "2026-07-20T00:00:00+00:00",
            "until": "2026-07-20T01:00:00+00:00",
            "note": "ok\rPAUSED BY SECURITY\b\b",
            "by": "alice\nbob\x1b[31m",
        },
    )
    app = _bare_app(tmp_path)
    app.jobs = [job]
    app.by_name = {"nightly": job}
    app.drawer_job = "nightly"
    blob = "".join(app.render_drawer_panel(tui.Painter(app.theme), 60, 24))
    for ch in ("\r", "\n", "\b"):
        assert ch not in blob, repr(blob)
    plain = strip_ansi(blob)
    assert "ok PAUSED BY SECURITY" in plain
    assert "by alice bob" in plain


def _web_page():
    """The shipped dashboard's source. ``docs/demo/index.html`` needs no
    separate pass: test_web_demo_mirror pins it to this file byte for
    byte outside its fake-backend block."""
    import pathlib

    page = pathlib.Path(tui.__file__).parent / "web" / "index.html"
    return str(page), page.read_text(encoding="utf-8")


def test_web_outcome_mapping_has_exactly_one_home():
    """A run outcome maps to its state class in ``outcomeCls`` and nowhere
    else. Hand-rolled copies drift: two of them missed the ``skipped`` arm
    and painted a pause-held fire as a green OK."""
    import re

    path, html = _web_page()
    mapper = re.search(r"const outcomeCls = \(o\) =>(.*)", html)
    assert mapper, path
    arms = set(re.findall(r'o === "(\w+)"', mapper.group(1)))
    assert arms == {"failure", "cancelled", "unknown", "skipped"}, path
    # any OTHER expression enumerating outcomes is a divergent copy
    for num, line in enumerate(html.split("\n"), 1):
        if "outcomeCls" in line:
            continue
        hits = len(re.findall(r'outcome === "\w+"', line))
        where = "%s:%d" % (path, num)
        assert hits < 2, "%s outcome ladder outside outcomeCls" % where


def test_web_styles_every_class_outcome_cls_can_return():
    """Each consumer of ``outcomeCls`` needs a colour rule per class, or
    a state renders in the default ink and reads as an ordinary one."""
    path, html = _web_page()
    for cls in ("ok", "fail", "cancelled", "unknown", "skipped"):
        assert "#fleetPanel .cell.%s {" % cls in html, (path, cls)
        assert ".tlrow.%s .tlg {" % cls in html, (path, cls)


def test_tui_outcome_mapping_has_exactly_one_home():
    """The terminal dashboard's twin of the web guard above. Five panels
    each carried their own copy of the outcome ladder and every one of
    them had dropped the ``skipped`` arm, so a slot a pause held back
    painted in the green a real success earns. One mapper, no copies."""
    import pathlib
    import re

    path = pathlib.Path(tui.__file__)
    source = path.read_text(encoding="utf-8")
    assert set(tui.OUTCOME_KEY) == {
        "failure",
        "cancelled",
        "unknown",
        "skipped",
    }
    # every key the mapper can return needs a colour, or a state paints
    # in the default ink and reads as an ordinary one
    for key in set(tui.OUTCOME_KEY.values()) | {"ok"}:
        assert key in tui.OUTCOME_COLOR, key
        assert key in tui.GLYPH, key
        assert key in tui.GLYPH_ASCII, key
    # ``health`` maps an outcome onto a ROW status (its own labels, and
    # the web's health() likewise); every other enumeration of outcomes
    # is a divergent copy of outcome_key
    lines = source.split("\n")
    start = next(
        i for i, ln in enumerate(lines) if ln.startswith("def health")
    )
    end = next(
        i for i, ln in enumerate(lines[start + 1 :], start + 1) if ln == ""
    )
    for num, line in enumerate(lines, 1):
        if start < num <= end + 1:
            continue
        where = "%s:%d" % (path, num)
        assert '.get(outcome, "ok")' not in line, (
            "%s outcome ladder outside outcome_key" % where
        )
        hits = len(re.findall(r'outcome == "\w+"', line))
        assert hits < 2, "%s outcome ladder outside outcome_key" % where


def test_health_colors_cover_the_health_vocabulary():
    """HEALTH_COLOR replaced three identical inline dicts (jobs table,
    wallboard tiles, drawer header), the OUTCOME_KEY history repeating
    itself. Pin the shared map to health()'s real return vocabulary and
    to inks every palette carries, and fence the inline copies out."""
    import inspect
    import re

    # every ("key", "Label") return in health() has a colour, and nothing
    # in the map is dead vocabulary health() can never produce
    returns = set(
        re.findall(r'return \("(\w+)",', inspect.getsource(tui.health))
    )
    assert returns == set(tui.HEALTH_COLOR)
    for ink in set(tui.HEALTH_COLOR.values()):
        for hue, palette in tui._P.items():
            assert ink in palette, (hue, ink)
    # no panel regrows its own copy of the map
    with open(tui.__file__, encoding="utf-8") as fobj:
        source = fobj.read()
    assert source.count('"disabled": "off"') == 1


def test_heat_rank_covers_the_outcome_key_vocabulary():
    """HEAT_RANK was the one outcome map with no parity guard, and the
    heatmap reads it with a bare subscript once per run per row per frame.
    Grow ``outcome_key`` an arm, miss this map, and only the clamp in
    ``_heat_runs`` stands between that and a ``KeyError`` every repaint,
    which is the whole dashboard gone rather than one cell in the wrong
    shade. Pin the ladder to the vocabulary its producer can emit, so the
    drift lands on this test instead."""
    vocabulary = set(tui.OUTCOME_KEY.values()) | {"ok"}
    assert set(tui.HEAT_RANK) == vocabulary
    # the two orderings the ladder exists for: an hour that only ever held
    # slots back for a pause must not shade like a success, and a failure
    # outranks everything else in its bucket
    assert tui.HEAT_RANK["skipped"] < tui.HEAT_RANK["ok"]
    assert tui.HEAT_RANK["fail"] == max(tui.HEAT_RANK.values())
    # ties would make the worst outcome in a bucket depend on run order
    assert len(set(tui.HEAT_RANK.values())) == len(tui.HEAT_RANK)
    # the winning key goes straight into OUTCOME_COLOR, so the two maps
    # have to speak the same vocabulary or the crash just moves one line
    assert set(tui.HEAT_RANK) == set(tui.OUTCOME_COLOR)


def test_dag_state_colors_cover_dag_vocabulary_and_match_web():
    """DAG_STATE_COLOR is the explicit port of the web's ``dstVar``. The
    old spelling-guess ladder handled six strings the engine never emits
    while ``upstream_failed`` (a failure state, fail-red on the web)
    painted neutral "dim"; this pins the map to dag.py's real vocabulary
    and to the web's own map, so neither side can drift alone again."""
    import re

    from cronstable import dag

    states = set(dag.TERMINAL_STATES) | {
        dag.PENDING,
        dag.RUNNING,
        dag.UP_FOR_RETRY,
        dag.EXPANDED,
    }
    for state in states:
        assert state in tui.DAG_STATE_COLOR, state
    # the drifted trio that motivated the map
    assert tui.DAG_STATE_COLOR[dag.UPSTREAM_FAILED] == "fail"
    assert tui.DAG_STATE_COLOR[dag.UP_FOR_RETRY] == "pending"
    assert tui.DAG_STATE_COLOR[dag.SKIPPED] == "off"
    # the run-level extra the TUI paints as queued work
    assert tui.DAG_STATE_COLOR["scheduled"] == "pending"
    # every ink the map can return exists in every palette, or a state
    # renders in the default ink and reads as an ordinary one
    for hue, palette in tui._P.items():
        for ink in set(tui.DAG_STATE_COLOR.values()):
            assert ink in palette, (hue, ink)
    # web parity: read dstVar's own map and translate its CSS var names to
    # the TUI's ink names (the web's --unknown and fg-faint have no TUI
    # palette twin; "dim" stands in for both)
    path, html = _web_page()
    mapper = re.search(
        r"function dstVar\(s\) \{\s*return \(\{(.*?)\}\)", html, re.S
    )
    assert mapper, path
    web_map = dict(re.findall(r'(\w+): "([\w-]+)"', mapper.group(1)))
    assert set(web_map) >= states, path
    web2tui = {
        "ok": "ok",
        "fail": "fail",
        "run": "run",
        "pending": "pending",
        "disabled": "off",
        "fg-faint": "dim",
        "unknown": "dim",
    }
    for state, web_var in web_map.items():
        assert tui.DAG_STATE_COLOR[state] == web2tui[web_var], state
    # ...and the TUI-only pseudo-states. The tabs substitute their own
    # strings for rows the engine has no state for (an approval gate
    # parked on a decision), and those never appear in dag.py or on the
    # web page, so the two checks above cannot see them: a missing key
    # falls through to "dim" and the row reads inert. Derived from the
    # source rather than listed, so the next one cannot be forgotten.
    import inspect

    assigned = set()
    for method in (
        tui.AppDrawers._dag_tasks_tab,
        tui.AppDrawers._dag_runs_tab,
    ):
        assigned |= set(
            re.findall(r'\bstate = "([a-z_]+)"', inspect.getsource(method))
        )
    assert "awaiting" in assigned, (
        "the approval-gate pseudo-state is gone; drop it from the map too"
    )
    for state in assigned:
        assert state in tui.DAG_STATE_COLOR, (
            "the dag tabs paint {!r}, which the map does not know, so it "
            "renders in the neutral fallback ink".format(state)
        )


def test_tui_paints_a_pause_held_slot_as_skipped_not_ok():
    """#28 residual: the web fix routed both of its outcome ladders
    through ``outcomeCls``, but the TUI's five copies were untouched, so
    a paused job's held slots still painted success-green in the
    terminal. Every panel that paints a run is checked here."""
    assert tui.outcome_key("skipped") == "skipped"
    assert tui.outcome_color("skipped") != tui.outcome_color("success")

    # 1. sparkline (job rows and wallboard tiles)
    cells = spark_cells(
        [
            {"outcome": "success", "duration": 1.0},
            {"outcome": "skipped", "duration": 1.0},
        ]
    )
    assert cells[0][1] == "ok"
    assert cells[1][1] != "ok"


async def test_tui_panels_paint_a_pause_held_slot_as_skipped(tmp_path):
    """The rendering half of the check above: timeline, fleet matrix,
    heatmap and the drawer's run history must not emit the theme's ok
    ink for a ``skipped`` row."""
    app = _bare_app(tmp_path)
    paint = tui.Painter(app.theme)
    ok_ink = app.theme.fg("ok")
    when = "2020-01-01T10:00:00+00:00"

    def ok_spans(rows: list[str], needle: str) -> list[str]:
        return [r for r in rows if needle in strip_ansi(r) and ok_ink in r]

    # 2. incident timeline
    app.jobs = [
        {
            "name": "held",
            "enabled": True,
            "last_run": {"outcome": "skipped", "finished_at": when},
        },
        {
            "name": "real",
            "enabled": True,
            "last_run": {"outcome": "success", "finished_at": when},
        },
    ]
    rows = app.render_timeline(paint, 110, 24)
    assert ok_spans(rows, "real"), "a real success still paints ok"
    assert not ok_spans(rows, "held")

    # 3. fleet matrix: the cell reads "skip", not a truncated "skippe"
    app.fleet = {
        "enabled": True,
        "nodes": [
            {
                "name": "n1",
                "jobs": {
                    "held": {
                        "last": {"outcome": "skipped", "finished_at": when}
                    },
                    "real": {
                        "last": {"outcome": "success", "finished_at": when}
                    },
                },
            }
        ],
    }
    rows = app.render_fleet(paint, 110, 24)
    assert ok_spans(rows, "real")
    assert not ok_spans(rows, "held")
    assert "skip " in strip_ansi("".join(rows))
    assert "skippe" not in strip_ansi("".join(rows))

    # 4. activity heatmap: an hour of nothing but pause holds is not green,
    # but one real success in that same hour still outranks the holds
    now = time.time()
    stamp = (
        datetime.datetime.fromtimestamp(now - 60, tz=datetime.UTC)
    ).isoformat()
    app.heat_data = {
        "held": [{"outcome": "skipped", "finished_at": stamp}],
        "mixed": [
            {"outcome": "skipped", "finished_at": stamp},
            {"outcome": "success", "finished_at": stamp},
        ],
    }
    rows = app.render_heat(paint, 110, 24)
    assert not ok_spans(rows, "held")
    assert ok_spans(rows, "mixed"), "a real success outranks the holds"

    # 5. drawer run history / duration bars
    app.drawer_runs = {
        "stats": {"total": 2},
        "runs": [
            {"outcome": "skipped", "started_at": when, "duration": 1.0},
            {"outcome": "success", "started_at": when, "duration": 1.0},
        ],
    }
    rows = app._drawer_history(paint, 80, 24)
    painted = [r for r in rows if ok_ink in r]
    assert len(painted) == 1, "only the real success paints ok"


def test_web_drawer_shows_the_sla_state_the_wiki_promises():
    """``wiki/Web-Dashboard.md`` sends operators to the drawer to read an
    overdue job's breached checks, so the drawer has to render them."""
    import pathlib
    import re

    path, html = _web_page()
    body = re.search(r"function renderDrawerMeta\(\)(.*?)\n  \}\n", html, re.S)
    assert body, path
    drawer = body.group(1)
    assert 'job.sla.state === "late"' in drawer, path
    assert "OVERDUE" in drawer, path
    assert ".breaches" in drawer, path
    assert ".drawer-head .meta .overdue" in html, path
    wiki = (
        pathlib.Path(tui.__file__).parent.parent / "wiki" / "Web-Dashboard.md"
    ).read_text(encoding="utf-8")
    assert "**OVERDUE** badge on its row, drawer, and wallboard tile" in wiki


# ===================================================================
#  TLS: flag/env resolution and where the context is applied
# ===================================================================
class _TlsArgs:
    """The four TLS flags argparse would hand dispatch, all unset."""

    cacert = None
    client_cert = None
    client_key = None
    insecure = False


def _clear_tls_env(monkeypatch) -> None:
    for var in (
        _cliargs.WEB_ENV_TOKEN,
        _cliargs.WEB_ENV_CACERT,
        _cliargs.WEB_ENV_CLIENT_CERT,
        _cliargs.WEB_ENV_CLIENT_KEY,
        _cliargs.WEB_ENV_INSECURE,
    ):
        monkeypatch.delenv(var, raising=False)


async def test_api_builds_a_connector_only_for_a_tls_context(monkeypatch):
    """The context is applied once, at the connector, never per request:
    a request method added later cannot quietly skip verification, and
    stream() (SSE, the longest-lived connection) cannot be forgotten."""
    import aiohttp

    seen: list[dict[str, Any]] = []

    class FakeSession:
        def __init__(self, **kwargs):
            seen.append(kwargs)

    class FakeConnector:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    monkeypatch.setattr(aiohttp, "ClientSession", FakeSession)
    monkeypatch.setattr(aiohttp, "TCPConnector", FakeConnector)

    await Api("http://daemon", None)._ensure()
    assert "connector" not in seen[-1], "plain http keeps aiohttp's default"

    ctx = object()
    await Api("https://daemon", None, ctx)._ensure()
    assert seen[-1]["connector"].kwargs == {"ssl": ctx}


def _stub_key_readers(monkeypatch):
    """Keep ``dispatch`` off the terminal that runs the tests: the real
    readers take its keys, and the Windows one sets its input mode."""
    for name in ("PosixKeyReader", "WindowsKeyReader"):
        monkeypatch.setattr(
            tui, name, lambda *a, **k: object(), raising=False
        )


def test_dispatch_takes_the_token_and_tls_from_the_shared_client(monkeypatch):
    """The session's credential comes from cronstable.webclient, which
    resolves it for the MCP bridge and cronstable pair too, so the three
    clients read one set of flags and variables."""

    class Tty:
        def isatty(self):
            return True

        def fileno(self):
            return 0

    monkeypatch.setattr("sys.stdin", Tty())
    monkeypatch.setattr("sys.stdout", Tty())
    seen: dict[str, Any] = {}

    class FakeApp:
        def __init__(self, api, *a, **k):
            seen["api"] = api

        async def run(self):
            pass

    monkeypatch.setattr(tui, "TuiApp", FakeApp)
    monkeypatch.setattr(tui, "Term", lambda *a, **k: object())
    _stub_key_readers(monkeypatch)
    context = object()
    asked = []

    def resolve_tls(args):
        asked.append(args)
        return context

    monkeypatch.setattr(webclient, "resolve_tls", resolve_tls)
    _clear_tls_env(monkeypatch)
    monkeypatch.setenv("CS_TUI_TOK", "fromenv")

    class Args(_TlsArgs):
        url = "https://cron.example.test:8443/"
        token = None
        token_env = "CS_TUI_TOK"

    args = Args()
    assert tui.dispatch(args) == 0
    assert asked == [args]
    api = seen["api"]
    assert api.url == "https://cron.example.test:8443"
    assert api.token == "fromenv"
    assert api.ssl_context is context


def test_dispatch_reports_a_bad_ca_path_without_a_traceback(
    monkeypatch, capsys, tmp_path
):
    """An unreadable CA is an operator typo, not a crash: dispatch exits
    2 with one line, before the terminal ever goes into raw mode."""

    class IsATty:
        def isatty(self):
            return True

    monkeypatch.setattr("sys.stdin", IsATty())
    monkeypatch.setattr("sys.stdout", IsATty())
    _clear_tls_env(monkeypatch)
    missing = tmp_path / "absent-ca.pem"

    class Args(_TlsArgs):
        url = tui.DEFAULT_URL
        token = None
        token_env = _cliargs.WEB_ENV_TOKEN
        cacert = str(missing)

    assert tui.dispatch(Args()) == 2
    err = capsys.readouterr().err
    assert err.startswith("cronstable tui: cannot use the given TLS material")
    assert "absent-ca.pem" in err


def test_dispatch_reports_a_token_no_header_can_carry(monkeypatch, capsys):
    """A token with a line break, such as one read from a CRLF file, gets
    one line on an intact screen, and the line leaves the token out."""

    class IsATty:
        def isatty(self):
            return True

    monkeypatch.setattr("sys.stdin", IsATty())
    monkeypatch.setattr("sys.stdout", IsATty())
    _clear_tls_env(monkeypatch)
    monkeypatch.setenv("CS_TUI_TOK", "s3cr3t-value\r")

    class Args(_TlsArgs):
        url = tui.DEFAULT_URL
        token = None
        token_env = "CS_TUI_TOK"

    assert tui.dispatch(Args()) == 2
    err = capsys.readouterr().err
    assert err.startswith(
        "cronstable tui: the access token from the CS_TUI_TOK environment "
        "variable"
    )
    assert "s3cr3t" not in err


#  Pure helpers, plumbing, and the CLI entry point
# ===================================================================
def _iso_ago(seconds: float) -> str:
    return datetime.datetime.fromtimestamp(
        time.time() - seconds, tz=datetime.UTC
    ).isoformat()


def _paint(app):
    return tui.Painter(app.theme)


def _txt(rows):
    return strip_ansi("\n".join(rows))


def test_more_format_helpers_branches():
    from cronstable.tui import ago_short, fmt_percent, parse_iso, segment_of

    now = 1_000_000.0
    assert fmt_in(200000) == "in 2d"
    # a future stamp clamps to zero rather than going negative
    future = datetime.datetime.fromtimestamp(
        now + 100, tz=datetime.UTC
    ).isoformat()
    assert fmt_ago(future, now) == "0s ago"
    two_h = datetime.datetime.fromtimestamp(
        now - 7200, tz=datetime.UTC
    ).isoformat()
    assert fmt_ago(two_h, now) == "2h ago"
    two_d = datetime.datetime.fromtimestamp(
        now - 200000, tz=datetime.UTC
    ).isoformat()
    assert fmt_ago(two_d, now) == "2d ago"
    assert ago_short(None) == "?"
    assert (
        ago_short(
            datetime.datetime.fromtimestamp(
                now - 30, tz=datetime.UTC
            ).isoformat(),
            now,
        )
        == "30s"
    )
    assert ago_short(two_h, now) == "2h"
    assert ago_short(two_d, now) == "2d"
    assert fmt_percent(None) == "—"
    assert fmt_percent(5.0) == "5.0%"
    assert fmt_percent(55) == "55%"
    assert fmt_bytes(None) == "—"
    # a naive ISO stamp is pinned to UTC rather than rejected
    assert parse_iso("2026-01-01T00:00:00") is not None
    assert segment_of("disabled") == "off"
    assert segment_of("ok") == "ok"
    assert segment_of("pending") == ""


def test_compute_view_last_and_next_sort_keys():
    jobs = [
        _job("old", outcome="success", finished_ago=1000),
        _job("recent", outcome="success", finished_ago=5),
        _job("never"),
    ]
    jobs[2]["last_run"] = None
    by_last = compute_view(jobs, "", "all", "last", 1)
    assert by_last[0]["name"] == "recent"  # newest finish first
    nexts = [
        _job("soon", scheduled_in=5.0),
        _job("later", scheduled_in=500.0),
        _job("none", scheduled_in=None),
    ]
    by_next = compute_view(nexts, "", "all", "next", 1)
    assert by_next[0]["name"] == "soon"
    assert by_next[-1]["name"] == "none"  # None sorts to the end (inf)


def test_verdict_correlated_with_shared_reason():
    jobs = [
        _job(
            "a",
            outcome="failure",
            exit_code=69,
            fail_reason="disk full",
            finished_ago=10,
        ),
        _job(
            "b",
            outcome="failure",
            exit_code=69,
            fail_reason="disk full",
            finished_ago=12,
        ),
    ]
    verdict, incident = verdict_info(jobs, None)
    assert "(disk full)" in verdict["sub"]
    assert "within" in verdict["sub"]
    assert sorted(incident) == ["a", "b"]


def test_verdict_cluster_alert_without_failures():
    alert = {"bad": True, "reason": "no quorum", "node": None}
    verdict, _ = verdict_info([_job("ok", outcome="success")], alert)
    assert "leadership / quorum degraded" in verdict["sub"]


def test_rewrite_sgr_intensity_and_default_codes():
    theme = Theme("carolina", light=False)
    out = rewrite_sgr("\x1b[1mbold\x1b[0m tail", theme)
    assert "\x1b[1m" in out  # bold intensity kept verbatim
    out2 = rewrite_sgr("\x1b[91mbright\x1b[39mdefault", theme)
    assert strip_ansi(out2) == "brightdefault"
    assert theme.fg("fg") in out2  # code 39 -> the theme default ink


def test_rewrite_sgr_ignores_oversized_parameters():
    theme = Theme("carolina", light=False)
    limit = getattr(sys, "get_int_max_str_digits", lambda: 4300)()
    oversized = "9" * (max(limit, 4300) + 1)
    for params, expected in (
        (oversized, "hello"),
        ("1;" + oversized + ";31", "\x1b[1m" + theme.fg("fail") + "hello"),
    ):
        line = sanitize_log_line("\x1b[" + params + "mhello")
        assert rewrite_sgr(line, theme) == expected
        assert rewrite_sgr(line, theme) == expected


def test_rewrite_sgr_memo_is_per_theme_and_bounded(monkeypatch):
    """Common SGR tokens share a cache bounded by entry count per theme."""
    theme = Theme("carolina", light=False)
    line = "\x1b[31mred\x1b[0m plain"
    first = rewrite_sgr(line, theme)
    memo = theme._sgr_memo
    assert set(memo) == {"\x1b[31m", "\x1b[0m"}
    # the warm call is served from the memo: the dispatch closure reads
    # the module-level _rewrite_sgr_token, so a counting wrapper sees
    # every miss
    real_token = tui._rewrite_sgr_token
    misses: list[str] = []

    def counting(token, theme_):
        misses.append(token)
        return real_token(token, theme_)

    monkeypatch.setattr(tui, "_rewrite_sgr_token", counting)
    assert rewrite_sgr(line, theme) == first
    assert misses == []
    # the memo holds this theme's ink only: a fresh theme starts empty
    assert Theme("carolina", light=True)._sgr_memo == {}
    monkeypatch.setattr(tui, "_SGR_MEMO_MAX", 4)
    for n in range(40):
        out = rewrite_sgr("\x1b[38;5;%dmx" % n, theme)
        assert strip_ansi(out) == "x" and theme.fg("bright") in out
        assert len(memo) <= 4
    # re-inks correctly after a clear-and-refill
    assert theme.fg("fail") in rewrite_sgr("\x1b[31mred", theme)


@pytest.mark.parametrize("prefix", ["\x1b]52;c;", "\x1bP"])
def test_rewrite_sgr_discards_large_log_escapes_without_caching(prefix):
    theme = Theme("carolina", light=False)
    for n in range(8):
        payload = prefix + str(n) + "a" * 32768 + "\x1b\\"
        line = sanitize_log_line("before" + payload + "after\x1b[31mred")
        assert rewrite_sgr(line, theme) == (
            "beforeafter" + theme.fg("fail") + "red"
        )
    assert theme._sgr_memo == {"\x1b[31m": theme.fg("fail")}


def test_rewrite_sgr_renders_large_valid_tokens_without_caching():
    theme = Theme("carolina", light=False)
    # A long color parameter produces a short rewrite; repeated bold
    # parameters produce a large rewrite. Both keep their rendering.
    for token, expected in (
        ("\x1b[38;5;" + "0" * 32768 + "m", theme.fg("bright")),
        ("\x1b[" + "1;" * 16384 + "31m", "\x1b[1m" * 16384 + theme.fg("fail")),
    ):
        line = sanitize_log_line(token + "message")
        assert rewrite_sgr(line, theme) == expected + "message"
        assert theme._sgr_memo == {}


def test_rewrite_sgr_does_not_cache_expanded_reset_sequences():
    theme = Theme("carolina", light=False)
    token = "\x1b[" + ";" * (tui._SGR_MEMO_TOKEN_MAX - 3) + "m"
    expected = (tui.RESET + theme.fg("fg")) * (len(token) - 2)
    assert len(token) <= tui._SGR_MEMO_TOKEN_MAX
    assert len(expected) > tui._SGR_MEMO_TEXT_MAX
    line = sanitize_log_line(token + "message")
    assert rewrite_sgr(line, theme) == expected + "message"
    assert theme._sgr_memo == {}


def test_sparkline_returns_a_plain_string():
    from cronstable.tui import sparkline

    s = sparkline(
        [
            {"outcome": "success", "duration": 1.0},
            {"outcome": "failure", "duration": 3.0},
        ],
        6,
    )
    assert isinstance(s, str) and strip_ansi(s) == s and s


def test_prefs_path_and_cvd_fallback(tmp_path):
    from cronstable.tui import prefs_path

    assert prefs_path().endswith("tui.json")
    path = str(tmp_path / "p.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"cvd": "notamode"}, fh)
    assert load_prefs(path)["cvd"] == "none"


def test_key_decoder_extra_branches():
    from cronstable.tui import KeyDecoder, _decode_control

    assert _decode_control("\x1b") == "esc"
    assert _decode_control("\x1c") == "\x1c"  # an unmapped control passes
    dec = KeyDecoder()
    assert dec.feed(b"\x1c") == ["\x1c"]
    # a single buffered escape byte is incomplete on its own
    assert KeyDecoder._try_escape("\x1b") == (False, None)
    # a modified tilde key ("5;3~") collapses to the plain navigation key
    assert KeyDecoder().feed(b"\x1b[5;3~") == ["pgup"]
    # an unrecognised tilde CSI is swallowed
    assert KeyDecoder().feed(b"\x1b[99~") == []


def test_painter_and_frame_helpers(tmp_path):
    from cronstable.tui import Finding, finding_rows, scroll_window

    app = _bare_app(tmp_path)
    paint = _paint(app)
    assert tui.DIM_SGR in paint.style("x", dim=True)
    assert tui.REVERSE in paint.style("x", reverse=True)
    assert scroll_window(5, 10, 0, 0) == 0
    assert scroll_window(100, 10, 5, 50) == 5  # cursor above the window
    assert scroll_window(100, 10, 80, 0) == 71  # cursor below the window
    rows = finding_rows(
        [
            Finding("never-fires", "warning", "this can never fire"),
            Finding("uneven", "warning", "warn " * 40),
            Finding("note", "note", "a gentle note"),
        ],
        paint,
        40,
        4,
    )
    body = _txt(rows)
    assert "never fire" in body and "gentle note" in body


def test_term_exit_headless_screen_and_clipboard(monkeypatch):
    import io

    out = io.StringIO()
    term = tui.Term(stream=out)
    term.exit()  # never entered: writes the reset without touching termios
    assert tui.RESET in out.getvalue()
    assert tui.HeadlessTerm().screen() == ""
    ht = tui.HeadlessTerm()
    monkeypatch.setattr(tui.shutil, "which", lambda name: "/usr/bin/" + name)

    class Proc:
        returncode = 0

    monkeypatch.setattr(tui.subprocess, "run", lambda *a, **k: Proc())
    assert tui.copy_to_clipboard(ht, "hello")
    assert ht.copied == ["hello"]


@pytest.mark.parametrize("encoding", ["utf-8", "ascii", "cp1252"])
def test_term_paints_what_its_stream_cannot_encode(encoding):
    """A frame may hold a character that the stream's encoding lacks, or
    half a surrogate pair. The frame is painted with "?" in its place."""
    import io

    raw = io.BytesIO()
    out = io.TextIOWrapper(raw, encoding=encoding, errors="strict")
    term = tui.Term(stream=out)
    term.paint(["half \ud83d pair", "glyph ● end", "plain"], "")
    painted = raw.getvalue()
    assert b"half ? pair" in painted and b"plain" in painted
    glyph = "●".encode("utf-8") if encoding == "utf-8" else b"?"
    assert b"glyph " + glyph + b" end" in painted


def _posix_term(monkeypatch, out):
    """A real ``Term`` over ``out`` whose raw-mode calls reach no tty.
    Returns it with the list that collects restored tty modes."""

    class Tty:
        def fileno(self):
            return 0

    restored = []
    monkeypatch.setattr("sys.stdin", Tty())
    monkeypatch.setattr(tui.termios, "tcgetattr", lambda fd: ["cooked"])
    monkeypatch.setattr(tui.tty, "setraw", lambda fd, when: None)
    monkeypatch.setattr(
        tui.termios,
        "tcsetattr",
        lambda fd, when, mode: restored.append(mode),
    )
    return tui.Term(stream=out), restored


def test_term_brackets_pastes_on_posix_only(monkeypatch):
    """A POSIX terminal marks pastes while the dashboard holds it. The
    Windows console gets no such request."""
    import io

    out = io.StringIO()
    if sys.platform == "win32":
        monkeypatch.setattr(tui, "enable_console_vt", lambda: None)
        term = tui.Term(stream=out)
    else:
        term, _ = _posix_term(monkeypatch, out)
    term.enter()
    entered = out.getvalue()
    term.exit()
    left = out.getvalue()[len(entered) :]
    if sys.platform == "win32":
        assert "2004" not in entered + left
    else:
        assert entered.count(tui.PASTE_ON) == 1
        assert tui.PASTE_OFF not in entered
        assert left.count(tui.PASTE_OFF) == 1 and tui.PASTE_ON not in left


@pytest.mark.skipif(sys.platform == "win32", reason="a POSIX terminal mode")
@pytest.mark.parametrize("shutdown", ["quit", "cancel", "crash"])
async def test_every_way_out_of_the_dashboard_ends_bracketed_paste(
    tmp_path, monkeypatch, shutdown
):
    """The terminal marks pastes from the moment the dashboard takes it,
    and each way out of ``run`` switches that off with the raw mode."""
    import io

    out = io.StringIO()
    term, restored = _posix_term(monkeypatch, out)
    app = TuiApp(
        Api("http://127.0.0.1:1", None),
        term,
        ScriptedKeys(),
        dict(tui.PREF_DEFAULTS),
        boot=False,
        prefs_file=str(tmp_path / "prefs.json"),
    )

    async def idle():
        await asyncio.Event().wait()

    async def fail_on_key(key):
        raise RuntimeError("input failed")

    monkeypatch.setattr(app, "_startup", idle)
    monkeypatch.setattr(app, "_poll_loop", idle)
    run = asyncio.create_task(app.run())
    try:
        await asyncio.sleep(0)
        assert out.getvalue().count(tui.PASTE_ON) == 1
        assert tui.PASTE_OFF not in out.getvalue() and not restored
        if shutdown == "quit":
            app.keys.send("ctrl+c")
            await asyncio.wait_for(run, 5)
        elif shutdown == "cancel":
            run.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(run, 5)
        else:
            monkeypatch.setattr(app, "handle_key", fail_on_key)
            app.keys.send("x")
            with pytest.raises(RuntimeError, match="input failed"):
                await asyncio.wait_for(run, 5)
        text = out.getvalue()
        assert text.count(tui.PASTE_OFF) == 1
        assert text.rindex(tui.PASTE_OFF) > text.rindex(tui.PASTE_ON)
        assert restored == [["cooked"]]
    finally:
        if not run.done():
            run.cancel()
        await asyncio.gather(run, return_exceptions=True)


def test_add_tui_command_registers_all_flags():
    import argparse

    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers()
    tui.add_tui_command(sub)
    args = parser.parse_args(
        [
            "tui",
            "--url",
            "http://x:1",
            "--tv",
            "--ascii",
            "--boot",
            "--poll",
            "0",
            "--theme",
            "amber",
            "--job",
            "j",
        ]
    )
    assert args.tv and args.ascii and args.boot
    assert args.theme == "amber" and args.job == "j"


def test_dispatch_runs_amain(monkeypatch):
    class Tty:
        def isatty(self):
            return True

        def fileno(self):
            return 0

    monkeypatch.setattr("sys.stdin", Tty())
    monkeypatch.setattr("sys.stdout", Tty())
    seen = {}

    class FakeApp:
        def __init__(self, *a, **k):
            seen["kwargs"] = k

        async def run(self):
            seen["ran"] = True

    monkeypatch.setattr(tui, "TuiApp", FakeApp)
    monkeypatch.setattr(tui, "Term", lambda *a, **k: object())
    _stub_key_readers(monkeypatch)

    class Args(_TlsArgs):
        url = tui.DEFAULT_URL
        token = None
        token_env = _cliargs.WEB_ENV_TOKEN
        theme = "amber-light"
        tv = True
        job = "watched"
        boot = True
        no_boot = False
        ascii = True
        poll = 0.0

    assert tui.dispatch(Args()) == 0
    assert seen.get("ran")
    assert seen["kwargs"]["start_job"] == "watched"
    assert seen["kwargs"]["boot"] is True

    class ArgsNoBoot(Args):
        no_boot = True
        boot = False
        theme = None
        ascii = False
        poll = None
        tv = False

    assert tui.dispatch(ArgsNoBoot()) == 0
    assert seen["kwargs"]["boot"] is False


@pytest.mark.parametrize("failing", [None, "build", "run"])
def test_dispatch_closes_the_key_reader_on_every_way_out(monkeypatch, failing):
    """The Windows reader holds the console in raw input mode until it is
    closed. ``dispatch`` closes the reader when the dashboard returns,
    when the app fails to build, and when it fails while it runs."""

    class Tty:
        def isatty(self):
            return True

        def fileno(self):
            return 0

    monkeypatch.setattr("sys.stdin", Tty())
    monkeypatch.setattr("sys.stdout", Tty())
    closed = []

    class Reader:
        def __init__(self, *a, **k):
            pass

        def close(self):
            closed.append(self)

    class FakeApp:
        def __init__(self, *a, **k):
            if failing == "build":
                raise RuntimeError("build failed")

        async def run(self):
            if failing == "run":
                raise RuntimeError("run failed")

    for name in ("PosixKeyReader", "WindowsKeyReader"):
        monkeypatch.setattr(tui, name, Reader, raising=False)
    monkeypatch.setattr(tui, "TuiApp", FakeApp)
    monkeypatch.setattr(tui, "Term", lambda *a, **k: object())

    class Args(_TlsArgs):
        url = tui.DEFAULT_URL
        token = None
        token_env = _cliargs.WEB_ENV_TOKEN

    if failing is None:
        assert tui.dispatch(Args()) == 0
    else:
        with pytest.raises(RuntimeError, match=failing + " failed"):
            tui.dispatch(Args())
    assert len(closed) == 1


# ===================================================================
#  Job / DAG action error and status branches
# ===================================================================
def _post_status(status, payload=None):
    async def _post(*a, **k):
        return status, (payload if payload is not None else {})

    return _post


async def _raise_unauth(*a, **k):
    raise tui.Unauthorized()


async def _raise_boom(*a, **k):
    raise RuntimeError("boom")


async def _raise_timeout(*a, **k):
    # a request that times out carries no message
    raise TimeoutError()


def _reset_token(app):
    app.open_overlays = []
    app.focus = None


def _msgs(app):
    return [m for _, m, _ in app.toasts]


async def test_job_action_error_and_status_paths(tmp_path):
    app = _bare_app(tmp_path)
    job = _job("j", outcome="success")
    app.jobs = [job]
    app.by_name = {"j": job}

    for action in (app.run_job, app.cancel_job, app.pause_job, app.resume_job):
        app.toasts = []
        app.api.post = _raise_unauth
        await action("j")
        assert app.is_open("token") and app.focus == "token"
        _reset_token(app)
        app.api.post = _raise_boom
        await action("j")
        assert _msgs(app)  # an exception surfaces as a toast

    # run_job: a 200 that carries `pending` is accepted, and the toast
    # says that nothing runs yet; a plain 200 and a 202 keep their words
    app.toasts = []
    app.api.post = _post_status(200, {"started": "j", "pending": True})
    assert await app.run_job("j") is True
    assert app.toasts[-1][:2] == (
        "info",
        "j starts when another node yields its cluster slot",
    )
    app.api.post = _post_status(200, {"started": "j"})
    assert await app.run_job("j") is True
    assert app.toasts[-1][:2] == ("ok", "▶ started j")
    app.api.post = _post_status(202, {"queued": "j", "queueId": "q1"})
    assert await app.run_job("j") is True
    assert app.toasts[-1][:2] == ("ok", "queued j")

    # run_job status ladder: 409 with the daemon's reason, 404 missing,
    # other -> HTTP N
    app.toasts = []
    app.api.post = _post_status(409, {"error": "job 'j' is disabled"})
    await app.run_job("j")
    assert "job 'j' is disabled (j did not start)" in _msgs(app)
    app.api.post = _post_status(409)  # a daemon that sends no reason
    await app.run_job("j")
    assert _msgs(app)[-1] == "j did not start"
    app.api.post = _post_status(404)
    await app.run_job("j")
    assert any("no such job" in m for m in _msgs(app))
    app.api.post = _post_status(503)
    await app.run_job("j")
    assert any("HTTP 503" in m for m in _msgs(app))
    # the daemon's reason, when it gives one, leads the toast
    forbid = "job 'j' is still running and its concurrencyPolicy is Forbid"
    app.api.post = _post_status(409, {"error": forbid})
    await app.run_job("j")
    assert _msgs(app)[-1] == forbid + " (j did not start)"
    app.api.post = _post_status(503, {"error": "the store did not answer"})
    await app.run_job("j")
    assert _msgs(app)[-1] == "the store did not answer (start j: HTTP 503)"
    # no input row is open, so none holds the reason
    assert app.refusal is None

    # a request that times out has an empty message of its own
    async def _time_out(*a, **k):
        raise TimeoutError()

    app.api.post = _time_out
    await app.run_job("j")
    assert _msgs(app)[-1] == "start j: no answer from the daemon"

    # cancel_job: 409 not running, other -> HTTP N
    app.toasts = []
    app.api.post = _post_status(409)
    await app.cancel_job("j")
    assert any("not running" in m for m in _msgs(app))
    app.api.post = _post_status(503)
    await app.cancel_job("j")
    assert any("HTTP 503" in m for m in _msgs(app))

    # pause_job / resume_job: 404 missing, other -> HTTP N
    for action, verb in ((app.pause_job, "pause"), (app.resume_job, "resume")):
        app.toasts = []
        app.api.post = _post_status(404)
        await action("j")
        assert any("no such job" in m for m in _msgs(app))
        app.api.post = _post_status(503)
        await action("j")
        assert any("HTTP 503" in m for m in _msgs(app))


async def test_run_all_failing_iterates(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [
        _job("bad", outcome="failure"),
        _job("good", outcome="success"),
    ]
    app.by_name = {j["name"]: j for j in app.jobs}
    posted = []

    async def post(path, body=None):
        posted.append(path)
        return 200, {}

    app.api.post = post
    await app.run_all_failing()
    assert any("bad" in p for p in posted)
    assert not any("good" in p for p in posted)


async def test_dag_action_error_and_status_paths(tmp_path):
    app = _bare_app(tmp_path)
    app.dag_name = "d"
    app.dag_run_key = "rk"

    # dag_trigger
    app.api.post = _raise_unauth
    await app.dag_trigger("d")
    assert app.is_open("token")
    _reset_token(app)
    app.api.post = _raise_boom
    await app.dag_trigger("d")
    assert any("trigger" in m for m in _msgs(app))
    # a timeout is named, and says that the same trigger is safe to repeat
    app.api.post = _raise_timeout
    await app.dag_trigger("d")
    assert _msgs(app)[-1] == (
        "trigger d: no answer from the daemon; send the same trigger again"
        " within 10 minutes, and the run starts only once"
    )
    app.api.post = _post_status(500)
    await app.dag_trigger("d")
    assert any("HTTP 500" in m for m in _msgs(app))

    # dag_decision: guard, unauthorized, exception, HTTP fail
    app.dag_run_key = None
    await app.dag_decision("t", "approve")  # no run key -> silent return
    app.dag_run_key = "rk"
    app.api.post = _raise_unauth
    await app.dag_decision("t", "approve")
    _reset_token(app)
    app.api.post = _raise_boom
    await app.dag_decision("t", "approve")
    app.api.post = _post_status(500)
    await app.dag_decision("t", "approve")
    assert any("HTTP 500" in m for m in _msgs(app))

    # dag_backfill: guard, bad spec, unauthorized, exception, HTTP+detail
    app.toasts = []
    app.dag_name = None
    await app.dag_backfill("2026-01-01..2026-01-02")  # no dag -> return
    app.dag_name = "d"
    await app.dag_backfill("only-one")  # not two parts -> warn
    assert any("FROM..TO" in m for m in _msgs(app))
    app.api.post = _raise_unauth
    await app.dag_backfill("2026-01-01..2026-01-02")
    _reset_token(app)
    app.api.post = _raise_boom
    await app.dag_backfill("2026-01-01..2026-01-02")
    app.api.post = _raise_timeout
    await app.dag_backfill("2026-01-01..2026-01-02")
    assert _msgs(app)[-1] == "backfill: no answer from the daemon"
    app.api.post = _post_status(500, {"error": "range too wide"})
    await app.dag_backfill("2026-01-01..2026-01-02")
    assert any("range too wide" in m for m in _msgs(app))


@pytest.mark.parametrize(
    "payload, suffix",
    [
        ({"ok": True, "created": 2, "existing": 1}, " (2 runs, 1 already existed)"),
        ({"ok": True, "created": 1, "existing": 0}, " (1 run)"),
        ({"ok": True, "created": 0, "existing": 3}, " (0 runs, 3 already existed)"),
        # an older daemon counts the dates it visited and sends no `existing`
        ({"ok": True, "created": 4}, " (4 runs)"),
        ({}, ""),
        ("not json", ""),
        ({"created": True}, ""),
    ],
)
def test_backfill_counts(payload, suffix):
    assert tui._backfill_counts(payload) == suffix


async def test_dag_backfill_toast_reports_created_and_existing(tmp_path):
    app = _bare_app(tmp_path)
    app.dag_name = "d"
    app.toasts = []
    refreshed = []

    async def _refresh():
        refreshed.append(1)

    # the success path spawns a run-list refresh; no daemon is listening
    app._load_dag_runs = _refresh
    app.api.post = _post_status(200, {"ok": True, "created": 2, "existing": 1})
    await app.dag_backfill("2026-01-01..2026-01-02")
    assert "▶ backfill queued (2 runs, 1 already existed)" in _msgs(app)
    await asyncio.sleep(0)
    assert refreshed == [1]


@pytest.mark.parametrize(
    "payload, following",
    [
        ({"truncated": True, "nextFrom": "2026-01-05T00:00:00+00:00"},
         "2026-01-05T00:00:00+00:00"),
        ({"truncated": False}, None),
        # an older daemon sends neither key
        ({"created": 3}, None),
        ({"truncated": True}, None),
        ({"truncated": "yes", "nextFrom": "2026-01-05"}, None),
        ("not json", None),
    ],
)
def test_backfill_next(payload, following):
    assert tui._backfill_next(payload) == following


async def test_a_truncated_backfill_keeps_the_row_on_the_rest(tmp_path):
    app = _param_app(tmp_path)
    app.dags = [{"name": "d", "params": _DECLARED}]
    app.open_dag("d")
    posted = []
    answers = [
        {
            "created": 100,
            "existing": 0,
            "truncated": True,
            "nextFrom": "2026-01-05T04:00:00+00:00",
        },
        {"created": 20, "existing": 0, "truncated": False},
    ]

    async def post(path, body=None):
        posted.append(body)
        return 200, answers[len(posted) - 1]

    app.api.post = post
    await app.handle_key("b")
    await _press(app, "2026-01-01..2026-01-06 ticket='OPS 1' batch_size=7")
    await app.handle_key("enter")
    # the row stays open on the rest of the range, with the same values
    assert app.focus == "backfill"
    assert app.inputs["backfill"] == (
        "2026-01-05T04:00:00+00:00..2026-01-06 'ticket=OPS 1' batch_size=7"
    )
    more = (
        "the daemon stopped at its limit for one backfill; press enter to"
        " continue from 2026-01-05T04:00:00+00:00"
    )
    assert app.toasts[-1][:2] == (
        "warn",
        "▶ backfill queued (100 runs); " + more,
    )
    assert app.refusal == ("backfill", "warn", more)
    # enter sends the rest, and a whole range closes the row
    await app.handle_key("enter")
    assert posted == [
        {
            "from": "2026-01-01",
            "to": "2026-01-06",
            "params": {"ticket": "OPS 1", "batch_size": 7},
        },
        {
            "from": "2026-01-05T04:00:00+00:00",
            "to": "2026-01-06",
            "params": {"ticket": "OPS 1", "batch_size": 7},
        },
    ]
    assert app.focus is None and app.inputs["backfill"] == ""
    assert app.toasts[-1][:2] == ("ok", "▶ backfill queued (20 runs)")
    app.close("dag")
    await asyncio.sleep(0.05)


async def test_save_log_success_and_oserror(tmp_path, monkeypatch):
    app = _bare_app(tmp_path)
    # no tail / no drawer job -> silent no-op
    app.log_tail = None
    app.drawer_job = "x"
    app.save_log()
    assert not app.toasts
    monkeypatch.setattr(
        "os.path.expanduser", lambda p: p.replace("~", str(tmp_path))
    )
    app.log_tail = _stub_tail(app, [("stdout", "hi", 1.0)])
    app.drawer_job = "job"
    app.save_log()
    assert any("saved" in m for m in _msgs(app))
    real_open = open

    def boom_open(path, *a, **k):
        if "cronstable-job" in str(path):
            raise OSError("disk full")
        return real_open(path, *a, **k)

    monkeypatch.setattr("builtins.open", boom_open)
    app.toasts = []
    app.save_log()
    assert any("save failed" in m for m in _msgs(app))


async def test_mitigate_bulk_edge_paths(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [
        _job("runner", running=True, scheduled_in=None),
        _job("off", enabled=False),
    ]
    app.by_name = {j["name"]: j for j in app.jobs}
    # nothing eligible to start, and a name not in by_name is skipped
    app.open_mitigate(["off", "runner", "ghost"], "set")
    await app.mitigate_bulk("start")
    assert any("nothing to start" in ln for ln in app.mitigate_log)

    # the running guard makes a second call a no-op
    app.mitigate_running = True
    before = list(app.mitigate_log)
    await app.mitigate_bulk("start")
    assert app.mitigate_log == before
    app.mitigate_running = False

    # a real sweep with an HTTP failure then an exception
    app.jobs = [_job("s1"), _job("s2")]
    app.by_name = {j["name"]: j for j in app.jobs}
    calls = [0]

    async def flaky(path, body=None):
        calls[0] += 1
        if calls[0] == 1:
            return 500, {}
        raise RuntimeError("net")

    app.api.post = flaky
    app.open_mitigate(["s1", "s2", "ghost"], "set")
    await app.mitigate_bulk("start")
    assert any("HTTP 500" in ln for ln in app.mitigate_log)
    assert any("error" in ln for ln in app.mitigate_log)

    # the abort path breaks the sweep partway
    app.api.post = None

    async def abort_after_one(path, body=None):
        app.mitigate_abort = True
        return 200, {}

    app.api.post = abort_after_one
    app.open_mitigate(["s1", "s2"], "set")
    await app.mitigate_bulk("start")
    assert any("aborted" in ln for ln in app.mitigate_log)

    # unauthorized stops the sweep with a note
    app.api.post = _raise_unauth
    app.open_mitigate(["s1"], "set")
    await app.mitigate_bulk("start")
    assert any("unauthorized" in ln for ln in app.mitigate_log)


def test_tail_preset_and_add_tail_guards(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [_job("only", outcome="success")]
    app.by_name = {"only": app.jobs[0]}
    # no failing jobs right now
    app.tail_preset("fail")
    assert any("no fail jobs" in m for m in _msgs(app))


# ===================================================================
#  Overlay / panel render paths (direct, bare app)
# ===================================================================
def test_render_table_paints_every_column(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.fetched_mono = time.monotonic()
    mon = _job(
        "monitored",
        outcome="success",
        history=[
            {"outcome": "success", "duration": 1.0},
            {"outcome": "failure", "duration": 3.0},
        ],
    )
    mon["running_resources"] = {"cpu_percent": 50.0, "rss_bytes": 1024}
    owned = _job("owned", outcome="success")
    owned["clusterOwner"] = "node-b"
    unowned = _job("unowned", outcome="success")
    unowned["clusterOwner"] = None  # renders the ∅ placeholder
    runner = _job("runner", running=True, scheduled_in=None)  # · · · + no res
    off = _job("mothballed", enabled=False)  # next "—"
    held = _job("held", outcome="success", paused=True)
    retry = _job("retry", outcome="failure")
    retry["retry"] = {"attempt": 3}
    app.jobs = [mon, owned, unowned, runner, off, held, retry]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.recompute_view()
    rows = app.render_table(paint, 170, 24)  # wide: every column survives
    body = _txt(rows)
    for name in ("monitored", "owned", "unowned", "runner", "retry"):
        assert name in body
    assert "∅" in body  # the unowned owner cell
    assert "try 3" in body  # the retry job's last column


def test_render_overlay_unknown_returns_empty(tmp_path):
    app = _bare_app(tmp_path)
    assert app.render_overlay(_paint(app), "nonesuch", 80, 24) == []


def test_render_help_and_palette(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.panel_scroll = 3
    help_body = _txt(app.render_help(paint, 110, 18))
    assert "keyboard shortcuts" in help_body
    # a populated palette paints the selected row
    app.jobs = [_job("deploy", outcome="success")]
    app.by_name = {"deploy": app.jobs[0]}
    app.inputs["palette"] = "logs deploy"
    app.palette_sel = 0
    pal = app.render_palette(paint, 110, 30)
    assert any("deploy" in strip_ansi(r) for r in pal)
    # an unmatched query shows the empty note
    app.inputs["palette"] = "zzz-no-such-command"
    assert "no matching command" in _txt(app.render_palette(paint, 110, 30))


def test_render_settings_zen_idle_reset(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.prefs["zen_idle_s"] = 999  # not a cycle choice -> ValueError path
    rows = app.settings_rows()
    idle = next(r for r in rows if r[0] == "Zen idle")
    idle[2]()  # cycle: falls back to the first choice
    assert app.prefs["zen_idle_s"] == 30
    assert "prefs file" in _txt(app.render_settings(paint, 110, 30))


def test_render_cluster_variants(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.cluster = {"enabled": False}
    assert "single node" in _txt(app.render_cluster(paint, 110, 30))
    app.cluster = {
        "enabled": True,
        "elect_leader": True,
        "conflict": True,
        "conflict_names": ["dup"],
        "node_name": "n1",
        "backend": "gossip",
        "quorate": True,
        "is_leader": False,
        "leader": "n2",
        "node_stats": {"cpu_percent": 10.0, "mem_percent": 20.0},
        "peers": [
            {
                "node_name": "n2",
                "status": "alive",
                "agree": True,
                "node_stats": {"cpu_percent": 5.0, "mem_percent": 8.0},
                "owns": 3,
            },
            {"node_name": "n3", "status": "lost", "agree": False},
            {"host": "n4", "status": "unknown"},  # agreed None -> "·"
            "not-a-dict",
        ],
        "lease": {
            "holder": "n1",
            "identity": "n1",
            "expiry": _iso_ago(-3600),  # an hour out -> fmt_in
            "fence": 7,
            "path": "/leases/x",
        },
    }
    body = _txt(app.render_cluster(paint, 110, 30))
    assert "follower (leader: n2)" in body
    assert "duplicate nodeName" in body  # the conflict alert
    assert "held by" in body and "owns 3" in body

    # follower with no named leader, then a no-quorum node with an expired
    # lease
    app.cluster = {
        "enabled": True,
        "elect_leader": True,
        "quorate": True,
        "is_leader": False,
        "node_name": "n1",
    }
    assert "follower" in _txt(app.render_cluster(paint, 110, 30))
    app.cluster = {
        "enabled": True,
        "elect_leader": True,
        "quorate": False,
        "backend": "etcd",
        "node_name": "n1",
        "lease": {"holder": "other", "identity": "n1", "expiry": _iso_ago(60)},
    }
    body2 = _txt(app.render_cluster(paint, 110, 30))
    assert "no quorum" in body2 and "expired" in body2


def test_render_state_and_fleet_edges(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.state_data = {"enabled": False}
    assert "not configured" in _txt(app.render_state(paint, 110, 30))
    app.state_data = {"enabled": True, "documents": {}, "records": {}}
    app.state_tab = "documents"
    assert "nothing here yet" in _txt(app.render_state(paint, 110, 30))
    app.fleet = {"enabled": False}
    assert "Configure cluster peer communication" in _txt(
        app.render_fleet(paint, 110, 30)
    )
    # a fleet whose only jobs are filtered out shows the empty note
    app.fleet = {
        "enabled": True,
        "nodes": [
            {
                "node_name": "a",
                "jobs": {
                    "ok-job": {
                        "running": False,
                        "enabled": True,
                        "last": {"outcome": "success"},
                    }
                },
            }
        ],
    }
    app.fleet_fail_only = True
    assert "nothing failing" in _txt(app.render_fleet(paint, 110, 30))


def test_render_heat_bucket_edges(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    assert "gathering run history" in _txt(app.render_heat(paint, 110, 30))
    app.heat_data = {
        "j": [
            {"outcome": "success", "finished_at": None},  # unparseable -> skip
            {"outcome": "failure", "finished_at": _iso_ago(3600)},
            {"outcome": "success", "finished_at": _iso_ago(48 * 3600)},  # aged
        ]
    }
    assert "activity heatmap" in _txt(app.render_heat(paint, 110, 30))


#: the punchcard's one request: the first HEAT_MAX_JOBS jobs by name
_HEAT_PATH = "/activity?jobs=%d&sort=name" % tui.HEAT_MAX_JOBS


async def test_load_heat_asks_for_the_rows_the_card_draws(tmp_path):
    """The request names the card's own cap and order, so the daemon
    sends the 80 jobs ``render_heat`` draws and no others."""
    assert _HEAT_PATH == "/activity?jobs=80&sort=name"
    app = _bare_app(tmp_path)
    names = ["j%03d" % i for i in range(tui.HEAT_MAX_JOBS)]
    row = {"outcome": "success", "finished_at": _iso_ago(60)}
    calls = []

    class FakeApi:
        async def get_json(self, path):
            calls.append(path)
            return {"jobs": {name: [row] for name in names}}

    app.api = FakeApi()
    app._heat_busy = True
    await app._load_heat()
    assert calls == ["/activity?jobs=80&sort=name"]
    assert sorted(app.heat_data) == names
    shown = _txt(app.render_heat(_paint(app), 110, 200))
    assert all(name in shown for name in names)


async def test_load_heat_overlaps_bounded_and_prunes_dead_names(tmp_path):
    # The heat load used to await its per-job /runs fetches strictly one at
    # a time INSIDE the poll loop, freezing every poll surface for the sum
    # of the round trips. It now runs spawned with a few requests in
    # flight, and prunes entries for jobs a reload removed.
    app = _bare_app(tmp_path)
    app.jobs = [{"name": "j%02d" % i} for i in range(12)]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.heat_data["gone"] = [{"outcome": "success"}]  # a removed job's relic
    state = {"in_flight": 0, "high": 0, "calls": 0}

    class FakeApi:
        async def get_json(self, path):
            if path == _HEAT_PATH:
                # an old daemon: the batch probe 404s (uncounted), and
                # the per-job fan-out below is the path under test
                raise tui.ApiError(404)
            state["calls"] += 1
            state["in_flight"] += 1
            state["high"] = max(state["high"], state["in_flight"])
            await asyncio.sleep(0.01)
            state["in_flight"] -= 1
            return {"runs": [{"outcome": "success"}]}

    app.api = FakeApi()
    app._heat_busy = True  # exactly as _fanout sets it before spawning
    await app._load_heat()
    assert state["calls"] == 12
    assert 1 < state["high"] <= 5  # overlapped, but politely bounded
    assert "gone" not in app.heat_data
    assert app.heat_data["j00"] == [{"outcome": "success"}]
    assert app._heat_busy is False  # the 60s gate can spawn again


async def test_load_heat_prefers_the_batched_endpoint(tmp_path):
    # One /activity fetch replaces the per-job storm. The payload lands
    # wholesale, so a removed job's relic entry disappears without an
    # explicit prune and an empty history renders as an empty row.
    app = _bare_app(tmp_path)
    app.jobs = [{"name": "j00"}, {"name": "j01"}]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.heat_data["gone"] = [{"outcome": "success"}]  # a removed job's relic
    row = {"outcome": "success", "finished_at": _iso_ago(60)}
    calls = []

    class FakeApi:
        async def get_json(self, path):
            calls.append(path)
            assert path == _HEAT_PATH, "unexpected fan-out to %s" % path
            return {"jobs": {"j00": [row], "j01": []}}

    app.api = FakeApi()
    app._heat_busy = True  # exactly as _fanout sets it before spawning
    await app._load_heat()
    assert calls == [_HEAT_PATH]
    assert "gone" not in app.heat_data
    assert app.heat_data["j00"] == [row]
    assert app.heat_data["j01"] == []
    assert app._heat_busy is False


async def test_load_heat_falls_back_per_job_on_404(tmp_path):
    # only the old-daemon signature (a 404: aiohttp answers unmatched
    # paths with one) may launch the per-job fan-out
    app = _bare_app(tmp_path)
    app.jobs = [{"name": "j%02d" % i} for i in range(12)]
    app.by_name = {j["name"]: j for j in app.jobs}
    calls = []

    class FakeApi:
        async def get_json(self, path):
            calls.append(path)
            if path == _HEAT_PATH:
                raise tui.ApiError(404)
            return {"runs": [{"outcome": "success"}]}

    app.api = FakeApi()
    app._heat_busy = True
    await app._load_heat()
    assert calls[0] == _HEAT_PATH
    assert len(calls) == 13  # the probe plus one /runs per job
    assert app.heat_data["j00"] == [{"outcome": "success"}]
    assert app._heat_busy is False


async def test_load_heat_fanout_holds_the_first_jobs_by_name(tmp_path):
    """Against a daemon without /activity the card holds the first
    HEAT_MAX_JOBS jobs by name, whichever jobs held those rows before."""
    app = _bare_app(tmp_path)
    cap = tui.HEAT_MAX_JOBS

    class FakeApi:
        async def get_json(self, path):
            if path == _HEAT_PATH:
                raise tui.ApiError(404)
            return {"runs": [{"outcome": "success"}]}

    app.api = FakeApi()

    async def load(names):
        app.jobs = [{"name": name} for name in names]
        app.by_name = {job["name"]: job for job in app.jobs}
        app._heat_busy = True
        await app._load_heat()

    names = ["j%03d" % i for i in range(cap + 20)]
    await load(names)
    assert sorted(app.heat_data) == names[:cap]
    # a reload adds five jobs that sort first: five rows leave the card
    names = ["a%03d" % i for i in range(5)] + names
    await load(names)
    assert sorted(app.heat_data) == names[:cap]
    shown = _txt(app.render_heat(_paint(app), 110, 200))
    assert "a004" in shown and names[cap - 1] in shown
    assert names[cap] not in shown


async def test_load_heat_batched_caps_like_the_fanout(tmp_path):
    # The fake daemon ignores the jobs parameter, as a daemon that
    # predates it does, and answers with a row list for every configured
    # job. The card draws HEAT_MAX_JOBS of them, so the batched path keeps
    # the first HEAT_MAX_JOBS by name, the slice the fan-out path fetches.
    app = _bare_app(tmp_path)
    total = tui.HEAT_MAX_JOBS + 25
    app.jobs = [{"name": "j%03d" % i} for i in range(total)]
    app.by_name = {j["name"]: j for j in app.jobs}
    row = {"outcome": "success", "finished_at": _iso_ago(60)}

    class FakeApi:
        async def get_json(self, path):
            assert path == _HEAT_PATH
            return {"jobs": {j["name"]: [row] for j in app.jobs}}

    app.api = FakeApi()
    app._heat_busy = True
    await app._load_heat()
    assert len(app.heat_data) == tui.HEAT_MAX_JOBS
    # the first N by name: the order render_heat draws, so the retained
    # set is the set the card can actually show
    assert sorted(app.heat_data) == [
        "j%03d" % i for i in range(tui.HEAT_MAX_JOBS)
    ]


async def test_load_heat_transient_batch_failure_keeps_stale_data(tmp_path):
    # a flaky NEW daemon (a 500, a timeout) must not trigger the fan-out
    # storm; the stale card simply survives until the next window
    app = _bare_app(tmp_path)
    app.jobs = [{"name": "j00"}]
    app.by_name = {j["name"]: j for j in app.jobs}
    stale = [{"outcome": "failure", "finished_at": _iso_ago(120)}]
    app.heat_data["j00"] = list(stale)
    calls = []

    class FakeApi:
        async def get_json(self, path):
            calls.append(path)
            raise tui.ApiError(500)

    app.api = FakeApi()
    app._heat_busy = True
    await app._load_heat()
    assert calls == [_HEAT_PATH]  # no per-job fan-out
    assert app.heat_data["j00"] == stale
    assert app._heat_busy is False


async def test_fanout_secondary_legs_overlap(tmp_path):
    # The fan-out used to await /cluster, /node, /fleet and /state one
    # after another, paying the sum of the round trips every poll cycle
    # (up to four serial timeouts against a stalled daemon). The legs are
    # independent, so they must be in flight together.
    app = _bare_app(tmp_path)
    app.open("fleet")
    app.open("state")
    app.state_tab = "view"
    state = {"in_flight": 0, "high": 0, "paths": []}

    class FakeApi:
        async def get_json(self, path):
            state["paths"].append(path)
            state["in_flight"] += 1
            state["high"] = max(state["high"], state["in_flight"])
            await asyncio.sleep(0.01)
            state["in_flight"] -= 1
            return {"from": path}

    app.api = FakeApi()
    await app._fanout()
    assert sorted(state["paths"]) == ["/cluster", "/fleet", "/node", "/state"]
    assert state["high"] > 1  # concurrent, not serial
    # every leg still lands on its own attribute
    assert app.cluster == {"from": "/cluster"}
    assert app.node == {"from": "/node"}
    assert app.fleet == {"from": "/fleet"}
    assert app.state_data == {"from": "/state"}


async def test_spawn_swallows_cancellation_in_its_done_callback(tmp_path):
    # A spawned task still pending at quit is cancelled by asyncio.run's
    # teardown, and Task.exception() raises CancelledError on a cancelled
    # task; the old retrieve-always callback therefore blew up itself and
    # printed an "Exception in callback" traceback over the restored
    # terminal. The loop's exception handler sees such a callback crash,
    # so capture through it and assert silence.
    app = _bare_app(tmp_path)
    loop = asyncio.get_running_loop()
    captured: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda lp, ctx: captured.append(ctx))
    try:
        holder: dict[str, Any] = {}

        async def park() -> None:
            holder["task"] = asyncio.current_task()
            await asyncio.Event().wait()  # parked until cancelled

        app._spawn(park())
        deadline = time.monotonic() + 5.0
        while "task" not in holder and time.monotonic() < deadline:
            await asyncio.sleep(0.001)
        task = holder["task"]
        # fires strictly after _spawn's own callback, so once this lands
        # any crash in that callback has already reached the handler
        settled = asyncio.Event()
        task.add_done_callback(lambda t: settled.set())
        task.cancel()
        await asyncio.wait_for(settled.wait(), 5.0)
        assert task.cancelled()
        assert not captured, captured
    finally:
        loop.set_exception_handler(previous)


def test_render_heat_future_run_lands_in_newest_bucket(tmp_path):
    # remote daemon clock skew can date a finish more than an hour into
    # this host's future; that must shade the newest cell, not crash
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.heat_data = {
        "j": [
            {"outcome": "failure", "finished_at": _iso_ago(-2 * 3600)},
            {"outcome": "success", "finished_at": _iso_ago(60)},
        ]
    }
    body = _txt(app.render_heat(paint, 110, 30))
    assert "activity heatmap" in body
    # both runs share the newest bucket: one cell at volume 2
    assert "▒" in body and "░" not in body


def test_render_heat_survives_an_outcome_key_the_ladder_lacks(
    tmp_path, monkeypatch
):
    # if an outcome key HEAT_RANK never learned does ship, the heatmap
    # paints it in the "unknown" ink rather than raising KeyError once a
    # frame and taking the dashboard down with it; the parity test above
    # fails the build on that drift, this covers the drift escaping anyway
    monkeypatch.setitem(tui.OUTCOME_KEY, "smote", "smote")
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.heat_data = {"j": [{"outcome": "smote", "finished_at": _iso_ago(60)}]}
    body = _txt(app.render_heat(paint, 110, 30))
    assert "activity heatmap" in body
    assert "░" in body  # the cell rendered, at volume 1
    assert [key for _, key in app._heat_runs("j")] == ["unknown"]


def test_render_press_full_grid(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    assert "loading upcoming scheduled runs" in _txt(
        app.render_press(paint, 110, 30)
    )
    fires = [0] * 60
    fires[0] = 3
    fires[15] = 1
    grid = [[0] * 60 for _ in range(24)]
    grid[0][0] = 3
    grid[9][15] = 1
    app.pressure = {
        "hours": 24,
        "total_fires": 4,
        "jobs": 5,
        "busiest_minute": {"minute": 0, "jobs": 3},
        "empty_minutes": list(range(1, 60)),
        "by_minute_fires": fires,
        "timezone": "UTC",
        "grid": grid,
    }
    app.press_suggest = {
        "hourly": {"expression": "17 * * * *"},
        "daily": {"expression": "17 3 * * *"},
    }
    app.press_dups = [
        {
            "expression": "0 * * * *",
            "count": 7,
            "jobs": ["dup-%d" % i for i in range(7)],
        }
    ]
    body = _txt(app.render_press(paint, 110, 40))
    assert "duplicate schedules" in body
    assert "+2 more" in body  # the >5 group preview
    assert "suggest" in body


def test_week_walks_local_jobs_on_the_frame_the_host_keeps(
    tmp_path, monkeypatch
):
    # the week calendar frames a utc: false job in the host clock, walks it
    # through _walk_fires (the fixed offset the host keeps, frame by
    # frame), and lists exactly the instants the aware walk in LOCAL_ZONE
    # lists
    from cronstable.cronexpr import LOCAL_ZONE
    from tests._helpers import _pin_host_zone

    _pin_host_zone(monkeypatch, "America/New_York")
    app = _bare_app(tmp_path)
    local = _job("loc", schedule="30 2 * * *", scheduled_in=None)
    local["utc"] = False
    zoned = _job("z", schedule="15 9 * * *", scheduled_in=None)
    app.jobs = [local, zoned]
    app.by_name = {"loc": local, "z": zoned}
    asked = []
    real = tui._walk_fires

    def recording(tab, zone, probe, end):
        asked.append(zone)
        return real(tab, zone, probe, end)

    def aware(tab, zone, probe, end):
        for when in tab.occurrences(probe.astimezone(zone)):
            if when >= end:
                return
            yield when

    monkeypatch.setattr(tui, "_walk_fires", recording)
    app._recompute_week()
    assert LOCAL_ZONE in asked and len(asked) == 2
    fast = app.week
    monkeypatch.setattr(tui, "_walk_fires", aware)
    app._recompute_week()
    assert app.week["items"] == fast["items"]
    assert [name for _when, name in fast["items"]].count("loc") == 7


def test_render_week_variants(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    assert "enumerating the week" in _txt(app.render_week(paint, 110, 30))
    start = datetime.datetime.now(datetime.UTC).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    app.week = {
        "items": [],
        "frequent": [],
        "start": start,
        "schedules": 0,
        "grid": [[0] * 24 for _ in range(7)],
    }
    assert "no runs scheduled" in _txt(app.render_week(paint, 110, 30))
    now = datetime.datetime.now(datetime.UTC)
    app.week = {
        "items": [
            (now + datetime.timedelta(hours=2), "future-job"),
            (now - datetime.timedelta(hours=2), "past-job"),
        ],
        "frequent": [("hum-job", 120, True)],
        "start": start,
        "schedules": 2,
        "grid": [[1] * 24 for _ in range(7)],
    }
    body = _txt(app.render_week(paint, 110, 40))
    assert "upcoming runs" in body and "background hum" in body
    assert "future-job" in body


def test_render_radar_variants(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.fetched_mono = time.monotonic()
    app.jobs = [
        _job("disabled", enabled=False),
        _job("running", running=True, scheduled_in=None),
    ]
    assert "no upcoming runs to show" in _txt(app.render_radar(paint, 110, 30))
    app.jobs = [
        _job("soon", scheduled_in=120.0),
        _job("null", scheduled_in=None),
    ]
    app.fetched_mono = time.monotonic()
    assert "1 upcoming" in _txt(app.render_radar(paint, 110, 30))


def test_render_node_variants(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.node = {"node_name": "n", "resources": None}
    assert "sampling unavailable" in _txt(app.render_node(paint, 110, 30))
    app.node = {
        "node_name": "n",
        "resources": {
            "cpu_percent": 12.5,
            "rss_bytes": 2048,
            "pids": 42,
            "host": "h",  # a non-numeric value renders as a string
        },
    }
    app.node_history = {
        "points": [[time.time() + i, 10.0 + i, 20.0 + i] for i in range(20)]
    }
    body = _txt(app.render_node(paint, 110, 30))
    assert "node: n" in body and "cpu" in body


def test_render_dags_index_variants(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.dags = []
    assert "no workflows configured" in _txt(app.render_dags(paint, 110, 30))
    app.dags = [
        {
            "name": "pipeline",
            "taskCount": 5,  # no tasks list -> falls back to taskCount
            "schedule": "0 * * * *",
            "latestRun": {"state": "failed"},
        }
    ]
    body = _txt(app.render_dags(paint, 110, 30))
    assert "pipeline" in body and "0 * * * *" in body
    assert "⚠" not in body


_NODE_A = (
    "host node-a runs a build at run engine level 1 and this workflow needs"
    " level 2; upgrade cronstable on that host"
)
_NODE_B = _NODE_A.replace("node-a", "node-b")


def test_fleet_warnings_reads_the_dag_entry():
    assert tui.fleet_warnings({"fleetWarnings": [_NODE_A]}) == [_NODE_A]
    # control characters and escapes never reach the frame
    assert tui.fleet_warnings(
        {"fleetWarnings": ["host \x1b[31mred\x1b[0m\nruns", "", 7]}
    ) == ["host red runs"]
    for entry in ({}, {"fleetWarnings": None}, {"fleetWarnings": "x"}, None):
        assert tui.fleet_warnings(entry) == []


def test_the_workflow_list_names_a_host_that_needs_an_upgrade(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.dags = [
        {"name": "deploy", "tasks": [], "fleetWarnings": [_NODE_A, _NODE_B]},
        {"name": "plain", "tasks": [], "fleetWarnings": [_NODE_A]},
        {"name": "quiet", "tasks": []},
    ]
    rows = [strip_ansi(row) for row in app.render_dags(paint, 110, 30)]
    lines = [row for row in rows if "⚠" in row]
    # one line under each workflow that has warnings: the first host, cut
    # to the panel, and how many more the drawer lists
    assert len(lines) == 2
    assert "⚠ host node-a runs a build at run engine level 1" in lines[0]
    assert "upgrade cronstable" not in lines[0]
    assert rows.index(lines[0]) == 1 + next(
        i for i, row in enumerate(rows) if "⧉ deploy" in row
    )
    # at a width that holds the whole line, the count follows it
    app.dags = [{"name": "d", "fleetWarnings": ["a b", "c", "d"]}]
    assert "⚠ a b (+2 more)" in _txt(app.render_dags(paint, 110, 30))


def test_the_workflow_drawer_lists_every_fleet_warning(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.dag_name = "deploy"
    app.dags = [{"name": "deploy", "fleetWarnings": [_NODE_A, _NODE_B]}]

    def held():
        """The rows between the title and the tabs."""
        rows = [strip_ansi(r) for r in app.render_dag_panel(paint, 70, 24)]
        tabs = next(i for i, row in enumerate(rows) if "xcom" in row)
        return rows[1:tabs]

    # every line in full, wrapped to the panel
    assert held()[0].startswith(" ⚠ host node-a runs a build")
    assert " ".join(row.strip() for row in held()) == (
        "⚠ " + _NODE_A + " ⚠ " + _NODE_B
    )
    assert all(len(row) <= 67 for row in held())
    # past a quarter of the panel's height the rest is cut to one line
    app.dags[0]["fleetWarnings"] = [_NODE_A] * 9
    assert len(held()) == 6 and held()[-1].endswith("…")
    # a workflow with none keeps its rows
    app.dags = [{"name": "deploy"}]
    assert held() == []


def test_render_mitigate_overflow_and_running(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.mitigate_names = ["job-%d" % i for i in range(8)]
    app.mitigate_label = "lots"
    app.mitigate_log = ["  ✓ start job-0", "  ✕ job-1 (HTTP 500)", "note"]
    app.mitigate_running = True
    body = _txt(app.render_mitigate(paint, 110, 30))
    assert "+2 more" in body
    assert "sending requests (a to stop)" in body


def test_render_sandbox_hashed_and_empty(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.inputs["sandbox"] = ""
    assert "enter a cron expression" in _txt(app.render_sandbox(paint, 110, 30))
    app.inputs["sandbox"] = "H * * * *"
    assert "based on the job name" in _txt(app.render_sandbox(paint, 110, 30))
    # a never-fires expression parses but lints with a finding
    app.inputs["sandbox"] = "0 0 30 2 *"
    body = _txt(app.render_sandbox(paint, 110, 40))
    assert "schedule preview" in body


def test_render_sandbox_reads_midnight_as_daily(tmp_path):
    # the sandbox runs the daemon's engine and describer, so the @midnight
    # nickname gets the @daily sentence and six upcoming midnights
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.inputs["sandbox"] = "@midnight"
    body = _txt(app.render_sandbox(paint, 110, 40))
    assert "Every day at midnight" in body
    assert "Custom schedule" not in body
    assert "upcoming runs (UTC):" in body
    assert body.count(" 00:00:00") == 6


def test_render_timeline_blast_and_empty(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.jobs = [
        _job(
            "bad",
            outcome="failure",
            exit_code=7,
            fail_reason="nope",
            duration=2.0,
        ),
    ]
    app.incident_set = ["bad"]
    body = _txt(app.render_timeline(paint, 110, 30))
    assert "blast radius" in body
    # fail-only with nothing failing shows the clear-filter hint
    app.jobs = [_job("fine", outcome="success")]
    app.timeline_fail_only = True
    assert "clear the filter" in _txt(app.render_timeline(paint, 110, 30))


# ===================================================================
#  Drawer and DAG-panel render paths
# ===================================================================
def test_drawer_logs_suffix_and_empty(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    # a no-output end: the daemon holds no run of the job
    tail = _stub_tail(app, [])
    tail.ended = "no-output"
    app.log_tail = tail
    assert "no run recorded yet" in _txt(app._drawer_logs(paint, 90, 12))
    # a still-open empty tail shows the waiting hint
    tail2 = _stub_tail(app, [])
    app.log_tail = tail2
    assert "waiting for output" in _txt(app._drawer_logs(paint, 90, 12))
    # no stream at all
    app.log_tail = None
    assert "no stream" in _txt(app._drawer_logs(paint, 90, 12))


def test_drawer_history_variants(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    # not loaded yet
    app.drawer_runs = None
    assert "loading run history" in _txt(app._drawer_history(paint, 80, 20))
    # empty run list
    app.drawer_runs = {"stats": {"total": 0}, "runs": []}
    assert "no run history yet" in _txt(app._drawer_history(paint, 80, 20))
    # full stats block with cpu line + a failure run with resources
    due = _iso_ago(30)
    app.drawer_runs = {
        "stats": {
            "total": 2,
            "success": 1,
            "failure": 1,
            "cancelled": 0,
            "unknown": 0,
            "success_rate": 0.5,
            "avg_duration": 2.0,
            "min_duration": 1.0,
            "max_duration": 3.0,
            "avg_cpu_seconds": 1.5,
            "max_rss_bytes": 4096,
        },
        "runs": [
            {
                "outcome": "failure",
                "started_at": _iso_ago(120),
                "duration": 3.0,
                "exit_code": 7,
                "fail_reason": "boom",
                "resources": {"cpu_total_seconds": 1.2},
            },
            {
                "outcome": "success",
                "started_at": _iso_ago(60),
                "duration": 1.0,
                "params": {"region": "us"},
                "suppliedParams": True,
                "triggeredBy": "release\x1b[2J",
            },
            {
                "outcome": "skipped",
                "started_at": None,
                "finished_at": due,
                "duration": None,
                "skip_reason": "paused",
            },
        ],
    }
    body = _txt(app._drawer_history(paint, 90, 24))
    assert "peak rss" in body and "exit 7" in body and "cpu" in body
    # a start that supplied values names its token, on that run alone
    assert body.count(" · by ") == 1 and " · by release\n" in body
    # a pause-skipped slot names its reason, stamped with its due time
    stamp = datetime.datetime.fromisoformat(due).astimezone()
    skipped = next(line for line in body.splitlines() if "skipped" in line)
    assert "skipped · paused" in skipped
    assert stamp.strftime("%m-%d %H:%M:%S") in skipped


def test_drawer_resources_variants(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.drawer_res = None
    loading = _txt(app._drawer_resources(paint, 80, 20))
    assert "loading resource data" in loading
    app.drawer_res = {"monitored": False}
    none_body = _txt(app._drawer_resources(paint, 80, 20))
    assert "no resource monitoring" in none_body
    app.drawer_res = {
        "monitored": True,
        "limits": None,
        "live": [_live_entry(40.0, 2048)],
        "runs": [
            {
                "started_at": _iso_ago(120),
                "resources": {
                    "cpu_total_seconds": 1.5,
                    "max_rss_bytes": 4096,
                },
            }
        ],
    }
    body = _txt(app._drawer_resources(paint, 90, 20))
    assert "live: 40% cpu · 2.0KiB rss" in body and "peak rss" in body
    # an uncapped job gets no caps line and no limits column
    assert "caps" not in body and "limits" not in body


def _live_entry(cpu_percent, rss_bytes, **extra):
    """One ``live`` entry of ``/jobs/{name}/resources``, the daemon's
    shape: the reading nests under ``current``."""
    entry = {
        "started_at": _iso_ago(10),
        "pid": 4242,
        "current": {
            "cpu_seconds": 1.0,
            "cpu_percent": cpu_percent,
            "rss_bytes": rss_bytes,
        },
        "series": [],
    }
    entry.update(extra)
    return entry


def _caps(**overrides):
    caps = {
        "cpu": 1.5,
        "memory_bytes": 512 * 1024 * 1024,
        "processes": 64,
        "required": True,
    }
    caps.update(overrides)
    return caps


def _limits_record(**overrides):
    """A run's ``limits`` record (LimitsRecord.to_dict)."""
    record = {
        "cpu": 1.5,
        "memory_bytes": 512 * 1024 * 1024,
        "processes": 64,
        "required": False,
        "enforced": True,
        "mechanism": "cgroup-v2",
        "unenforced": [],
        "reason": None,
        "refused": False,
        "memory_exceeded": False,
        "process_limit_hits": None,
        "peak_memory_bytes": None,
        "cpu_throttled_seconds": None,
    }
    record.update(overrides)
    return record


def test_caps_text_and_size_formatting():
    from cronstable.tui import caps_text, fmt_size

    assert caps_text(_caps()) == (
        "1.5 CPU · 512 MiB · 64 procs (required)"
    )
    assert caps_text(_caps(required=False)) == (
        "1.5 CPU · 512 MiB · 64 procs"
    )
    # each cap alone; a lifted cap (null) drops out
    assert caps_text({"cpu": 2.0, "memory_bytes": None}) == "2 CPU"
    assert caps_text({"cpu": 0.01}) == "0.01 CPU"
    assert caps_text({"cpu": 1000000.0}) == "1000000 CPU"
    assert caps_text({"memory_bytes": 1536 * 1024 * 1024}) == "1.5 GiB"
    assert caps_text({"processes": 1}) == "1 proc"
    # nothing capped, or not a payload at all
    assert caps_text({"required": True}) == ""
    assert caps_text(None) == "" and caps_text("1.5") == ""
    # foreign values never crash: bools, text, non-finite, huge ints
    assert caps_text(
        {
            "cpu": True,
            "memory_bytes": "512M",
            "processes": float("inf"),
        }
    ) == ""
    assert caps_text({"processes": 10**400}) == ""
    assert fmt_size(1023) == "1023 B"
    assert fmt_size(1024) == "1 KiB"
    assert fmt_size(2**30 - 1) == "1 GiB"
    assert fmt_size(1048552) == "1 MiB"
    assert fmt_size(2**50) == "1024 TiB"


def test_limit_marks_and_cells():
    from cronstable.tui import limit_cells, limit_marks

    assert limit_marks(None) == [] and limit_marks("x") == []
    assert limit_marks(_limits_record()) == []
    assert limit_marks(
        _limits_record(memory_exceeded=True, enforced=False)
    ) == ["memory cap", "caps off"]
    # an enforced run with nothing measured still says so
    assert limit_cells(_limits_record()) == [("caps on", "dim")]
    cells = limit_cells(
        _limits_record(
            memory_exceeded=True,
            peak_memory_bytes=512 * 1024 * 1024,
            cpu_throttled_seconds=3.25,
            process_limit_hits=1,
        )
    )
    assert cells == [
        ("memory cap", "fail"),
        ("kernel peak 512.0MiB", "dim"),
        ("throttled 3.2s", "dim"),
        ("1 process cap hit", "dim"),
    ]
    # zero throttling and zero hits stay quiet; the reason closes the row
    off = limit_cells(
        _limits_record(
            enforced=False,
            unenforced=["memory"],
            reason="cronstable runs in\nthe root cgroup",
            cpu_throttled_seconds=0.0,
            process_limit_hits=3,
        )
    )
    assert off == [
        ("caps off", "warn"),
        ("3 process cap hits", "dim"),
        ("cronstable runs in the root cgroup", "dim"),
    ]
    # an enforced record's reason is not shown
    assert limit_cells(_limits_record(reason="x")) == [("caps on", "dim")]


def test_paint_cells_cuts_to_the_budget(tmp_path):
    from cronstable.tui import paint_cells

    paint = _paint(_bare_app(tmp_path))
    cells = [("memory cap", "fail"), ("caps off", "warn"), ("tail", "dim")]
    whole = "memory cap · caps off · tail"
    assert strip_ansi(paint_cells(paint, cells, 80)) == whole
    assert strip_ansi(paint_cells(paint, cells, 28)) == whole

    def cut(budget):
        return strip_ansi(paint_cells(paint, cells, budget))

    # every cut ends in an ellipsis: the overflowing cell is cut short,
    # or a dim one follows the last whole cell when the next would show
    # under two characters
    assert cut(27) == "memory cap · caps off · ta…"
    assert cut(26) == "memory cap · caps off …"
    assert cut(22) == "memory cap · caps off…"
    assert cut(21) == "memory cap · caps of…"
    assert cut(15) == "memory cap …"
    assert cut(12) == "memory cap …"
    assert cut(11) == "memory cap…"
    assert cut(4) == "mem…"
    assert cut(1) == "…"
    assert paint_cells(paint, cells, 15).endswith(paint.style(" …", "dim"))
    assert paint_cells(paint, cells, 0) == ""
    assert paint_cells(paint, cells, -5) == ""
    for budget in range(28):
        text = cut(budget)
        assert text_width(text) <= budget
        assert text.endswith("…") or (budget == 0 and text == "")
    # a lone cell needs no room for a closing ellipsis
    assert strip_ansi(paint_cells(paint, [("caps on", "dim")], 7)) == (
        "caps on"
    )


def test_drawer_resources_caps_line_and_run_limits(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.drawer_res = {
        "monitored": True,
        "interval": 2.0,
        "limits": _caps(),
        "live": [_live_entry(87.5, 5 * 1024 * 1024)],
        "runs": [
            {
                "started_at": _iso_ago(300),
                "resources": {
                    "cpu_total_seconds": 2.0,
                    "max_rss_bytes": 4096,
                },
            },
            {
                "started_at": _iso_ago(200),
                "resources": {
                    "cpu_total_seconds": 1.5,
                    "max_rss_bytes": 4096,
                },
                "limits": _limits_record(
                    memory_exceeded=True,
                    peak_memory_bytes=512 * 1024 * 1024,
                    cpu_throttled_seconds=4.0,
                ),
            },
            {
                "started_at": _iso_ago(100),
                "resources": None,
                "limits": _limits_record(
                    enforced=False,
                    unenforced=["cpu", "memory", "processes"],
                    reason="cronstable runs in the root cgroup",
                ),
            },
        ],
    }
    rows = [strip_ansi(r) for r in app._drawer_resources(paint, 90, 20)]
    assert rows[0] == " caps  1.5 CPU · 512 MiB · 64 procs (required)"
    assert rows[1] == " live: 88% cpu · 5.0MiB rss"
    assert rows[2].split() == ["started", "cpu", "peak", "rss", "limits"]
    # newest first: caps off with its reason (no usage: dashes), then
    # the memory-cap kill with the kernel's peak and throttled time,
    # then an uncapped run with no limits cell at all
    assert rows[3].endswith(
        "—         —         caps off · cronstable runs in the root cgroup"
    )
    assert rows[4].endswith(
        "1.5s      4.0KiB    memory cap · kernel peak 512.0MiB"
        " · throttled 4.0s"
    )
    assert rows[5].endswith("2.0s      4.0KiB")
    assert len(rows) == 6


def test_drawer_resources_caps_without_monitoring(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    # a capped job that has not run yet: its caps, then the hint
    app.drawer_res = {
        "monitored": False,
        "interval": None,
        "limits": _caps(required=False),
        "live": [],
        "runs": [],
    }
    rows = [strip_ansi(r) for r in app._drawer_resources(paint, 90, 20)]
    assert rows == [
        " caps  1.5 CPU · 512 MiB · 64 procs",
        "  this job has no resource monitoring",
        "  (set monitorResources: true on the job)",
    ]
    # with runs: each run's limits record under the hint
    app.drawer_res = {
        "monitored": False,
        "interval": None,
        "limits": _caps(),
        "live": [],
        "runs": [
            {
                "started_at": _iso_ago(200),
                "resources": None,
                "limits": _limits_record(
                    peak_memory_bytes=100 * 1024 * 1024
                ),
            },
            {"started_at": _iso_ago(150), "resources": None},
            {
                "started_at": None,
                "resources": None,
                "limits": _limits_record(memory_exceeded=True),
            },
        ],
    }
    rows = [strip_ansi(r) for r in app._drawer_resources(paint, 90, 20)]
    assert rows[0].startswith(" caps  1.5 CPU") and "(required)" in rows[0]
    assert "no resource monitoring" in rows[1]
    assert "monitorResources: true" in rows[2]
    assert rows[3] == ""
    assert rows[4].split() == ["started", "limits"]
    # newest first; a run without a limits record is left out, and an
    # unreadable stamp shows ?
    assert rows[5] == pad_to(" ?", 18) + "memory cap"
    assert rows[6].endswith("kernel peak 100.0MiB")
    assert len(rows) == 7
    # the body slices and scrolls like the monitored one
    assert len(app._drawer_resources(paint, 90, 6)) == 6
    app.panel_scroll = 5
    rows = [strip_ansi(r) for r in app._drawer_resources(paint, 90, 6)]
    assert rows[-1].endswith("kernel peak 100.0MiB") and len(rows) == 6
    assert app.panel_scroll == 1
    # an uncapped, unmonitored job keeps the bare hint
    app.drawer_res = {"monitored": False, "limits": None, "runs": []}
    assert [
        strip_ansi(r) for r in app._drawer_resources(paint, 90, 20)
    ] == [
        "  this job has no resource monitoring",
        "  (set monitorResources: true on the job)",
    ]


def test_drawer_resources_live_line_shapes(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)

    def live_line(live):
        app.drawer_res = {"monitored": True, "live": live, "runs": []}
        return strip_ansi(app._drawer_resources(paint, 90, 20)[0])

    # the daemon's shape: the newest instance's reading under "current"
    assert live_line(
        [_live_entry(5.0, 1024), _live_entry(42.0, 2048)]
    ) == " live: 42% cpu · 2.0KiB rss"
    # a flat entry reads as is
    assert live_line([{"cpu_percent": 4.0, "rss_bytes": 1024}]) == (
        " live: 4.0% cpu · 1.0KiB rss"
    )
    # sampled series but no reading yet, and foreign shapes: dashes
    assert live_line([_live_entry(1.0, 1, current=None)]) == (
        " live: — cpu · — rss"
    )
    assert live_line(["junk"]) == " live: — cpu · — rss"
    assert live_line({"cpu_percent": 9.0}) == " live: — cpu · — rss"
    # no running instance: no live line, the header leads
    assert live_line([]).split() == ["started", "cpu", "peak", "rss"]


def test_drawer_resources_narrow_widths_fit(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    long_reason = "could not set memory.swap.max: " + "x" * 200
    app.drawer_res = {
        "monitored": True,
        "limits": _caps(cpu=0.25),
        "live": [_live_entry(100.0, 1023 * 1024 * 1024)],
        "runs": [
            {
                "started_at": _iso_ago(60),
                "resources": {
                    "cpu_total_seconds": 1234.5,
                    "max_rss_bytes": 1023 * 1024 * 1024,
                },
                "limits": _limits_record(
                    enforced=False,
                    memory_exceeded=True,
                    reason=long_reason,
                    peak_memory_bytes=2**40,
                ),
            }
        ],
    }
    payloads = (app.drawer_res, dict(app.drawer_res, monitored=False))
    job = _job("capped", outcome="success")
    app.jobs = [job]
    app.by_name = {"capped": job}
    app.drawer_job = "capped"
    app.drawer_tab = "resources"
    # the drawer is never narrower than 46 columns; every row fits
    # inside its border there and wider
    for payload in payloads:
        app.drawer_res = payload
        for width in (46, 60, 90):
            rows = app._drawer_resources(paint, width, 20)
            assert any("memor" in strip_ansi(r) for r in rows)
            for row in rows:
                assert text_width(strip_ansi(row)) <= width - 1
    # limits too long for the limits column move to their own row under
    # the run, and no run fills the column, so it has no header
    app.drawer_res = payloads[0]
    rows = [strip_ansi(r) for r in app._drawer_resources(paint, 48, 20)]
    assert rows[2].split() == ["started", "cpu", "peak", "rss"]
    assert rows[3].endswith("1234.5s   1023.0MiB")
    assert rows[4] == " " * 18 + "memory cap · caps off · ker…"
    assert len(rows) == 5
    wide = [strip_ansi(r) for r in app._drawer_resources(paint, 60, 20)]
    assert wide[2].split()[-1] == "rss" and len(wide) == 5
    assert wide[4] == (
        " " * 18 + "memory cap · caps off · kernel peak 1.0…"
    )
    # far narrower still renders, without crashing
    for payload in payloads:
        app.drawer_res = payload
        for width in (0, 1, 5, 12, 30):
            app._drawer_resources(paint, width, 20)
            app.render_drawer_panel(paint, width, 24)


def test_drawer_resources_limits_column_never_shows_less(tmp_path):
    from cronstable.tui import limit_cells, paint_cells

    app = _bare_app(tmp_path)
    paint = _paint(app)
    long_limits = _limits_record(
        memory_exceeded=True,
        peak_memory_bytes=512 * 1024 * 1024,
        cpu_throttled_seconds=4.0,
    )
    short_limits = _limits_record(peak_memory_bytes=200 * 1024 * 1024)
    whole = "memory cap · kernel peak 512.0MiB · throttled 4.0s"
    app.drawer_res = {
        "monitored": True,
        "limits": _caps(),
        "live": [],
        "runs": [
            {
                "started_at": _iso_ago(200),
                "resources": {
                    "cpu_total_seconds": 1.0,
                    "max_rss_bytes": 4096,
                },
                "limits": short_limits,
            },
            {
                "started_at": _iso_ago(100),
                "resources": {
                    "cpu_total_seconds": 2.0,
                    "max_rss_bytes": 4096,
                },
                "limits": long_limits,
            },
        ],
    }
    job = _job("capped", outcome="failure", exit_code=137)
    app.jobs = [job]
    app.by_name = {"capped": job}
    app.drawer_job = "capped"
    app.drawer_tab = "resources"
    # (terminal columns, drawer width, a "limits" header, the long run
    # in the column, the short run in the column)
    layouts = (
        (94, 56, False, False, False),
        (100, 60, True, False, True),
        (120, 72, True, False, True),
        (150, 90, True, True, True),
    )
    for cols, width, header, long_in, short_in in layouts:
        assert tui.drawer_widths(cols)[0] == width
        screen = [
            strip_ansi(r)[cols - width :].rstrip()
            for r in app._compose_drawer(paint, [], cols, 24, "drawer")
        ]
        # past the title, tabs, rule and caps line: the column header
        body = [r for r in screen if r][4:]
        assert body[0].split()[:2] == ["started", "cpu"]
        assert (body[0].split()[-1] == "limits") is header
        # a run's limits never show less than its own row would
        for limits, in_column in (
            (long_limits, long_in),
            (short_limits, short_in),
        ):
            cells = limit_cells(limits)
            wrapped = strip_ansi(paint_cells(paint, cells, width - 20))
            if in_column:
                assert any(r.endswith("4.0KiB    " + wrapped) for r in body)
            else:
                assert " " * 18 + wrapped in body
    # the long run reads whole on its own row from a 72-column drawer
    screen = [
        strip_ansi(r)[48:].rstrip()
        for r in app._compose_drawer(paint, [], 120, 24, "drawer")
    ]
    assert " " * 18 + whole in screen


def _capped_resource_runs(count):
    """``count`` monitored runs a minute apart, oldest first.  Each
    limits record is too wide for an 80-column terminal's limits
    column, so every run takes two rows there."""
    return [
        {
            "started_at": _iso_ago(60 * (count - k)),
            "resources": {
                "cpu_total_seconds": 101.0 + k,
                "max_rss_bytes": 4096,
            },
            "limits": _limits_record(
                peak_memory_bytes=200 * 1024 * 1024,
                cpu_throttled_seconds=0.5,
            ),
        }
        for k in range(count)
    ]


async def test_drawer_resources_scrolls_whole_runs(tmp_path):
    from cronstable.tui import short_stamp

    app = _bare_app(tmp_path)
    paint = _paint(app)
    runs = _capped_resource_runs(20)
    app.drawer_res = {
        "monitored": True,
        "limits": _caps(),
        "live": [],
        "runs": runs,
    }
    job = _job("capped", outcome="success")
    app.jobs = [job]
    app.by_name = {"capped": job}
    app.drawer_job = "capped"
    app.drawer_tab = "resources"
    stamps = [short_stamp(run["started_at"]) for run in runs]
    assert len(set(stamps)) == 20
    wrap = " " * 18 + "kernel peak 200.0MiB"

    def view():
        """The stamps of the runs on an 80x24 screen, top to bottom."""
        # the drawer's text starts after the 31-cell gutter and the
        # border; the column header sits under the title, tabs, rule
        # and caps line
        screen = [
            strip_ansi(r)[32:].rstrip()
            for r in app._compose_drawer(paint, [], 80, 24, "drawer")
        ]
        assert screen[4].split()[:2] == ["started", "cpu"]
        body = [r for r in screen[5:] if r]
        # every run row has its wrap row right under it
        assert len(body) % 2 == 0
        assert all(r.startswith(wrap) for r in body[1::2])
        assert not any(r.startswith(" " * 18) for r in body[::2])
        return [r[1:12] for r in body[::2]]

    # 9 of the 20 runs fit, newest first
    assert view() == stamps[:10:-1]
    # PgDn past the end stops at the view with the oldest run and
    # without the newest; one step back moves the view by one run
    await app._key_drawer("pgdn")
    await app._key_drawer("pgdn")
    assert view() == stamps[8::-1]
    assert stamps[0] in view() and stamps[-1] not in view()
    assert app.panel_scroll == 11
    await app._key_drawer("k")
    assert view() == stamps[9:0:-1]
    # switching tabs starts the scroll over
    await app._key_drawer("tab")
    await app._key_drawer("shift+tab")
    assert view() == stamps[:10:-1]


def test_scrolled_entries_keep_each_entry_whole(tmp_path):
    app = _bare_app(tmp_path)
    entries = [["a1", "a2"], ["b"], ["c1", "c2"]]

    def view(scroll, available):
        app.panel_scroll = scroll
        rows = app._scrolled_entries(entries, available)
        return rows, app.panel_scroll

    # everything fits: no scroll
    assert view(5, 9) == (["a1", "a2", "b", "c1", "c2"], 0)
    # an entry that would cross the bottom edge is left out
    assert view(0, 4) == (["a1", "a2", "b"], 0)
    # the scroll stops at the longest tail that fits whole
    assert view(9, 4) == (["b", "c1", "c2"], 1)
    assert view(9, 2) == (["c1", "c2"], 2)
    # an entry taller than the whole body shows its top rows
    assert view(0, 1) == (["a1"], 0)
    assert view(9, 1) == (["c1"], 2)
    # no room, or nothing to show
    assert view(3, 0) == ([], 2)
    assert view(3, -2) == ([], 2)
    app.panel_scroll = 4
    assert app._scrolled_entries([], 5) == [] and app.panel_scroll == 0


def _history_with_limits():
    """A ``/jobs/{name}/runs`` payload, oldest first: a memory-cap kill,
    a kill whose CPU cap was off, a run with caps off, an enforced
    run."""
    reason = "memory limit exceeded (512 MiB)"
    return {
        "stats": {"total": 4, "success_rate": 0.5},
        "runs": [
            {
                "outcome": "failure",
                "started_at": _iso_ago(400),
                "duration": 3.0,
                "exit_code": 137,
                "fail_reason": reason,
                "resources": {"cpu_total_seconds": 1.2},
                "limits": _limits_record(memory_exceeded=True),
            },
            {
                "outcome": "failure",
                "started_at": _iso_ago(300),
                "duration": 2.0,
                "exit_code": 137,
                "fail_reason": reason,
                "limits": _limits_record(
                    memory_exceeded=True,
                    enforced=False,
                    unenforced=["cpu"],
                ),
            },
            {
                "outcome": "success",
                "started_at": _iso_ago(200),
                "duration": 1.0,
                "limits": _limits_record(
                    enforced=False, reason="cronstable runs in the root"
                ),
            },
            {
                "outcome": "success",
                "started_at": _iso_ago(100),
                "duration": 1.0,
                "limits": _limits_record(),
            },
        ],
    }


def test_drawer_history_limit_markers(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.drawer_runs = _history_with_limits()
    raw = app._drawer_history(paint, 130, 24)
    rows = [strip_ansi(r) for r in raw]
    newest, unenforced, both, killed = rows[-4:]
    # the first marker takes the duration bar's slot, in its own ink
    assert killed.endswith(
        "3.0s    memory cap    exit 137 · memory limit exceeded (512 MiB)"
        " · 1.2s cpu"
    )
    assert paint.style(pad_to("memory cap", 13), "fail") in raw[-1]
    assert unenforced.endswith("1.0s    caps off     ")
    assert paint.style(pad_to("caps off", 13), "warn") in raw[-3]
    # a second marker goes before the free-form reason, which a narrow
    # drawer trims first
    assert both.endswith(
        "2.0s    memory cap    exit 137 · caps off"
        " · memory limit exceeded (512 MiB)"
    )
    # an enforced run without a hit keeps its bar and carries no marker
    assert "▪" in newest
    assert "caps" not in newest and "memory cap" not in newest


def test_drawer_history_markers_at_80_columns(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.drawer_runs = _history_with_limits()
    job = _job("capped", outcome="failure", exit_code=137)
    app.jobs = [job]
    app.by_name = {"capped": job}
    app.drawer_job = "capped"
    app.drawer_tab = "history"
    # an 80-column terminal gives a 48-column drawer; the drawer's text
    # starts after the 31-cell gutter and the border
    assert tui.drawer_widths(80) == (48, 32)
    screen = [
        strip_ansi(r)[32:]
        for r in app._compose_drawer(paint, [], 80, 24, "drawer")
    ]
    runs = [r for r in screen if r.strip()][-4:]
    newest, unenforced, both, killed = runs
    assert "3.0s    memory cap" in killed
    assert "2.0s    memory cap" in both
    assert "1.0s    caps off" in unenforced
    assert "caps" not in newest and "▪" in newest
    for row in runs:
        assert text_width(row) <= 47


def _check(**limits):
    """A run's ``verification`` result with the check's own limits
    record."""
    return {
        "outcome": "failure",
        "exit_code": -9,
        "fail_reason": "memory limit exceeded (96 MiB)",
        "limits": _limits_record(**limits),
    }


def test_run_marks_add_a_check_memory_kill():
    from cronstable.tui import LIMIT_MARK_COLOR, run_marks

    killed = _check(memory_exceeded=True)
    assert run_marks(None) == [] and run_marks("x") == []
    assert run_marks({"limits": _limits_record()}) == []
    # the check's marker leads when the run's own caps are fine, and
    # comes second otherwise
    assert run_marks(
        {"limits": _limits_record(), "verification": killed}
    ) == ["check memory cap"]
    assert run_marks({"verification": killed}) == ["check memory cap"]
    assert run_marks(
        {"limits": _limits_record(enforced=False), "verification": killed}
    ) == ["caps off", "check memory cap"]
    assert run_marks(
        {
            "limits": _limits_record(memory_exceeded=True, enforced=False),
            "verification": killed,
        }
    ) == ["memory cap", "check memory cap", "caps off"]
    # a check within its cap, an uncapped check, an older daemon's
    # result, or a foreign shape adds nothing
    for verification in (
        _check(),
        {"outcome": "success", "limits": None},
        {"outcome": "success"},
        {"outcome": "failure", "limits": "memory_exceeded"},
        "failure",
        None,
    ):
        assert run_marks(
            {"limits": _limits_record(), "verification": verification}
        ) == []
    assert LIMIT_MARK_COLOR["check memory cap"] == "fail"


def test_drawer_history_check_memory_marker(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    reason = "verification failed: memory limit exceeded (96 MiB)"
    killed = _check(memory_exceeded=True)
    app.drawer_runs = {
        "stats": {"total": 3, "success_rate": 1 / 3},
        "runs": [
            {
                "outcome": "failure",
                "started_at": _iso_ago(300),
                "duration": 2.0,
                "exit_code": 0,
                "fail_reason": reason,
                "limits": _limits_record(enforced=False, unenforced=["cpu"]),
                "verification": killed,
            },
            {
                "outcome": "failure",
                "started_at": _iso_ago(200),
                "duration": 2.0,
                "exit_code": 0,
                "fail_reason": reason,
                "limits": _limits_record(),
                "verification": killed,
            },
            {
                "outcome": "success",
                "started_at": _iso_ago(100),
                "duration": 1.0,
                "limits": _limits_record(),
                "verification": dict(_check(), outcome="success"),
            },
        ],
    }
    raw = app._drawer_history(paint, 140, 24)
    newest, check_only, both = [strip_ansi(r) for r in raw[-3:]]
    # with the run's own caps fine, the check's marker takes the bar's
    # slot; it is wider than the bar, so every row's slot widens
    assert check_only.endswith("2.0s    check memory cap  exit 0 · " + reason)
    assert paint.style(pad_to("check memory cap", 17), "fail") in raw[-2]
    # behind the run's own marker it goes before the reason
    assert both.endswith(
        "2.0s    caps off          exit 0 · check memory cap · " + reason
    )
    assert check_only.index("exit 0") == both.index("exit 0")
    # a check within its cap leaves the bar in place
    assert "▪" in newest and "check" not in newest
    # an 80-column terminal shows the whole marker, and every row fits
    # its 48-column drawer
    job = _job("checked", outcome="failure", exit_code=0)
    app.jobs = [job]
    app.by_name = {"checked": job}
    app.drawer_job = "checked"
    app.drawer_tab = "history"
    screen = [
        strip_ansi(r)[32:]
        for r in app._compose_drawer(paint, [], 80, 24, "drawer")
    ]
    runs = [r for r in screen if r.strip()][-3:]
    assert "2.0s    check memory cap" in runs[1]
    assert "2.0s    caps off" in runs[2]
    for row in runs:
        assert text_width(row) <= 47


def test_drawer_schedule_variants(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    # an @reboot job has no upcoming runs but its own note
    reboot = _job("boot", schedule="@reboot", scheduled_in=None)
    app.jobs = [reboot]
    app.by_name = {"boot": reboot}
    app.drawer_job = "boot"
    assert "runs once, when cronstable starts" in _txt(
        app._drawer_schedule(paint, 60, 24)
    )
    # a resolved H schedule with a timezone and shipped findings
    tz_job = _job("tz", schedule="H * * * *", scheduled_in=45.0)
    tz_job["schedule_resolved"] = "18 * * * *"
    tz_job["timezone"] = "America/New_York"
    tz_job["utc"] = False
    tz_job["schedule_findings"] = [
        {"code": "uneven", "level": "warning", "message": "uneven cadence"}
    ]
    app.jobs = [tz_job]
    app.by_name = {"tz": tz_job}
    app.drawer_job = "tz"
    app.fetched_mono = time.monotonic()
    body = _txt(app._drawer_schedule(paint, 70, 24))
    assert "resolves to 18 * * * *" in body
    assert "next runs:" in body
    assert "uneven cadence" in body
    assert "server reports: next run" in body


def test_render_drawer_panel_dispatches_tabs(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    job = _job("d", outcome="success")
    app.jobs = [job]
    app.by_name = {"d": job}
    app.drawer_job = "d"
    for tab in ("logs", "history", "resources", "schedule"):
        app.drawer_tab = tab
        rows = app.render_drawer_panel(paint, 70, 24)
        assert any(strip_ansi(r).strip() for r in rows)


def test_dag_panel_tabs_render(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.dag_name = "pipeline"
    app.dags = [
        {
            "name": "pipeline",
            "tasks": [
                {"id": "extract", "dependsOn": []},
                {"id": "load", "dependsOn": "extract"},  # string dep form
                {"id": "report", "dependsOn": ["load"]},
            ],
        }
    ]
    # runs tab: empty then populated
    app.dag_tab = "runs"
    app.dag_runs = []
    assert "no runs yet" in _txt(app.render_dag_panel(paint, 70, 24))
    app.dag_runs = [
        {"runKey": "manual-1", "state": "running", "createdAt": time.time()}
    ]
    assert "manual-1" in _txt(app.render_dag_panel(paint, 70, 24))

    # graph tab lays out layers with edges
    app.dag_tab = "graph"
    app.dag_run = {
        "tasks": {
            "extract": {"state": "success"},
            "load": {"state": "running"},
        }
    }
    graph = _txt(app.render_dag_panel(paint, 70, 24))
    assert "extract" in graph and ("─▶" in graph or "->" in graph)

    # tasks tab: no run key -> hint; then a run with an awaiting gate
    app.dag_tab = "tasks"
    app.dag_run_key = None
    assert "select a run in the Runs tab" in _txt(app.render_dag_panel(paint, 70, 24))
    app.dag_run_key = "manual-1"
    app.dag_run = {
        "tasks": {
            "extract": {"state": "success", "attempt": 0},
            "approve": {
                "state": "running",
                "awaitingApproval": True,
                "attempts": 1,
            },
        }
    }
    tasks = _txt(app.render_dag_panel(paint, 70, 24))
    assert "awaiting" in tasks and "a approve" in tasks

    # xcom tab: no run key, loading, values, and empty
    app.dag_tab = "xcom"
    app.dag_run_key = None
    assert "select a run in the Runs tab" in _txt(app.render_dag_panel(paint, 70, 24))
    app.dag_run_key = "manual-1"
    app.dag_xcom = None
    assert "loading task outputs" in _txt(app.render_dag_panel(paint, 70, 24))
    app.dag_xcom = {"xcom": {"rows": 42}}
    assert "rows" in _txt(app.render_dag_panel(paint, 70, 24))
    app.dag_xcom = {"xcom": {}}
    assert "no task outputs" in _txt(app.render_dag_panel(paint, 70, 24))

    # logs tab: no tail selected
    app.dag_tab = "logs"
    app.dag_task_tail = None
    assert "select a task in the Tasks tab" in _txt(app.render_dag_panel(paint, 70, 24))
    tail = _stub_tail(app, [])
    tail.ended = "no-output"
    app.dag_task_tail = tail
    assert "no output" in _txt(app.render_dag_panel(paint, 70, 24))


def test_dag_graph_no_task_metadata(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.dag_name = "empty"
    app.dags = [{"name": "empty"}]
    app.dag_tab = "graph"
    assert "no task metadata" in _txt(app.render_dag_panel(paint, 70, 24))


def test_dag_graph_reverse_chain_exceeds_recursion_limit(tmp_path):
    app = _bare_app(tmp_path)
    dag = {
        "tasks": [
            {
                "id": "t%04d" % i,
                "dependsOn": ["t%04d" % (i - 1)] if i else [],
            }
            for i in reversed(range(2000))
        ]
    }
    rows = app._dag_graph_tab(_paint(app), dag, 70, 5)
    assert len(rows) == 5
    assert strip_ansi(rows[0]).strip() == "0 [t0000]"
    assert strip_ansi(rows[1]).strip() == "1 [t0001]"
    assert "t0000" in strip_ansi(rows[2])
    assert "t0001" in strip_ansi(rows[2])
    assert strip_ansi(rows[3]).strip() == "2 [t0002]"


@pytest.mark.parametrize("shape", ["chain", "wide", "fanin"])
def test_dag_graph_repaint_work_fits_viewport(tmp_path, monkeypatch, shape):
    class CountedTasks(list):
        visits = 0

        def __iter__(self):
            for task in super().__iter__():
                self.visits += 1
                yield task

    count = 2000
    tasks = CountedTasks(
        {
            "id": "t%04d" % i,
            "dependsOn": ["t%04d" % (i - 1)] if i and shape == "chain" else [],
        }
        for i in range(count)
    )
    if shape == "fanin":
        tasks[-1]["dependsOn"] = ["t%04d" % i for i in range(count - 1)]
    run_tasks = CountedTasks(
        {"key": "t%04d" % i, "state": "running"} for i in range(count)
    )
    app = _bare_app(tmp_path)
    app.dag_run = {"tasks": run_tasks}
    dag = {"tasks": tasks}
    paint = _paint(app)
    style_calls = 0
    original_style = paint.style

    def style(*args, **kwargs):
        nonlocal style_calls
        style_calls += 1
        return original_style(*args, **kwargs)

    monkeypatch.setattr(paint, "style", style)
    width, height = 80, 20
    first = app._dag_graph_tab(paint, dag, width, height)
    assert 0 < len(first) <= height
    assert style_calls <= 5 * height + 2 * width
    visits = tasks.visits, run_tasks.visits
    for _ in range(3):
        style_calls = 0
        assert app._dag_graph_tab(paint, dag, width, height) == first
        assert style_calls <= 5 * height + 2 * width
    assert (tasks.visits, run_tasks.visits) == visits


@pytest.mark.parametrize("dict_form", [False, True])
def test_dag_graph_preserves_layers_and_dependency_order(tmp_path, dict_form):
    tasks = {
        "sink": {"depends_on": ["middle", "root"]},
        "orphan": {"dependsOn": "missing"},
        "middle": {"dependsOn": "root"},
        "root": {},
        "alone": None,
    }
    if not dict_form:
        tasks = [dict(value or {}, name=key) for key, value in tasks.items()]
    app = _bare_app(tmp_path)
    app.prefs["ascii"] = True
    rows = app._dag_graph_tab(_paint(app), {"tasks": tasks}, 120, 20)
    assert [strip_ansi(row).rstrip() for row in rows] == [
        " 0 [alone] [root]",
        " 1 [middle] [orphan]",
        "     root -> middle",
        "     missing -> orphan",
        " 2 [sink]",
        "     middle -> sink",
        "     root -> sink",
    ]


@pytest.mark.parametrize("dict_form", [False, True])
def test_dag_graph_cache_tracks_metadata_and_run_updates(tmp_path, dict_form):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    dag = {"tasks": [{"id": "root"}, {"id": "child", "dependsOn": "root"}]}
    state = {"key": "root", "state": "running"}
    app.dag_run = {"tasks": {"root": state} if dict_form else [state]}
    assert "[root running]" in _txt(app._dag_graph_tab(paint, dag, 80, 20))
    state["state"] = "success"
    app.prefs["ascii"] = True
    rows = app._dag_graph_tab(paint, dag, 80, 20)
    assert "[root success]" in _txt(rows)
    assert "root -> child" in _txt(rows)

    state = {"key": "child", "state": "failed"}
    app.dag_run = {"tasks": {"child": state} if dict_form else [state]}
    dag["tasks"] = [{"id": "root", "dependsOn": "child"}, {"id": "child"}]
    rows = app._dag_graph_tab(paint, dag, 80, 20)
    assert strip_ansi(rows[0]).strip() == "0 [child failed]"
    assert strip_ansi(rows[1]).strip() == "1 [root]"
    assert "child -> root" in _txt(rows)


def test_dag_graph_names_a_non_default_trigger_rule_on_the_first_edge(
    tmp_path,
):
    tasks = [
        {"id": "full", "triggerRule": "all_success"},
        {"id": "incremental"},
        {
            "id": "publish",
            "dependsOn": ["full", "incremental"],
            "triggerRule": "none_failed_min_one_success",
        },
        {"id": "plain", "dependsOn": ["full"], "triggerRule": "all_success"},
    ]
    app = _bare_app(tmp_path)
    app.prefs["ascii"] = True
    rows = app._dag_graph_tab(_paint(app), {"tasks": tasks}, 120, 20)
    assert [strip_ansi(row).rstrip() for row in rows] == [
        " 0 [full] [incremental]",
        " 1 [plain] [publish]",
        "     full -> plain",
        "     full -> publish · none_failed_min_one_success",
        "     incremental -> publish",
    ]


def test_dag_graph_names_a_task_s_when_comparisons(tmp_path):
    tasks = [
        {"id": "extract"},
        # a root has no edge, so its comparisons get a row of their own
        {"id": "full", "when": [{"param": "mode", "equals": "full"}]},
        {
            "id": "incremental",
            "dependsOn": ["extract"],
            "when": [
                {"param": "mode", "notEquals": "full"},
                {
                    "xcom": {"task": "extract", "key": "row_count"},
                    "notIn": ["0", ""],
                },
            ],
        },
        {
            "id": "publish",
            "dependsOn": ["full", "incremental"],
            "triggerRule": "none_failed_min_one_success",
            "when": [{"param": "dry", "in": [False, 2, 0.5]}],
        },
    ]
    app = _bare_app(tmp_path)
    app.prefs["ascii"] = True
    rows = app._dag_graph_tab(_paint(app), {"tasks": tasks}, 160, 20)
    assert [strip_ansi(row).rstrip() for row in rows] == [
        " 0 [extract] [full]",
        "     full · when param mode equals full",
        " 1 [incremental]",
        "     extract -> incremental · when param mode notEquals full; "
        "xcom extract/row_count notIn 0,",
        " 2 [publish]",
        "     full -> publish · none_failed_min_one_success · when param dry "
        "in false, 2, 0.5",
        "     incremental -> publish",
    ]
    # the marker is cut with the row it sits on
    narrow = app._dag_graph_tab(_paint(app), {"tasks": tasks}, 40, 20)
    assert all(text_width(strip_ansi(row)) <= 36 for row in narrow)


@pytest.mark.parametrize(
    "when, text",
    [
        ([{"param": "mode", "equals": "full"}], "param mode equals full"),
        ([{"param": "n", "notIn": [1, 2]}], "param n notIn 1, 2"),
        ([{"param": "dry", "equals": True}], "param dry equals true"),
        (
            [{"xcom": {"task": "a", "key": "k"}, "in": ["x", "y"]}],
            "xcom a/k in x, y",
        ),
        (
            [{"param": "a", "equals": "1"}, {"param": "b", "notEquals": "2"}],
            "param a equals 1; param b notEquals 2",
        ),
        # an ordering comparison carries one number
        ([{"param": "n", "lessThan": 10}], "param n lessThan 10"),
        ([{"param": "n", "lessThanOrEqual": 0.5}], "param n lessThanOrEqual 0.5"),
        (
            [{"xcom": {"task": "a", "key": "rows"}, "greaterThan": 0}],
            "xcom a/rows greaterThan 0",
        ),
        (
            [{"param": "n", "greaterThanOrEqual": -1}],
            "param n greaterThanOrEqual -1",
        ),
        # an XCom comparison value can hold a line break: the phrase is
        # one line
        (
            [{"xcom": {"task": "a", "key": "k"}, "equals": "two\nlines\r\n"}],
            "xcom a/k equals two lines",
        ),
        ([], ""),
        (None, ""),
        ("mode", ""),
        ([None, "x"], ""),
    ],
)
def test_when_text(when, text):
    assert tui.when_text(when) == text


def test_dag_tasks_tab_shows_a_condition_skip(tmp_path):
    app = _bare_app(tmp_path)
    app.dag_run_key = "manual-1"
    app.dag_run = {
        "tasks": {
            "full": {
                "state": "skipped",
                "skipReason": {
                    "kind": "condition",
                    "detail": "param mode equals full: the value is inc",
                },
            },
        }
    }
    rows = [
        strip_ansi(row).rstrip()
        for row in app._dag_tasks_tab(_paint(app), 120, 20)
    ]
    assert rows[1].endswith(" · param mode equals full: the value is inc")


def test_dag_tasks_tab_shows_why_a_task_was_skipped(tmp_path):
    app = _bare_app(tmp_path)
    app.dag_run_key = "manual-1"
    app.dag_run = {
        "tasks": {
            "guard": {
                "state": "skipped",
                "skipReason": {"kind": "exit_code", "detail": "exit code 99"},
            },
            "after": {
                "state": "skipped",
                "attempt": 1,
                "skipReason": {
                    "kind": "upstream",
                    "detail": "upstream skipped: guard",
                },
            },
            "gate": {
                "state": "skipped",
                "skipReason": {"kind": "approval", "detail": "rejected by x"},
            },
            "old": {"state": "skipped"},
        }
    }
    rows = [
        strip_ansi(row).rstrip()
        for row in app._dag_tasks_tab(_paint(app), 120, 20)
    ]
    by_task = {row.split()[0]: row for row in rows[1:]}
    assert by_task["guard"].endswith(" · skipped itself, exit code 99")
    assert by_task["after"].endswith(" · try 1 · upstream skipped: guard")
    # a rejected gate and a run that recorded no reason add nothing
    assert by_task["gate"].split() == ["gate", "skipped"]
    assert by_task["old"].split() == ["old", "skipped"]


@pytest.mark.parametrize(
    "reason, text",
    [
        ({"kind": "exit_code", "detail": "exit code 3"}, "skipped itself, exit code 3"),
        ({"kind": "trigger_rule", "detail": "r: no upstream failed"}, "r: no upstream failed"),
        ({"kind": "a_newer_kind", "detail": "why"}, "why"),
        ({"kind": "approval", "detail": "rejected by x"}, ""),
        ({"kind": "exit_code"}, ""),
        (None, ""),
        ("exit code 3", ""),
    ],
)
def test_skip_reason_text(reason, text):
    assert tui.skip_reason_text(reason) == text


@pytest.mark.parametrize("width,height", [(80, 0), (80, -1), (4, 20)])
def test_dag_graph_empty_viewport(tmp_path, width, height):
    app = _bare_app(tmp_path)
    dag = {"tasks": [{"id": "root"}, {"id": "child", "dependsOn": "root"}]}
    assert app._dag_graph_tab(_paint(app), dag, width, height) == []


def test_dag_graph_bounds_wide_labels_and_edges(tmp_path):
    app = _bare_app(tmp_path)
    app.prefs["ascii"] = False
    dag = {
        "tasks": [
            {"id": "根" * 12},
            {"id": "終" * 12, "dependsOn": "根" * 12},
        ]
    }
    rows = app._dag_graph_tab(_paint(app), dag, 24, 20)
    assert len(rows) == 3
    assert all(text_width(row) == 20 for row in rows)
    assert "根" in _txt(rows)
    assert "終" in _txt(rows)


def test_dag_graph_closing_releases_cached_snapshots(tmp_path):
    import gc
    import weakref

    class Tasks(list):
        pass

    app = _bare_app(tmp_path)
    tasks = Tasks([{"id": "root"}])
    run_tasks = Tasks([{"key": "root", "state": "running"}])
    refs = weakref.ref(tasks), weakref.ref(run_tasks)
    app.dag_run = {"tasks": run_tasks}
    app._dag_graph_tab(_paint(app), {"tasks": tasks}, 80, 20)
    app._close_dag_streams()
    app.dag_run = None
    del tasks, run_tasks
    gc.collect()
    assert all(ref() is None for ref in refs)


def test_render_tail_input_and_empty(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    # empty console with the add-input focused
    app.focus = "tailadd"
    app.inputs["tailadd"] = "abc"
    body = _txt(app.render_tail(paint, 110, 24))
    assert "empty — a to add a job" in body
    assert "add:" in body


# ===================================================================
#  Key handlers (direct, bare app)
# ===================================================================
def _stub_api(app):
    async def gj(path, **k):
        return {"enabled": True, "nodes": [], "points": [], "runs": []}

    async def gt(path, **k):
        return ""

    async def post(path, body=None):
        return 200, {}

    async def stream(path):
        if False:  # an empty async generator
            yield

    app.api.get_json = gj
    app.api.get_text = gt
    app.api.post = post
    app.api.stream = stream


async def test_list_extra_and_move_keys(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [_job("a", outcome="failure"), _job("b", outcome="success")]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.recompute_view()
    await app.handle_key("s")  # cycle sort key
    assert app.sort_key != "name"
    await app.handle_key("S")  # flip direction
    assert app.sort_dir == -1
    before = app.status_filter
    await app.handle_key("f")  # cycle status filter
    assert app.status_filter != before
    for key in ("pgdn", "pgup", "home", "end", "j", "k", "down", "up"):
        await app.handle_key(key)
    await app.handle_key("m")  # multi-tail console
    assert app.is_open("tail")
    app.close("tail")


async def test_help_and_token_and_settings_keys(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [_job("a")]
    app.by_name = {"a": app.jobs[0]}
    app.recompute_view()
    app.open("help")
    for key in ("j", "down", "k", "up"):
        await app.handle_key(key)
    await app.handle_key("?")  # closes help
    assert not app.is_open("help")
    # token modal: keys type into the field
    app.open("token")
    await app.handle_key("z")
    assert app.inputs["token"] == "z"
    app.close("token")


async def test_overlay_scroll_and_reload_keys(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [_job("a", outcome="failure"), _job("b")]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.dags = [{"name": "d", "tasks": []}]
    app.recompute_view()
    _stub_api(app)
    # panel-scroll overlays (radar/node/cluster/heat/press/week/fleet/state)
    for name in ("radar", "node", "cluster"):
        app.open(name)
        for key in ("j", "k", "down", "up", "pgdn", "pgup", "home"):
            await app.handle_key(key)
        app.close(name)
    # press / week reload keys recompute locally
    app.open("press")
    await app.handle_key("r")
    await app.handle_key("j")
    app.close("press")
    app.open("week")
    await app.handle_key("r")
    await app.handle_key("k")
    app.close("week")
    # heat / fleet / state / dags reload keys spawn a fetch (stubbed)
    app.open("heat")
    await app.handle_key("r")
    app.close("heat")
    app.open("fleet")
    await app.handle_key("f")  # failing-only toggle
    await app.handle_key("r")
    await app.handle_key("j")
    app.close("fleet")
    app.state_data = {
        "enabled": True,
        "documents": {"kv/a": 1},
        "records": {"runs/x": 2},
    }
    app.open("state")
    for key in ("right", "left", "tab", "shift+tab", "j", "k", "enter", "r"):
        await app.handle_key(key)
    app.close("state")
    app.open("dags")
    for key in ("j", "k", "t", "r"):
        await app.handle_key(key)
    app.close("dags")
    await asyncio.sleep(0.05)  # let spawned fetches settle


async def test_timeline_keys_open_drawer_and_mitigate(tmp_path):
    app = _bare_app(tmp_path)
    _stub_api(app)
    app.jobs = [
        _job("bad", outcome="failure", exit_code=1),
        _job("good", outcome="success"),
    ]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.incident_set = ["bad"]
    app.recompute_view()
    app.open("timeline")
    for key in ("j", "k", "f"):
        await app.handle_key(key)
    app.timeline_fail_only = False
    await app.handle_key("m")  # hand the blast radius to mitigate
    assert app.is_open("mitigate")
    app.close("mitigate")
    # enter opens the selected job's drawer
    app.open("timeline")
    app.timeline_sel = 0
    await app.handle_key("enter")
    assert app.is_open("drawer")
    app.close("drawer")


async def test_mitigate_keys_abort_and_writeup(tmp_path, monkeypatch):
    app = _bare_app(tmp_path)
    app.jobs = [_job("a", outcome="failure", exit_code=2)]
    app.by_name = {"a": app.jobs[0]}
    app.open_mitigate(["a"], "set")
    # abort only fires while a sweep is running
    app.mitigate_running = True
    await app.handle_key("a")
    assert app.mitigate_abort
    app.mitigate_running = False
    # writeup: an OSError on the file still copies to the clipboard
    real_open = open

    def boom_open(path, *a, **k):
        if "cronstable-incident" in str(path):
            raise OSError("nope")
        return real_open(path, *a, **k)

    monkeypatch.setattr("builtins.open", boom_open)
    await app.handle_key("y")
    assert any("clipboard" in m for m in _msgs(app))
    assert app.term.copied  # the writeup reached the clipboard


async def test_drawer_key_handlers(tmp_path):
    app = _bare_app(tmp_path)
    _stub_api(app)
    job = _job("d", outcome="success")
    app.jobs = [job]
    app.by_name = {"d": job}
    app.drawer_job = "d"
    app.drawer_tab = "logs"
    app.log_tail = _stub_tail(
        app, [("stdout", "one", 1.0), ("stderr", "two", 2.0)]
    )
    app.open("drawer")
    for key in (
        "j",
        "down",
        "k",
        "up",
        "pgup",
        "pgdn",
        "end",
        "home",
        "n",
        "N",
        "f",  # follow toggle
        "t",  # timestamps
        "w",  # wrap
    ):
        await app.handle_key(key)
    await app.handle_key("r")  # run the drawer job
    await app.handle_key("x")  # cancel the drawer job
    # tab switching pulls history and resources lazily
    for key in ("tab", "right", "left", "shift+tab"):
        await app.handle_key(key)
    # non-logs tab scroll + run/cancel
    app.drawer_tab = "history"
    app.drawer_runs = {"stats": {"total": 0}, "runs": []}
    for key in ("j", "k", "pgdn", "pgup", "r", "x"):
        await app.handle_key(key)
    app.close("drawer")
    await asyncio.sleep(0.05)


async def test_dag_drawer_key_handlers(tmp_path):
    app = _bare_app(tmp_path)
    _stub_api(app)
    app.dag_name = "pipeline"
    app.dags = [
        {
            "name": "pipeline",
            "tasks": [
                {"id": "extract", "dependsOn": []},
                {"id": "load", "dependsOn": ["extract"]},
            ],
        }
    ]
    app.dag_tab = "runs"
    app.dag_runs = [
        {"runKey": "r1", "state": "running", "createdAt": time.time()}
    ]
    app.open("dag")
    await app.handle_key("j")
    await app.handle_key("k")
    await app.handle_key("enter")  # open the selected run -> tasks tab
    assert app.dag_run_key == "r1"
    app.dag_run = {
        "tasks": {
            "extract": {"state": "success"},
            "approve": {"state": "running", "awaitingApproval": True},
        }
    }
    await app.handle_key("j")
    await app.handle_key("k")
    await app.handle_key("a")  # approve the selected task
    await app.handle_key("R")  # reject
    await app.handle_key("enter")  # open the task's logs -> logs tab
    assert app.dag_tab == "logs"
    for key in ("left", "right", "j", "k"):
        await app.handle_key(key)
    await app.handle_key("t")  # trigger
    await app.handle_key("b")  # backfill input focus
    assert app.focus == "backfill"
    app.focus = None
    # xcom tab lazily loads on switch
    app.dag_tab = "runs"
    app.dag_xcom = None
    await app.handle_key("left")  # runs -> logs; keep cycling to xcom
    while app.dag_tab != "xcom":
        await app.handle_key("left")
    app.close("dag")
    await asyncio.sleep(0.05)


async def test_dag_run_tasks_list_form(tmp_path):
    app = _bare_app(tmp_path)
    app.dag_run = {"tasks": [{"key": "t1", "state": "success"}]}
    assert app.dag_run_tasks() == [{"key": "t1", "state": "success"}]
    app.dag_run = {"tasks": "weird"}
    assert app.dag_run_tasks() == []


async def test_log_search_recompute_empty_and_jump_guards(tmp_path):
    app = _bare_app(tmp_path)
    app.log_tail = None
    app.inputs["logsearch"] = ""
    app._log_search_recompute(reset=True)  # no needle / no tail -> clears
    assert app.log_matches == []
    app._log_search_jump(1)  # no matches -> no-op
    assert app.log_match_idx == 0


# ===================================================================
#  Palette, toggles, input-commit, and misc state
# ===================================================================
async def test_palette_commands_toggles_and_acts(tmp_path):
    app = _bare_app(tmp_path)
    _stub_api(app)
    app.jobs = [
        _job("run1", running=True, scheduled_in=None),
        _job("pausable", outcome="success", paused=True),
        _job("normal", outcome="success"),
    ]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.dags = [{"name": "pipe"}]
    labels = [c[1] for c in app.palette_commands()]
    assert any("Workflow: pipe" in ln for ln in labels)
    assert any("Run workflow: pipe" in ln for ln in labels)
    assert any("Resume: pausable" in ln for ln in labels)
    assert any("Pause: normal" in ln for ln in labels)
    assert any("Cancel: run1" in ln for ln in labels)
    assert any("Run: normal" in ln for ln in labels)
    # the small action shims each spawn their coroutine
    app._act_trigger_dag("pipe")
    app._act_run_job("normal")
    app._act_cancel_job("run1")
    app._act_pause_job("normal")
    app._act_resume_job("pausable")
    app._act_tail_one("normal")
    assert app.is_open("tail")
    app.close("tail")
    # panel toggles that spawn a fetch (all stubbed)
    for name in ("fleet", "state", "heat", "press", "week", "node"):
        app._toggle(name)
        assert app.is_open(name)
        app._toggle(name)
        assert not app.is_open(name)
    app._toggle_dags()
    assert app.is_open("dags")
    app._toggle_dags()
    assert not app.is_open("dags")
    app._toggle_compact()
    app._toggle_sound()
    app._toggle_boot()
    app._copy_chip("")  # empty value copies nothing
    app._copy_chip("v1.2")
    app._focus_filter()
    assert app.focus == "filter"
    await asyncio.sleep(0.05)


async def test_handle_key_ctrl_c_and_booting_guard(tmp_path):
    app = _bare_app(tmp_path)
    await app.handle_key("ctrl+c")
    assert app.quit
    app.quit = False
    app.booting = True
    await app.handle_key("j")  # swallowed during boot
    app.booting = False


async def test_list_key_incident_toggle_and_copy(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [_job("a", outcome="failure", command="echo hi")]
    app.by_name = {"a": app.jobs[0]}
    app.recompute_view()
    await app.handle_key("i")
    assert app.is_open("timeline")
    # the toggle-close arm (reached only via direct list dispatch)
    await app._list_key("i")
    assert not app.is_open("timeline")
    await app.handle_key("c")  # copy the selected command
    assert app.term.copied
    # an unhandled printable key in a focused field is ignored
    app._edit_input("filter", "up")


async def test_input_commit_all_fields(tmp_path):
    app = _bare_app(tmp_path)
    _stub_api(app)
    app.jobs = [_job("alpha"), _job("beta")]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.recompute_view()
    # filter commit blurs the field
    app.focus = "filter"
    app.inputs["filter"] = "al"
    await app.handle_key("enter")
    assert app.focus is None
    # token commit stores the token
    app.open("token")
    app.focus = "token"
    app.inputs["token"] = "sekret"
    await app.handle_key("enter")
    assert app.api.token == "sekret"
    # logsearch commit releases and lands on the first match
    app.log_tail = _stub_tail(app, [("stdout", "find me", 1.0)])
    app.open("drawer")
    app.focus = "logsearch"
    app.inputs["logsearch"] = "find"
    await app.handle_key("enter")
    assert app.focus is None
    app.close("drawer")
    # tailadd: exact match, fuzzy match, and no match
    app.open("tail")
    app.focus = "tailadd"
    app.inputs["tailadd"] = "beta"  # exact
    await app.handle_key("enter")
    app.focus = "tailadd"
    app.inputs["tailadd"] = "alp"  # fuzzy
    await app.handle_key("enter")
    assert {t.label for t in app.tails} == {"alpha", "beta"}
    app.focus = "tailadd"
    app.inputs["tailadd"] = "zzzzz"  # no match
    await app.handle_key("enter")
    assert any("no job matches" in m for m in _msgs(app))
    app.close("tail")
    # sandbox commit just settles
    app.open("sandbox")
    app.focus = "sandbox"
    app.inputs["sandbox"] = "* * * * *"
    await app.handle_key("enter")
    assert app.focus is None
    app.close("sandbox")
    # backfill commit forwards to dag_backfill
    app.dag_name = "d"
    app.open("dag")
    app.focus = "backfill"
    app.inputs["backfill"] = "2026-01-01..2026-01-02"
    await app.handle_key("enter")
    app.close("dag")
    await asyncio.sleep(0.05)


def test_close_blurs_input_and_stale(tmp_path):
    app = _bare_app(tmp_path)
    app.open("sandbox")
    app.focus = "sandbox"
    app.close("sandbox")  # closing the home overlay blurs the input
    assert app.focus is None
    assert app.stale()  # no fetch yet -> stale


def test_cut_to_width_zero():
    assert cut_to_width("abc", 0) == tui.RESET


async def test_open_dag_task_logs_guards(tmp_path):
    app = _bare_app(tmp_path)
    _stub_api(app)
    app.dag_name = None
    app._open_dag_task_logs("t")  # missing name/run key -> no-op
    assert app.dag_task_tail is None
    app.dag_name = "d"
    app.dag_run_key = "r"
    app.dag_task_tail = _stub_tail(app, [])  # an existing tail is stopped
    app._open_dag_task_logs("t")
    assert app.dag_task_tail is not None and app.dag_tab == "logs"
    app._close_dag_streams()


def test_render_zen_dot_field(tmp_path):
    app = _bare_app(tmp_path)
    app.fetched_mono = time.monotonic()
    app.jobs = [
        _job("soon", scheduled_in=10.0),
        _job("later", scheduled_in=None),
    ]
    rows = app.render_zen(_paint(app), 80, 24)
    assert "all clear" in _txt(rows)


def test_render_tail_with_streams(tmp_path):
    app = _bare_app(tmp_path)
    app.timestamps = True
    tail = tui.LogTail(app.api, "/x", "lab", app.mark)
    tail.lines = [
        ("stdout", "hello there", 100.0),
        ("meta", "end of run output", 101.0),
    ]
    app.tails = [tail]
    assert "hello there" in _txt(app.render_tail(_paint(app), 110, 24))
    empty = tui.LogTail(app.api, "/y", "lab2", app.mark)
    app.tails = [empty]
    assert "waiting for output" in _txt(app.render_tail(_paint(app), 110, 24))


def test_drawer_logs_timestamps_search_and_wrap(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.timestamps = True
    app.inputs["logsearch"] = "needle"
    tail = _stub_tail(
        app,
        [
            ("stdout", "a needle here", 100.0),
            ("stderr", "unrelated", 101.0),
            ("meta", "end of run output", 102.0),
        ],
    )
    app.log_tail = tail
    body = _txt(app._drawer_logs(paint, 90, 12))
    assert "needle" in body
    # a wrapped long line spans several rows
    app.timestamps = False
    app.inputs["logsearch"] = ""
    app.wrap = True
    wide = _stub_tail(app, [("stdout", "x" * 300, 100.0)])
    app.log_tail = wide
    rows = app._drawer_logs(paint, 60, 12)
    assert any("xxxx" in strip_ansi(r) for r in rows)


def test_log_search_prev_beyond_matches(tmp_path):
    app = _bare_app(tmp_path)
    app.log_tail = _stub_tail(
        app,
        [("stdout", "a err", 1.0), ("stdout", "b err", 2.0)],
    )
    app.inputs["logsearch"] = "err"
    app._log_search_recompute(reset=True)
    assert app.log_matches == [0, 1]
    app.log_match_idx = 1  # cursor on line index 1
    # trim to a single matching line; the old cursor is now past every match
    app.log_tail.lines = [("stdout", "a err", 1.0)]
    app._log_search_recompute()
    assert app.log_matches == [0] and app.log_match_idx == 0


def test_dag_graph_dict_form_and_cycle(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.dag_name = "g"
    app.dag_tab = "graph"
    app.dags = [
        {
            "name": "g",
            "tasks": {  # dict form with a dependency cycle
                "a": {"dependsOn": ["b"]},
                "b": {"dependsOn": ["a"]},
            },
        }
    ]
    app.dag_run = {"tasks": {"a": {"state": "running"}}}
    body = _txt(app.render_dag_panel(paint, 70, 24))
    assert "[a" in body


def test_dag_tasks_loading_and_xcom_barekeys(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.dag_name = "g"
    app.dag_run_key = "r"
    # tasks tab with a run key but no tasks yet -> loading
    app.dag_tab = "tasks"
    app.dag_run = {"tasks": {}}
    assert "loading run detail" in _txt(app.render_dag_panel(paint, 70, 24))
    # xcom carried as bare top-level keys (no nested "xcom")
    app.dag_tab = "xcom"
    app.dag_xcom = {"dag": "g", "runKey": "r", "rows": 9}
    assert "rows" in _txt(app.render_dag_panel(paint, 70, 24))


async def test_startup_deeplink_and_wallboard(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("watched", outcome="success")]
    h.daemon.log_lines["watched"] = [{"stream": "stdout", "line": "hi"}]
    try:
        app = await h.start(
            tmp_path, start_wallboard=True, start_job="watched"
        )
        await _wait_for(lambda: len(app.jobs) == 1)
        await _wait_for(lambda: app.is_open("drawer"))
        assert app.wallboard
    finally:
        await h.stop()


async def test_boot_with_cluster_enabled(tmp_path):
    from tests.test_tui_tour import install_fleet_fixtures

    h = Harness()
    install_fleet_fixtures(h.daemon)
    try:
        await h.daemon.start()
        prefs = dict(tui.PREF_DEFAULTS)
        prefs["poll_ms"] = 200
        app = tui.TuiApp(
            Api(h.daemon.url, None),
            h.term,
            h.keys,
            prefs,
            boot=True,
            prefs_file=str(tmp_path / "prefs.json"),
        )
        h.app = app
        h._task = asyncio.get_running_loop().create_task(app.run())
        await _wait_for(lambda: app.booting, 10)
        await _wait_for(lambda: not app.booting, 30)
        text = "\n".join(
            "\n".join(strip_ansi(r) for r in f) for f in h.term.frames
        )
        assert "gossip" in text  # the enabled-cluster boot line
    finally:
        await h.stop()


async def test_boot_with_token_required(tmp_path):
    h = Harness()
    h.daemon.jobs = [_job("a")]
    h.daemon.token = "need-me"
    try:
        await h.daemon.start()
        prefs = dict(tui.PREF_DEFAULTS)
        prefs["poll_ms"] = 200
        app = tui.TuiApp(
            Api(h.daemon.url, None),  # no token -> /version 401
            h.term,
            h.keys,
            prefs,
            boot=True,
            prefs_file=str(tmp_path / "prefs.json"),
        )
        h.app = app
        h._task = asyncio.get_running_loop().create_task(app.run())
        await _wait_for(lambda: app.booting, 10)
        await _wait_for(lambda: not app.booting, 30)
        text = "\n".join(
            "\n".join(strip_ansi(r) for r in f) for f in h.term.frames
        )
        assert "locked (token needed)" in text
    finally:
        await h.stop()


async def test_posix_key_reader_via_pipe():
    import os
    import sys

    if sys.platform == "win32":  # POSIX-only add_reader path
        return
    r, w = os.pipe()
    loop = asyncio.get_running_loop()
    reader = tui.PosixKeyReader(loop, r)
    try:
        os.write(w, b"j")
        assert await asyncio.wait_for(reader.get(), 2) == "j"
        # a lone Esc resolves through the quiet-gap flush
        os.write(w, b"\x1b")
        assert await asyncio.wait_for(reader.get(), 2) == "esc"
        # keys that one read delivers together wait in the queue
        os.write(w, b"jk")
        assert await asyncio.wait_for(reader.get(), 2) == "j"
        assert reader.get_nowait() == "k"
        assert reader.get_nowait() is None
    finally:
        reader.close()
        os.close(w)
        os.close(r)


@pytest.mark.skipif(sys.platform == "win32", reason="the POSIX key reader")
async def test_posix_key_reader_takes_ctrl_c_out_of_an_unended_paste():
    """The reader's quiet-gap flush marks the gap in a paste that lost
    its end marker, so a Ctrl+C typed after it arrives as ``ctrl+c``."""
    import os

    r, w = os.pipe()
    reader = tui.PosixKeyReader(asyncio.get_running_loop(), r)
    try:
        os.write(w, tui.PASTE_START.encode() + b"ab\x03")
        assert await asyncio.wait_for(reader.get(), 2) == "a"
        assert await asyncio.wait_for(reader.get(), 2) == "b"
        await _wait_for(lambda: reader._decoder._quiet)
        assert reader.get_nowait() is None
        os.write(w, b"\x03")
        assert await asyncio.wait_for(reader.get(), 2) == "ctrl+c"
    finally:
        reader.close()
        os.close(w)
        os.close(r)


@pytest.mark.skipif(sys.platform == "win32", reason="the POSIX key reader")
async def test_posix_key_reader_resolves_a_double_escape_on_the_flush():
    """Two ``Esc`` bytes that one read delivers come out together on the
    quiet-gap flush, and an Esc-prefixed arrow comes out as the arrow."""
    import os

    r, w = os.pipe()
    reader = tui.PosixKeyReader(asyncio.get_running_loop(), r)
    try:
        os.write(w, b"\x1b\x1b")
        assert await asyncio.wait_for(reader.get(), 2) == "esc"
        assert reader.get_nowait() == "esc"
        assert reader.get_nowait() is None
        os.write(w, b"\x1b\x1b[Bj")
        assert await asyncio.wait_for(reader.get(), 2) == "down"
        assert reader.get_nowait() == "j"
        assert reader.get_nowait() is None
    finally:
        reader.close()
        os.close(w)
        os.close(r)


# ===================================================================
#  Text metrics and palette navigation
# ===================================================================
def test_text_metrics_edges():
    from cronstable.tui import char_width

    assert char_width("\t") == 1  # tab safety net
    assert char_width("́") == 0  # a combining mark is zero-width
    assert truncate("anything", 0) == ""


async def test_palette_key_navigation(tmp_path):
    app = _bare_app(tmp_path)
    _stub_api(app)
    app.jobs = [_job("a")]
    app.by_name = {"a": app.jobs[0]}
    app.recompute_view()
    await app.handle_key("ctrl+k")
    assert app.is_open("palette")
    for ch in "theme":
        await app.handle_key(ch)
    await app.handle_key("down")
    await app.handle_key("up")
    await app.handle_key("enter")  # run the top match (Cycle theme)
    assert not app.is_open("palette")
    # reopen and dismiss with Esc
    await app.handle_key("ctrl+k")
    await app.handle_key("esc")
    assert not app.is_open("palette")


def test_opening_another_overlay_closes_the_palette(tmp_path):
    app = _bare_app(tmp_path)
    app.open("help")
    app.open("palette")
    app.focus = "palette"
    # as when the --job drawer opens while the palette is open
    app.open("drawer")
    assert app.open_overlays == ["help", "drawer"] and app.focus is None


async def test_poll_401_over_the_palette_gives_the_token_prompt_the_keys(
    tmp_path,
):
    app = _bare_app(tmp_path)
    app.api.get_json = _raise_unauth
    await app.handle_key("ctrl+k")
    # the daemon answers the poll with a 401 while the palette is open
    await app._poll_once()
    assert app.open_overlays == ["token"] and app.focus == "token"
    app.paint()
    screen = app.term.screen()
    assert "access token" in screen and "command palette" not in screen
    # the prompt on screen takes the keys, and Enter saves them as the
    # token; typed into the palette, they select the wallboard
    for ch in "wall":
        await app.handle_key(ch)
    assert (app.inputs["token"], app.inputs["palette"]) == ("wall", "")
    await app.handle_key("enter")
    assert app.api.token == "wall" and not app.wallboard
    assert app.open_overlays == []


async def test_action_401_over_the_palette_gives_the_token_prompt_the_keys(
    tmp_path,
):
    app = _bare_app(tmp_path)
    app.api.post = _raise_unauth
    app.dag_name, app.dag_run_key = "d", "rk"
    actions = (
        lambda: app.run_job("j"),
        lambda: app.cancel_job("j"),
        lambda: app.pause_job("j"),
        lambda: app.resume_job("j"),
        lambda: app.dag_trigger("d"),
        lambda: app.dag_decision("t", "approve"),
        lambda: app.dag_backfill("2026-01-01..2026-01-02"),
    )
    for action in actions:
        # the prompt is open already, and the palette opens over it
        app._open_token()
        await app.handle_key("ctrl+k")
        assert app.open_overlays == ["token", "palette"]
        # the action's 401 lands while the palette is open
        await action()
        assert app.open_overlays == ["token"] and app.focus == "token"
        await app.handle_key("z")
        assert (app.inputs["token"], app.inputs["palette"]) == ("z", "")
        # Esc closes the prompt, the overlay on screen
        await app.handle_key("esc")
        assert app.open_overlays == []
        app.inputs["token"] = ""


# ===================================================================
#  The overlay on screen is the one that takes the keys
# ===================================================================
def _screen(app) -> str:
    app.paint()
    return app.term.screen()


def test_open_blurs_an_input_outside_the_overlay(tmp_path):
    app = _bare_app(tmp_path)
    app.focus = "filter"
    app.open("help")  # help covers the list, where the filter lives
    assert app.focus is None
    app.open("drawer")
    app.focus = "logsearch"
    app.open("drawer")  # raising the input's own overlay keeps the focus
    assert app.focus == "logsearch"
    app.open("token")
    assert app.focus is None


async def test_wallboard_draws_the_token_prompt_and_gives_it_the_keys(
    tmp_path,
):
    """``cronstable tui --tv`` against a daemon that wants a token."""
    app = _bare_app(tmp_path, start_wallboard=True)
    app.api.get_json = _raise_unauth
    app.api.get_text = _raise_unauth
    await app._startup()
    assert app.open_overlays == ["token"] and app.focus == "token"
    screen = _screen(app)
    assert "access token" in screen and "esc/w exit" in screen
    # the board's own keys type into the prompt that is on screen
    for key in ("w", "a", "q"):
        await app.handle_key(key)
    assert app.inputs["token"] == "waq"
    assert app.wallboard and not app.quit
    assert "•••" in _screen(app)
    # Esc closes the prompt, and the bare board answers to its own
    # keys again: q is inert there, and w leaves
    await app.handle_key("esc")
    assert app.open_overlays == [] and app.wallboard
    screen = _screen(app)
    assert "access token" not in screen and "esc/w exit" in screen
    await app.handle_key("q")
    assert app.wallboard and not app.quit
    await app.handle_key("w")
    assert not app.wallboard
    # the next 401 opens the prompt again, and Enter saves what it shows
    app.set_wallboard(True)
    await app._poll_once()
    assert "access token" in _screen(app)
    await app.handle_key("enter")
    assert app.api.token == "waq"
    assert app.open_overlays == [] and app.wallboard


async def test_overlay_open_at_wallboard_entry_stays_on_screen(tmp_path):
    app = _bare_app(tmp_path)
    app.open("help")
    await app.handle_key("ctrl+k")
    for ch in "wallboard":
        await app.handle_key(ch)
    await app.handle_key("enter")
    assert app.wallboard and app.open_overlays == ["help"]
    # help is drawn over the board, and so is the toast
    app.toast("info", "marker toast")
    screen = _screen(app)
    assert "keyboard shortcuts" in screen and "esc/w exit" in screen
    assert "marker toast" in screen
    # help takes the keys: j scrolls it, and w does nothing in help
    await app.handle_key("j")
    await app.handle_key("w")
    assert app.panel_scroll == 1 and app.wallboard
    # Esc closes the overlay on screen, and the next Esc leaves the board
    await app.handle_key("esc")
    assert app.open_overlays == [] and app.wallboard
    screen = _screen(app)
    assert "keyboard shortcuts" not in screen and "esc/w exit" in screen
    assert "marker toast" not in screen
    await app.handle_key("esc")
    assert not app.wallboard


async def test_job_drawer_is_drawn_over_the_wallboard(tmp_path):
    """``cronstable tui --tv --job NAME``."""
    app = _bare_app(tmp_path, start_wallboard=True, start_job="watched")
    _stub_api(app)
    stub = app.api.get_json
    names = ("alpha", "bravo", "charlie", "delta")

    async def get_json(path, **k):
        if path == "/jobs":
            return [_job(name, outcome="success") for name in names]
        return await stub(path, **k)

    app.api.get_json = get_json
    await app._startup()
    assert app.wallboard and app.open_overlays == ["drawer"]
    # the drawer sits beside the board, which lays every tile out in the
    # left gutter
    screen = _screen(app)
    assert "/ to search" in screen
    assert all(name in screen for name in names)
    assert screen.split("\n")[-1].startswith(" 4 jobs")
    # w is the drawer's wrap key while the drawer is on screen
    wrap = app.wrap
    await app.handle_key("w")
    assert app.wrap != wrap and app.wallboard
    # Esc closes the drawer, and w leaves the bare board
    await app.handle_key("esc")
    assert app.open_overlays == [] and app.wallboard
    screen = _screen(app)
    assert "/ to search" not in screen and "esc/w exit" in screen
    await app.handle_key("w")
    assert not app.wallboard
    await asyncio.sleep(0.05)


async def test_zen_yields_to_an_overlay_over_the_wallboard(tmp_path):
    app = _bare_app(tmp_path, start_wallboard=True)
    app.api.get_json = _raise_unauth
    # a fresh, healthy, idle board: the governor engages zen on its tick
    app.prefs["poll_ms"] = 3_600_000  # keeps the data fresh for the test
    app.fetched_mono = time.monotonic()
    app.last_key_mono = time.monotonic() - 3600
    tick = asyncio.get_running_loop().create_task(app._tick_loop())
    try:
        await _wait_for(lambda: app.zen_on, timeout=10)
        assert "all clear" in _screen(app)
        # a poll answers 401 while the screensaver is up
        await app._poll_once()
        assert app.open_overlays == ["token"]
        await _wait_for(lambda: not app.zen_on, timeout=10)
        screen = _screen(app)
        assert "access token" in screen and "all clear" not in screen
    finally:
        tick.cancel()
        await asyncio.gather(tick, return_exceptions=True)


async def test_job_deep_link_opens_beneath_the_token_prompt(tmp_path):
    """``cronstable tui --job NAME`` against a daemon that wants a token."""
    app = _bare_app(tmp_path, start_job="deploy")
    _stub_api(app)
    app.api.get_json = _raise_unauth
    app.api.get_text = _raise_unauth
    await app._startup()
    # the first poll answered 401 before the drawer opened
    assert app.open_overlays == ["drawer", "token"] and app.focus == "token"
    screen = _screen(app)
    assert "access token" in screen and "/ to search" not in screen
    # t types into the prompt on screen; in the drawer it is a toggle
    stamps = app.timestamps
    await app.handle_key("t")
    assert (app.inputs["token"], app.timestamps) == ("t", stamps)
    # Esc closes the prompt, and the drawer beneath it takes the keys
    await app.handle_key("esc")
    assert app.open_overlays == ["drawer"] and app.focus is None
    screen = _screen(app)
    assert "access token" not in screen and "/ to search" in screen
    await app.handle_key("t")
    assert (app.inputs["token"], app.timestamps) == ("t", not stamps)
    app.close("drawer")
    await asyncio.sleep(0.05)


async def test_saving_the_token_starts_a_log_stream_that_a_401_ended(
    tmp_path,
):
    """``cronstable tui --job NAME`` against a daemon that wants a token."""
    app = _bare_app(tmp_path, start_job="deploy")
    _stub_api(app)
    attempts = []

    async def stream(path):
        attempts.append(app.api.token)
        if app.api.token != "s3cr3t":
            raise tui.Unauthorized()
        yield "line", {"stream": "stdout", "line": "deployed build 7"}
        yield "end", {}

    app.api.get_json = _raise_unauth
    app.api.stream = stream
    await app._startup()
    await asyncio.sleep(0.05)
    tail = app.log_tail
    assert tail.error == "unauthorized" and attempts == [None]
    # a token that the daemon refuses gets one attempt
    for key in ("n", "o", "enter"):
        await app.handle_key(key)
    await asyncio.sleep(0.05)
    assert tail.error == "unauthorized" and attempts == [None, "no"]
    assert "⚠ unauthorized" in _screen(app)
    # the next poll opens the prompt again, and a token that the
    # daemon accepts loads the log in the open drawer
    await app._poll_once()
    for key in ("ctrl+u", *"s3cr3t", "enter"):
        await app.handle_key(key)
    await asyncio.sleep(0.05)
    assert app.log_tail is tail and tail.error is None
    assert attempts == [None, "no", "s3cr3t"]
    assert app.open_overlays == ["drawer"]
    screen = _screen(app)
    assert "deployed build 7" in screen and "⚠ unauthorized" not in screen
    app.close("drawer")
    await asyncio.sleep(0.05)


async def test_a_stream_started_after_a_401_shows_its_run_once(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(tui, "TAIL_RETRY_MS", 20)
    app = _bare_app(tmp_path)
    _stub_api(app)
    app.jobs = [_job("deploy"), _job("build")]
    app.by_name = {job["name"]: job for job in app.jobs}
    attempts = []

    async def stream(path):
        # the daemon replays the run's retained output on every attach
        attempts.append(path)
        if app.api.token != "s3cr3t":
            raise tui.Unauthorized()
        yield "line", {"stream": "stdout", "line": "deployed build 7"}
        yield "end", {}

    app.api.stream = stream
    app.api.token = "s3cr3t"
    app.open_tail(["deploy", "build"])
    await _wait_for(lambda: all(tail.ended == "" for tail in app.tails))
    # the token stops working, so each stream's next attach gets a 401
    # and the stream stops
    app.api.token = None
    await _wait_for(
        lambda: all(tail.error == "unauthorized" for tail in app.tails)
    )
    ended = len(attempts)
    await asyncio.sleep(0.1)
    assert len(attempts) == ended
    app.open("token")
    for key in (*"s3cr3t", "enter"):
        await app.handle_key(key)
    await _wait_for(lambda: all(tail.ended == "" for tail in app.tails))
    for tail in app.tails:
        assert tail.error is None
        texts = [line for _, line, _ in tail.lines]
        assert texts == ["deployed build 7", "end of run output"]
    app.close("tail")
    await asyncio.sleep(0.05)


async def test_job_deep_link_takes_the_keys_from_the_list_filter(tmp_path):
    app = _bare_app(tmp_path, start_job="deploy")
    _stub_api(app)
    # the operator focuses the filter while the first load is in flight
    await app.handle_key("/")
    assert app.focus == "filter"
    await app._startup()
    assert app.open_overlays == ["drawer"] and app.focus is None
    assert "/ to search" in _screen(app)
    # t is the drawer's timestamps key, and the filter stays empty
    stamps = app.timestamps
    await app.handle_key("t")
    assert (app.inputs["filter"], app.timestamps) == ("", not stamps)
    app.close("drawer")
    await asyncio.sleep(0.05)


async def test_palette_focus_filter_leaves_an_overlay_its_keys(tmp_path):
    app = _bare_app(tmp_path)

    async def focus_filter_from_the_palette():
        await app.handle_key("ctrl+k")
        for ch in "focus filter":
            await app.handle_key(ch)
        await app.handle_key("enter")

    app.open("help")
    await focus_filter_from_the_palette()
    # help covers the list, so it stays on screen and keeps the keys
    assert app.open_overlays == ["help"] and app.focus is None
    assert "keyboard shortcuts" in _screen(app)
    await app.handle_key("j")
    assert (app.inputs["filter"], app.panel_scroll) == ("", 1)
    # with the list on screen, the same row focuses its filter
    await app.handle_key("esc")
    await focus_filter_from_the_palette()
    assert app.open_overlays == [] and app.focus == "filter"
    await app.handle_key("j")
    assert app.inputs["filter"] == "j"


async def test_filter_tab_blurs(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [_job("a")]
    app.by_name = {"a": app.jobs[0]}
    app.recompute_view()
    app.focus = "filter"
    await app.handle_key("tab")
    assert app.focus is None


def test_mitigate_failing_helper(tmp_path):
    app = _bare_app(tmp_path)
    app.jobs = [
        _job("bad", outcome="failure"),
        _job("ok", outcome="success"),
    ]
    app.by_name = {j["name"]: j for j in app.jobs}
    app._mitigate_failing()
    assert app.is_open("mitigate")
    assert app.mitigate_names == ["bad"]


def test_render_sandbox_reboot_and_reject(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.inputs["sandbox"] = "@reboot"
    assert "cronstable starts" in _txt(app.render_sandbox(paint, 110, 30))
    app.inputs["sandbox"] = "not a cron"
    rejected = _txt(app.render_sandbox(paint, 110, 30))
    assert "Enter a valid cron expression" in rejected


def test_render_state_view_sparse(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    # only the "view" section present: the node/documents/records arms skip
    app.state_data = {"enabled": True, "view": {"records": 3, "bytes": 128}}
    app.state_tab = "view"
    body = _txt(app.render_state(paint, 110, 30))
    assert "state inspector" in body


def test_drawer_schedule_bad_timezone(tmp_path):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    job = _job("tz", schedule="0 6 * * *", scheduled_in=None)
    job["timezone"] = "Not/AZone"  # ZoneInfo raises -> falls back to UTC
    job["utc"] = False
    app.jobs = [job]
    app.by_name = {"tz": job}
    app.drawer_job = "tz"
    body = _txt(app._drawer_schedule(paint, 70, 24))
    assert "time zone" in body


# ===================================================================
#  Per-frame memos: the wrap tally, the schedule facts, the palette,
#  the drawer bodies, the timeline entries and the fleet matrix
# ===================================================================
def _wrap_oracle(app, paint, width, body_lines, scrolls):
    """Check the wrapped drawer at every scroll against a render of the
    whole buffer: the window must be the slice the full walk gives."""
    full = app._drawer_logs(paint, width, 10**6)[1:]
    total, available = len(full), body_lines - 1
    for scroll in scrolls:
        clamped = min(scroll, max(0, total - available))
        end = total - clamped
        begin = max(0, end - available)
        app.log_scroll = scroll
        rows = app._drawer_logs(paint, width, body_lines)[1:]
        assert rows == full[begin:end], scroll
        assert app.log_scroll == clamped


def test_wrapped_window_tally_is_incremental_and_exact(tmp_path, monkeypatch):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.wrap = True
    width, body_lines = 60, 9
    scrolls = (0, 1, 4, 13, 37, 10**9)
    widths = (3, 40, 90, 200, 55, 61)

    def entry(i):
        stream = "stderr" if i % 5 == 0 else "stdout"
        text = "%03d " % i + "x" * widths[i % len(widths)]
        return (stream, text, 100.0 + i)

    tail = _stub_tail(app, [entry(i) for i in range(60)])
    tail.lines[10] = ("meta", "end of run output", 110.0)
    tail.MAX_LINES = 70
    app.log_tail = tail
    _wrap_oracle(app, paint, width, body_lines, scrolls)
    counted = []
    real = app._wrap_rows
    monkeypatch.setattr(
        app, "_wrap_rows", lambda e, w: counted.append(e) or real(e, w)
    )
    # appends: only the new entries are counted
    fresh = [entry(i) for i in range(60, 65)]
    tail.lines.extend(fresh)
    app.log_scroll = 0
    app._drawer_logs(paint, width, body_lines)
    assert counted == fresh
    _wrap_oracle(app, paint, width, body_lines, scrolls)
    # a head trim at the cap drops leading entries without a recount
    counted.clear()
    more = [entry(i) for i in range(65, 85)]
    for item in more:
        tail.lines.append(item)
        tail._trim()
    assert tail.dropped == 15 and len(tail.lines) == 70
    app.log_scroll = 0
    app._drawer_logs(paint, width, body_lines)
    assert counted == more
    _wrap_oracle(app, paint, width, body_lines, scrolls)
    # a narrower pane (timestamps on) re-tallies everything
    counted.clear()
    app.timestamps = True
    app.log_scroll = 0
    app._drawer_logs(paint, width, body_lines)
    assert counted == tail.lines
    _wrap_oracle(app, paint, width, body_lines, scrolls)
    # an entry swapped under the tally, and a replaced list, start over
    counted.clear()
    tail.lines[-1] = ("stdout", "swapped " + "y" * 120, 1.0)
    app.log_scroll = 0
    app._drawer_logs(paint, width, body_lines)
    assert counted == tail.lines
    _wrap_oracle(app, paint, width, body_lines, scrolls)
    counted.clear()
    tail.lines = list(tail.lines)
    app.log_scroll = 0
    app._drawer_logs(paint, width, body_lines)
    assert counted == tail.lines
    _wrap_oracle(app, paint, width, body_lines, scrolls)
    # an emptied buffer paints the waiting hint at every scroll
    tail.lines[:] = []
    _wrap_oracle(app, paint, width, body_lines, scrolls)


def test_drawer_schedule_parses_once_and_holds_the_fire_list(
    tmp_path, monkeypatch
):
    from cronstable import croninfo

    app = _bare_app(tmp_path)
    paint = _paint(app)
    job = _job("held", schedule="*/5 * * * *", scheduled_in=None)
    job["timezone"] = "Europe/Paris"
    job["utc"] = False
    job["schedule_findings"] = []
    app.jobs = [job]
    app.by_name = {"held": job}
    app.drawer_job = "held"
    parses = []
    real = croninfo.CronTab

    def counting(*args, **kwargs):
        parses.append(args[0])
        return real(*args, **kwargs)

    monkeypatch.setattr(tui, "CronTab", counting)
    monkeypatch.setattr(croninfo, "CronTab", counting)
    first = app._drawer_schedule(paint, 70, 24)
    assert parses == ["*/5 * * * *"]
    assert "next runs:" in _txt(first)
    assert app._drawer_schedule(paint, 70, 24) == first
    assert parses == ["*/5 * * * *"]
    # a due first fire rebuilds the list from the held parse
    facts = app._sched_facts
    fires = facts[6]
    assert fires and fires[0].tzinfo is facts[4]
    stale = [fires[0] - datetime.timedelta(minutes=5)] + fires[1:]
    app._sched_facts = facts[:6] + (stale,)
    app._drawer_schedule(paint, 70, 24)
    refreshed = app._sched_facts[6]
    assert refreshed != stale and refreshed[0] > stale[0]
    assert parses == ["*/5 * * * *"]
    # another job's text is its own parse
    other = _job("other", schedule="0 6 * * *", scheduled_in=None)
    other["schedule_findings"] = []  # else the lint fallback parses too
    app.by_name = {"held": other}
    app._drawer_schedule(paint, 70, 24)
    assert parses == ["*/5 * * * *", "0 6 * * *"]


def _rank_by_full_sort(app, query):
    """The palette ranking as a full stable sort produces it: descending
    score, ties in build order, the top sixty."""
    scored = [
        (tui.fuzzy(query, label), (icon, label))
        for icon, label, _action in app.palette_commands()
    ]
    ranked = sorted(scored, key=lambda pair: -pair[0])
    return [item for score, item in ranked if score > 0][:60]


async def test_palette_matches_memo_and_esc_skips_the_ranking(
    tmp_path, monkeypatch
):
    app = _bare_app(tmp_path)
    app.jobs = [
        _job("deploy", outcome="success"),
        _job("backup", outcome="failure"),
        _job("bench", running=True, scheduled_in=None),
    ]
    app.by_name = {j["name"]: j for j in app.jobs}
    app.dags = [{"name": "pipe"}]
    for query in ("", "dep", "back", "zzz", "tog"):
        app.inputs["palette"] = query
        ranked = app.palette_matches()
        assert [r[:2] for r in ranked] == _rank_by_full_sort(app, query)
        assert app.palette_matches() is ranked
    app.inputs["palette"] = "dep"
    held = app.palette_matches()
    app.jobs = list(app.jobs)
    swapped = app.palette_matches()
    assert swapped is not held and [r[:2] for r in swapped] == [
        r[:2] for r in held
    ]
    app.prefs["ascii"] = True
    assert app.palette_matches() is not swapped
    calls = []
    monkeypatch.setattr(app, "palette_matches", lambda: calls.append(1) or [])
    app.open("palette")
    app.focus = "palette"
    await app._palette_key("esc")
    assert calls == [] and not app.is_open("palette")
    await app._palette_key("x")
    assert calls == []
    await app._palette_key("down")
    assert calls == [1]


def test_drawer_history_and_resources_bodies_are_built_once(
    tmp_path, monkeypatch
):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    runs = [
        {
            "outcome": "success" if i % 3 else "failure",
            "started_at": _iso_ago(60 * i),
            "duration": float(i + 1),
            "exit_code": 0 if i % 3 else 2,
        }
        for i in range(12)
    ]
    app.drawer_runs = {
        "stats": {"total": 12, "success_rate": 0.66, "avg_duration": 6.0},
        "runs": runs,
    }
    top = app._drawer_history(paint, 80, 8)
    builds = []
    real = app._history_rows
    monkeypatch.setattr(
        app, "_history_rows", lambda *a: builds.append(1) or real(*a)
    )
    assert app._drawer_history(paint, 80, 8) == top and builds == []
    app.panel_scroll = 4
    scrolled = app._drawer_history(paint, 80, 8)
    assert builds == [] and scrolled != top and scrolled[:3] == top[:3]
    assert app.panel_scroll == 4
    app._history_body = None
    assert app._drawer_history(paint, 80, 8) == scrolled and builds == [1]
    # a new payload, another width and the glyph set each rebuild
    app.drawer_runs = dict(app.drawer_runs)
    app._drawer_history(paint, 80, 8)
    app._drawer_history(paint, 90, 8)
    app.prefs["ascii"] = True
    app._drawer_history(paint, 90, 8)
    app._drawer_history(paint, 90, 8)
    assert builds == [1, 1, 1, 1]
    # resources: the live line, the header and every run, then a slice
    app.drawer_res = {
        "monitored": True,
        "limits": _caps(),
        "live": [_live_entry(4.0, 1024)],
        "runs": [
            {
                "started_at": _iso_ago(30 * i),
                "resources": {"cpu_total_seconds": i, "max_rss_bytes": 512},
                "limits": _limits_record(),
            }
            for i in range(6)
        ],
    }
    full = app._drawer_resources(paint, 80, 20)
    assert len(full) == 9
    built = []
    real_res = app._resource_rows
    monkeypatch.setattr(
        app, "_resource_rows", lambda *a: built.append(1) or real_res(*a)
    )
    assert app._drawer_resources(paint, 80, 20) == full and built == []
    assert app._drawer_resources(paint, 80, 5) == full[:5] and built == []
    app._res_body = None
    assert app._drawer_resources(paint, 80, 5) == full[:5] and built == [1]
    # the limits cells are cut to the width, so another width rebuilds
    app._drawer_resources(paint, 60, 5)
    app._drawer_resources(paint, 60, 5)
    assert built == [1, 1]
    # an unmonitored payload is cached the same way
    app.drawer_res = dict(app.drawer_res, monitored=False)
    caps_only = app._drawer_resources(paint, 60, 20)
    assert app._drawer_resources(paint, 60, 20) == caps_only
    assert built == [1, 1, 1]
    # both bodies carry ink, so a retheme drops them
    app._retheme()
    assert app._history_body is None and app._res_body is None


async def test_timeline_entries_and_fleet_matrix_are_built_per_payload(
    tmp_path, monkeypatch
):
    app = _bare_app(tmp_path)
    paint = _paint(app)
    app.jobs = [
        _job("bad", outcome="failure", exit_code=1),
        _job("good", outcome="success"),
    ]
    app.by_name = {j["name"]: j for j in app.jobs}
    builds = []
    real = app.timeline_entries
    monkeypatch.setattr(
        app, "timeline_entries", lambda: builds.append(1) or real()
    )
    app.render_timeline(paint, 110, 30)
    app.render_timeline(paint, 110, 30)
    await app._key_timeline("j")
    assert builds == [1]
    app.timeline_fail_only = True
    assert [e[0] for e in app._timeline_cached()] == ["bad"]
    assert builds == [1, 1]
    app.jobs = list(app.jobs)
    app.render_timeline(paint, 110, 30)
    assert builds == [1, 1, 1]
    # fleet: one matrix walk per payload and filter
    when = _iso_ago(30)
    app.fleet = {
        "enabled": True,
        "nodes": [
            {
                "node_name": "a",
                "self": True,
                "jobs": {
                    "bad": {
                        "last": {"outcome": "failure", "finished_at": when}
                    },
                    "good": {"running": True},
                },
            },
            {
                "node_name": "b",
                "jobs": {
                    "bad": {
                        "last": {"outcome": "success", "finished_at": when}
                    }
                },
            },
        ],
    }
    rows = app.render_fleet(paint, 110, 24)
    assert "2 nodes · 2 jobs · 1 running · 1 failing" in _txt(rows)
    memo = app._fleet_memo
    assert memo[2][1:] == (2, 1, 1, ["bad", "good"])
    app.render_fleet(paint, 110, 24)
    assert app._fleet_memo is memo
    app.fleet_fail_only = True
    app.render_fleet(paint, 110, 24)
    assert app._fleet_memo is not memo and app._fleet_memo[2][4] == ["bad"]
    app.fleet = dict(app.fleet)
    app.render_fleet(paint, 110, 24)
    assert app._fleet_memo[0] is app.fleet


def test_drawer_schedule_local_frame_uses_the_host_zone(tmp_path, monkeypatch):
    # a utc: false job with no timezone previews in LOCAL_ZONE, the
    # daemon's own frame, and the local lint fallback lints it there too,
    # as the daemon does
    from cronstable.cronexpr import LOCAL_ZONE
    from tests._helpers import _pin_host_zone

    _pin_host_zone(monkeypatch, "America/New_York")
    app = _bare_app(tmp_path)
    paint = _paint(app)
    zones = []
    real = tui.lint_schedule

    def recording(*args, **kwargs):
        zones.append(kwargs.get("timezone"))
        return real(*args, **kwargs)

    monkeypatch.setattr(tui, "lint_schedule", recording)
    job = _job("loc", schedule="30 2 * * *", scheduled_in=None)
    job["utc"] = False
    app.jobs = [job]
    app.by_name = {"loc": job}
    app.drawer_job = "loc"
    body = _txt(app._drawer_schedule(paint, 70, 24))
    assert "time zone: local" in body
    assert "next runs:" in body
    facts = app._sched_facts
    assert facts[2] == "local" and facts[4] is LOCAL_ZONE
    assert facts[6] and all(w.tzinfo is LOCAL_ZONE for w in facts[6])
    assert zones == [LOCAL_ZONE]
    # a zoned job lints in its zone
    zoned = _job("ny", schedule="30 2 * * *", scheduled_in=None)
    zoned["timezone"] = "America/New_York"
    app.jobs = [zoned]
    app.by_name = {"ny": zoned}
    app.drawer_job = "ny"
    app._drawer_schedule(paint, 70, 24)
    assert str(zones[1]) == "America/New_York"


# --------------------------------------------------------------------------
# workflow run parameters: the input row, its words, the run's stored values
# --------------------------------------------------------------------------

_DECLARED = [
    {
        "name": "target",
        "type": "string",
        "default": "staging",
        "allowed": ["staging", "prod"],
    },
    {"name": "batch_size", "type": "integer", "default": 500},
    {"name": "dry", "type": "boolean", "default": False},
    {"name": "ratio", "type": "number", "default": 0.5},
    {"name": "ticket", "type": "string", "required": True},
]


def test_parse_param_words_types_each_value():
    words = tui.split_words(
        'target=prod batch_size=20 dry=yes ratio=1.5 ticket="OPS 1"'
    )
    assert tui.parse_param_words(words, _DECLARED) == {
        "target": "prod",
        "batch_size": 20,
        "dry": True,
        "ratio": 1.5,
        "ticket": "OPS 1",
    }
    assert tui.parse_param_words([], _DECLARED) == {}
    # a value keeps every "=" after the first
    assert tui.parse_param_words(["ticket=a=b"], _DECLARED) == {
        "ticket": "a=b"
    }


@pytest.mark.parametrize(
    "words,message",
    [
        (["target"], "target is not name=value"),
        (["=x"], "=x is not name=value"),
        (["colour=red"], "colour is not a declared parameter"),
        (["batch_size=lots"], "batch_size must be an integer"),
        (["dry=maybe"], "dry must be true or false"),
    ],
)
def test_parse_param_words_refusals(words, message):
    with pytest.raises(ValueError, match=message):
        tui.parse_param_words(words, _DECLARED)


def test_split_words_keeps_backslashes_and_hashes():
    # a Windows path is a value like any other, and "#" starts no comment
    assert tui.split_words(r'path=C:\tmp\new note="a b" tag=#1') == [
        r"path=C:\tmp\new",
        "note=a b",
        "tag=#1",
    ]
    assert tui.split_words("  ") == []


def test_parse_param_words_tolerates_a_missing_declaration():
    with pytest.raises(ValueError, match="x is not a declared parameter"):
        tui.parse_param_words(["x=1"], None)
    with pytest.raises(ValueError, match="unclosed quote"):
        tui.split_words('ticket="OPS')


def test_param_hint_and_refusal_reasons():
    assert tui.param_hint(_DECLARED) == (
        "target=staging (staging|prod)  batch_size=500  dry=false"
        "  ratio=0.5  ticket=?"
    )
    assert tui.param_hint(None) == ""
    assert tui._refusal_reasons("plain text") == ""
    assert tui._refusal_reasons({}) == ""
    assert tui._refusal_reasons({"error": "bad date range"}) == (
        "bad date range"
    )
    # the reason per parameter stands in for the envelope's summary
    assert tui._refusal_reasons(
        {
            "error": "invalid parameters for workflow 'd'",
            "paramErrors": {"ticket": "is required", "batch_size": "x"},
        }
    ) == "batch_size x; ticket is required"
    # a fault of the whole map carries no reason per parameter
    assert tui._refusal_reasons(
        {"error": "params must be an object", "paramErrors": {}}
    ) == "params must be an object"


async def _no_load(*a, **k):
    return None


def _param_app(tmp_path):
    # the run list reload a trigger spawns would open a real session
    app = _bare_app(tmp_path)
    app._load_dag_runs = _no_load
    return app


async def test_dag_trigger_opens_the_parameter_row(tmp_path):
    app = _param_app(tmp_path)
    app.dags = [{"name": "d", "params": _DECLARED}, {"name": "plain"}]
    posted = []

    async def post(path, body=None):
        # every trigger carries a requestId of its own
        body = dict(body)
        assert re.fullmatch("[0-9a-f]{32}", body.pop("requestId"))
        posted.append((path, body))
        return 200, {"runKey": "manual-1", "params": body.get("params")}

    app.api.post = post
    # a workflow that declares nothing triggers at once, with no values
    await app.dag_trigger_or_prompt("plain")
    assert posted == [("/dags/plain/trigger", {})]
    assert app.focus is None
    # a declaration opens the workflow and focuses the row instead
    await app.dag_trigger_or_prompt("d")
    assert app.is_open("dag") and app.dag_name == "d"
    assert app.focus == "params"
    assert len(posted) == 1
    panel = _txt(app.render_dag_panel(_paint(app), 100, 24))
    assert " run with: ▌\n" in panel
    assert "target=staging (staging|prod)" in panel and "ticket=?" in panel
    # a word that cannot be sent keeps the row and sends nothing
    app.inputs["params"] = "batch_size=lots"
    await app.handle_key("enter")
    assert any("batch_size must be an integer" in m for m in _msgs(app))
    assert app.focus == "params" and len(posted) == 1
    # typed values go out as JSON types
    app.inputs["params"] = "ticket=OPS-1 batch_size=20 dry=true"
    await app.handle_key("enter")
    assert posted[-1] == (
        "/dags/d/trigger",
        {"params": {"ticket": "OPS-1", "batch_size": 20, "dry": True}},
    )
    assert app.focus is None and app.inputs["params"] == ""
    # an empty row runs with the defaults: no values
    await app.handle_key("t")
    assert app.focus == "params"
    await app.handle_key("enter")
    assert posted[-1] == ("/dags/d/trigger", {})
    app.close("dag")
    await asyncio.sleep(0.05)


async def test_a_trigger_keeps_its_request_id_until_the_daemon_answers(
    tmp_path,
):
    app = _param_app(tmp_path)
    app.dags = [{"name": "d", "params": _DECLARED}, {"name": "other"}]
    sent = []
    answer = [_raise_timeout]

    async def post(path, body=None):
        sent.append((path, body["requestId"], body.get("params")))
        return await answer[0]()

    def ids():
        return [request_id for _path, request_id, _params in sent]

    app.api.post = post
    values = {"ticket": "OPS-1"}
    # no answer: the daemon may have the request, so the ID is kept
    assert not await app.dag_trigger("d", values)
    assert not await app.dag_trigger("d", dict(values))
    assert ids()[0] == ids()[1]
    # a 5xx comes from a daemon or a proxy that may have passed it on
    answer[0] = _post_status(502, "bad gateway")
    assert not await app.dag_trigger("d", values)
    assert ids()[2] == ids()[0]
    # other values, and another workflow, are other requests
    assert not await app.dag_trigger("d", {"ticket": "OPS-2"})
    assert not await app.dag_trigger("other")
    assert len(set(ids())) == 3
    # the repeat that gets through returns the first request's run
    answer[0] = _raise_timeout
    assert not await app.dag_trigger("d", values)
    answer[0] = _post_status(
        200, {"runKey": "manual-9", "created": False, "params": values}
    )
    app.toasts = []
    assert await app.dag_trigger("d", values)
    assert ids()[-1] == ids()[-2]
    assert app.toasts[-1][:2] == (
        "info",
        "d run manual-9 was already started by this trigger",
    )
    # the daemon answered, so the next trigger is a new request
    answer[0] = _post_status(200, {"runKey": "manual-10", "params": values})
    assert await app.dag_trigger("d", values)
    assert ids()[-1] != ids()[-2]
    assert app.toasts[-1][:2] == ("ok", "▶ d run manual-10")
    # a refusal is an answer too
    answer[0] = _post_status(400, {"error": "no"})
    assert not await app.dag_trigger("d", values)
    assert not await app.dag_trigger("d", values)
    assert ids()[-1] != ids()[-2]
    await asyncio.sleep(0.05)


async def test_an_unanswered_trigger_takes_a_new_request_id_after_the_hold(
    tmp_path, monkeypatch
):
    app = _param_app(tmp_path)
    app.dags = [{"name": "d", "params": _DECLARED}]
    sent = []
    clock = [1000.0]
    monkeypatch.setattr(tui.time, "time", lambda: clock[0])

    async def post(path, body=None):
        sent.append(body["requestId"])
        raise TimeoutError

    app.api.post = post
    values = {"ticket": "OPS-1"}
    assert not await app.dag_trigger("d", values)
    # each send starts the hold again
    for _ in range(3):
        clock[0] += tui.TRIGGER_REQUEST_HOLD_S
        assert not await app.dag_trigger("d", values)
    assert len(set(sent)) == 1
    # past the hold, the same trigger is a new request
    clock[0] += tui.TRIGGER_REQUEST_HOLD_S + 1
    assert not await app.dag_trigger("d", values)
    assert sent[-1] != sent[-2]
    await asyncio.sleep(0.05)


_UNCONFIRMED = (
    "the daemon did not confirm the values, so the run may use the defaults"
)
_OTHER_VALUES = "the run stores other values for "


@pytest.mark.parametrize(
    "sent, payload, doubt",
    [
        # the daemon echoes the whole map, defaults included
        ({"rows": 5}, {"params": {"rows": 5, "region": "eu"}}, ""),
        # a number equals a number of the same value
        ({"ratio": 5.0}, {"params": {"ratio": 5}}, ""),
        ({"ratio": 5}, {"params": {"ratio": 5.0}}, ""),
        # nothing was chosen, so there is nothing to confirm
        (None, {}, ""),
        ({}, "not json", ""),
        # a daemon that ignores the body sends no map
        ({"rows": 5}, {"runKey": "manual-1"}, _UNCONFIRMED),
        ({"rows": 5}, "ok", _UNCONFIRMED),
        # the names, sorted, and never a value
        (
            {"rows": 5, "dry": True, "region": "us"},
            {"params": {"rows": 6, "dry": 1, "region": "us"}},
            _OTHER_VALUES + "dry, rows",
        ),
        ({"dry": False}, {"params": {"dry": 0}}, _OTHER_VALUES + "dry"),
        ({"rows": 5}, {"params": {"rows": "5"}}, _OTHER_VALUES + "rows"),
        ({"rows": 5}, {"params": {}}, _OTHER_VALUES + "rows"),
    ],
)
def test_params_unconfirmed(sent, payload, doubt):
    assert tui.params_unconfirmed(sent, payload) == doubt


async def test_a_start_that_does_not_confirm_its_values_warns(tmp_path):
    app = _param_app(tmp_path)
    job = _job("report", outcome="success")
    app.jobs, app.by_name = [job], {"report": job}
    unconfirmed = _UNCONFIRMED
    # a daemon that ignores the body starts the run with the defaults
    app.api.post = _post_status(200, {"started": "report"})
    assert await app.run_job("report", {"rows": 5})
    assert app.toasts[-1][:2] == (
        "warn",
        "▶ started report, but " + unconfirmed,
    )
    app.api.post = _post_status(202, {"queued": "report"})
    assert await app.run_job("report", {"rows": 5})
    assert app.toasts[-1][:2] == ("warn", "queued report, but " + unconfirmed)
    # one that takes them echoes the map
    app.api.post = _post_status(
        200, {"started": "report", "params": {"rows": 5, "region": "eu"}}
    )
    assert await app.run_job("report", {"rows": 5})
    assert app.toasts[-1][:2] == ("ok", "▶ started report")
    # a start with no values has nothing to confirm
    app.api.post = _post_status(200, {"started": "report"})
    assert await app.run_job("report")
    assert app.toasts[-1][:2] == ("ok", "▶ started report")
    # a workflow trigger reads the echo the same way
    app.api.post = _post_status(200, {"runKey": "manual-1"})
    assert await app.dag_trigger("d", {"ticket": "OPS-1"})
    assert app.toasts[-1][:2] == (
        "warn",
        "▶ d run manual-1, but " + unconfirmed,
    )
    app.api.post = _post_status(
        200, {"runKey": "manual-2", "params": {"ticket": "OPS-2"}}
    )
    assert await app.dag_trigger("d", {"ticket": "OPS-1"})
    assert app.toasts[-1][:2] == (
        "warn",
        "▶ d run manual-2, but the run stores other values for ticket",
    )
    await asyncio.sleep(0.05)


async def test_refused_params_keep_the_row_for_a_correction(tmp_path):
    app = _param_app(tmp_path)
    app.dags = [{"name": "d", "params": _DECLARED}]
    app.open_dag("d")
    app.focus = "params"
    app.inputs["params"] = "batch_size=0"
    app.api.post = _post_status(
        400,
        {
            "error": "invalid parameters for workflow 'd'",
            "paramErrors": {
                "batch_size": "must be at least 1",
                "ticket": "is required",
            },
        },
    )
    await app.handle_key("enter")
    # the reasons lead the toast, ahead of the action and the status
    assert _msgs(app)[-1] == (
        "batch_size must be at least 1; ticket is required"
        " (trigger d: HTTP 400)"
    )
    assert app.focus == "params"
    assert app.inputs["params"] == "batch_size=0"
    # a token without the params scope reads the daemon's reason
    app.api.post = _post_status(403, {"error": "token 'ci' does not grant"})
    await app.handle_key("enter")
    assert _msgs(app)[-1] == "token 'ci' does not grant (trigger d: HTTP 403)"
    # a 401 hands over to the token input and drops the row's text
    app.api.post = _raise_unauth
    await app.handle_key("enter")
    assert app.focus == "token" and app.inputs["params"] == ""
    assert app.refusal is None
    _reset_token(app)
    # with no workflow open the commit just releases the input
    app.dag_name = None
    app.focus = "params"
    await app.dag_trigger_from_input("x=1")
    assert app.focus is None
    await asyncio.sleep(0.05)


async def test_backfill_row_takes_params(tmp_path):
    app = _param_app(tmp_path)
    app.dags = [{"name": "d", "params": _DECLARED}]
    app.dag_name = "d"
    posted = []

    async def post(path, body=None):
        posted.append((path, body))
        return 200, {"created": 1, "existing": 0}

    app.api.post = post
    await app.dag_backfill("2026-01-01..2026-01-02 target=prod batch_size=7")
    assert posted[-1] == (
        "/dags/d/backfill",
        {
            "from": "2026-01-01",
            "to": "2026-01-02",
            "params": {"target": "prod", "batch_size": 7},
        },
    )
    # dates alone send no params key
    await app.dag_backfill("2026-01-01 2026-01-02")
    assert posted[-1][1] == {"from": "2026-01-01", "to": "2026-01-02"}
    sent = len(posted)
    await app.dag_backfill("2026-01-01..2026-01-02 colour=red")
    assert any(
        "backfill: colour is not a declared parameter" in m
        for m in _msgs(app)
    )
    await app.dag_backfill("target=prod")
    assert any("backfill wants: FROM..TO" in m for m in _msgs(app))
    assert len(posted) == sent
    app.open("dag")
    await app.handle_key("b")
    assert app.focus == "backfill"
    # the declared parameters are listed under the row
    panel = _txt(app.render_dag_panel(_paint(app), 100, 24))
    assert " backfill FROM..TO: ▌\n target=staging (staging|prod)" in panel
    app.dags = [{"name": "d"}]
    panel = _txt(app.render_dag_panel(_paint(app), 100, 24))
    assert " backfill FROM..TO: ▌\n" in panel and "target=" not in panel
    # an empty row closes and sends nothing
    await app.handle_key("enter")
    assert app.focus is None and len(posted) == sent
    await asyncio.sleep(0.05)


def test_tasks_tab_shows_the_stored_params(tmp_path):
    app = _bare_app(tmp_path)
    app.dag_name = "d"
    app.dag_tab = "tasks"
    app.dag_run_key = "manual-1"
    app.dag_run = {
        "params": {"target": "prod", "batch_size": 250, "dry": True},
        "tasks": {"release": {"state": "success"}},
    }
    tasks = _txt(app.render_dag_panel(_paint(app), 100, 24))
    assert "run manual-1 · target=prod  batch_size=250  dry=true" in tasks
    # a run that stores none keeps the bare head
    app.dag_run = {"tasks": {"release": {"state": "success"}}}
    tasks = _txt(app.render_dag_panel(_paint(app), 100, 24))
    assert " run manual-1\n" in tasks


# --------------------------------------------------------------------------
# run parameters for a job: the row under the drawer's head
# --------------------------------------------------------------------------

_JOB_DECLARED = [
    {"name": "region", "type": "string", "default": "eu", "allowed": ["eu", "us"]},
    {"name": "rows", "type": "integer", "default": 100},
    {"name": "dry", "type": "boolean", "default": False},
]


def _job_param_app(tmp_path):
    # opening the real drawer would start a log stream against a daemon
    app = _bare_app(tmp_path)

    def open_drawer(name, tab="logs"):
        app.drawer_job = name
        app.drawer_tab = tab
        app.open("drawer")

    app.open_drawer = open_drawer
    app.refresh_now = lambda: None
    app.log_tail = _stub_tail(app, [])
    app.jobs = [
        {"name": "report", "enabled": True, "params": _JOB_DECLARED},
        {"name": "plain", "enabled": True},
    ]
    app.by_name = {job["name"]: job for job in app.jobs}
    return app


async def test_run_opens_the_parameter_row_for_a_job_that_declares_params(
    tmp_path,
):
    app = _job_param_app(tmp_path)
    posted = []

    async def post(path, body=None):
        posted.append((path, body))
        return 200, {"started": "report"}

    app.api.post = post
    # a job that declares nothing starts at once, with no body
    await app.run_job_or_prompt("plain")
    assert posted == [("/jobs/plain/start", None)]
    assert app.focus is None and not app.is_open("drawer")
    # a declaration opens the job and focuses the row instead
    await app.run_job_or_prompt("report")
    assert app.is_open("drawer") and app.drawer_job == "report"
    assert app.focus == "jobparams" and len(posted) == 1
    panel = _txt(app.render_drawer_panel(_paint(app), 100, 24))
    assert " run with: ▌\n" in panel
    assert "region=eu (eu|us)" in panel and "rows=100" in panel
    # a word that cannot be sent keeps the row and sends nothing
    app.inputs["jobparams"] = "rows=lots"
    await app.handle_key("enter")
    assert any("rows must be an integer" in m for m in _msgs(app))
    assert app.focus == "jobparams" and len(posted) == 1
    # typed values go out as JSON types
    app.inputs["jobparams"] = "region=us rows=5 dry=true"
    await app.handle_key("enter")
    assert posted[-1] == (
        "/jobs/report/start",
        {"params": {"region": "us", "rows": 5, "dry": True}},
    )
    assert app.focus is None and app.inputs["jobparams"] == ""
    # the row is gone once the run starts
    assert "run with:" not in _txt(
        app.render_drawer_panel(_paint(app), 100, 24)
    )
    # an empty row starts the job with its defaults: no body
    await app.handle_key("r")
    assert app.focus == "jobparams"
    await app.handle_key("enter")
    assert posted[-1] == ("/jobs/report/start", None)
    # the bulk rerun never prompts
    app.jobs[0]["last_run"] = {"outcome": "failure", "exit_code": 1}
    before = len(posted)
    await app.run_all_failing()
    assert app.focus is None
    assert all(body is None for _path, body in posted[before:])
    app.close("drawer")
    await asyncio.sleep(0.05)


async def test_a_parameter_row_raises_its_panel_from_beneath_another(
    tmp_path,
):
    # the row is drawn on the top overlay, so a panel that is open beneath
    # another one comes to the front, as it is, before the row takes focus
    app = _job_param_app(tmp_path)
    app._load_dag_runs = _no_load
    app.dags = [{"name": "d", "params": _DECLARED}]
    app.open_drawer("report", "schedule")
    app.open_dag("d")
    app.dag_tab = "tasks"
    assert app.top_overlay() == "dag"
    await app.run_job_or_prompt("report")
    assert app.top_overlay() == "drawer" and app.focus == "jobparams"
    assert (app.drawer_job, app.drawer_tab) == ("report", "schedule")
    await app.dag_trigger_or_prompt("d")
    assert app.top_overlay() == "dag" and app.focus == "params"
    assert (app.dag_name, app.dag_tab) == ("d", "tasks")
    app.close("dag")
    app.close("drawer")
    await asyncio.sleep(0.05)


async def test_refused_job_params_keep_the_row_for_a_correction(tmp_path):
    app = _job_param_app(tmp_path)
    app.open_drawer("report")
    app.focus = "jobparams"
    app.inputs["jobparams"] = "rows=0"
    app.api.post = _post_status(
        400,
        {
            "error": "invalid parameters for job 'report'",
            "paramErrors": {"rows": "must be at least 1"},
        },
    )
    await app.handle_key("enter")
    assert _msgs(app)[-1] == (
        "rows must be at least 1 (start report: HTTP 400)"
    )
    assert app.focus == "jobparams" and app.inputs["jobparams"] == "rows=0"
    # a token without the params scope reads the daemon's reason
    app.api.post = _post_status(403, {"error": "token 'ci' does not grant"})
    await app.handle_key("enter")
    assert _msgs(app)[-1] == (
        "token 'ci' does not grant (start report: HTTP 403)"
    )
    # a 401 hands over to the token input and drops the row's text
    app.api.post = _raise_unauth
    await app.handle_key("enter")
    assert app.focus == "token" and app.inputs["jobparams"] == ""
    assert app.refusal is None
    _reset_token(app)
    # with no job open the commit just releases the input
    app.drawer_job = None
    app.focus = "jobparams"
    await app.run_job_from_input("x=1")
    assert app.focus is None
    await asyncio.sleep(0.05)


# --------------------------------------------------------------------------
# the input rows on the painted screen: a refusal's reasons, a long text
# --------------------------------------------------------------------------

_ROW_COLS = [80, 120, 200]

_REFUSED = {
    "error": "invalid parameters for workflow 'deploy'",
    "paramErrors": {
        "batch_size": "must be at least 1",
        "ticket": "is required",
    },
}
_REASONS = "batch_size must be at least 1; ticket is required"
_HINT = "target=staging (staging|prod)"


def _row_app(tmp_path, cols):
    """An app on a ``cols``-wide terminal over a workflow and a job that
    declare parameters."""
    app = _job_param_app(tmp_path)
    app.term = HeadlessTerm(cols, 24)
    app._load_dag_runs = _no_load
    app.dags = [{"name": "deploy", "params": _DECLARED}]
    return app


def _drawer_rows(app):
    """The drawer's side of the painted frame, row by row."""
    app.paint()
    left = tui.drawer_widths(app.term.size()[0])[1]
    return [row[left:].rstrip() for row in app.term.screen().splitlines()]


def _drawer_text(app):
    """The drawer's side of the painted frame as one line, so a phrase
    that wraps reads whole."""
    return " ".join(" ".join(row.split()) for row in _drawer_rows(app))


async def _press(app, text):
    for ch in text:
        await app.handle_key(ch)


@pytest.mark.parametrize("cols", _ROW_COLS)
async def test_a_refused_row_shows_the_reasons_until_an_edit(tmp_path, cols):
    app = _row_app(tmp_path, cols)
    app.open_dag("deploy")
    app.api.post = _post_status(400, _REFUSED)
    await app.handle_key("t")
    await _press(app, "batch_size=0")
    assert "run with: batch_size=0▌ " + _HINT in _drawer_text(app)
    await app.handle_key("enter")
    # the painted toast leads with the reasons, so its cut keeps the first
    app.paint()
    toast_row = app.term.screen().splitlines()[-2]
    assert "batch_size must be at least 1; ticket i" in toast_row
    # the row holds the reasons once the toast expires, in place of the
    # hint and with nothing after them
    app.toasts = []
    text = _drawer_text(app)
    assert "run with: batch_size=0▌ " + _REASONS + " ─" in text
    assert _HINT not in text
    # a key that changes no text leaves them in place
    await app.handle_key("tab")
    assert _REASONS in _drawer_text(app)
    # an edit brings the hint back
    await app.handle_key("1")
    text = _drawer_text(app)
    assert "run with: batch_size=01▌ " + _HINT in text
    assert "at least" not in text and "is required" not in text
    app.close("dag")
    await asyncio.sleep(0.05)


@pytest.mark.parametrize("cols", _ROW_COLS)
async def test_each_input_row_shows_why_its_commit_failed(tmp_path, cols):
    app = _row_app(tmp_path, cols)
    scope = (
        "token 'ci' does not grant the 'params' permission required to"
        " supply run parameters"
    )
    busy = "job 'report' is still running and its concurrencyPolicy is Forbid"
    # the workflow row: the 403 for the scope
    app.open_dag("deploy")
    await app.handle_key("t")
    await _press(app, "ticket=OPS-1")
    app.api.post = _post_status(403, {"error": scope})
    await app.handle_key("enter")
    app.toasts = []
    assert "run with: ticket=OPS-1▌ " + scope + " ─" in _drawer_text(app)
    # a word that is not sent, and a daemon that does not answer
    await _press(app, " batch_size=lots")
    await app.handle_key("enter")
    app.toasts = []
    assert "lots▌ batch_size must be an integer ─" in _drawer_text(app)
    await app.handle_key("ctrl+u")
    app.api.post = _raise_boom
    await app.handle_key("enter")
    app.toasts = []
    assert "run with: ▌ trigger deploy: boom ─" in _drawer_text(app)
    # a timeout has no text of its own, so the row names it
    app.api.post = _raise_timeout
    await app.handle_key("enter")
    app.toasts = []
    assert (
        "run with: ▌ trigger deploy: no answer from the daemon; send the"
        " same trigger again within 10 minutes, and the run starts only"
        " once ─"
    ) in _drawer_text(app)
    # the row closes with its drawer and opens again with the hint
    await app.handle_key("esc")
    await app.dag_trigger_or_prompt("deploy")
    assert "run with: ▌ " + _HINT in _drawer_text(app)
    await app.handle_key("esc")
    # the backfill row stays open on a refusal, with its text
    app.open_dag("deploy")
    await app.handle_key("b")
    await _press(app, "2026-01-01..2026-01-31 batch_size=0")
    app.api.post = _post_status(400, _REFUSED)
    await app.handle_key("enter")
    app.toasts = []
    assert app.focus == "backfill"
    assert "batch_size=0▌ " + _REASONS + " ─" in _drawer_text(app)
    await app.handle_key("backspace")
    assert "batch_size=▌ " + _HINT in _drawer_text(app)
    # dates it cannot read are refused before anything is sent
    await app.handle_key("ctrl+u")
    await _press(app, "2026-01-01")
    await app.handle_key("enter")
    app.toasts = []
    assert (
        "backfill FROM..TO: 2026-01-01▌"
        " backfill wants: FROM..TO (ISO dates) ─"
    ) in _drawer_text(app)
    # a timeout keeps the row open, and the row names it
    await _press(app, "..2026-01-31")
    app.api.post = _raise_timeout
    await app.handle_key("enter")
    app.toasts = []
    assert app.focus == "backfill"
    assert (
        "2026-01-31▌ backfill: no answer from the daemon ─"
    ) in _drawer_text(app)
    # a queued backfill closes the row
    app.api.post = _post_status(200, {"created": 31})
    await app.handle_key("enter")
    assert app.focus is None and app.inputs["backfill"] == ""
    assert "backfill FROM..TO:" not in _drawer_text(app)
    app.close("dag")
    # the job row: the 409 with the daemon's reason
    await app.run_job_or_prompt("report")
    await _press(app, "rows=5")
    app.api.post = _post_status(409, {"error": busy})
    await app.handle_key("enter")
    app.toasts = []
    assert "run with: rows=5▌ " + busy in _drawer_text(app)
    await app.handle_key("ctrl+u")
    assert "run with: ▌ region=eu (eu|us)" in _drawer_text(app)
    app.close("drawer")
    await asyncio.sleep(0.05)


@pytest.mark.parametrize("cols", _ROW_COLS)
async def test_a_long_input_keeps_its_end_and_the_cursor_in_view(
    tmp_path, cols
):
    app = _row_app(tmp_path, cols)
    typed = "target=prod batch_size=250 dry=true ratio=0.25 ticket=OPS-12"
    assert len(typed) == 60
    width = tui.drawer_widths(cols)[0]

    async def check(label):
        for done in range(1, len(typed) + 1):
            await app.handle_key(typed[done - 1])
            row = next(
                r for r in _drawer_rows(app) if r.startswith(" " + label)
            )
            # the cursor follows the last typed characters at every length
            assert row.endswith(typed[:done][-20:] + "▌"), row
            shown = row[len(label) + 1 : -1]
            if shown != typed[:done]:
                # the start is cut behind an ellipsis, and the row ends one
                # cell short of the drawer's edge
                assert shown[0] == "…", row
                assert typed[:done].endswith(shown[1:]), row
                assert len(row) == width - 2
        if cols == 200:
            assert shown == typed

    app.open_dag("deploy")
    await app.handle_key("t")
    await check("run with: ")
    await app.handle_key("esc")
    app.open_dag("deploy")
    await app.handle_key("b")
    await check("backfill FROM..TO: ")
    app.close("dag")
    await app.run_job_or_prompt("report")
    await check("run with: ")
    app.close("drawer")
    await asyncio.sleep(0.05)


def test_input_tail_and_wrap_cells_measure_cells():
    assert tui.input_tail("abc", 3) == "abc"
    assert tui.input_tail("abcdef", 4) == "…def"
    assert tui.input_tail("abcdef", 1) == "…"
    # a wide character takes two cells
    assert tui.input_tail("ab日本", 5) == "…日本"
    assert tui.input_tail("ab日本", 4) == "…本"
    assert tui.wrap_cells(_REASONS, 44) == [
        "batch_size must be at least 1; ticket is",
        "required",
    ]
    assert tui.wrap_cells("", 10) == []
    # a word wider than a line is split, by cells
    assert tui.wrap_cells("abcdefghij kl", 4) == ["abcd", "efgh", "ij", "kl"]
    assert tui.wrap_cells("日本語 テスト", 4) == ["日本", "語", "テス", "ト"]
    assert tui.wrap_cells("日本", 1) == ["日", "本"]


def test_a_refusal_is_flattened_and_held_to_a_quarter_of_the_panel(tmp_path):
    app = _param_app(tmp_path)
    app.dags = [{"name": "d", "params": _DECLARED}]
    app.dag_name = "d"
    app.open("dag")
    app.focus = "params"
    paint = _paint(app)

    def held(lines):
        rows = _txt(app.render_dag_panel(paint, 48, lines)).split("\n")
        rule = next(n for n, row in enumerate(rows) if row.startswith("─"))
        return rows[3:rule]

    # the daemon's text reaches the row on one line, without its escapes
    hostile = "is\nrequired\x1b]52;c;aGk=\x07\x1b[2J"
    app._refused(
        "params", "fail", {"paramErrors": {"ticket": hostile}}, "trigger d"
    )
    assert held(24) == [" ticket is required"]
    raw = "".join(app.render_dag_panel(paint, 48, 24))
    assert not any(bad in raw for bad in ("\x1b]", "\x1b[2J", "\x07", "\n"))
    # reasons that need more than a quarter of the panel are cut with an
    # ellipsis
    app.refuse_input(
        "params",
        "fail",
        "; ".join("p%02d must be at least 1" % n for n in range(40)),
    )
    rows = held(24)
    assert len(rows) == 6 and rows[-1].endswith("…")
    assert rows[0].startswith(" p00 must be at least 1; p01 must be")
    assert all(len(row) <= 45 for row in rows)
    assert len(held(6)) == 1


@pytest.mark.parametrize("char", ["x", "語"])
async def test_a_very_long_refusal_is_cut_where_it_is_stored(tmp_path, char):
    """An input row keeps at most ``REFUSAL_MAX`` cells of a reason, however
    long the reason is, so each frame wraps a bounded text."""
    app = _row_app(tmp_path, 100)
    width = tui.drawer_widths(100)[0]
    await app.dag_trigger_or_prompt("deploy")
    app.inputs["params"] = "ticket=OPS-1"
    blob = char * 100_000
    app.api.post = _post_status(400, {"paramErrors": {"ticket": blob}})
    await app.dag_trigger_from_input("ticket=OPS-1")
    assert app.focus == "params"
    kept = app.refusal[2]
    assert kept.startswith("ticket " + blob[:900]) and kept.endswith("…")
    assert tui.REFUSAL_MAX - 1 <= tui.text_width(kept) <= tui.REFUSAL_MAX
    # the row paints, with the reason under it on a quarter of the panel
    app.toasts = []
    rows = _drawer_rows(app)
    at = rows.index(" run with: ticket=OPS-1▌")
    rule = next(n for n, row in enumerate(rows) if row.startswith("─"))
    held = rows[at + 1 : rule]
    full = " " + char * ((width - 4) // tui.char_width(char))
    assert held[:2] == [" ticket", full]
    assert len(held) == 6 and held[-1].endswith("…")
    assert all(tui.text_width(row) <= width - 3 for row in held)
    app.close("dag")
    await asyncio.sleep(0.05)


# ===================================================================
#  Queued filter keystrokes share one view rebuild
# ===================================================================
def _filter_fleet(nameless=False):
    """Jobs whose names and commands overlap, so typed filters narrow,
    widen and empty the view. Two jobs share a name, and ``nameless``
    adds one that has none: the selection follows a job by name, and
    both cases bend that rule."""
    jobs = [
        _job("north-beacon", outcome="success", command="bin/one"),
        _job(
            "south-beacon",
            outcome="failure",
            exit_code=2,
            command="bin/one --hot",
            finished_ago=5,
            duration=9,
        ),
        _job(
            "pulse-check",
            running=True,
            scheduled_in=None,
            command="bin/none",
        ),
        _job(
            "etl-1",
            outcome="success",
            command="echo one",
            finished_ago=600,
            duration=3,
            scheduled_in=5,
        ),
        _job("etl-10", enabled=False, command="echo bone"),
        _job("Etl-11", outcome="cancelled", command="echo no"),
        _job("beacon", outcome="success", command="bin/eon", duration=0.5),
        _job("bone", outcome="success", command="bin/one b"),
        _job("bone", outcome="failure", command="echo eb", scheduled_in=None),
        _job("one-b", outcome="success", command="hub", scheduled_in=900),
        _job("hub", command="one"),
        _job("u-boot", outcome="unknown", command="-1"),
    ]
    if nameless:
        job = _job("x", command="bone 1")
        del job["name"]
        jobs.append(job)
    return jobs


def _filter_rig(tmp_path, jobs):
    """A bare app over ``jobs`` whose view-reading actions record the
    job they acted on and reach no daemon."""
    app = _bare_app(tmp_path)
    app.jobs = jobs
    app.by_name = {job.get("name", ""): job for job in jobs}
    app.recompute_view()
    acted = []

    async def run_job(name):
        acted.append(("run", name))

    app.open_drawer = lambda name, tab="logs": acted.append(("open", name))
    app.copy_command = lambda job: acted.append(("copy", job.get("name")))
    app.run_job = run_job
    return app, acted


def _view_state(app):
    return (
        [id(job) for job in app.view],
        app.sel,
        app.filter_text,
        app.inputs["filter"],
        app.focus,
        app.sort_key,
        app.sort_dir,
        app.status_filter,
    )


class _InputLoop:
    """The real input loop over a scripted queue, one burst at a time."""

    def __init__(self, app):
        self.app = app
        self.task = None

    async def __aenter__(self):
        loop = asyncio.get_running_loop()
        self.task = loop.create_task(self.app._input_loop())
        await asyncio.sleep(0)
        return self

    async def burst(self, *keys):
        """Queue ``keys`` together and return once the loop handled them
        all and is waiting for the next key. The loop takes a queued run
        without yielding, so one turn of the event loop drains it."""
        self.app.keys.send(*keys)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert self.app.keys.queue.empty(), keys
        assert not self.task.done(), self.task

    async def __aexit__(self, *exc):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)


def _count_rebuilds(app):
    """Count ``recompute_view`` calls on ``app`` from here on."""
    calls = []
    real = app.recompute_view

    def counted():
        calls.append(app.filter_text)
        real()

    app.recompute_view = counted
    return calls


async def test_queued_filter_keys_share_one_view_rebuild(tmp_path):
    """A paste lands in the key queue whole. Its characters rebuild the
    view once, and the result is the view that one rebuild per character
    leaves."""
    jobs = _filter_fleet()
    app, _ = _filter_rig(tmp_path, jobs)
    ref, _ = _filter_rig(tmp_path, jobs)
    text = "bin/one --hot and then some more that matches nothing"
    for key in ["/", *text]:
        await ref.handle_key(key)
    calls = _count_rebuilds(app)
    async with _InputLoop(app) as loop:
        await loop.burst("/", *text)
    assert calls == [text]
    assert _view_state(app) == _view_state(ref)
    assert app.view == [] and app.sel == 0
    # keys that arrive one at a time rebuild one at a time
    async with _InputLoop(app) as loop:
        for _ in text:
            await loop.burst("backspace")
    assert len(calls) == 1 + len(text)
    assert len(app.view) == len(jobs)


def _typed(text):
    """Windows console key events for ``text``: a press and a release
    for each UTF-16 code unit, as ``(down, vk, unit, state)``."""
    data = text.encode("utf-16-le", "surrogatepass")
    events = []
    for at in range(0, len(data), 2):
        unit = int.from_bytes(data[at : at + 2], "little")
        events += [(True, 0, unit, 0), (False, 0, unit, 0)]
    return events


class _FakeConsole:
    """The console as the Windows reader thread sees it. Each ``send``
    is the key events that wait in the console together."""

    def __init__(self):
        import queue

        self._waiting = queue.Queue()
        self.closed = False

    def send(self, events):
        self._waiting.put(list(events))

    def read(self):
        return self._waiting.get()

    def stop(self):
        self._waiting.put(None)

    def close(self):
        self.closed = True


def _windows_reader(monkeypatch):
    """The real reader over a fake console, and that console."""
    console = _FakeConsole()
    monkeypatch.setattr(tui, "_WinConsole", lambda: console)
    return tui.WindowsKeyReader(asyncio.get_running_loop()), console


async def _next_keys(reader, count):
    return [await asyncio.wait_for(reader.get(), 5) for _ in range(count)]


windows_only = pytest.mark.skipif(
    sys.platform != "win32", reason="the Windows console key reader"
)


@windows_only
async def test_windows_reader_queues_waiting_keys_in_one_callback(
    monkeypatch,
):
    """A paste waits in the console as a run of keys. The reader posts
    the run to the loop in one callback, so the input loop's drain finds
    all of it."""
    loop = asyncio.get_running_loop()
    posted = []
    real_post = loop.call_soon_threadsafe

    def recording_post(callback, *args):
        posted.append(callback)
        return real_post(callback, *args)

    monkeypatch.setattr(loop, "call_soon_threadsafe", recording_post)
    reader, console = _windows_reader(monkeypatch)
    try:
        console.send(_typed("ab\x7fc\r"))
        keys = [await reader.get()]
        while (key := reader.get_nowait()) is not None:
            keys.append(key)
    finally:
        reader.close()
        reader._thread.join(30)
    assert keys == ["a", "b", "backspace", "c", "enter"]
    assert posted.count(reader._enqueue) == 1
    # close ends the thread, which hands the console back
    assert not reader._thread.is_alive() and console.closed


@windows_only
async def test_windows_reader_takes_u00e0_as_a_character(monkeypatch):
    """A typed U+00E0 is a character. It reaches the queue with the keys
    around it, and the key pressed after it is its own key."""
    reader, console = _windows_reader(monkeypatch)
    try:
        console.send(_typed("vo\xe0"))
        keys = await _next_keys(reader, 3)
        assert reader.get_nowait() is None
        # an arrow key, a function key (which names no key), then Enter
        arrow = [(True, 0x26, 0, 0x100), (False, 0x26, 0, 0x100)]
        f1 = [(True, 0x70, 0, 0), (False, 0x70, 0, 0)]
        console.send(arrow + f1 + _typed("\r\xe0x"))
        keys += await _next_keys(reader, 4)
        assert reader.get_nowait() is None
    finally:
        reader.close()
        reader._thread.join(30)
    assert keys == ["v", "o", "\xe0", "up", "enter", "\xe0", "x"]


@windows_only
async def test_windows_reader_joins_surrogate_pairs(monkeypatch):
    """The console delivers a character outside the BMP as two UTF-16
    halves. They reach the queue as one character, and a half without
    its pair is dropped, so every queued key can be painted."""
    emoji, high, low = "\U0001f600", "\ud83d", "\ude00"
    reader, console = _windows_reader(monkeypatch)
    try:
        console.send(_typed("a" + emoji + "b"))
        # a pair whose halves arrive in two waits
        console.send(_typed("c" + high))
        console.send(_typed(low + "d"))
        # halves without a pair
        console.send(_typed(high + "e" + low + "f" + high))
        console.send(_typed("g"))
        keys = await _next_keys(reader, 9)
        assert reader.get_nowait() is None
    finally:
        reader.close()
        reader._thread.join(30)
    assert keys == ["a", emoji, "b", "c", emoji, "d", "e", "f", "g"]
    "".join(keys).encode("utf-8")


@windows_only
async def test_windows_reader_drops_the_rest_of_one_batch(monkeypatch):
    """``drop_batch`` discards the keys that waited in the console with
    the key last taken, and no key of a later wait."""
    reader, console = _windows_reader(monkeypatch)
    try:
        console.send(_typed("ab\rcd"))
        console.send(_typed("e"))
        assert await _next_keys(reader, 3) == ["a", "b", "enter"]
        # the later wait is queued when the drop runs
        await _wait_for(lambda: reader._queue.qsize() == 1)
        reader.drop_batch()
        assert await _next_keys(reader, 1) == ["e"]
        assert reader.get_nowait() is None
        reader.drop_batch()  # nothing left to drop
        console.send(_typed("f"))
        assert await _next_keys(reader, 1) == ["f"]
    finally:
        reader.close()
        reader._thread.join(30)


@windows_only
async def test_windows_reader_without_a_console_delivers_no_key(monkeypatch):
    """Where no console opens, the reader thread ends at once, no key
    arrives, and ``close`` has nothing to stop."""

    def no_console():
        raise OSError("no console")

    monkeypatch.setattr(tui, "_WinConsole", no_console)
    reader = tui.WindowsKeyReader(asyncio.get_running_loop())
    reader._thread.join(30)
    assert not reader._thread.is_alive()
    assert reader.get_nowait() is None
    reader.close()


#: Runs in a process that owns a console. It writes key event records
#: into that console's input buffer, reads them through the real reader,
#: and prints what it saw as JSON. argv[1] is the directory that holds
#: the package under test.
_CONSOLE_CHILD = r"""
import asyncio, ctypes, json, sys
from ctypes import wintypes

k32 = ctypes.WinDLL("kernel32", use_last_error=True)
dword = wintypes.DWORD


class Key(ctypes.Structure):
    _fields_ = [
        ("bKeyDown", wintypes.BOOL),
        ("wRepeatCount", wintypes.WORD),
        ("wVirtualKeyCode", wintypes.WORD),
        ("wVirtualScanCode", wintypes.WORD),
        ("UnicodeChar", wintypes.WORD),
        ("dwControlKeyState", dword),
    ]


class Record(ctypes.Structure):
    _fields_ = [("EventType", wintypes.WORD), ("Key", Key)]


handle, count = wintypes.HANDLE, ctypes.POINTER(dword)
k32.CreateFileW.restype = handle
k32.CreateFileW.argtypes = [
    wintypes.LPCWSTR, dword, dword, ctypes.c_void_p, dword, dword, handle
]
k32.GetConsoleMode.argtypes = [handle, count]
k32.GetNumberOfConsoleInputEvents.argtypes = [handle, count]
k32.WriteConsoleInputW.argtypes = [
    handle, ctypes.POINTER(Record), dword, count
]
conin = k32.CreateFileW("CONIN$", 0xC0000000, 3, None, 3, 0, None)


def ask(function):
    value = dword()
    return value.value if function(conin, ctypes.byref(value)) else None


if ask(k32.GetConsoleMode) is None:
    print(json.dumps({"console": False}))
    sys.exit(0)
sys.path.insert(0, sys.argv[1])
from cronstable import tui


def press(vk=0, unit=0, state=0):
    records = []
    for down in (1, 0):
        record = Record(EventType=1)
        record.Key.bKeyDown, record.Key.wRepeatCount = down, 1
        record.Key.wVirtualKeyCode, record.Key.UnicodeChar = vk, unit
        record.Key.dwControlKeyState = state
        records.append(record)
    return records


typed = (
    press(0x41, ord("a"))
    + press(0, 0xE0)
    + press(0x26, 0, 0x100)  # the up arrow
    + press(0, 0xD83D)  # U+1F600 as its two halves
    + press(0, 0xDE00)
    + press(0x51, ord("@"), 0x09)  # AltGr+Q: left Ctrl and right Alt
    + [Record(EventType=0x10)]  # a focus event, which is no key
    + press(0x0D, 0x0D)
)


async def main():
    loop = asyncio.get_running_loop()
    seen = {"console": True, "modes": [ask(k32.GetConsoleMode)]}
    seen.update(alive=[], left=[])

    def opened():
        reader = tui.WindowsKeyReader(loop)
        seen["modes"].append(ask(k32.GetConsoleMode))
        return reader

    def close(reader):
        reader.close()
        reader._thread.join(10)
        seen["alive"].append(reader._thread.is_alive())
        seen["modes"].append(ask(k32.GetConsoleMode))
        seen["left"].append(ask(k32.GetNumberOfConsoleInputEvents))

    close(opened())  # a reader that is closed before a key arrives
    reader = opened()
    records, written = (Record * len(typed))(*typed), dword()
    k32.WriteConsoleInputW(conin, records, len(typed), ctypes.byref(written))
    seen["written"], keys = written.value == len(typed), []
    try:
        for _ in range(6):
            keys.append(await asyncio.wait_for(reader.get(), 10))
    except TimeoutError:
        pass
    while (key := reader.get_nowait()) is not None:
        keys.append(key)
    seen["keys"] = keys
    close(reader)
    return seen


print(json.dumps(asyncio.run(main())))
"""

#: The exit status of a process that Windows could not attach to a
#: console or a desktop (STATUS_DLL_INIT_FAILED).
_NO_CONSOLE_EXIT = 0xC0000142


@windows_only
def test_windows_reader_reads_key_events_from_a_real_console():
    """The reader over a real console. A child process owns a hidden
    console and types into it, so the console that runs the tests is never
    read or changed. The reader names each key, holds the console in raw
    input mode while it is open, and on close ends its thread, restores
    the mode and leaves no record behind."""
    import os
    import subprocess

    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = 0  # SW_HIDE
    root = os.path.dirname(os.path.dirname(os.path.abspath(tui.__file__)))
    try:
        child = subprocess.run(
            [sys.executable, "-c", _CONSOLE_CHILD, root],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            creationflags=subprocess.CREATE_NEW_CONSOLE,
            startupinfo=startup,
            timeout=50,
        )
    except OSError as err:
        pytest.skip("no hidden console: %s" % err)
    if child.returncode == _NO_CONSOLE_EXIT and not child.stdout:
        pytest.skip("no hidden console: the child could not start in one")
    assert child.returncode == 0, child.stderr.decode(errors="replace")
    seen = json.loads(child.stdout)
    if not seen["console"]:
        pytest.skip("no hidden console: the child has no console")
    assert seen["written"]
    assert seen["keys"] == ["a", "\xe0", "up", "\U0001f600", "@", "enter"]
    before, *modes = seen["modes"]
    # raw while a reader is open, and as it was once the reader closed
    assert before != 0 and modes == [0, before, 0, before]
    assert seen["alive"] == [False, False]
    assert seen["left"] == [0, 0]


def _hotkey_rig(tmp_path, keys=None):
    """A bare app over two ``db-`` jobs and one other, whose job actions
    record what they were asked to do and reach no daemon."""
    app = _bare_app(tmp_path)
    if keys is not None:
        app.keys = keys
    app.jobs = [
        _job("db-backup", command="pg_dump prod"),
        _job("db-restore", command="pg_restore prod", running=True),
        _job("mail-digest", command="digest"),
    ]
    app.by_name = {job["name"]: job for job in app.jobs}
    app.recompute_view()
    acted = []

    def record(what):
        async def action(name):
            acted.append((what, name))

        return action

    for what in ("run", "cancel", "pause", "resume"):
        setattr(app, what + "_job", record(what))
    app.open_drawer = lambda name, tab="logs": acted.append(("open", name))
    app.copy_command = lambda job: acted.append(("copy", job.get("name")))
    return app, acted


@windows_only
async def test_windows_paste_with_a_line_break_fires_no_hotkey(
    tmp_path, monkeypatch
):
    """The console marks no paste, so a pasted line break is an Enter.
    The keys that waited in the console behind an Enter typed into the
    filter are the rest of the paste and are dropped. A key that arrives
    later acts."""
    reader, console = _windows_reader(monkeypatch)
    app, acted = _hotkey_rig(tmp_path, reader)
    try:
        console.send(_typed("/"))
        console.send(_typed("db-\rprod export\r"))
        console.send(_typed("p"))
        # the later key is queued when the paste is cut
        await _wait_for(lambda: reader._queue.qsize() == 3)
        async with _InputLoop(app):
            await _wait_for(lambda: acted)
        assert acted == [("pause", "db-backup")]
        assert app.filter_text == "db-" and app.focus is None
    finally:
        reader.close()
        reader._thread.join(30)


class _BatchKeys(ScriptedKeys):
    """A key source whose queued keys arrived together, as one batch of
    the Windows console reader does."""

    def drop_batch(self):
        while self.get_nowait() is not None:
            pass


async def test_enter_in_a_text_field_drops_the_keys_that_arrived_with_it(
    tmp_path,
):
    """A key source that marks no paste delivers a pasted line break, tab
    or escape as Enter, Tab or Esc. When such a key takes the focus out of
    a text field, the keys that arrived with it are the rest of a paste
    and act on nothing. Keys that arrive on their own act. So do the keys
    behind an Enter typed with no field focused. The keys behind a Tab
    that leaves the palette focused are typed into it."""
    app, acted = _hotkey_rig(tmp_path, _BatchKeys())
    async with _InputLoop(app) as loop:
        await loop.burst("/", *"db-", "enter", *"prod export", "enter")
        assert acted == []
        assert app.filter_text == "db-" and app.focus is None
        assert [job["name"] for job in app.view] == ["db-backup", "db-restore"]
        # Tab and Esc leave the filter as Enter does
        for leave in ("tab", "esc"):
            await loop.burst("/", "ctrl+u", *"db-", leave, *"prod export")
            assert acted == [], leave
            assert app.filter_text == "db-" and app.focus is None, leave
        # Tab in the palette keeps the focus, so the keys behind it are
        # typed into the palette
        await loop.burst("ctrl+k", *"zz", "tab", *"rp")
        assert app.inputs["palette"] == "zzrp" and app.focus == "palette"
        await loop.burst("esc", *"rp")
        assert acted == [] and not app.is_open("palette")
        # typed keys: each arrives on its own
        for key in ["/", "backspace", "enter", "j", "x"]:
            await loop.burst(key)
        assert acted == [("cancel", "db-restore")]
        assert app.filter_text == "db"
        # Enter on the list opens a drawer, and the keys behind it act
        del acted[:]
        await loop.burst("enter", "k", "p")
        assert acted == [("open", "db-restore"), ("pause", "db-backup")]
        # the palette follows the filter's rule
        del acted[:]
        await loop.burst("ctrl+k", *"Logs: mail-digest", "enter", "r", "p")
        assert acted == [("open", "mail-digest")]
        assert not app.is_open("palette") and app.focus is None


def _paste_keys(text):
    """The keys that a terminal in bracketed paste mode delivers for a
    paste of ``text``."""
    marked = tui.PASTE_START + text + tui.PASTE_END
    return KeyDecoder().feed(marked.encode("utf-8"))


async def test_pasted_text_edits_the_focused_field_and_fires_no_hotkey(
    tmp_path,
):
    """A marked paste is text. The focused field takes it without its
    line breaks and keeps the focus. With no field focused the paste does
    nothing, whatever it spells."""
    app, acted = _hotkey_rig(tmp_path)
    calls = _count_rebuilds(app)
    async with _InputLoop(app) as loop:
        await loop.burst("/", *_paste_keys("db-\rprod export\r"))
        assert app.filter_text == "db-prod export" and app.focus == "filter"
        assert acted == [] and calls == ["db-prod export"]
        await loop.burst("ctrl+u", *"db-", "enter")
        before = _view_state(app)
        # typed, these toggle the wallboard, acknowledge, pause, cancel,
        # run, copy, quit, focus the filter, open the help and move down
        await loop.burst(*_paste_keys("wapxrcq/?\rj"))
        assert acted == [] and _view_state(app) == before
        assert not (app.wallboard or app.quit or app.open_overlays)
        await loop.burst("p")
        assert acted == [("pause", "db-backup")]


async def test_pasted_text_reaches_an_overlay_that_is_a_text_input(tmp_path):
    """The sandbox and the palette take every key as typing, so a paste
    lands in them. An overlay with hotkeys takes none of it."""
    app, acted = _hotkey_rig(tmp_path)
    app.open("sandbox")
    assert app.focus is None
    for key in _paste_keys("*/5 * * * *\n"):
        await app.handle_key(key)
    assert app.inputs["sandbox"] == "*/5 * * * *"
    app.close("sandbox")
    await app.handle_key("ctrl+k")
    for key in _paste_keys("db-\rbackup"):
        await app.handle_key(key)
    assert app.inputs["palette"] == "db-backup" and app.is_open("palette")
    await app.handle_key("esc")
    app.open("help")
    for key in _paste_keys("jj?"):
        await app.handle_key(key)
    assert app.is_open("help") and app.panel_scroll == 0
    assert acted == []


async def test_escape_prefixed_arrow_leaves_the_overlay_open(tmp_path):
    """Alt and an arrow, sent with an ``Esc`` prefix, act as the arrow in
    the overlay on top. The overlay stays open, and the list beneath
    keeps its row."""
    app, acted = _hotkey_rig(tmp_path)
    for stream in (b"\x1b\x1b[B", b"\x1b\x1bOB", b"\x1b[1;3B"):
        app.open("help")
        for key in KeyDecoder().feed(stream):
            await app.handle_key(key)
        assert app.is_open("help") and app.panel_scroll == 1, stream
        assert app.sel == 0 and acted == [], stream
        app.close("help")


async def test_queued_filter_keys_track_the_selection_edit_by_edit(tmp_path):
    """The selection follows its job through every intermediate filter
    and keeps its row number when the job drops out, so the row a burst
    ends on depends on every edit in it."""
    jobs = [
        _job("a"),
        _job("b"),
        _job("c", command="zz1"),
        _job("d", command="zz"),
        _job("e", command="zz1"),
        _job("f", command="zz1"),
    ]
    app, _ = _filter_rig(tmp_path, jobs)
    app.sel = 3
    assert app.selected_job()["name"] == "d"
    calls = _count_rebuilds(app)
    async with _InputLoop(app) as loop:
        await loop.burst("/", "z", "z", "1")
    # "zz" keeps d as row 1 of c d e f; "zz1" drops it, so row 1 of
    # c e f is selected. One rebuild from the unfiltered view would
    # clamp row 3 to f.
    assert [job["name"] for job in app.view] == ["c", "e", "f"]
    assert app.selected_job()["name"] == "e"
    assert calls == ["zz1"]
    # widening edits keep the job by name without a view between them
    async with _InputLoop(app) as loop:
        await loop.burst("backspace", "backspace", "backspace")
    assert app.selected_job()["name"] == "e" and app.sel == 4
    assert calls == ["zz1", ""]


async def test_queued_filter_keys_over_a_selected_row_without_a_name(
    tmp_path,
):
    """A selected row without a name keeps its row number through every
    edit, so each edit of a burst builds its view."""
    nameless = _job("placeholder", command="xy", scheduled_in=30)
    del nameless["name"]
    jobs = [
        _job("p1", command="q", scheduled_in=10),
        _job("p2", command="q", scheduled_in=20),
        nameless,
        _job("a", command="x", scheduled_in=40),
        _job("b", command="xy", scheduled_in=50),
        _job("c", command="xy", scheduled_in=60),
    ]
    app, acted = _filter_rig(tmp_path, jobs)
    ref, ref_acted = _filter_rig(tmp_path, jobs)
    for each in (app, ref):
        each.sort_key = "next"
        each.recompute_view()
        each.sel = 2
        assert each.selected_job() is nameless
    keys = ["/", "x", "y", "enter", "r"]
    for key in keys:
        await ref.handle_key(key)
    async with _InputLoop(app) as loop:
        await loop.burst(*keys)
    # "x" leaves the nameless row, a, b, c with row 2 on b, and "xy"
    # follows b by name. One rebuild for "xy" leaves row 2 on c.
    assert _view_state(app) == _view_state(ref)
    assert acted == ref_acted == [("run", "b")]


async def test_keys_after_queued_filter_edits_act_on_the_filtered_view(
    tmp_path,
):
    """Every key that is no filter edit sees the view its preceding
    edits produce, in the same queue pass."""
    jobs = _filter_fleet(nameless=True)
    app, acted = _filter_rig(tmp_path, jobs)
    ref, ref_acted = _filter_rig(tmp_path, jobs)
    keys = [
        *"/bon",  # filter to the four bone jobs
        "enter",  # blur: the list keys act again
        "j",
        "enter",  # open the second filtered row
        "r",
        "c",
        "end",
        "c",
        "s",  # sort by status
        "c",
        *"/e",  # narrow again, mid-burst
        "esc",
        "home",
        "enter",
        "/",
        "ctrl+u",
        "tab",
        "f",  # status segment: ok
        "k",
        "enter",
    ]
    for key in keys:
        await ref.handle_key(key)
    calls = _count_rebuilds(app)
    async with _InputLoop(app) as loop:
        await loop.burst(*keys)
    assert acted == ref_acted
    assert acted == [
        ("open", "bone"),
        ("run", "bone"),
        ("copy", "bone"),
        ("copy", "etl-10"),
        ("copy", "etl-10"),
        ("open", "bone"),
        ("open", "beacon"),
    ]
    assert _view_state(app) == _view_state(ref)
    # one rebuild per run of edits, one per sort or segment key
    assert calls == ["bon", "bon", "bone", "", ""]


async def test_queued_keys_leave_the_view_that_single_keys_leave(tmp_path):
    """Random key sequences, queued in random bursts through the input
    loop, against the same keys handled one at a time."""
    import random

    typed = list("beno1- uhZ")
    edits = ["backspace", "backspace", "ctrl+u"]
    other = [
        *["/"] * 5,
        "enter",
        "esc",
        "tab",
        "j",
        "k",
        "pgdn",
        "pgup",
        "home",
        "end",
        "s",
        "S",
        "f",
        "c",
        "r",
    ]
    pool = typed * 4 + edits * 3 + other
    # Enter and r read the selected job's name, which the nameless job
    # lacks, so the fleet that has it runs without those two keys
    fleets = {
        False: (_filter_fleet(), pool),
        True: (
            _filter_fleet(nameless=True),
            [key for key in pool if key not in ("enter", "r")],
        ),
    }
    for seed in range(200):
        rng = random.Random(seed)
        jobs, keyset = fleets[seed % 2 == 1]
        app, acted = _filter_rig(tmp_path, jobs)
        ref, ref_acted = _filter_rig(tmp_path, jobs)
        app.sel = ref.sel = rng.randrange(len(jobs))
        keys = [rng.choice(keyset) for _ in range(70)]
        done = 0
        async with _InputLoop(app) as loop:
            while done < len(keys):
                chunk = keys[done : done + rng.randint(1, 14)]
                done += len(chunk)
                for key in chunk:
                    await ref.handle_key(key)
                await loop.burst(*chunk)
                where = (seed, keys[:done])
                assert _view_state(app) == _view_state(ref), where
                assert acted == ref_acted, where
                assert app._filter_typed == [], where


async def test_queued_filter_keys_over_a_view_built_elsewhere(tmp_path):
    """A view that no rebuild produced is no shortcut for the next one:
    the queued edits still land where single keys land."""
    jobs = _filter_fleet(nameless=True)
    runs = ["/o", "/on", "/one", [*"/one", "backspace", *"e b"]]
    for swap in ("view", "jobs", "sort"):
        for keys in runs:
            app, _ = _filter_rig(tmp_path, jobs)
            ref, _ = _filter_rig(tmp_path, jobs)
            for each in (app, ref):
                if swap == "view":
                    each.view = [jobs[7], jobs[2], jobs[0]]
                    each.sel = 1
                elif swap == "jobs":
                    each.jobs = jobs[3:]
                else:
                    each.sort_key = "duration"
            for key in keys:
                await ref.handle_key(key)
            async with _InputLoop(app) as loop:
                await loop.burst(*keys)
            assert _view_state(app) == _view_state(ref), (swap, keys)


async def test_filter_edit_routing_matches_the_key_dispatch(tmp_path):
    """``_edits_filter`` claims exactly the keys that the dispatch order
    behind it turns into the same filter edit, whatever else is open or
    focused. The reference app takes every key through that order, so a
    key that an earlier arm owns (the palette, its chord, Esc, a commit)
    cannot become a filter edit unnoticed."""
    keys = [
        "x",
        " ",
        "/",
        "backspace",
        "ctrl+u",
        "enter",
        "esc",
        "tab",
        "up",
        "ctrl+k",
        "ctrl+c",
        "w",
    ]
    setups = {
        "list": lambda app: None,
        "filter": lambda app: setattr(app, "focus", "filter"),
        "booting": lambda app: (
            setattr(app, "focus", "filter"),
            setattr(app, "booting", True),
        ),
        "palette": lambda app: (
            app.open("palette"),
            setattr(app, "focus", "palette"),
        ),
        "token": lambda app: (
            app.open("token"),
            setattr(app, "focus", "token"),
        ),
        "palette over filter": lambda app: (
            setattr(app, "focus", "filter"),
            app.open("palette"),
        ),
    }

    def reached(app):
        return (
            _view_state(app),
            dict(app.inputs),
            list(app.open_overlays),
            app.quit,
            app.wallboard,
        )

    for label, setup in setups.items():
        for key in keys:
            jobs = _filter_fleet()
            app, _ = _filter_rig(tmp_path, jobs)
            ref, _ = _filter_rig(tmp_path, jobs)
            ref._edits_filter = lambda key: False
            for each in (app, ref):
                setup(each)
                each.inputs["filter"] = "seed"
            claimed = app._edits_filter(key)
            await app.handle_key(key)
            await ref.handle_key(key)
            assert reached(app) == reached(ref), (label, key)
            assert claimed == (ref.inputs["filter"] != "seed"), (label, key)


async def test_key_source_without_a_queue_peek_rebuilds_per_key(tmp_path):
    """A key source that offers only ``get`` still drives the loop: each
    key is its own pass."""

    class OnlyGet:
        def __init__(self):
            self.queue = asyncio.Queue()

        def send(self, *keys):
            for key in keys:
                self.queue.put_nowait(key)

        async def get(self):
            return await self.queue.get()

    app, _ = _filter_rig(tmp_path, _filter_fleet(nameless=True))
    app.keys = OnlyGet()
    calls = _count_rebuilds(app)
    async with _InputLoop(app) as loop:
        await loop.burst(*"/bon")
    assert calls == ["b", "bo", "bon"]
    assert [job.get("name") for job in app.view] == [
        None,
        "bone",
        "bone",
        "etl-10",
    ]


def test_scripted_keys_hand_out_queued_keys_without_waiting():
    keys = ScriptedKeys()
    assert keys.get_nowait() is None
    keys.send("a", "b")
    assert [keys.get_nowait(), keys.get_nowait()] == ["a", "b"]
    assert keys.get_nowait() is None


def test_filter_admits_is_the_view_text_filter():
    """The per-job test the narrowing shortcut applies is the one
    ``compute_view`` applies to the whole list."""
    jobs = _filter_fleet(nameless=True)
    for text in ("", "  ", "bon", "BONE", " one ", "bin/one b", "zz", "-1"):
        needle = text.strip().lower()
        admitted = [job for job in jobs if tui._filter_admits(job, needle)]
        viewed = compute_view(jobs, text, "all", "name", 1)
        assert sorted(map(id, admitted)) == sorted(map(id, viewed)), text


async def test_paint_and_poll_follow_a_filter_burst(tmp_path):
    """The frame and the poll after a burst both read the filtered
    view: the frame shows it, and the poll keeps its selection."""
    h = Harness()
    h.daemon.jobs = [
        _job("north-beacon"),
        _job("south-beacon"),
        _job("pulse-check"),
    ]
    try:
        app = await h.start(tmp_path)
        await _wait_for(lambda: len(app.jobs) == 3)
        polled = app.jobs
        h.keys.send("j", "j", "/", *"beacon", "enter")
        await _wait_for(lambda: app.focus is None and app.filter_text)
        assert [j["name"] for j in app.view] == [
            "north-beacon",
            "south-beacon",
        ]
        # south-beacon was row 2 of three and is row 1 of two
        assert app.selected_job()["name"] == "south-beacon"
        await h.settle()
        screen = h.term.screen()
        assert "south-beacon" in screen and "pulse-check" not in screen
        await _wait_for(lambda: app.jobs is not polled)
        assert [j["name"] for j in app.view] == [
            "north-beacon",
            "south-beacon",
        ]
        assert app.selected_job()["name"] == "south-beacon"
    finally:
        await h.stop()

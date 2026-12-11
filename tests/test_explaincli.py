"""Tests for the ``cronstable explain`` command (:mod:`cronstable.explaincli`).

The command prints :func:`cronstable.croninfo.schedule_preview`, the payload
behind ``GET /schedule/preview``, with no daemon. Most tests drive it
through ``cronstable.__main__.main_loop``, so the parser, the dispatch
branch, and the command run together.

Run times depend on the clock, so a test that pins whole output names a
year in the expression: the runs of ``0 12 1 7 * 2098`` are the same
whenever the test runs. The parity tests ask the daemon's handler before
and after the command, and the command must match one of the two answers.
"""

import argparse
import datetime
import io
import json
import sys

import pytest

import cronstable.__main__ as main
from cronstable import _cliargs, croninfo, explaincli
from cronstable.config import parse_config_string
from tests.conftest import Req, _cron

# a job, so that the daemon the parity tests ask has a configuration
_ANY_JOB = """
jobs:
  - name: tick
    command: "true"
    schedule: "@reboot"
"""

NOON_JULY_2098 = "0 12 1 7 * 2098"


@pytest.fixture
def explain(monkeypatch, capsys, tmp_path):
    """Run ``cronstable explain`` through the entry point.

    Returns the exit status, stdout, and stderr. ``before`` holds arguments
    that go ahead of the subcommand. The default configuration path names
    nothing, as on a machine that has never run the daemon.
    """
    monkeypatch.setattr(main, "CONFIG_DEFAULT", str(tmp_path / "no config"))
    # from Python 3.14 on, argparse colors its usage and errors when the
    # environment forces color, and these tests read them as plain text
    monkeypatch.setenv("PYTHON_COLORS", "0")

    def run(*argv, before=()):
        monkeypatch.setattr(
            sys, "argv", ["cronstable", *before, "explain", *argv]
        )
        with pytest.raises(SystemExit) as stop:
            main.main_loop()
        out, err = capsys.readouterr()
        return stop.value.code, out, err

    return run


def _args(expression, **overrides):
    """The namespace that the parser builds, for a direct ``dispatch``."""
    ns = argparse.Namespace(
        command="explain",
        expression=expression,
        unquoted=[],
        tz=None,
        count=_cliargs.EXPLAIN_COUNT_DEFAULT,
        seed=None,
        json=False,
    )
    for key, value in overrides.items():
        setattr(ns, key, value)
    return ns


def _run_lines(out):
    """The run lines of the text output, as ``(timestamp, weekday)``."""
    return [
        tuple(line.split())
        for line in out.splitlines()
        if line.startswith("  ") and line[2:3].isdigit()
    ]


# ---------------------------------------------------------------------------
# text output
# ---------------------------------------------------------------------------


def test_text_output_names_the_description_lint_and_runs(explain):
    status, out, err = explain(NOON_JULY_2098, "-n", "1")
    assert (status, err) == (0, "")
    assert out == (
        "Expression:  0 12 1 7 * 2098\n"
        "Description: At 12:00, on the 1st of the month, in July, in 2098\n"
        "\n"
        "Lint: no findings\n"
        "\n"
        "Next runs (UTC):\n"
        "  2098-07-01T12:00:00+00:00  Tue\n"
    )


def test_text_output_says_when_the_schedule_ends_before_the_count(explain):
    # twelve runs by default, and the year holds one
    status, out, _err = explain(NOON_JULY_2098)
    assert status == 0
    assert out.endswith(
        "Next runs (UTC):\n"
        "  2098-07-01T12:00:00+00:00  Tue\n"
        "The schedule has no runs after these.\n"
    )


def test_text_output_lists_each_finding_as_level_code_message(explain):
    status, out, err = explain("*/7 * * * * 2098", "-n", "2")
    assert (status, err) == (0, "")
    assert out == (
        "Expression:  */7 * * * * 2098\n"
        "Description: At minutes 00, 07, 14, 21, 28, 35, 42, 49, 56 past "
        "every hour, every day, in 2098\n"
        "\n"
        "Lint:\n"
        "  warning [uneven-step] '*/7' in the minute field produces uneven "
        "intervals: a step of 7 does not divide evenly into 60. When the "
        "field starts over, the gap is only 4 minutes\n"
        "\n"
        "Next runs (UTC):\n"
        "  2098-01-01T00:00:00+00:00  Wed\n"
        "  2098-01-01T00:07:00+00:00  Wed\n"
    )


def _quarter_after(instant):
    """The first quarter-hour boundary after ``instant``."""
    floor = instant.replace(second=0, microsecond=0)
    return floor + datetime.timedelta(minutes=15 - floor.minute % 15)


def test_text_output_of_a_live_schedule_lists_the_runs_from_now(explain):
    started = datetime.datetime.now(datetime.UTC)
    status, out, _err = explain("*/15 * * * *", "-n", "4")
    finished = datetime.datetime.now(datetime.UTC)
    assert status == 0
    assert "Description: Every 15 minutes, every day\n" in out
    runs = _run_lines(out)
    times = [datetime.datetime.fromisoformat(stamp) for stamp, _day in runs]
    # the first run follows the instant at which the command ran
    assert times[0] in (_quarter_after(started), _quarter_after(finished))
    quarter = datetime.timedelta(minutes=15)
    assert times == [times[0] + n * quarter for n in range(4)]
    days = "Mon Tue Wed Thu Fri Sat Sun".split()
    assert [day for _stamp, day in runs] == [
        days[when.weekday()] for when in times
    ]


def test_text_output_for_reboot_has_no_runs(explain):
    status, out, err = explain("@reboot")
    assert (status, err) == (0, "")
    assert out == (
        "Expression:  @reboot\n"
        "Description: Once, when cronstable starts (@reboot)\n"
        "\n"
        "Lint: no findings\n"
        "\n"
        "Next runs: none. @reboot has no scheduled times.\n"
    )


def test_text_output_for_a_schedule_that_never_runs(explain):
    status, out, err = explain("0 0 30 2 *")
    # a lint finding alone leaves the status at 0
    assert (status, err) == (0, "")
    assert out == (
        "Expression:  0 0 30 2 *\n"
        "Description: At 00:00, on the 30th of the month, in February\n"
        "\n"
        "Lint:\n"
        "  warning [never-fires] no future runs: no calendar date matches "
        "the selected day, month and weekday\n"
        "\n"
        "Next runs: none. The schedule has no future runs.\n"
    )


def test_render_aligns_the_levels_and_names_every_weekday():
    payload = {
        "expression": "H 0 * * *",
        "timezone": "Asia/Tokyo",
        "seed": "backup",
        "valid": True,
        "reboot": False,
        "normalized": "H 0 * * *",
        "description": "At 00:19, every day",
        # 2026-12-07 is a Monday
        "fires": [
            "2026-12-{:02d}T00:19:00+09:00".format(day) for day in range(7, 14)
        ],
        "never_fires": False,
        "lint": [
            {"code": "hashed-slot", "level": "note", "message": "a note"},
            {"code": "uneven-step", "level": "warning", "message": "a risk"},
        ],
        "resolved": "19 0 * * *",
    }
    assert explaincli._render(payload, 7) == (
        "Expression:  H 0 * * *\n"
        "Resolved:    19 0 * * *\n"
        "Description: At 00:19, every day\n"
        "\n"
        "Lint:\n"
        "  note    [hashed-slot] a note\n"
        "  warning [uneven-step] a risk\n"
        "\n"
        "Next runs (Asia/Tokyo):\n"
        "  2026-12-07T00:19:00+09:00  Mon\n"
        "  2026-12-08T00:19:00+09:00  Tue\n"
        "  2026-12-09T00:19:00+09:00  Wed\n"
        "  2026-12-10T00:19:00+09:00  Thu\n"
        "  2026-12-11T00:19:00+09:00  Fri\n"
        "  2026-12-12T00:19:00+09:00  Sat\n"
        "  2026-12-13T00:19:00+09:00  Sun\n"
    )


# ---------------------------------------------------------------------------
# what a configuration's schedule string accepts
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "expression",
    [
        # five, six, and seven fields
        "*/5 * * * *",
        "0 3 * * mon-fri",
        "0 0 1 1 * 2098",
        "*/15 * * * * * *",
        "0 15 10 ? * MON-FRI 2098",
        # nicknames
        "@yearly",
        "@annually",
        "@monthly",
        "@weekly",
        "@daily",
        "@midnight",
        "@hourly",
        "@reboot",
        # last-day and business-day forms
        "0 0 L * *",
        "0 0 * * L5",
        "0 0 LW * *",
        "0 0 L-3 * *",
        "0 0 15W * *",
        "0 0 * * 5#3",
        "0 0 * * mon#1",
    ],
)
def test_accepts_what_a_schedule_string_accepts(explain, expression):
    status, out, err = explain(expression, "--json")
    assert (status, err) == (0, "")
    payload = json.loads(out)
    assert payload["valid"] is True
    assert payload["expression"] == expression
    assert not payload["description"].startswith("Custom schedule")


@pytest.mark.parametrize(
    "expression", ["H * * * *", "H H(0-5) * * *", "H/15 * * * *"]
)
def test_accepts_the_hash_forms_with_a_seed(explain, expression):
    status, out, _err = explain(expression, "--seed", "backup", "--json")
    assert status == 0
    payload = json.loads(out)
    assert payload["valid"] is True
    # the engine wrote the slots that the job name hashes to
    assert "h" not in payload["resolved"].lower()


# ---------------------------------------------------------------------------
# --json: the payload of GET /schedule/preview
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "expression, query",
    [
        ("*/15 * * * *", {}),
        ("0 3 * * 1-5", {"tz": "America/New_York", "limit": "5"}),
        ("30 2 * * *", {"tz": "Europe/Berlin", "limit": "2"}),
        ("  0   0 * * *  ", {"limit": "1"}),
        ("@midnight", {"limit": "3"}),
        ("@reboot", {}),
        ("@REBOOT", {"seed": "boot"}),
        ("H H * * *", {"seed": "backup"}),
        ("H/15 * * * *", {"seed": "backup", "tz": "Asia/Tokyo"}),
        ("0 0 13 * 5", {"limit": "2"}),
        ("0 0 30 2 *", {}),
        ("0 0 1 1 * 2020", {}),
        (NOON_JULY_2098, {"limit": "4"}),
        ("0 0 LW * *", {"limit": "60"}),
        # out of range, so the handler and the command both bound it
        ("0 0 * * 5#3", {"limit": "500"}),
        ("0 0 * * *", {"limit": "0"}),
        ("0 0 * * *", {"limit": "-3"}),
        # rejected, with the engine's own reason
        ("0 */5 * * * ?", {}),
        ("61 * * * *", {"tz": "Asia/Tokyo"}),
        ("H H * * *", {}),
        ("not a schedule", {"seed": "backup"}),
    ],
)
async def test_json_is_the_payload_that_the_api_returns(
    explain, expression, query
):
    cron = _cron(_ANY_JOB)

    async def api():
        response = await cron._web_schedule_preview(
            Req(query={"expr": expression, **query})
        )
        assert response.status == 200
        return json.loads(response.text)

    argv = [expression, "--json"]
    for flag, key in (("--tz", "tz"), ("-n", "limit"), ("--seed", "seed")):
        if key in query:
            argv += [flag, query[key]]
    before = await api()
    status, out, _err = explain(*argv)
    after = await api()
    payload = json.loads(out)
    # a run can come due between two of the three answers
    assert payload in (before, after)
    assert list(payload) in (list(before), list(after))
    assert status == (0 if payload["valid"] else 1)


def test_json_is_one_line_of_ascii(explain):
    # the engine reads these digits, and a job name can hold any character
    status, out, _err = explain(
        "０ ０ 1 7 * 2098", "--seed", "sauvegarde-données", "--json"
    )
    assert status == 0
    assert out.isascii()
    assert out.endswith("\n") and out.count("\n") == 1
    payload = json.loads(out)
    assert payload["expression"] == "０ ０ 1 7 * 2098"
    assert payload["seed"] == "sauvegarde-données"
    assert payload["fires"] == ["2098-07-01T00:00:00+00:00"]


def test_json_prints_the_payload_of_a_rejected_expression(explain):
    status, out, err = explain("0 */5 * * * ?", "--json")
    assert status == 1
    payload = json.loads(out)
    assert payload["valid"] is False
    assert "Quartz" in payload["error"]
    # the reason is on stderr too, as it is without --json
    assert err == "cronstable explain: {}\n".format(payload["error"])


def test_json_of_a_blank_expression_is_the_engines_rejection(explain):
    # the endpoint answers a blank expr with 400 before it builds a
    # payload, so the command has no response to match and prints the
    # engine's own verdict in the same shape
    status, out, err = explain("   ", "--json")
    assert status == 1
    assert json.loads(out) == {
        "expression": "",
        "timezone": "UTC",
        "valid": False,
        "error": (
            "expected 5 to 7 whitespace-separated cron fields (or a "
            "supported @-nickname), got 0"
        ),
    }
    assert err.startswith("cronstable explain: expected 5 to 7 ")


# ---------------------------------------------------------------------------
# flags
# ---------------------------------------------------------------------------


def test_tz_sets_the_zone_of_the_runs(explain):
    status, out, _err = explain(
        NOON_JULY_2098, "-n", "1", "--tz", "Asia/Kolkata"
    )
    assert status == 0
    assert out.endswith(
        "Next runs (Asia/Kolkata):\n  2098-07-01T12:00:00+05:30  Tue\n"
    )


def test_runs_are_in_utc_without_tz(explain):
    status, out, _err = explain("0 3 * * *", "--json")
    assert status == 0
    payload = json.loads(out)
    assert payload["timezone"] == "UTC"
    assert all(fire.endswith("T03:00:00+00:00") for fire in payload["fires"])


def test_tz_turns_on_the_daylight_saving_checks(explain):
    # 01:30 repeats when New York's clocks go back and 02:30 is skipped
    # when they go forward. The linter looks 366 days ahead, and one of the
    # two changes is always that close.
    dst = {"dst-skipped-time", "dst-repeated-time"}
    in_utc = json.loads(explain("30 1,2 * * *", "--json")[1])
    assert not dst & {finding["code"] for finding in in_utc["lint"]}
    status, out, _err = explain("30 1,2 * * *", "--tz", "America/New_York")
    assert status == 0
    noted = {
        line.split()[1].strip("[]")
        for line in out.splitlines()
        if line.startswith("  note ")
    }
    assert noted & dst
    assert "Next runs (America/New_York):\n" in out


def test_count_defaults_to_the_api_default(explain):
    status, out, _err = explain("* * * * *")
    assert status == 0
    assert len(_run_lines(out)) == croninfo.PREVIEW_COUNT_DEFAULT == 12


@pytest.mark.parametrize("flag", ["-n", "--count"])
def test_count_sets_the_number_of_runs(explain, flag):
    status, out, _err = explain("* * * * *", flag, "3")
    assert status == 0
    assert len(_run_lines(out)) == 3


@pytest.mark.parametrize(
    "asked, listed",
    [("0", 1), ("-4", 1), ("60", 60), ("61", 60), ("100000", 60)],
)
def test_count_is_bounded_as_the_api_bounds_limit(explain, asked, listed):
    status, out, _err = explain("* * * * *", "-n", asked)
    assert status == 0
    assert len(_run_lines(out)) == listed
    assert croninfo.PREVIEW_COUNT_MAX == 60


def test_count_bounds_match_the_parser_leaf():
    # _cliargs imports nothing of cronstable, so it repeats the two numbers
    assert _cliargs.EXPLAIN_COUNT_DEFAULT == croninfo.PREVIEW_COUNT_DEFAULT
    assert _cliargs.EXPLAIN_COUNT_MAX == croninfo.PREVIEW_COUNT_MAX


def test_seed_resolves_the_hash_form(explain):
    status, out, err = explain("H H 1 7 * 2098", "--seed", "backup", "-n", "1")
    assert (status, err) == (0, "")
    assert out == (
        "Expression:  H H 1 7 * 2098\n"
        "Resolved:    19 6 1 7 * 2098\n"
        "Description: At 06:19, on the 1st of the month, in July, in 2098 "
        "(H slots hashed from the job name)\n"
        "\n"
        "Lint:\n"
        "  note    [hashed-slot] 'H' resolves to '19 6 1 7 * 2098' based "
        "on this job's name. The schedule stays the same after restarts "
        "and reloads; renaming the job may change its run times\n"
        "\n"
        "Next runs (UTC):\n"
        "  2098-07-01T06:19:00+00:00  Tue\n"
    )


def test_seed_is_the_job_name_that_the_configuration_hashes(explain):
    cron = _cron(
        """
jobs:
  - name: backup
    command: "true"
    schedule: "H H * * *"
"""
    )
    job = cron.cron_jobs["backup"]
    payload = json.loads(explain("H H * * *", "--seed", "backup", "--json")[1])
    assert payload["resolved"] == job.schedule.resolved_source
    other = json.loads(explain("H H * * *", "--seed", "other", "--json")[1])
    assert other["resolved"] != payload["resolved"]


def test_seed_for_a_dag_schedule_is_its_schedule_job_name(explain):
    # a DAG's schedule runs as the job dag:<name>, which is what it hashes
    config = parse_config_string(
        """
dags:
  - name: nightly
    schedule: "H H * * *"
    tasks:
      - id: extract
        command: "true"
""",
        "",
    )
    scheduled = config.dags[0].schedule_job
    assert scheduled.name == "dag:nightly"
    payload = json.loads(
        explain("H H * * *", "--seed", "dag:nightly", "--json")[1]
    )
    assert payload["resolved"] == scheduled.schedule.resolved_source
    bare = json.loads(explain("H H * * *", "--seed", "nightly", "--json")[1])
    assert bare["resolved"] != payload["resolved"]


def test_seed_without_a_hash_form_changes_nothing(explain):
    status, out, _err = explain(NOON_JULY_2098, "-n", "1", "--seed", "backup")
    assert status == 0
    assert "Resolved:" not in out
    assert "2098-07-01T12:00:00+00:00" in out


# ---------------------------------------------------------------------------
# error exits
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "expression, reason",
    [
        ("61 * * * *", "minute value 61 out of range [0, 59]"),
        (
            "* * *",
            "expected 5 to 7 whitespace-separated cron fields (or a "
            "supported @-nickname), got 3",
        ),
        (
            "",
            "expected 5 to 7 whitespace-separated cron fields (or a "
            "supported @-nickname), got 0",
        ),
    ],
)
def test_a_rejected_expression_exits_1_with_the_reason(
    explain, expression, reason
):
    status, out, err = explain(expression)
    assert status == 1
    assert out == ""
    assert err == "cronstable explain: {}\n".format(reason)


def test_a_quartz_expression_gets_the_conversion_hint(explain):
    status, out, err = explain("0 */5 * * * ?")
    assert (status, out) == (1, "")
    assert err.startswith("cronstable explain: invalid year field '?'")
    assert "append a trailing '*'" in err


@pytest.mark.parametrize("extra", [[], ["--json"]])
def test_an_unknown_zone_exits_1_with_the_reason(explain, extra):
    status, out, err = explain("* * * * *", "--tz", "Not/AZone", *extra)
    assert status == 1
    assert out == ""
    assert err == "cronstable explain: unknown timezone: Not/AZone\n"


def test_a_hash_form_without_a_seed_points_at_the_flag(explain):
    status, out, err = explain("H H * * *")
    assert (status, out) == (1, "")
    assert err == (
        "cronstable explain: 'H' in the minute field needs a hash key "
        "(the job name), which this context does not supply; pass --seed "
        "NAME with the name of the job that will use the expression\n"
    )


@pytest.mark.parametrize(
    "argv, reason",
    [
        # broken beyond the missing seed, so the seed would not fix it
        (
            ["H H * * 9"],
            "'H' in the minute field needs a hash key (the job name), "
            "which this context does not supply",
        ),
        # the seed is there, and the expression is still wrong
        (
            ["H H * * 9", "--seed", "backup"],
            "day-of-week value 9 out of range [0, 7]",
        ),
    ],
)
def test_the_seed_hint_is_only_for_an_expression_a_seed_fixes(
    explain, argv, reason
):
    status, _out, err = explain(*argv)
    assert status == 1
    assert err == "cronstable explain: {}\n".format(reason)


def test_lint_findings_alone_leave_the_status_at_0(explain):
    status, out, err = explain("0 0 13 * 5", "--json")
    assert (status, err) == (0, "")
    assert [f["code"] for f in json.loads(out)["lint"]] == [
        "day-fields-both-restricted"
    ]


@pytest.mark.parametrize(
    "argv, count",
    [
        (["0", "3", "1", "1", "1"], 5),
        (["0 3 1 1 1", "2098"], 2),
        (["--json", "*/5", "a.txt", "b.txt", "a.txt", "b.txt"], 5),
    ],
)
def test_an_unquoted_expression_is_a_usage_error(explain, argv, count):
    status, out, err = explain(*argv)
    assert (status, out) == (2, "")
    assert err == (
        "cronstable explain: expected one expression, got {} arguments; "
        "quote the expression so that the shell passes it as one argument "
        "and leaves * alone\n".format(count)
    )


@pytest.mark.parametrize(
    "argv, complaint",
    [
        ([], "the following arguments are required: EXPR"),
        (["* * * * *", "-n", "many"], "invalid int value: 'many'"),
        (["* * * * *", "--tz"], "--tz: expected one argument"),
        (["* * * * *", "--frob"], "unrecognized arguments: --frob"),
    ],
)
def test_a_malformed_command_line_exits_2(explain, argv, complaint):
    status, out, err = explain(*argv)
    assert (status, out) == (2, "")
    # the complaint ends the message: EXPR is the only argument it names
    assert err.rstrip().endswith(complaint), err


def test_help_shows_one_expression_and_the_count_bounds(explain):
    status, out, _err = explain("--help")
    assert status == 0
    usage = " ".join(out.split("\n\n")[0].split())
    assert usage == (
        "usage: cronstable explain [-h] [--tz ZONE] [-n N] [--seed NAME] "
        "[--json] EXPR"
    )
    assert "from 1 to 60 (default: 12)" in " ".join(out.split())


# ---------------------------------------------------------------------------
# no configuration and no daemon
# ---------------------------------------------------------------------------


def test_runs_where_the_daemon_stops_for_lack_of_configuration(
    explain, monkeypatch, capsys
):
    # the daemon's own flags stop at the missing default configuration
    monkeypatch.setattr(sys, "argv", ["cronstable", "-l", "INFO"])
    with pytest.raises(SystemExit) as stop:
        main.main_loop()
    assert stop.value.code == 1
    assert "configuration file not found" in capsys.readouterr().err
    # the command reads none, so the same flags ahead of it change nothing
    status, out, err = explain(
        NOON_JULY_2098, "-n", "1", before=["-l", "INFO"]
    )
    assert (status, err) == (0, "")
    assert out.endswith("  2098-07-01T12:00:00+00:00  Tue\n")


def test_dispatch_returns_the_status_without_the_entry_point(capsys):
    assert explaincli.dispatch(_args(NOON_JULY_2098, count=1)) == 0
    assert "2098-07-01T12:00:00+00:00  Tue\n" in capsys.readouterr().out
    assert explaincli.dispatch(_args("61 * * * *")) == 1
    assert explaincli.dispatch(_args("* * * * *", tz="Not/AZone")) == 1
    assert explaincli.dispatch(_args("0", unquoted=["3", "1", "1", "1"])) == 2
    assert capsys.readouterr().out == ""


# ---------------------------------------------------------------------------
# output encoding
# ---------------------------------------------------------------------------


def _stdout_in(monkeypatch, encoding):
    """Point ``sys.stdout`` at a text stream in ``encoding``, as a Windows
    pipe is in the ANSI code page. Returns the bytes it collects."""
    raw = io.BytesIO()
    stream = io.TextIOWrapper(raw, encoding=encoding, newline="")
    monkeypatch.setattr(sys, "stdout", stream)
    return raw


def test_an_expression_outside_the_code_page_prints_as_utf8(monkeypatch):
    raw = _stdout_in(monkeypatch, "cp1252")
    # the engine reads full-width digits, and cp1252 has none
    assert explaincli.dispatch(_args("０ ０ 1 7 * 2098", count=1)) == 0
    text = raw.getvalue().decode("utf-8")
    assert text.startswith("Expression:  ０ ０ 1 7 * 2098\n")
    assert text.endswith("  2098-07-01T00:00:00+00:00  Tue\n")


def test_emit_leaves_stdout_open_for_what_follows(monkeypatch):
    raw = _stdout_in(monkeypatch, "cp1252")
    explaincli._emit("０\n")
    sys.stdout.write("after\n")
    sys.stdout.flush()
    assert raw.getvalue() == "０\n".encode("utf-8") + b"after\n"


def test_emit_writes_to_a_stream_without_a_byte_layer(monkeypatch):
    stream = io.StringIO()
    monkeypatch.setattr(sys, "stdout", stream)
    explaincli._emit("０\n")
    assert stream.getvalue() == "０\n"


def test_the_payload_is_flushed_before_the_reason_on_stderr(monkeypatch):
    events = []

    class Recorder(io.StringIO):
        def __init__(self, label):
            super().__init__()
            self.label = label

        def write(self, text):
            events.append((self.label, "write"))
            return super().write(text)

        def flush(self):
            events.append((self.label, "flush"))
            super().flush()

    monkeypatch.setattr(sys, "stdout", Recorder("out"))
    monkeypatch.setattr(sys, "stderr", Recorder("err"))
    assert explaincli.dispatch(_args("61 * * * *", json=True)) == 1
    reason = events.index(("err", "write"))
    # the payload, then a flush of stdout, and only then the reason, so the
    # two keep that order where one file or pipe takes both streams
    assert ("out", "write") in events[:reason]
    assert events[reason - 1] == ("out", "flush")
    assert ("out", "write") not in events[reason:]


@pytest.mark.parametrize(
    "overrides, status",
    [({"count": 1}, 0), ({"json": True}, 0), ({"tz": "Not/AZone"}, 1)],
)
def test_a_process_without_a_stdout_gets_the_status_alone(
    monkeypatch, overrides, status
):
    # the interpreter leaves sys.stdout unset when the descriptor is closed
    monkeypatch.setattr(sys, "stdout", None)
    stderr = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stderr)
    assert explaincli.dispatch(_args(NOON_JULY_2098, **overrides)) == status
    assert bool(stderr.getvalue()) is bool(status)


@pytest.mark.parametrize(
    "expression, overrides, status",
    [
        ("61 * * * *", {"json": True}, 1),
        ("61 * * * *", {}, 1),
        ("* * * * *", {"tz": "Not/AZone"}, 1),
        ("0", {"unquoted": ["3", "1", "1", "1"]}, 2),
    ],
)
def test_a_process_without_a_stderr_keeps_the_reason_off_stdout(
    monkeypatch, expression, overrides, status
):
    # print() writes to stdout when it is handed no stream at all
    stdout = io.StringIO()
    monkeypatch.setattr(sys, "stdout", stdout)
    monkeypatch.setattr(sys, "stderr", None)
    assert explaincli.dispatch(_args(expression, **overrides)) == status
    printed = stdout.getvalue()
    if overrides.get("json"):
        # the payload, whole, and nothing after it
        assert json.loads(printed)["valid"] is False
        assert printed.count("\n") == 1
    else:
        assert printed == ""


def test_output_that_stdout_refuses_is_left_to_the_entry_point(monkeypatch):
    # cronstable.__main__ reports a closed stdout for every subcommand
    def refuse(*args):
        raise BrokenPipeError(32, "Broken pipe")

    stream = io.StringIO()
    monkeypatch.setattr(stream, "flush", refuse, raising=False)
    monkeypatch.setattr(sys, "stdout", stream)
    with pytest.raises(BrokenPipeError):
        explaincli.dispatch(_args(NOON_JULY_2098))

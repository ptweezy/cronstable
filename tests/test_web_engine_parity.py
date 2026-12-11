"""The dashboard's client-side cron engine matches the daemon's, live.

The web page ships a second implementation of the schedule dialect (see
``cronstable/web/index.html``: ``parseCron``/``nextRuns``/``describeCron``),
deliberately, so previews cost no round-trips. Two engines can drift, so
this differential replays the whole golden corpus through BOTH: the client
functions are extracted from the page and driven in a real Chromium via
Playwright, and every mutually-valid expression must agree on the next
eight fire instants and on the plain-English description, byte for byte.

Runs wherever Playwright and its Chromium build are both present.
The ``dev`` extra installs the library (fenced by
``test_playwright_is_installed_where_a_wheel_exists``); the browser is a
separate download that pip does not do, so CI fetches it in one matrix cell
and this differential self-skips in the rest, like the legacy-library
differential in ``test_cronexpr.py`` without its optional library.

One asymmetry is deliberate and asserted AS an asymmetry: the client
parser is tolerant of out-of-range values and steps (it degrades while
the user is typing; the daemon is authoritative), so an expression the
daemon rejects MAY still parse client-side. The reverse is a bug: the
client must never reject an expression the daemon accepts (a job the
daemon runs would lose its previews), except ``@reboot`` (a scheduler
concept the client flags as its own type) and ``H`` forms (resolved
server-side; the client parses ``schedule_resolved`` instead).
"""

import datetime
import itertools
import json
import os
import zoneinfo

import pytest

from cronstable.config import ConfigError, parse_config_string
from cronstable.cronexpr import CronTab
from cronstable.croninfo import describe_cron
from tests._configs import REBOOT_NEAR_MISSES, REBOOT_SPELLINGS

playwright_api = pytest.importorskip("playwright.sync_api")

GOLDEN = os.path.join(os.path.dirname(__file__), "data", "cron_golden.json")
INDEX = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "cronstable",
    "web",
    "index.html",
)

#: fixed naive instant, read as UTC on both sides
_FROM = datetime.datetime(2026, 1, 7, 12, 0, 30)
_FROM_MS = int(_FROM.replace(tzinfo=datetime.UTC).timestamp() * 1000)
_COUNT = 8


def _engine_script() -> str:
    """The client engine, sliced out of the page by its section markers."""
    with open(INDEX, encoding="utf-8") as f:
        html = f.read()
    start = html.index("  //  cron schedule intelligence  (client-side)")
    end = html.index("  function listJoin(arr) {")
    end += html[end : end + 400].index("\n  }") + 4
    return (
        'const pad2 = (n) => String(n).padStart(2, "0");\n'
        + html[start:end]
        + "\nwindow.__engine = "
        "{ parseCron, nextRuns, describeCron, cronRejected };"
    )


def _python_side(exprs):
    out = {}
    for expr in exprs:
        try:
            tab = CronTab(expr)
        except (ValueError, KeyError):
            out[expr] = {"valid": False, "describe": describe_cron(expr)}
            continue
        fires = [
            int(dt.replace(tzinfo=datetime.UTC).timestamp() * 1000)
            for dt in itertools.islice(tab.occurrences(_FROM), _COUNT)
        ]
        out[expr] = {
            "valid": True,
            "fires": fires,
            "describe": describe_cron(expr),
        }
    return out


#: daemon-rejected step spellings the client's parseInt salvage used to
#: affirm (numeric-prefix salvage: */2.5 read as */2, the double slash of
#: 1/2/3 read as step 2). Kept here rather than in the golden corpus,
#: which the other engine differentials consume as valid-vector input.
_STEP_REJECTS = [
    "*/2.5 * * * *",
    "*/2x * * * *",
    "*/2e1 * * * *",
    "1/2/3 * * * *",
    "* */1.5 * * *",
    "0 0 * * */2.5",
]

#: Text that names an ``Object.prototype`` member once lowercased, as a
#: whole expression (the nickname tables) and as a month or weekday item
#: (the name tables). The daemon rejects each one and describes it as a
#: custom schedule; the client must not throw on it, must not affirm it,
#: and must describe it the same way. Like ``_STEP_REJECTS``, these stay
#: out of the golden corpus.
_PROTOTYPE_NAMES = [
    "constructor",
    "__proto__",
    "CONSTRUCTOR",
    "0 0 * constructor *",
    "0 0 * jan-__proto__ *",
    "0 0 * * mon,constructor",
    "0 0 * * __proto__#2",
]

#: ``?`` as one item of a day-field list. ``?`` spells a whole unrestricted
#: day field, so the daemon rejects each of these and describes it as a
#: custom schedule. The client must not affirm one and must describe it
#: the same way. The first three pair the ``?`` with an L range that names
#: no day, so the field gives the describer no day phrase. Like
#: ``_STEP_REJECTS``, these stay out of the golden corpus.
_QUESTION_MARK_ITEMS = [
    "0 0 * * ?,L6-3",
    "0 0 * * L6-3,?",
    "5 * * * * ?,L6-3 *",
    "0 0 * * ?,L5",
    "0 0 ?,L * *",
    "0 0 15W,? * *",
]

#: Daemon-valid spellings for the describers: seconds columns that parse
#: to second 0 alone, a star beside L ranges that name no day, and star
#: steps with zero padding or a step of 1. The golden corpus holds the
#: engine vectors that tests/gen_cron_golden.py records, so these stay
#: here.
_DESCRIBE_CASES = [
    "00 0 0 * * * *",
    "00 * * * * * *",
    "0 0 * * *,L6-3",
    "0 0 1 * *,L7-3",
    "5 * * * * *,L6-3 *",
    "*/1 * * * *",
    "*/05 * * * *",
    "0 */1 * * *",
    "*/1 * * * * * *",
]


def test_client_engine_matches_daemon_engine_over_the_golden_corpus():
    with open(GOLDEN, encoding="utf-8") as f:
        exprs = sorted(
            set(json.load(f)["exprs"])
            | set(_STEP_REJECTS)
            | set(_PROTOTYPE_NAMES)
            | set(_QUESTION_MARK_ITEMS)
            | set(_DESCRIBE_CASES)
        )
    expected = _python_side(exprs)
    # each describer case reaches the byte-for-byte comparison below
    for expr in _DESCRIBE_CASES:
        assert expected[expr]["valid"], expr
    # and each '?' item reaches the rejected branch
    for expr in _QUESTION_MARK_ITEMS:
        assert not expected[expr]["valid"], expr

    with playwright_api.sync_playwright() as p:
        try:
            browser = p.chromium.launch()
        except Exception as exc:  # no chromium provisioned
            pytest.skip("playwright chromium unavailable: {}".format(exc))
        page = browser.new_page()
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.set_content("<html><body></body></html>")
        page.add_script_tag(content=_engine_script())
        # One result per expression, in order: in an object keyed by the
        # expression text, the "__proto__" entry would set the object's
        # prototype instead of adding a key.
        results = page.evaluate(
            """(args) => args.exprs.map((expr) => {
                try {
                    const p = window.__engine.parseCron(expr);
                    const rejected = window.__engine.cronRejected(expr);
                    // what the schedule sandbox affirms: a fields-typed
                    // parse the validity gate does not veto (describeCron
                    // gates its confident prose on exactly this pair)
                    const affirmed = p.type === "fields" && !rejected;
                    const describe = window.__engine.describeCron(expr);
                    if (p.type !== "fields") {
                        return {
                            valid: false, type: p.type, affirmed, describe
                        };
                    }
                    const runs = window.__engine.nextRuns(
                        p, args.count, "UTC", args.fromMs);
                    return {
                        valid: true,
                        affirmed,
                        fires: runs.map((x) => x.t),
                        describe,
                    };
                } catch (err) {
                    return { threw: String(err) };
                }
            })""",
            {"exprs": exprs, "fromMs": _FROM_MS, "count": _COUNT},
        )
        browser.close()

    assert not errors, errors
    got = dict(zip(exprs, results, strict=True))
    for expr in exprs:
        py, js = expected[expr], got[expr]
        assert "threw" not in js, "client engine threw on {!r}: {}".format(
            expr, js.get("threw")
        )
        if not py["valid"]:
            # The tolerant PARSER may still chew on it (it degrades while
            # the user types), but the sandbox must not AFFIRM it: a
            # fields parse the validity gate does not veto gets confident
            # prose and a green check for a config the daemon refuses to
            # load. parseInt's numeric-prefix salvage shipped exactly
            # that for the */2.5, */2x and 1/2/3 step families, and the
            # old skip here made the differential structurally blind to
            # it.
            assert not js["affirmed"], (
                "client affirmed a daemon-rejected expression: "
                "{!r}".format(expr)
            )
            if expr in _PROTOTYPE_NAMES or expr in _QUESTION_MARK_ITEMS:
                assert py["describe"] == js["describe"], expr
            continue
        if not js["valid"]:
            # @reboot and unkeyed H forms never reach here (the daemon
            # rejects both without a hash key, so py["valid"] is False);
            # any hit is a real preview-losing gap
            pytest.fail(
                "client rejected a daemon-valid expression: "
                "{!r}".format(expr)
            )
        assert js["affirmed"], (
            "the validity gate vetoed a daemon-valid expression: "
            "{!r}".format(expr)
        )
        assert py["fires"] == js["fires"], expr
        assert py["describe"] == js["describe"], expr


#: Zones whose 2026 transitions exercise the client's zone path: whole-hour
#: shifts west and east of UTC, a half-hour standard offset (Adelaide's
#: transitions fall at :30 UTC), a half-hour DST shift (Lord Howe), a
#: three-quarter-hour offset (Chatham), and two zones without transitions,
#: one of them the IANA spelling of UTC.
_ZONES = [
    "America/New_York",
    "Europe/London",
    "Australia/Adelaide",
    "Australia/Lord_Howe",
    "Pacific/Chatham",
    "Asia/Kolkata",
    "Etc/UTC",
]

#: Every transition in those zones moves a label between 01:00 and 03:59,
#: so these schedules never name a skipped or repeated wall time. Labels
#: inside a moved hour are left out on purpose: the client's two-probe
#: instantOf and the daemon's fold=0 rule resolve a gap or a repeated
#: label differently, and this differential does not pin either reading.
_ZONE_EXPRS = [
    "0 9 * * *",
    "45 23 * * *",
    "*/20 0,4-23 * * *",
    "30 12 * * 1-5",
    "0 0 1,15 * *",
    "15 */4 * * *",
]
_ZONE_COUNT = 40


def _zone_seeds(zone):
    """Instants six hours before each 2026 offset change in ``zone`` (found
    by an hourly scan), or one fixed instant for a zone without any."""
    tz = zoneinfo.ZoneInfo(zone)
    utc = datetime.UTC
    t = datetime.datetime(2026, 1, 1, tzinfo=utc)
    end = datetime.datetime(2027, 1, 1, tzinfo=utc)
    step = datetime.timedelta(hours=1)
    prev = t.astimezone(tz).utcoffset()
    seeds = []
    while t < end:
        t += step
        off = t.astimezone(tz).utcoffset()
        if off != prev:
            seeds.append(t - datetime.timedelta(hours=6))
            prev = off
    return seeds or [datetime.datetime(2026, 6, 15, tzinfo=utc)]


def test_client_engine_matches_daemon_engine_across_zone_transitions():
    """The zone path (a UTC frame's arithmetic, an IANA frame's per-hour
    offset memo) yields the daemon's instants across every 2026 transition
    of the zones above, from a seed six hours before each."""
    cases = []
    for zone in _ZONES:
        tz = zoneinfo.ZoneInfo(zone)
        for seed in _zone_seeds(zone):
            for expr in _ZONE_EXPRS:
                fires = [
                    int(dt.timestamp() * 1000)
                    for dt in itertools.islice(
                        CronTab(expr).occurrences(seed.astimezone(tz)),
                        _ZONE_COUNT,
                    )
                ]
                cases.append(
                    {
                        "zone": zone,
                        "expr": expr,
                        "fromMs": int(seed.timestamp() * 1000),
                        "fires": fires,
                    }
                )
    assert len(cases) >= len(_ZONE_EXPRS) * (len(_ZONES) + 5)

    with playwright_api.sync_playwright() as p:
        try:
            browser = p.chromium.launch()
        except Exception as exc:  # no chromium provisioned
            pytest.skip("playwright chromium unavailable: {}".format(exc))
        page = browser.new_page()
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.set_content("<html><body></body></html>")
        page.add_script_tag(content=_engine_script())
        got = page.evaluate(
            """(args) => args.cases.map((c) => {
                const p = window.__engine.parseCron(c.expr);
                return window.__engine.nextRuns(
                    p, args.count, c.zone, c.fromMs).map((x) => x.t);
            })""",
            {"cases": cases, "count": _ZONE_COUNT},
        )
        browser.close()

    assert not errors, errors
    for case, js in zip(cases, got, strict=True):
        assert case["fires"] == js, (
            case["zone"],
            case["expr"],
            datetime.datetime.fromtimestamp(
                case["fromMs"] / 1000, datetime.UTC
            ).isoformat(),
        )


def test_client_engine_reads_the_reboot_nickname_like_the_daemon():
    """A job row and the schedule sandbox parse the schedule text as the
    configuration wrote it, so the client takes the reboot nickname in the
    letter cases and spacing that a configuration loads as a reboot job,
    and describes it in the daemon's words. Text that only resembles the
    nickname is no reboot schedule on either side."""
    exprs = list(REBOOT_SPELLINGS) + list(REBOOT_NEAR_MISSES)
    daemon = {}
    for expr in exprs:
        try:
            job = parse_config_string(
                "jobs:\n  - name: t\n    command: 'true'\n"
                "    schedule: {}\n".format(json.dumps(expr)),
                "",
            ).jobs[0]
        except ConfigError:
            daemon[expr] = False
        else:
            daemon[expr] = job.schedule == "@reboot"
    assert [daemon[expr] for expr in exprs] == (
        [True] * len(REBOOT_SPELLINGS) + [False] * len(REBOOT_NEAR_MISSES)
    )

    with playwright_api.sync_playwright() as p:
        try:
            browser = p.chromium.launch()
        except Exception as exc:  # no chromium provisioned
            pytest.skip("playwright chromium unavailable: {}".format(exc))
        page = browser.new_page()
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.set_content("<html><body></body></html>")
        page.add_script_tag(content=_engine_script())
        results = page.evaluate(
            """(exprs) => exprs.map((expr) => {
                try {
                    return {
                        type: window.__engine.parseCron(expr).type,
                        describe: window.__engine.describeCron(expr),
                    };
                } catch (err) {
                    return { threw: String(err) };
                }
            })""",
            exprs,
        )
        browser.close()

    assert not errors, errors
    for expr, js in zip(exprs, results, strict=True):
        assert "threw" not in js, "client engine threw on {!r}: {}".format(
            expr, js.get("threw")
        )
        assert (js["type"] == "reboot") is daemon[expr], expr
        assert js["describe"] == describe_cron(expr), expr

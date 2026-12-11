"""The ``cronstable explain`` command: one cron expression, explained.

The command prints what an expression means, what the schedule linter says
about it, and when it runs next. The answer is
:func:`cronstable.croninfo.schedule_preview`, the payload that a running
daemon serves as ``GET /schedule/preview``, so the command and the HTTP API
agree on every expression. ``--json`` prints that payload as it is.

The command reads no configuration and contacts no daemon, so it runs on a
machine that only edits configuration. Beyond the standard library it
imports the cron engine and :mod:`cronstable.webclient`, which holds the
UTF-8 stream wrapper that the other terminal commands print through. The
scheduler, the YAML parser, and aiohttp stay out of its import graph.
"""

import argparse
import datetime
import json
import sys
from typing import Any

from cronstable import croninfo, webclient
from cronstable.cronexpr import CronTab

# ``datetime.weekday()`` counts from Monday.
_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")


def _emit(text: str) -> None:
    """Write ``text`` to stdout as UTF-8.

    A pipe on Windows defaults to the ANSI code page. The engine reads any
    Unicode digit, so an expression that it accepts can hold a character
    that the code page lacks.
    """
    out = sys.stdout
    if out is None:
        # A process that starts with stdout closed has none, and print()
        # writes nothing then either.
        return
    # Anything already written stays ahead of the text.
    out.flush()
    utf8 = webclient.utf8_stream(out)
    try:
        utf8.write(text)
    finally:
        webclient.release_stream(utf8, out)
    # The reason that follows on stderr then comes after the text.
    out.flush()


def _complain(reason: str) -> None:
    """Write the reason for a nonzero status to stderr.

    A process that starts with stderr closed has none. ``print`` would then
    write to stdout, where the line would follow a ``--json`` payload.
    """
    if sys.stderr is not None:
        print("cronstable explain: {}".format(reason), file=sys.stderr)


def _needs_seed(expression: str) -> bool:
    """Whether the engine rejects ``expression`` only for lack of a hash
    key.

    The empty key is how the engine checks the fields of an ``H``
    expression before a job name exists.
    """
    try:
        CronTab(expression, hash_key="")
    except (ValueError, KeyError):
        return False
    return True


def _reason(payload: dict[str, Any], seed: str | None) -> str:
    """Why the engine rejects the expression, for stderr."""
    reason = str(payload["error"])
    if seed is None and _needs_seed(payload["expression"]):
        reason += (
            "; pass --seed NAME with the name of the job that will use "
            "the expression"
        )
    return reason


def _render(payload: dict[str, Any], count: int) -> str:
    """The text form of the payload of an expression that the engine
    accepts. ``count`` is the number of runs that the payload was asked
    for.
    """
    lines = ["Expression:  {}".format(payload["expression"])]
    if "resolved" in payload:
        lines.append("Resolved:    {}".format(payload["resolved"]))
    lines.append("Description: {}".format(payload["description"]))
    lines.append("")
    if payload["lint"]:
        lines.append("Lint:")
        lines.extend(
            "  {:<7} [{}] {}".format(
                finding["level"], finding["code"], finding["message"]
            )
            for finding in payload["lint"]
        )
    else:
        lines.append("Lint: no findings")
    lines.append("")
    fires = payload["fires"]
    if payload["reboot"]:
        lines.append("Next runs: none. @reboot has no scheduled times.")
    elif not fires:
        lines.append("Next runs: none. The schedule has no future runs.")
    else:
        lines.append("Next runs ({}):".format(payload["timezone"]))
        for fire in fires:
            day = datetime.datetime.fromisoformat(fire).weekday()
            lines.append("  {}  {}".format(fire, _WEEKDAYS[day]))
        if len(fires) < count:
            lines.append("The schedule has no runs after these.")
    return "\n".join(lines) + "\n"


def dispatch(args: argparse.Namespace) -> int:
    """Run ``cronstable explain``; returns a process exit code.

    The status is 0 for an expression that the engine accepts, whatever
    the linter says about it, and 1 for one that it rejects and for an
    unknown time zone. The reason for a 1 goes to stderr. With ``--json``,
    a rejected expression still prints its payload, which carries the
    engine's reason. An expression that arrives as several arguments is a
    usage error, status 2.
    """
    if args.unquoted:
        _complain(
            "expected one expression, got {} arguments; quote the "
            "expression so that the shell passes it as one argument and "
            "leaves * alone".format(1 + len(args.unquoted))
        )
        return 2
    # The bound that GET /schedule/preview puts on its ``limit``.
    count = max(1, min(args.count, croninfo.PREVIEW_COUNT_MAX))
    try:
        payload = croninfo.schedule_preview(
            args.expression, args.tz, count, args.seed
        )
    except ValueError as ex:
        # An unknown time zone, which leaves no payload to print.
        _complain(str(ex))
        return 1
    if args.json:
        _emit(json.dumps(payload) + "\n")
    elif payload["valid"]:
        _emit(_render(payload, count))
    if not payload["valid"]:
        _complain(_reason(payload, args.seed))
        return 1
    return 0

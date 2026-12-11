"""The `cronstable mcp` / `cronstable tui` / job-facing subparsers are
registered from cronstable._cliargs, a stdlib-only leaf, so building the CLI
never imports the heavy tui / mcpcli / jobcli modules (a cost every
job-spawned thin client, the daemon and `--version` would all pay).

These tests pin that import-cost property.  The parser definitions
themselves need no parity test: __main__ and the surface modules share the
single copy in the leaf.
"""

import argparse
import subprocess
import sys

import pytest

import cronstable.__main__ as main


def test_building_cli_does_not_import_tui(monkeypatch):
    """The whole point: constructing the parser must not pull in cronstable.tui
    (its module body + unicodedata table cost ~50ms). mcpcli is likewise heavy
    enough to keep off the parser-build path every thin client walks, jobcli
    drags urllib.request/ssl/email in for ~27ms more, and winservice pulls the
    ctypes Win32 surface (and, in its run branch, the whole scheduler graph).
    explaincli brings the cron engine, which only `cronstable explain` and
    the daemon read.
    """
    # Evict any copy imported by an earlier test; if building the parser
    # re-imports one it reappears in sys.modules and the check fails.
    heavy = (
        "cronstable.tui",
        "cronstable.mcpcli",
        "cronstable.jobcli",
        "cronstable.winservice",
        "cronstable.taskxml",
        "cronstable.paircli",
        "cronstable.webclient",
        "cronstable.explaincli",
        "cronstable.croninfo",
        "cronstable.cronexpr",
    )
    for name in heavy:
        monkeypatch.delitem(sys.modules, name, raising=False)

    parser = argparse.ArgumentParser(prog="cronstable")
    main._add_state_subcommands(parser)

    assert [name for name in heavy if name in sys.modules] == []


def test_state_admin_action_does_not_import_jobcli(monkeypatch, capsys):
    """Routing `cronstable state check` to state_admin reads the action set
    off the cronstable._cliargs leaf, so an offline admin action never
    imports jobcli either.
    """
    monkeypatch.delitem(sys.modules, "cronstable.jobcli", raising=False)
    monkeypatch.setattr(
        "cronstable.state_admin.dispatch", lambda args: 0, raising=True
    )
    monkeypatch.setattr(sys, "argv", ["cronstable", "state", "check"])
    with pytest.raises(SystemExit):
        main.main_loop()
    assert "cronstable.jobcli" not in sys.modules


def _probe(code: str) -> str:
    """Run ``code`` in a fresh interpreter and return its stdout.

    A subprocess, not this process: the suite has long since imported
    everything, so only a clean interpreter can show what an import alone
    pulls in.
    """
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr
    return out.stdout.strip()


def test_entry_point_module_does_not_import_asyncio():
    """asyncio is the entry point's single largest import (~50ms, several MB)
    and only the daemon branch needs it, so neither __main__ nor the
    cronstable.platform module it pulls in for DEFAULT_CONFIG_PATH may import
    it at module scope.
    """
    probe = (
        "import sys, cronstable.__main__, cronstable.platform; "
        "print('asyncio' in sys.modules)"
    )
    assert _probe(probe) == "False"


def test_entry_point_module_does_not_import_heavy_surfaces():
    """Importing cronstable.__main__ registers every subcommand (through the
    cronstable._cliargs leaf), and that alone must not pull in tui / mcpcli /
    jobcli / winservice / explaincli or the cron engine; only dispatching
    one of their commands may.
    """
    probe = (
        "import sys, cronstable.__main__; "
        "print(sorted(m for m in sys.modules if m in ("
        "'cronstable.tui', 'cronstable.mcpcli', 'cronstable.jobcli', "
        "'cronstable.winservice', 'cronstable.taskxml', "
        "'cronstable.paircli', 'cronstable.webclient', "
        "'cronstable.explaincli', 'cronstable.croninfo', "
        "'cronstable.cronexpr')))"
    )
    assert _probe(probe) == "[]"


def test_pair_command_stays_off_the_daemon_graph():
    """`cronstable pair` is a standard-library client like the MCP bridge:
    its modules must not pull in aiohttp, the YAML parser, the scheduler, or
    the terminal dashboard, whose pair panel shares the same two leaves. It
    takes its transport from cronstable.webclient, not from the bridge.
    """
    probe = (
        "import sys, cronstable.paircli; "
        "print(sorted(m for m in sys.modules if m in ("
        "'aiohttp', 'strictyaml', 'asyncio', 'cronstable.cron', "
        "'cronstable.config', 'cronstable.tui', 'cronstable.mcpcli')))"
    )
    assert _probe(probe) == "[]"


def _run_explain(argv: list[str], report: str) -> list[str]:
    """Run ``cronstable explain`` with ``argv`` in a fresh interpreter, then
    print the expression ``report``. Returns the lines on stdout.
    """
    probe = (
        "import sys\n"
        "sys.argv = ['cronstable', 'explain'] + {!r}\n"
        "import cronstable.__main__ as main\n"
        "try:\n"
        "    main.main_loop()\n"
        "except SystemExit as stop:\n"
        "    print('EXIT', stop.code)\n"
        "print({})"
    ).format(argv, report)
    return _probe(probe).splitlines()


def test_explain_command_loads_the_cron_engine_and_no_daemon_module():
    """`cronstable explain` answers with the scheduler's engine and no
    daemon. The whole path, from the entry module through the parser build
    and the dispatch branch to the printed answer, loads the engine, the
    describer and linter, and the stream wrapper that the terminal commands
    print through. The scheduler, the configuration parser, aiohttp, and
    asyncio stay out.
    """
    lines = _run_explain(
        ["H 3 * * 1-5", "--seed", "backup", "--tz", "Europe/Berlin"],
        "sorted(m for m in sys.modules if m.startswith('cronstable.') "
        "or m in ('asyncio', 'aiohttp', 'strictyaml'))",
    )
    assert lines[0] == "Expression:  H 3 * * 1-5"
    assert lines[-2] == "EXIT 0"
    assert lines[-1] == str(
        [
            "cronstable.__main__",
            "cronstable._cliargs",
            "cronstable.cronexpr",
            "cronstable.croninfo",
            "cronstable.explaincli",
            "cronstable.platform",
            "cronstable.version",
            "cronstable.webclient",
        ]
    )


@pytest.mark.parametrize(
    "zone, loaded", [([], "False"), (["--tz", "Europe/Berlin"], "True")]
)
def test_explain_loads_zoneinfo_only_for_a_named_zone(zone, loaded):
    """UTC, the default, is a constant of datetime, so the command imports
    zoneinfo only when --tz names a zone. cronstable.croninfo imports it at
    the point of use because the terminal dashboard loads that module at
    startup.
    """
    lines = _run_explain(["0 3 * * *", *zone], "'zoneinfo' in sys.modules")
    assert lines[-2:] == ["EXIT 0", loaded]


def test_webclient_imports_the_standard_library_and_cliargs():
    """cronstable.webclient is the transport of `cronstable mcp`,
    `cronstable pair`, and the terminal dashboard's pair panel. ssl and
    cronstable.tlsutil load only when a request needs them.
    """
    probe = (
        "import sys, cronstable.webclient; "
        "print(sorted(m for m in sys.modules "
        "if (m.startswith('cronstable') and m not in "
        "('cronstable', 'cronstable._cliargs', 'cronstable.webclient')) "
        "or m in ('asyncio', 'aiohttp')))"
    )
    assert _probe(probe) == "[]"


def test_pairing_leaves_import_only_the_standard_library():
    """cronstable.qr and cronstable.pairlink are imported by the pair
    command and, on demand, by the terminal dashboard. cronstable.pairlink
    reads addresses through cronstable.netutil, which the daemon imports
    too.
    """
    probe = (
        "import sys, cronstable.qr, cronstable.pairlink; "
        "print(sorted(m for m in sys.modules "
        "if m.startswith('cronstable') and m not in "
        "('cronstable', 'cronstable.qr', 'cronstable.pairlink', "
        "'cronstable.netutil')))"
    )
    assert _probe(probe) == "[]"


def test_cliargs_is_a_leaf():
    """cronstable._cliargs is imported at module scope by __main__,
    mcpcli AND tui, so any import it grows beyond the stdlib is paid by all
    of them at once; asyncio is checked by name as the costliest stdlib
    module it could sprout.
    """
    probe = (
        "import sys, cronstable._cliargs; "
        "print(sorted(m for m in sys.modules "
        "if (m.startswith('cronstable') "
        "and m not in ('cronstable', 'cronstable._cliargs')) "
        "or m == 'asyncio'))"
    )
    assert _probe(probe) == "[]"

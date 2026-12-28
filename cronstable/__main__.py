import argparse
import errno
import logging
import os
import sys
from collections.abc import Callable
from typing import Any

import cronstable.version
from cronstable import _cliargs, platform

# Where -c looks when not given: /etc/cronstable.d on POSIX,
# %APPDATA%\cronstable on
# Windows (see cronstable.platform).
CONFIG_DEFAULT = platform.DEFAULT_CONFIG_PATH


def _add_state_subcommands(parser: argparse.ArgumentParser) -> None:
    """Wire the `cronstable state <action>` administration subcommands.

    Bare `cronstable` (no subcommand) stays the daemon.  Each action accepts
    its own -c/--config (same dest and default as the daemon flag) so both
    `cronstable -c X state gc` and `cronstable state gc -c X` work.
    """
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")
    state = sub.add_parser(
        "state",
        help="manage saved state (backup/restore/migrate/"
        "gc/check/migrate-schema)",
    )
    actions = state.add_subparsers(dest="state_command", metavar="ACTION")

    def _with_config(sub_parser):
        # Use SUPPRESS so a subparser default does not overwrite a root-level
        # `cronstable -c X state ...` value (argparse applies subparser
        # defaults after the root parse). The root parser supplies the
        # default.
        sub_parser.add_argument(
            "-c",
            "--config",
            default=argparse.SUPPRESS,
            metavar="FILE-OR-DIR",
            help="configuration containing the state store settings "
            "(`state:`)",
        )
        return sub_parser

    backup = _with_config(
        actions.add_parser(
            "backup", help="write a .tar.gz backup of the store"
        )
    )
    backup.add_argument("-o", "--output", required=True, metavar="FILE.tar.gz")
    restore = _with_config(
        actions.add_parser("restore", help="restore a backup into the store")
    )
    restore.add_argument("archive", metavar="FILE.tar.gz")
    restore.add_argument(
        "--force",
        default=False,
        action="store_true",
        help="after stopping cronstable, merge into a nonempty store",
    )
    migrate = _with_config(
        actions.add_parser(
            "migrate",
            help="copy the store to another path or mount "
            "(local disk <-> S3 Files / EFS)",
        )
    )
    migrate.add_argument("--dest", required=True, metavar="PATH")
    migrate.add_argument(
        "--dest-deployment-id",
        default=None,
        metavar="ID",
        help="namespace at the destination (default: keep the current one)",
    )
    migrate.add_argument(
        "--force",
        default=False,
        action="store_true",
        help="overwrite a nonempty destination store",
    )
    gc = _with_config(
        actions.add_parser(
            "gc", help="remove saved state for jobs no longer referenced"
        )
    )
    gc.add_argument("--dry-run", default=False, action="store_true")
    _with_config(
        actions.add_parser(
            "check", help="verify the store is usable and print an inventory"
        )
    )
    migrate_schema = _with_config(
        actions.add_parser(
            "migrate-schema",
            help="upgrade records from older supported formats",
        )
    )
    migrate_schema.add_argument(
        "--dry-run", default=False, action="store_true"
    )

    # The job-facing state commands. The KV actions (get/set/delete/keys)
    # hang off the same `state` subparser as the admin actions above and
    # coexist with them (the action name routes); the other verbs (cursor/
    # lock/artifact/idempotent/secret) are their own top-level commands. Both
    # are thin clients of the daemon's loopback endpoint.
    #
    # These (and `mcp` / `tui` / `pair` / `explain`) register from
    # cronstable._cliargs, a stdlib-only leaf, keeping cronstable.jobcli,
    # cronstable.mcpcli, cronstable.tui, cronstable.paircli, and
    # cronstable.explaincli out of the parser-build import graph. Importing
    # tui runs its module body and pulls unicodedata's C table (~50ms),
    # jobcli pulls urllib.request/ssl/email (~27ms), and explaincli pulls
    # the cron engine and cronstable.webclient (~23ms); every job-spawned
    # client (`state get`, `lock`, `xcom pull`), the daemon, and `--version`
    # build this parser first. The implementation modules are imported
    # inside their dispatch branches in main_loop and _dispatch_surface
    # (tested by tests/test_cli_stubs.py).
    _cliargs.add_state_job_actions(actions)
    _cliargs.add_job_commands(sub)
    _cliargs.add_mcp_command(sub)
    _cliargs.add_tui_command(sub)
    _cliargs.add_pair_command(sub)
    _cliargs.add_explain_command(sub)
    _cliargs.add_service_command(sub)
    _cliargs.add_import_taskscheduler_command(sub)
    _add_init_command(sub)


def _add_init_command(sub: Any) -> None:
    """Register `cronstable init`: write a starter configuration and exit.

    The answer to the very first wall a new install hits, the
    "configuration file not found" exit: one command creates the config
    directory and a commented starter file at the platform default (or a
    directory of the caller's choosing, e.g. a machine-wide
    ``%ProgramData%\\cronstable`` on Windows).
    """
    init = sub.add_parser(
        "init",
        help="write a commented starter configuration into DIRECTORY "
        "(default: the platform config directory) and exit",
    )
    init.add_argument(
        "directory",
        nargs="?",
        default=None,
        metavar="DIRECTORY",
        help="target configuration directory (default: -c/--config if "
        "given, else {})".format(CONFIG_DEFAULT),
    )


#: The starter file `cronstable init` writes: one working job in the
#: platform's own shell, and the most commonly wanted next step (a local
#: dashboard with an API token) left commented out.
_INIT_STARTER = """\
# cronstable starter configuration (written by `cronstable init`).
# Every *.yaml and *.yml file in this directory is loaded; classic crontab
# files (*.crontab, *.cron, or a file named `crontab`) are accepted here
# too. To exclude a file, start its name with _ or .
# Reference: https://github.com/ptweezy/cronstable/wiki/Configuration-Reference
#
# Windows note: quote paths with single quotes ('C:\\scripts\\nightly.bat').
# In double-quoted YAML strings a backslash starts an escape sequence.

jobs:
  - name: hello
    command: {hello}
    schedule: "*/5 * * * *"

# Uncomment for the web dashboard and HTTP control API on localhost. The
# bearer token also unlocks POST /shutdown, the graceful stop for service
# wrappers and supervisors:
#
# web:
#   listen:
#     - http://127.0.0.1:8080
#   authToken:
#     fromEnvVar: CRONSTABLE_TOKEN
"""


def _run_init(args: Any) -> int:
    """Write a commented starter configuration (`cronstable init`).

    Creates the target directory when needed and writes ``cronstable.yaml``
    into it. Never touches an existing setup: a target that is a file, that
    already holds config files, or that already has a ``cronstable.yaml``
    is refused with the reason, so re-running init is always safe. A
    machine-wide directory that already exists is adopted only once
    Administrators own it: one owned by another account that init cannot
    re-own, or one that is a junction or symbolic link, is refused with
    nothing written and its permissions untouched.
    """
    # Precedence: the positional DIRECTORY, then a root-level -c/--config,
    # then the platform default. Honoring -c matters because the
    # configuration-not-found error that sends people here names that very
    # flag, so `cronstable -c D:\jobs init` is a natural reading of it; the
    # starter belongs in D:\jobs, not in the default location the caller
    # just steered away from.
    target = args.directory or args.config
    if (
        args.directory
        and args.config != CONFIG_DEFAULT
        and os.path.abspath(args.config) != os.path.abspath(args.directory)
    ):
        print(
            "cronstable init: -c {} and DIRECTORY {} disagree; writing to "
            "{}".format(args.config, args.directory, args.directory),
            file=sys.stderr,
        )
    if os.path.isfile(target):
        print(
            "cronstable init: {} is a file; init writes a starter file "
            "into a configuration DIRECTORY. Name a directory, or edit "
            "the existing file directly.".format(target),
            file=sys.stderr,
        )
        return 1
    owner: str | None = None
    if os.path.isdir(target):
        refusal, owner = _init_refuse_existing(target)
        if refusal is not None:
            print(refusal, file=sys.stderr)
            return 1
    hello = (
        "echo hello from cronstable on %COMPUTERNAME%"
        if platform.IS_WINDOWS
        else 'echo "hello from cronstable on $(hostname)"'
    )
    path = os.path.join(target, "cronstable.yaml")
    try:
        os.makedirs(target, exist_ok=True)
        # "x": exclusive create, so a config racing into place between the
        # scan above and this write still cannot be clobbered.
        with open(path, "x", encoding="utf-8") as handle:
            handle.write(_INIT_STARTER.format(hello=hello))
    except OSError as ex:
        print(
            "cronstable init: could not write {}: {}".format(path, ex),
            file=sys.stderr,
        )
        return 1
    if owner is not None and not _init_adopt(target, path, owner):
        return 1
    print("wrote {}".format(path))
    _init_restrict(target)
    # Bare `cronstable` finds the default location on its own; anywhere else
    # has to be named, whichever way the caller named it here.
    if os.path.abspath(target) != os.path.abspath(CONFIG_DEFAULT):
        print("start the scheduler with: cronstable -c {}".format(target))
    else:
        print("start the scheduler with: cronstable")
    return 0


def _init_refuse_existing(target: str) -> tuple[str | None, str | None]:
    """``(refusal, owner)`` for an existing ``target``.

    ``refusal`` is why the directory cannot take the starter, or None.
    ``owner`` is the untrusted account a machine-wide directory belongs
    to, or None: the starter goes in first and :func:`_init_adopt` then
    hands the directory to Administrators, so nobody else can reopen it;
    its DACL follows (:func:`_init_restrict`).  A refusal leaves the
    directory as it was found.
    """
    if platform.is_machine_wide(target) and platform.is_reparse_point(target):
        return (
            (
                "cronstable init: {} is a junction or symbolic link, and a "
                "scheduler reading a machine-wide directory through one runs "
                "whatever its target holds. Replace it with a real directory, "
                "then run init again.".format(target)
            ),
            None,
        )
    try:
        existing = platform.config_file_names(target)
    except OSError as ex:
        # an unreadable target must report like every other init
        # failure, not traceback; the starter write would fail anyway.
        return "cronstable init: could not read {}: {}".format(
            target, ex
        ), None
    if existing:
        return (
            (
                "cronstable init: {} already holds configuration ({}); "
                "refusing to add a starter to a live setup".format(
                    target, ", ".join(existing[:5])
                )
            ),
            None,
        )
    return None, platform.untrusted_owner(target)


def _init_adopt(target: str, path: str, owner: str) -> bool:
    """Hand ``target``, owned by ``owner``, to Administrators after the
    starter ``path`` went in.

    The write comes first so a failed write changes nothing; a hand-over
    that fails takes the starter back out, so the refusal it prints
    leaves the directory as init found it.
    """
    if platform.assign_config_dir_owner(target):
        print(
            "handed {} to Administrators; it was owned by {}".format(
                target, owner
            )
        )
        return True
    try:
        os.remove(path)
    except OSError:  # pragma: no cover - the refusal below still names it
        pass
    print(
        "cronstable init: {} already exists and is owned by {}, and "
        "cronstable could not hand it to Administrators, which is what "
        "keeps that account from reopening it. From an elevated prompt "
        "run: {}. Or remove the directory and run init again.".format(
            target, owner, platform.config_dir_icacls_recipe(target)
        ),
        file=sys.stderr,
    )
    return False


def _init_restrict(target: str) -> None:
    """Close ``target`` to every account but SYSTEM and Administrators.

    Only where there is something to close, asked of the directory itself
    rather than of its path: %ProgramData% inherits BUILTIN\\Users
    create-file rights and a directory at the root of C: inherits
    Authenticated Users MODIFY, which is worse, while %APPDATA%\\cronstable
    carries no any-user ACE at all and must be left alone, since giving a
    per-user configuration a DACL naming only administrators would take it
    away from the person who wrote it.

    Runs after the starter is written, because a caller who is not an
    administrator would otherwise be refused the write it just asked for.
    That order also covers the file: SetNamedSecurityInfoW propagates the
    new inheritable ACEs onto children whose own DACLs are unprotected.
    """
    grantee = platform.any_user_write_grantee(target)
    if grantee is None:
        return
    if not platform.harden_config_dir(target):
        print(
            "cronstable init: "
            + platform.writable_config_advice(target, grantee),
            file=sys.stderr,
        )
        return
    print(
        "restricted {} so {} can no longer add a job there".format(
            target, grantee
        )
    )
    owner = platform.untrusted_owner(target)
    if owner is not None:
        print(
            "cronstable init: {} stays owned by {}; OWNER RIGHTS holds that "
            "account to read, and an elevated prompt can hand it to "
            "Administrators with: {}".format(
                target, owner, platform.config_dir_icacls_recipe(target)
            ),
            file=sys.stderr,
        )


def _answer_bare_version() -> None:
    """Print the version and exit when argv is exactly ``--version``.

    Runs before main_loop builds its parser, whose subparsers cost about
    a fifth of the command's wall time (startup.version is a gated
    metric). Any other argv takes the full parse.
    """
    if sys.argv[1:] == ["--version"]:
        print(cronstable.version.version)
        sys.exit(0)


def _print_build_facts(args) -> None:
    """Answer the flags that describe the build itself, then exit.

    Each one asks what this artifact is or carries rather than what it
    should run, so none of them reads a configuration file and all of
    them exit before dispatch.
    """
    if args.version:
        print(cronstable.version.version)
        sys.exit(0)

    if args.third_party_licenses:
        # Package data, so the notice travels inside every artifact the
        # code does (wheel, Docker, the one-file frozen binaries): the
        # LGPL notice for bundled python-zeroconf must accompany the
        # binary itself, not just the repository. See LICENSING.md.
        from importlib.resources import files

        print(
            files("cronstable")
            .joinpath("licenses/THIRD-PARTY-NOTICES.txt")
            .read_text(encoding="utf-8")
        )
        sys.exit(0)

    if args.sealable_suites:
        # The release lanes run this against the FROZEN binary: the build
        # environment can prove it installed the sealing libraries, but
        # only the artifact can prove they survived the freeze.
        from cronstable import push

        for suite in push.sealable_suites():
            print(suite)
        sys.exit(0)


def _dispatch_surface(command: str | None, args: argparse.Namespace) -> None:
    """Run ``mcp``, ``tui``, ``pair``, or ``explain``, then exit.

    Returns for any other command. None of the four reads the configuration
    or imports the scheduler, so they run before the configuration-not-found
    guard in :func:`main_loop`. Each implementation is imported in its own
    branch, so a command loads its own module and none of the others.
    """
    if command == "mcp":
        # the MCP stdio bridge: a thin stdlib client of the running daemon,
        # like the job-facing subcommands, so it never imports Cron/aiohttp.
        from cronstable import mcpcli

        sys.exit(mcpcli.dispatch(args))

    if command == "tui":
        # the terminal dashboard: a client of the running daemon's web
        # listener, dispatched before the Cron import in main_loop so its
        # startup pays for aiohttp only (inside cronstable.tui), never the
        # daemon graph.
        from cronstable import tui

        sys.exit(tui.dispatch(args))

    if command == "pair":
        # the pairing QR code: another stdlib client of the running daemon,
        # so it never imports Cron/aiohttp either.
        from cronstable import paircli

        sys.exit(paircli.dispatch(args))

    if command == "explain":
        # one expression, explained by the scheduler's own engine. The
        # command reaches no daemon and takes the engine from
        # cronstable.croninfo, so it never imports Cron/aiohttp either.
        from cronstable import explaincli

        sys.exit(explaincli.dispatch(args))


def main_loop(loop=None):
    """Parse argv, dispatch, and (for the daemon) run the scheduler.

    ``loop`` is optional: passing one keeps it the caller's to close, while
    omitting it defers building a loop (and importing asyncio) to
    :func:`_run_daemon`, the only branch that needs either.
    """
    _answer_bare_version()
    parser = argparse.ArgumentParser(prog="cronstable")
    parser.add_argument(
        "-c",
        "--config",
        default=CONFIG_DEFAULT,
        metavar="FILE-OR-DIR",
        help="configuration file, or directory containing configuration "
        "files (default: %(default)s)",
    )
    parser.add_argument(
        "-l",
        "--log-level",
        default="INFO",
        metavar="LEVEL",
        help="logging level: DEBUG, INFO, WARNING, ERROR, or CRITICAL "
        "(default: INFO)",
    )
    parser.add_argument(
        "-v",
        "--validate-config",
        default=False,
        action="store_true",
        help="validate the configuration and exit "
        "(-v does not enable verbose logging)",
    )
    parser.add_argument(
        "--job-set-id",
        default=False,
        action="store_true",
        help="print the job-set ID (an order-independent hash of every job's "
        "effective configuration) and exit; identical across instances "
        "running the same set of jobs",
    )
    parser.add_argument("--version", default=False, action="store_true")
    parser.add_argument(
        "--third-party-licenses",
        default=False,
        action="store_true",
        help="print the bundled third-party license notices (the LGPL "
        "notice for python-zeroconf) and exit",
    )
    parser.add_argument(
        "--sealable-suites",
        default=False,
        action="store_true",
        help="print supported push encryption suites, one per line, and exit; "
        "each suite is verified by encrypting a test payload",
    )
    _add_state_subcommands(parser)
    # `lock run NAME [flags] -- CMD...` carries an arbitrary trailing command.
    # argparse cannot capture it portably: nargs=REMAINDER swallows our own
    # flags into the command list, while nargs="*" only picks up the tokens
    # after "--" on Python >= 3.13 (older argparse reports them as
    # "unrecognized arguments"). Split the command off at the first "--"
    # before calling argparse (identical on every supported Python) and pass
    # argparse only the head, where flags and NAME parse cleanly.
    argv = sys.argv[1:]
    trailing_command = None
    if "--" in argv:
        cut = argv.index("--")
        argv, trailing_command = argv[:cut], argv[cut + 1 :]
    args = parser.parse_args(argv)
    if trailing_command is not None:
        if (
            getattr(args, "command", None) == "lock"
            and getattr(args, "lock_command", None) == "run"
        ):
            args.run_command = trailing_command
        else:
            parser.error("`--` is only valid before a `lock run` command")

    # resolve the level name leniently (any case, plus aliases like WARN)
    # but fail a typo as a clean usage error, not an AttributeError
    # traceback out of a bare getattr(logging, ...).
    log_level = logging.getLevelName(str(args.log_level).upper())
    if not isinstance(log_level, int):
        parser.error(
            "invalid --log-level {!r} (use DEBUG, INFO, WARNING, ERROR "
            "or CRITICAL)".format(args.log_level)
        )
    logging.basicConfig(level=log_level)
    # logging.getLogger("asyncio").setLevel(logging.WARNING)
    logger = logging.getLogger("cronstable")

    _print_build_facts(args)

    command = getattr(args, "command", None)
    if command == "state":
        # `state get/set/delete/keys` are job-facing (they reach the running
        # daemon's loopback endpoint); everything else under `state` is offline
        # store administration. Route by action name using _cliargs's set so
        # an admin action does not import jobcli's urllib/ssl/email graph.
        if getattr(args, "state_command", None) in _cliargs.STATE_JOB_ACTIONS:
            from cronstable import jobcli

            sys.exit(jobcli.dispatch(args))
        # lazy import: the admin module (tarfile etc.) costs the daemon and
        # the stateless install nothing.
        from cronstable import state_admin

        sys.exit(state_admin.dispatch(args))

    if command in (
        "cursor",
        "lock",
        "artifact",
        "idempotent",
        "secret",
        "param",
        "xcom",
    ):
        from cronstable import jobcli

        sys.exit(jobcli.dispatch(args))

    _dispatch_surface(command, args)

    if command == "init":
        sys.exit(_run_init(args))

    if command == "import-taskscheduler":
        # Dispatch-time import, like every other subcommand branch: the XML
        # parser and this converter cost nothing to an invocation that is
        # not converting anything.
        from cronstable import taskxml

        sys.exit(taskxml.dispatch(args))

    if command == "service":
        # Before the configuration-not-found guard below: `service remove`
        # and `service status` have to keep working on a host whose config
        # was deleted, which is exactly when an operator reaches for them.
        # _run_daemon and _new_event_loop are passed rather than imported by
        # winservice: the ImagePath `install` writes for a source install is
        # `python -m cronstable`, and importing this module by name from
        # there would execute it a second time under its package name,
        # giving the process two module objects and two CONFIG_DEFAULTs.
        from cronstable import winservice

        sys.exit(
            winservice.dispatch(
                args,
                run_daemon=_run_daemon,
                new_event_loop=_new_event_loop,
            )
        )

    if args.config == CONFIG_DEFAULT and not os.path.exists(args.config):
        # With no arguments and no default config, show setup help. WinGet
        # checks the installed executable this way.
        if not argv:
            print(
                "cronstable: no configuration at the default location "
                f"({CONFIG_DEFAULT}). Run `cronstable init` to create a "
                "starter configuration, or use -c/--config to select an "
                "existing file or directory.\n"
            )
            parser.print_help()
            sys.exit(0)
        print(
            "cronstable error: configuration file not found at the default "
            "location ({}). Run `cronstable init` to create a starter "
            "configuration there, or point -c/--config at an existing file "
            "or directory.".format(CONFIG_DEFAULT),
            file=sys.stderr,
        )
        parser.print_help(sys.stderr)
        sys.exit(1)

    # --job-set-id and --validate-config are pure config questions: they parse,
    # answer and exit without ever running a scheduler. Answering them through
    # the config/fingerprint modules directly skips constructing a Cron, which
    # would import the whole daemon graph (aiohttp and friends) and build a
    # PrometheusMetrics, a NodeResourceSampler and a BonjourAdvertiser that
    # this process is about to throw away. The answers are identical:
    # Cron.update_config delegates all validation to parse_config_with_sources
    # (so the same ConfigError surfaces from the same place), and
    # Cron.job_set_id is job_set_id() over cron_jobs, which _apply_reload
    # builds from config.jobs keyed by name without filtering any of them.
    from cronstable.config import ConfigError, parse_config_with_sources

    if args.job_set_id or args.validate_config:
        try:
            config, _sources = parse_config_with_sources(args.config)
        except ConfigError as err:
            logger.error("Configuration error: %s", str(err))
            sys.exit(1)
        if args.job_set_id:
            from collections import OrderedDict

            from cronstable.fingerprint import job_set_id

            # Key by name exactly as _apply_reload does, so a config that
            # somehow carries a repeated job name fingerprints identically
            # here and in the daemon.
            jobs = OrderedDict((job.name, job) for job in config.jobs)
            print(job_set_id(jobs.values()))
        else:
            logger.info("Configuration is valid.")
        sys.exit(0)

    # Import Cron here rather than at module top: it pulls in aiohttp,
    # strictyaml, sentry_sdk, and the rest of the daemon graph (~300ms).
    # Commands that exit earlier (--version, --job-set-id, --validate-config,
    # and the state / xcom / lock / cursor / artifact / idempotent / secret
    # client subcommands) avoid importing the daemon graph.
    from cronstable.cron import Cron

    try:
        cron = Cron(args.config)
    except ConfigError as err:
        logger.error("Configuration error: %s", str(err))
        sys.exit(1)

    _run_daemon(cron, loop)


#: Floor on the shared default executor's worker count.  CPython sizes it
#: ``min(32, cpu_count + 4)``, i.e. 5-6 slots on the 1-2 vCPU containers
#: cronstable is routinely deployed in; that pool carries the config
#: reparse, the leadership lease read/write, the per-completion archive redact
#: and ResourceMonitor.stop(), and the /jobs serialize.  Its
#: queue is unbounded, so a minute boundary that finishes hundreds of jobs can
#: park a lease renewal behind them until its renewDeadlineSeconds expires and
#: the node drops leadership.  A floor of 8 keeps 1-2 vCPU deployments from
#: starving the pool alongside the dedicated lease executor.
_MIN_EXECUTOR_WORKERS = 8

#: Ceiling, kept at CPython's own so a many-core host does not grow an
#: unbounded thread set for what is an I/O-wait pool.
_MAX_EXECUTOR_WORKERS = 32

#: How many threads look names up. A container's process limit counts them, and
#: jobs have to start while a name server is down, so there are few, and they
#: end when no lookup runs. Shared lookups need one for each name and port.
_MAX_LOOKUP_THREADS = 16

#: Thread-name prefix, so a thread dump or a `py-spy dump` attributes the pool
#: instead of showing anonymous ThreadPoolExecutor-N-M workers.
EXECUTOR_THREAD_PREFIX = "cronstable-exec"


def executor_workers() -> int:
    """How many workers the shared default thread pool gets."""
    return max(
        _MIN_EXECUTOR_WORKERS,
        min(_MAX_EXECUTOR_WORKERS, (os.cpu_count() or 1) + 4),
    )


def _install_default_executor(loop) -> None:
    """Give ``loop`` an explicitly sized, named default thread pool.

    Sized with a floor because the interpreter's own default is derived from
    cpu_count alone and takes no account of how many distinct subsystems share
    this one pool.
    """
    import threading
    from concurrent.futures import ThreadPoolExecutor

    # CPython bounds recursion in C, such as parsing nested JSON, by a fixed
    # count (3.12 and 3.13).  Later versions guess the stack size on systems
    # such as musl and OpenBSD.  Both limits can exceed the stack that a
    # thread gets there by default.  Then a deep enough document overflows
    # it and kills the process.  8 MiB is the default on glibc.  On macOS,
    # CPython gives a thread 16 MiB.  Windows is safe at its default, and it
    # would commit the full 8 MiB for every thread.
    if sys.platform not in ("darwin", "win32"):
        threading.stack_size(8 << 20)
    loop.set_default_executor(
        ThreadPoolExecutor(
            max_workers=executor_workers(),
            thread_name_prefix=EXECUTOR_THREAD_PREFIX,
        )
    )


def _warn_if_config_is_writable(config_arg: str | None) -> None:
    """Say so, once, when any local account can edit what this will run.

    Here rather than in the config layer because the config layer runs
    again on every housekeeping tick, and a permission a reload cannot
    change does not deserve a line a minute.  This is the one place both
    the console daemon and the service host pass through exactly once.

    The recipe names SIDs rather than group names because group names are
    localized: ``BUILTIN\\Administrators`` is ``VORDEFINIERT\\Administratoren``
    on a German install, and a recipe that fails to paste is worse than
    none.
    """
    if config_arg is None:
        return
    grantee = platform.any_user_write_grantee(config_arg)
    if grantee is None:
        return
    logging.getLogger("cronstable").warning(
        "%s", platform.writable_config_advice(config_arg, grantee)
    )


def _run_daemon(cron, loop=None, *, shutdown_handlers: bool = True) -> None:
    """Run the scheduler to completion, with shutdown signalling wired up.

    The event loop is built here rather than in :func:`main` because asyncio
    is a ~50ms import (and several MB of RSS) that only this branch needs:
    ``--version``, ``--third-party-licenses`` and every job-spawned thin
    client (`state get`, `lock`, `xcom pull`) have already exited by now.  A
    loop the caller supplied stays the caller's to close; one built here is
    closed here.

    Wiring Ctrl-C / termination to a graceful shutdown differs per platform
    (loop signal handlers on POSIX, signal.signal on Windows), so it lives
    behind platform.install_shutdown_handlers.

    ``shutdown_handlers=False`` skips that wiring for callers that run off
    the main thread with their own stop mechanism, such as
    :mod:`cronstable.winservice`, whose loop runs on a Service Control
    Manager thread and stops on an SCM control.  Both ``signal.signal`` on
    Windows and ``loop.add_signal_handler`` on POSIX raise if called off the
    main thread.
    """
    _warn_if_config_is_writable(cron.config_arg)
    owned = loop is None
    if owned:
        loop = _new_event_loop()
    try:
        _install_default_executor(loop)
        _separate_name_lookups(loop)
        remove_shutdown_handlers = (
            platform.install_shutdown_handlers(loop, cron.signal_shutdown)
            if shutdown_handlers
            else (lambda: None)
        )
        # SIGHUP -> reload now (POSIX; a no-op install on Windows). Same
        # gate as the shutdown handlers: winservice runs this off the main
        # thread, where add_signal_handler refuses.
        remove_reload_handler = (
            platform.install_reload_handler(loop, cron.signal_reload)
            if shutdown_handlers
            else (lambda: None)
        )
        try:
            loop.run_until_complete(cron.run())
        finally:
            remove_reload_handler()
            remove_shutdown_handlers()
    finally:
        if owned:
            loop.close()


def _new_event_loop():  # pragma: no cover
    """The event loop to run on: uvloop's faster libuv loop when available,
    except as root on macOS, and otherwise stock asyncio.

    uvloop is a drop-in, libuv-based replacement for asyncio's selector loop
    that speeds up cronstable's I/O paths (cluster gossip/lease HTTP, the web
    dashboard, and the Prometheus scrape). It is strictly optional (install
    the ``speedups`` extra to pull it in): it has no Windows build (where
    cronstable also needs the Proactor loop for subprocess support) and ships
    no wheels for some target architectures, so a missing or unimportable
    uvloop silently falls back to stock asyncio with identical behavior.
    Selecting the loop directly rather than via
    ``asyncio.set_event_loop_policy`` avoids the event-loop-policy API
    deprecated in Python 3.14.

    ``asyncio.new_event_loop()`` yields the right stock loop per platform: a
    subprocess-capable Proactor loop on Windows (the default since 3.8) and a
    selector loop on POSIX.

    ``asyncio`` is imported here, not at module scope: it is the single
    largest import on the entry point's graph and only the daemon branch
    reaches this function.
    """
    import asyncio

    if sys.platform == "darwin" and os.geteuid() == 0:
        # uvloop on macOS calls setuid(0) after a job has switched to its
        # `user`, so the job can't start (MagicStack/uvloop issue 799).
        return asyncio.new_event_loop()
    if sys.platform != "win32":
        try:
            import uvloop
        except ImportError:
            pass
        else:
            loop = uvloop.new_event_loop()
            _detach_failed_sockets(loop)
            return loop
    return asyncio.new_event_loop()


def _detach_failed_sockets(loop) -> None:
    """Keep a failed connection from closing some other file.

    If a server resets a connection before the TLS handshake starts, uvloop
    0.23 closes the descriptor without telling the socket object.  Freed
    later, the object would close whatever file has the number by then, so
    the daemon could lose a record, or libuv could abort it.  uvloop 0.24
    has the fix.
    """
    connect = loop.create_connection

    async def create_connection(*args, sock=None, **kwargs):
        try:
            return await connect(*args, sock=sock, **kwargs)
        except BaseException:
            if sock is not None:
                sock.detach()
            raise

    loop.create_connection = create_connection


def _look_up(work, lock, call) -> None:
    # The pool and the spare thread can both have it in their queues.
    if lock.acquire(blocking=False) and work.set_running_or_notify_cancel():
        try:
            work.set_result(call())
        except Exception as ex:  # noqa: BLE001 - the callers get it
            work.set_exception(ex)


def _separate_name_lookups(loop) -> None:
    """Look names up in threads of their own, equal ones only once at a time.

    asyncio looks names up in the default pool, which the scheduler needs to
    check its config.  uvloop makes only two lookups at a time.  In either
    queue, webhook reports, push alerts, and requests to cluster peers could
    use up their timeouts, for example behind a burst of mail reports while a
    name server is down.  With uvloop, mail reports and statsd endpoints don't
    call the loop's ``getaddrinfo()``.
    """
    import asyncio
    import contextlib
    import functools
    import socket
    from concurrent.futures import Future, ThreadPoolExecutor
    from threading import Lock
    from types import SimpleNamespace

    threads = None
    running: dict = {}
    unfinished: set = set()
    # While a job uses up a container's process limit, no thread can start,
    # and an alert about that needs a lookup.
    spare = ThreadPoolExecutor(1, "cronstable-spare")
    with contextlib.suppress(RuntimeError):
        spare.submit(bool)  # starts the thread

    def submit(work, item, tries=0):
        nonlocal threads
        if work.done() or (work.running() and tries > 12):
            return
        # An item can start a thread, so repeats are only for lookups that
        # still wait for one.
        if not tries or not all(each.running() for each in unfinished):
            pool = threads or ThreadPoolExecutor(
                _MAX_LOOKUP_THREADS, "cronstable-names"
            )
            try:
                pool.submit(item)
                threads = pool
            except RuntimeError:
                spare.submit(item)
        # Other threads can start again long before the spare one is free.  A
        # lookup can also take the thread of a newer one, and before Python
        # 3.13, the pool can take a busy thread for a free one.  After a
        # minute, a lookup that hangs for good would only fill the queue.
        loop.call_later(5, submit, work, item, tries + 1)

    def finish(key, lookup, answer=None):
        nonlocal threads
        if answer is not None and not answer.cancelled():
            answer.exception()  # all callers may have given up
        if running.get(key) is lookup:
            del running[key]
        unfinished.discard(lookup.work)
        if not unfinished and threads is not None:
            threads.shutdown(wait=False, cancel_futures=True)
            threads = None

    async def share(look_up, *args, **kwargs):
        key = look_up, args, tuple(sorted(kwargs.items()))
        for again in False, True:
            lookup = running.get(key)
            # The C library can wait forever for a name server that has
            # accepted a connection, so callers give up after a minute.  The
            # next one starts another lookup, if half of the threads are free
            # for other names.
            new = lookup is None or (
                loop.time() - lookup.began >= 60
                and len(unfinished) < _MAX_LOOKUP_THREADS // 2
            )
            if new:
                work: Future = Future()
                call = functools.partial(look_up, *args, **kwargs)
                submit(work, functools.partial(_look_up, work, Lock(), call))
                unfinished.add(work)
                lookup = running[key] = SimpleNamespace(
                    work=work,
                    answer=asyncio.wrap_future(work, loop=loop),
                    began=loop.time(),
                    callers=0,
                )
                lookup.answer.add_done_callback(
                    functools.partial(finish, key, lookup)
                )
            lookup.callers += 1
            try:
                # Unlike shield(), wait() logs no error for a caller that
                # gives up.
                done, _ = await asyncio.wait([lookup.answer], timeout=60)
            finally:
                lookup.callers -= 1
                # A lookup without callers that still waits for a thread is
                # dropped, so that a stop doesn't wait for it.
                if not lookup.callers and lookup.work.cancel():
                    finish(key, lookup)
            if not done:  # by now, cancel() can have ended the answer
                raise socket.gaierror(socket.EAI_AGAIN, "The lookup timed out")
            # The error of a lookup that was under way can come from an outage
            # that is over, so the caller asks once more.
            if new or again or not lookup.answer.exception():
                return lookup.answer.result()

    async def getaddrinfo(host, port, *, flags=0, **kwargs):
        look_up = functools.partial(socket.getaddrinfo, host, port, **kwargs)
        try:  # uvloop also asks for addresses, which need no thread
            return look_up(flags=flags | socket.AI_NUMERICHOST)
        except socket.gaierror:
            pass
        found = await share(
            socket.getaddrinfo, host, port, flags=flags, **kwargs
        )
        return list(found)

    async def getnameinfo(sockaddr, flags=0):
        # aiohttp calls it for each link-local IPv6 address.
        return await share(socket.getnameinfo, sockaddr, flags)

    loop.getaddrinfo = getaddrinfo
    loop.getnameinfo = getnameinfo
    loop.getfqdn = functools.partial(share, socket.getfqdn)


def _flush_stdout() -> None:
    """Flush stdout, when the process has one that is open."""
    out = sys.stdout
    if out is not None and not getattr(out, "closed", False):
        out.flush()


# The errors of a write to a pipe with no reader: ``EPIPE``, or ``EINVAL``
# on Windows.
_NO_READER = (errno.EPIPE, errno.EINVAL)


def _stdout_refused(ex: OSError) -> bool:
    """Whether ``ex`` is a write that stdout refused.

    A refused write leaves its text in the buffer, so the flush fails again
    with the same error. A single write larger than the buffer leaves none
    there. Its error is the one that every pipe with no reader gives, so
    stdout's own pipe says whether a reader is left.
    """
    try:
        _flush_stdout()
    except OSError as again:
        return again.errno == ex.errno
    return ex.errno in _NO_READER and platform.stdout_reader_gone()


def _discard(stream: Any) -> None:
    """Point ``stream`` at the null device after a write to it failed.

    The interpreter flushes stdout and stderr when it exits. A flush that
    fails on the text still in the buffer replaces the exit status, and
    for stdout it prints a traceback.
    """
    try:
        null = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(null, stream.fileno())
        finally:
            os.close(null)
    except (OSError, ValueError):
        # A stream with no file descriptor has no buffer to flush at exit.
        pass


def _exit_status(run: Callable[[], Any]) -> Any:
    """Run a command; return the status to exit with.

    A reader that closes stdout early, as ``head`` does, ends the command
    with one line on stderr and status 1. That holds for every subcommand,
    whether the write fails while the command runs or in the flush here.
    The line is lost when stderr goes to the same pipe.
    """
    status: Any = 1
    try:
        try:
            run()
            status = 0
        except SystemExit as ex:
            status = ex.code
        # A short output is still in the buffer, so this flush is what
        # fails.
        _flush_stdout()
    except OSError as ex:
        if not _stdout_refused(ex):
            raise
        _discard(sys.stdout)
        try:
            print(
                "cronstable: cannot write the output: {}".format(ex),
                file=sys.stderr,
            )
        except OSError:
            # stderr goes to the same pipe, as under ``2>&1``.
            _discard(sys.stderr)
        return status or 1
    return status


def main():  # pragma: no cover
    sys.exit(_exit_status(main_loop))


if __name__ == "__main__":  # pragma: no cover
    main()

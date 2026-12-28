"""The uvloop build probe launches a subprocess the way the daemon does.

Except as root on macOS, the daemon runs on uvloop whenever it imports, so
every job launch goes through that loop. `pyinstaller/verify_extra.py`
decides whether a build keeps uvloop. These tests run its probe on loops
that fail the way a real build can. The dev extra leaves uvloop out, so
each loop here is a stock asyncio loop presented under uvloop's name.
"""

import asyncio
import errno
import importlib.machinery
import importlib.util
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

from cronstable import platform

ROOT = Path(__file__).resolve().parents[1]
VERIFIED = "runs a loop and launches a subprocess in its own process group"

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="uvloop has no Windows build"
)


@pytest.fixture
def verify_extra():
    spec = importlib.util.spec_from_file_location(
        "verify_extra", ROOT / "pyinstaller/verify_extra.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class RecordingLoop(asyncio.SelectorEventLoop):
    """A stock loop that keeps each spawn's arguments and child pid."""

    def __init__(self):
        super().__init__()
        self.spawns = []
        self.pids = []

    async def subprocess_exec(self, protocol_factory, *args, **kwargs):
        self.spawns.append((args, kwargs))
        transport, protocol = await super().subprocess_exec(
            protocol_factory, *args, **kwargs
        )
        self.pids.append(transport.get_pid())
        return transport, protocol


class NoSessionLoop(RecordingLoop):
    """Refuses a new session, as uvloop 0.24.0 does on glibc 2.17.

    libuv 1.53 asks posix_spawn for the session with POSIX_SPAWN_SETSID,
    and a glibc older than 2.26 answers EINVAL.
    """

    async def subprocess_exec(self, protocol_factory, *args, **kwargs):
        if kwargs.get("start_new_session"):
            raise OSError(errno.EINVAL, os.strerror(errno.EINVAL))
        return await super().subprocess_exec(protocol_factory, *args, **kwargs)


class SharedGroupLoop(RecordingLoop):
    """Ignores the new session, so the child stays in the caller's group."""

    async def subprocess_exec(self, protocol_factory, *args, **kwargs):
        kwargs.pop("start_new_session", None)
        return await super().subprocess_exec(protocol_factory, *args, **kwargs)


@pytest.fixture
def as_uvloop(monkeypatch):
    """Present a loop class as the installed uvloop; return its instances."""

    def install(loop_class):
        loops = []

        def new_event_loop():
            loops.append(loop_class())
            return loops[-1]

        module = types.ModuleType("uvloop")
        module.__spec__ = importlib.machinery.ModuleSpec("uvloop", None)
        module.new_event_loop = new_event_loop
        monkeypatch.setitem(sys.modules, "uvloop", module)
        return loops

    return install


def test_probe_spawns_with_the_job_launchers_arguments(
    verify_extra, as_uvloop
):
    loops = as_uvloop(RecordingLoop)
    assert verify_extra._verify_uvloop() == VERIFIED
    (loop,) = loops
    assert loop.is_closed()
    ((args, kwargs),) = loop.spawns
    assert args == (sys.executable, "-c", verify_extra._SPAWN_CHILD)
    # What RunningJob.start passes for a job that captures both streams.
    for key, value in platform.new_process_group_kwargs().items():
        assert kwargs[key] == value
    assert kwargs["stdout"] == kwargs["stderr"] == subprocess.PIPE
    assert kwargs["env"] == dict(os.environ)


def test_probe_fails_a_loop_that_cannot_start_a_new_session(
    verify_extra, as_uvloop, capsys
):
    # Such a loop still runs a coroutine, so only a launch shows the fault.
    loops = as_uvloop(NoSessionLoop)
    with pytest.raises(AssertionError, match="cannot launch a subprocess"):
        verify_extra._verify_uvloop()
    (loop,) = loops
    assert loop.is_closed() and not loop.pids
    assert verify_extra.main(["verify_extra.py", "uvloop"]) == 1
    assert capsys.readouterr().err == (
        "uvloop verification FAILED: cannot launch a subprocess: "
        "OSError: [Errno 22] Invalid argument\n"
    )


def test_probe_fails_a_child_outside_its_own_process_group(
    verify_extra, as_uvloop
):
    # kill_process_group signals the group whose ID is the child's pid. A
    # child left in the caller's group never receives that signal.
    loops = as_uvloop(SharedGroupLoop)
    with pytest.raises(AssertionError) as failure:
        verify_extra._verify_uvloop()
    (loop,) = loops
    (pid,) = loop.pids
    assert str(failure.value) == (
        "the subprocess with pid {} runs in process group '{}', "
        "not its own".format(pid, os.getpgrp())
    )


def test_probe_fails_a_child_that_exits_nonzero(
    verify_extra, as_uvloop, monkeypatch
):
    as_uvloop(RecordingLoop)
    monkeypatch.setattr(
        verify_extra,
        "_SPAWN_CHILD",
        "import sys; sys.stderr.write('no good'); sys.exit(3)",
    )
    with pytest.raises(AssertionError) as failure:
        verify_extra._verify_uvloop()
    assert str(failure.value) == (
        "the subprocess exited with status 3: no good"
    )


def test_probe_ends_a_child_that_never_finishes(
    verify_extra, as_uvloop, monkeypatch
):
    loops = as_uvloop(RecordingLoop)
    monkeypatch.setattr(
        verify_extra, "_SPAWN_CHILD", "import time; time.sleep(600)"
    )
    monkeypatch.setattr(verify_extra, "_SPAWN_TIMEOUT", 0.5)
    with pytest.raises(AssertionError, match="did not finish within"):
        verify_extra._verify_uvloop()
    (loop,) = loops
    (pid,) = loop.pids
    # The probe killed and reaped the child, so no process has its pid.
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


def test_probe_reports_success_through_the_command_line(
    verify_extra, as_uvloop, capsys
):
    as_uvloop(RecordingLoop)
    assert verify_extra.main(["verify_extra.py", "uvloop"]) == 0
    assert capsys.readouterr().out == "uvloop verified: " + VERIFIED + "\n"


def test_installed_uvloop_passes_the_probe():
    # Runs where the speedups extra is installed. Every binary lane runs
    # the same command on the uvloop it bundles.
    pytest.importorskip("uvloop")
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        filter(None, [str(ROOT), env.get("PYTHONPATH")])
    )
    result = subprocess.run(
        [sys.executable, str(ROOT / "pyinstaller/verify_extra.py"), "uvloop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout == "uvloop verified: " + VERIFIED + "\n"

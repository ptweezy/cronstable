import asyncio
import contextlib
import errno
import gc
import html
import logging
import os
import signal
import socket
import ssl
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

import aiohttp
import aiosmtplib
import pytest
from sentry_sdk.utils import Dsn

import cronstable.__main__ as main
import cronstable.config
import cronstable.cron
import cronstable.job
import cronstable.platform
import cronstable.push
import cronstable.statsd
from cronstable import limits
from cronstable.limits import Capability, LimitsRecord
from cronstable.platform import DEFAULT_SHELL, IS_WINDOWS
from tests._commands import (
    PYTHON,
    cmd_print,
    cmd_print_sleep_print,
    cmd_sleep,
    cmd_spawn_helper_then_sleep,
    cmd_write_env,
    yaml_command,
)
from tests._fake_http import server_ssl_context
from tests._helpers import _wait_until, _write_tls


def _argv(*parts):
    """Expected subprocess argv for this platform (str on Windows, bytes on
    POSIX) -- mirrors cronstable.platform.encode_argv."""
    return tuple(parts) if IS_WINDOWS else tuple(p.encode() for p in parts)


def _running_job(config_yaml: str, **kw) -> "cronstable.job.RunningJob":
    """A RunningJob (no retry state) for a config's first job: the
    parse + jobs[0] + RunningJob prologue this file repeated verbatim
    (finding B15).  ``kw`` passes through, e.g. ``run_id=``."""
    conf = cronstable.config.parse_config_string(config_yaml, "")
    return cronstable.job.RunningJob(conf.jobs[0], None, **kw)


# the one-job config both StreamReader-through-RunningJob tests parse
_CAPTURE_STDERR_JOB = """
jobs:
  - name: test
    command: foo
    schedule: "* * * * *"
    captureStderr: true
"""


# ---------------------------------------------------------------------------
# is_cmd_shell / shell_spawn: how an explicit `shell:` is invoked
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "shell, is_cmd",
    [
        ("cmd", True),
        ("cmd.exe", True),
        ("CMD.EXE", True),
        (r"C:\Windows\System32\cmd.exe", True),
        ("powershell", False),
        ("pwsh", False),
        ("/bin/sh", False),
        ("/bin/bash", False),
        ("bash", False),
        # a shell that merely CONTAINS the name is not the shell
        ("cmdish", False),
        ("/usr/bin/cmd-wrapper", False),
    ],
)
def test_is_cmd_shell(shell, is_cmd):
    assert cronstable.job.is_cmd_shell(shell) is is_cmd


@pytest.mark.parametrize("windows", [True, False])
@pytest.mark.parametrize("shell", ["powershell", "pwsh", "/bin/sh", "bash"])
def test_shell_spawn_runs_other_shells_with_dash_c(shell, windows):
    # -c for everything but cmd.exe (PowerShell reads it as -Command).
    # These shells parse their own command line by CommandLineToArgvW
    # rules, which is exactly what Windows' argv rendering reverses, so
    # the argv form is safe for them on either OS.
    create, cmd, kwargs = cronstable.job.shell_spawn(
        shell, 'echo "a b"', windows=windows
    )
    assert create is asyncio.create_subprocess_exec
    assert cmd == [shell, "-c", 'echo "a b"']
    assert kwargs == {}


@pytest.mark.parametrize("shell", ["cmd", "cmd.exe", "CMD.EXE"])
def test_shell_spawn_hands_cmd_the_raw_command_line(shell):
    # cmd.exe is spawned through create_subprocess_shell, NOT as an argv.
    # Two reasons, both fatal the other way: it needs /c (handed -c it
    # opens an interactive shell, prints its banner, reads EOF and exits
    # 0, recording a silent success), and it does not follow the
    # CommandLineToArgvW quoting rules, so the \" that argv rendering
    # emits for an embedded double quote reaches the command verbatim and
    # `echo "hello world"` prints \"hello world\". The shell path wraps
    # the string in `%ComSpec% /c` untouched, which is both the flag and
    # the quoting cmd's own /c rules are written for.
    create, cmd, kwargs = cronstable.job.shell_spawn(
        shell, 'echo "hello world"', windows=True
    )
    assert create is asyncio.create_subprocess_shell
    assert cmd == ['echo "hello world"']
    # bare name: let ComSpec resolve it rather than searching the CWD
    assert kwargs == {}


@pytest.mark.parametrize(
    "path",
    [
        r"C:\Windows\SysWOW64\cmd.exe",
        "C:/Windows/SysWOW64/cmd.exe",
        # rooted but not drive-qualified: ntpath.isabs() says yes up
        # to 3.12 and no from 3.13 on, so gating on it would pick a
        # different cmd.exe per matrix row
        r"\Windows\SysWOW64\cmd.exe",
        # relative, and still the operator's choice rather than ComSpec's
        r"tools\cmd.exe",
    ],
)
def test_shell_spawn_honors_a_spelled_out_cmd_path(path):
    # a deliberately chosen cmd.exe still beats %ComSpec%; Popen uses
    # `executable` as the comspec when the shell path is spelled out.
    # The answer has to hold on any host (posixpath reads every one of
    # these as a bare name) and under any interpreter, so both are
    # pinned here.
    create, cmd, kwargs = cronstable.job.shell_spawn(
        path, "echo hi", windows=True
    )
    assert create is asyncio.create_subprocess_shell
    assert cmd == ["echo hi"]
    assert kwargs == {"executable": path}


@pytest.mark.parametrize("shell", ["cmd", r"C:\Windows\System32\cmd.exe"])
def test_shell_spawn_leaves_cmd_alone_on_posix(shell):
    # cmd.exe is a Windows concept. On POSIX a shell named `cmd` is just a
    # program, and a `shell: cmd` typo must still fail to spawn rather
    # than quietly running the command under /bin/sh.
    create, cmd, kwargs = cronstable.job.shell_spawn(
        shell, "echo hi", windows=False
    )
    assert create is asyncio.create_subprocess_exec
    assert cmd == [shell, "-c", "echo hi"]
    assert kwargs == {}


async def test_string_command_with_cmd_shell_spawns_through_the_shell(
    monkeypatch,
):
    # the choice actually reaches the spawn: a `shell: cmd` job hands the
    # command string to create_subprocess_shell, and never renders it into
    # an argv cmd.exe would mis-parse.
    seen = {}

    async def fake_exec(*args, **kwargs):  # pragma: no cover - must not run
        seen["exec"] = args
        raise OSError("shell: cmd must not take the exec path")

    async def fake_shell(*args, **kwargs):
        seen["shell"] = (args, kwargs)
        raise OSError("stop here: the spawn call is what is under test")

    monkeypatch.setattr(cronstable.job.platform, "IS_WINDOWS", True)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setattr(asyncio, "create_subprocess_shell", fake_shell)
    job = _running_job(
        'jobs:\n  - name: t\n    command: echo "hello world"\n'
        '    schedule: "* * * * *"\n    shell: cmd\n'
    )
    await job.start()
    assert job.start_failed is True  # from the deliberate OSError above
    assert "exec" not in seen
    args, kwargs = seen["shell"]
    # the quotes survive: one command string, passed through untouched.
    # str, not bytes: IS_WINDOWS is patched above, so encode_argv takes its
    # CreateProcessW branch on either host OS.
    assert args == ('echo "hello world"',)
    assert "executable" not in kwargs  # bare `cmd` resolves via ComSpec


# ---------------------------------------------------------------------------
# _decode_output_line: strict UTF-8 with the Windows OEM retry
# ---------------------------------------------------------------------------


def test_decode_output_line_utf8_stays_strict():
    assert cronstable.job._decode_output_line("é ✓ 中".encode()) == "é ✓ 中"


def test_decode_output_line_falls_back_to_replacement_on_posix(monkeypatch):
    # off Windows there is no OEM code page to consult: undecodable bytes
    # keep the old errors="replace" behavior and can never raise.
    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", False)
    decoded = cronstable.job._decode_output_line(b"caf\x82 \xf8C")
    assert "\ufffd" in decoded


@pytest.mark.skipif(
    not IS_WINDOWS, reason="the 'oem' codec only exists on Windows"
)
def test_decode_output_line_retries_oem_on_windows():
    # cmd.exe builtins, `dir` and OS error messages emit the console OEM
    # code page, not UTF-8; those bytes used to collapse to U+FFFD with the
    # real text unrecoverable. cp437 "café °C" must now survive intact.
    cp437 = "caf\x82 \xf8C".encode("latin-1")
    decoded = cronstable.job._decode_output_line(cp437)
    assert "\ufffd" not in decoded
    assert decoded == b"caf\x82 \xf8C".decode("oem")


def test_emit_writes_the_streams_own_encoding():
    # the passthrough mirror encodes with the destination stream's declared
    # encoding (the ANSI code page for a redirected Windows daemon, UTF-8
    # elsewhere), replacing what it cannot carry, so the mirrored log is
    # readable where it lands instead of hardcoded-UTF-8 mojibake.
    class _Buf:
        def __init__(self):
            self.data = b""

        def write(self, chunk):
            self.data += chunk

    class _Stream:
        encoding = "cp1252"

        def __init__(self):
            self.buffer = _Buf()

        def flush(self):
            pass

        def write(self, text):
            raise AssertionError("the text-path fallback must not be used")

    stream = _Stream()
    cronstable.job.StreamReader._emit(stream, "caf\u00e9 \u00b0C \u4e2d\n")
    assert stream.buffer.data == "caf\u00e9 \u00b0C \u4e2d\n".encode(
        "cp1252", "replace"
    )


async def test_stream_reader_join_timeout_keeps_partial_output():
    # The read loop only ends at EOF, i.e. once EVERY write-end of the pipe is
    # closed -- including one a descendant of the job inherited and never
    # closes. join() must be able to give up on that and keep what it read:
    # the lines already collected live here, not in the pipe.
    fake_stream = asyncio.StreamReader()
    reader = cronstable.job.StreamReader("test", "stdout", fake_stream, "", 10)
    fake_stream.feed_data(b"line1\n")  # note: no feed_eof() -- ever
    output, discarded = await asyncio.wait_for(reader.join(0.2), 5)
    assert output == "line1\n"
    assert discarded == 0


async def test_stream_reader_join_again_after_a_cancelled_caller():
    # A caller that is canceled in join() leaves the read loop running, so
    # a second join() returns what the loop read before and after.
    fake_stream = asyncio.StreamReader()
    reader = cronstable.job.StreamReader("test", "other", fake_stream, "", 10)
    fake_stream.feed_data(b"line1\n")
    caller = asyncio.ensure_future(reader.join())
    await _wait_until(lambda: reader.save_top == ["line1\n"])
    caller.cancel()
    await asyncio.wait({caller})
    assert caller.cancelled()
    fake_stream.feed_data(b"line2\n")
    fake_stream.feed_eof()
    again = asyncio.ensure_future(reader.join(5))
    await asyncio.wait({again})
    assert not again.cancelled()
    assert again.result() == ("line1\nline2\n", 0)


async def test_stream_reader_join_keeps_what_a_cancelled_read_loop_read():
    # A read loop that was canceled counts as drained.
    fake_stream = asyncio.StreamReader()
    reader = cronstable.job.StreamReader("test", "other", fake_stream, "", 10)
    fake_stream.feed_data(b"line1\n")
    await _wait_until(lambda: reader.save_top == ["line1\n"])
    reader._reader.cancel()
    joined = asyncio.ensure_future(reader.join())
    await asyncio.wait({joined})
    assert not joined.cancelled()
    assert joined.result() == ("line1\n", 0)


async def test_stream_reader_join_raises_a_failure_of_the_read_loop():
    # Every join() raises it: while the loop runs and once it is done.
    def on_line(stream_name, line):
        raise RuntimeError("no listener")

    fake_stream = asyncio.StreamReader()
    reader = cronstable.job.StreamReader(
        "test", "other", fake_stream, "", 10, on_line=on_line
    )
    fake_stream.feed_data(b"line1\n")
    for _ in range(2):
        with pytest.raises(RuntimeError, match="no listener"):
            await reader.join(5)


@pytest.mark.parametrize(
    "save_limit, input_lines, output, expected_failure",
    [
        (
            10,
            b"line1\nline2\nline3\nline4\n",
            "line1\nline2\nline3\nline4\n",
            True,
        ),
        (
            1,
            b"line1\nline2\nline3\nline4\n",
            "   [.... 3 lines discarded ...]\nline4\n",
            True,
        ),
        (
            2,
            b"line1\nline2\nline3\nline4\n",
            "line1\n   [.... 2 lines discarded ...]\nline4\n",
            True,
        ),
        (0, b"line1\nline2\nline3\nline4\n", "", True),
        (0, b"", "", False),
    ],
)
async def test_stream_reader(
    save_limit, input_lines, output, expected_failure
):
    fake_stream = asyncio.StreamReader()
    reader = cronstable.job.StreamReader(
        "cronjob-1", "stderr", fake_stream, "", save_limit
    )

    job = _running_job(_CAPTURE_STDERR_JOB)

    async def producer(fake_stream):
        fake_stream.feed_data(input_lines)
        fake_stream.feed_eof()

    job._stderr_reader = reader
    job.retcode = 0

    await asyncio.gather(producer(fake_stream), job._read_job_streams())

    out = job.stderr

    assert (out, job.failed) == (output, expected_failure)


async def test_stream_reader_long_line():
    fake_stream = asyncio.StreamReader()
    reader = cronstable.job.StreamReader(
        "cronjob-1", "stderr", fake_stream, "", 500
    )

    job = _running_job(_CAPTURE_STDERR_JOB)

    async def producer(fake_stream):
        fake_stream.feed_data(b"one line\n")
        fake_stream.feed_data(b"long line:" + b"1234567890" * 10_000)
        fake_stream.feed_data(b"\n")
        fake_stream.feed_data(b"another line\n")
        fake_stream.feed_eof()

    job._stderr_reader = reader
    job.retcode = 0

    await asyncio.gather(producer(fake_stream), job._read_job_streams())

    out = job.stderr
    assert out == "one line\nanother line\n"


async def test_stream_reader_reassembles_a_run_spanning_many_reads(
    monkeypatch,
):
    # The bytes after the last newline are carried between reads. They used to
    # be carried as one bytes object rebuilt with `tail + chunk` per read,
    # which is quadratic; they are now carried as the list of chunks and
    # joined once, when a newline finally terminates them. Same line out.
    # The tiny read chunk is what forces the carry: at the real 64 KiB the
    # whole fixture would arrive in a single read and never exercise it.
    monkeypatch.setattr(cronstable.job, "_READ_CHUNK", 8)
    fake = asyncio.StreamReader()
    reader = cronstable.job.StreamReader(
        "j", "other", fake, "", 10, max_line_length=1 << 20
    )
    body = "".join("chunk{}-".format(i) for i in range(200))
    fake.feed_data(body.encode("utf-8"))
    fake.feed_data(b"\ntrailer\n")
    fake.feed_eof()
    output, discarded = await reader.join()
    assert output == body + "\ntrailer\n"
    assert discarded == 0


async def test_stream_reader_decodes_utf8_split_across_reads(monkeypatch):
    # only complete lines are decoded and a multi-byte code point straddling a
    # read boundary rides in the carried tail, so it must still decode intact
    # now that the tail is a list of pieces rather than one buffer.
    monkeypatch.setattr(cronstable.job, "_READ_CHUNK", 2)
    fake = asyncio.StreamReader()
    reader = cronstable.job.StreamReader("j", "other", fake, "", 10)
    fake.feed_data("start☃end\n".encode("utf-8"))
    fake.feed_eof()
    output, _ = await reader.join()
    assert output == "start☃end\n"


async def test_stream_reader_drops_an_unterminated_over_cap_run(monkeypatch):
    # An unterminated run past the cap is dropped as it accumulates (the cap
    # is now measured on the running length, so the pieces are never joined
    # into one over-cap buffer), and whatever follows reads as a normal line.
    monkeypatch.setattr(cronstable.job, "_READ_CHUNK", 16)
    fake = asyncio.StreamReader()
    reader = cronstable.job.StreamReader(
        "j", "other", fake, "", 10, max_line_length=100
    )
    fake.feed_data(b"before\n")
    fake.feed_data(b"x" * 3200)  # never terminated, way past the cap
    fake.feed_data(b"\nafter\n")
    fake.feed_eof()
    output, _ = await reader.join()
    assert "before\n" in output
    assert "after\n" in output
    assert "x" * 101 not in output


async def test_stream_reader_unterminated_run_is_not_quadratic():
    # A job emitting a long unterminated line (a progress bar, a binary blob,
    # a stuck writer) is read on the EVENT LOOP thread, so the accumulation
    # cost is scheduler latency for the whole daemon. Rebuilding the tail per
    # read made it quadratic: at the 16 MiB maxLineLength default and a 64 KiB
    # read chunk that is ~256 growing memcpys, measured at 10.1s of pure copy
    # for one line. Carrying the pieces and joining once measured 11ms.
    #
    # A wall-clock bound rather than a count because the invariant genuinely
    # IS bytes copied. The margin makes it a safe gate rather than a flaky
    # one: the fixed path finishes ~50x inside this bound, and the quadratic
    # one misses it by ~10x, so nothing short of a real regression can trip
    # it.
    fake = asyncio.StreamReader()
    reader = cronstable.job.StreamReader(
        "j", "other", fake, "", 10, max_line_length=32 * 1024 * 1024
    )
    started = time.monotonic()
    fake.feed_data(b"x" * (16 * 1024 * 1024))
    fake.feed_data(b"\n")
    fake.feed_eof()
    output, _ = await reader.join()
    elapsed = time.monotonic() - started
    assert len(output) == 16 * 1024 * 1024 + 1
    assert elapsed < 2.0, "unterminated tail took {:.2f}s".format(elapsed)


async def test_job_output_stream_subscribe_then_publish():
    out = cronstable.job.JobOutputStream()
    queue = out.subscribe()
    out.publish("stdout", "hello\n")
    out.publish("stderr", "oops\n")
    assert queue.get_nowait() == ("stdout", "hello\n")
    assert queue.get_nowait() == ("stderr", "oops\n")
    # the ring buffer retains lines for late viewers
    assert list(out.lines) == [("stdout", "hello\n"), ("stderr", "oops\n")]


async def test_job_output_stream_close_delivers_sentinel():
    out = cronstable.job.JobOutputStream()
    queue = out.subscribe()
    out.publish("stdout", "line\n")
    out.close()
    assert queue.get_nowait() == ("stdout", "line\n")
    assert queue.get_nowait() is None  # end-of-stream sentinel


async def test_job_output_stream_late_subscriber_gets_sentinel():
    # subscribing after the run finished must not block forever: the new
    # subscriber receives the end sentinel immediately, after the buffer.
    out = cronstable.job.JobOutputStream()
    out.publish("stdout", "done\n")
    out.close()
    queue = out.subscribe()
    assert queue.get_nowait() is None
    assert list(out.lines) == [("stdout", "done\n")]


async def test_job_output_stream_ring_buffer_bounds():
    out = cronstable.job.JobOutputStream(limit=3)
    for i in range(5):
        out.publish("stdout", f"line {i}\n")
    # only the most recent `limit` lines are retained
    assert list(out.lines) == [
        ("stdout", "line 2\n"),
        ("stdout", "line 3\n"),
        ("stdout", "line 4\n"),
    ]


def test_job_output_stream_releases_ring_storage():
    import gc
    import weakref

    out = cronstable.job.JobOutputStream(limit=1000)
    assert not out.lines
    assert out._lines is None  # a read of a silent run allocates no ring
    for i in range(2000):
        out.publish("stdout", str(i))
    ring = weakref.ref(out._lines)
    out.close()
    out.release_lines()
    gc.collect()
    # Checking only len(lines) misses deque.clear()'s retained blocks.
    assert ring() is None
    assert list(out.lines) == []
    assert out._lines is None
    assert out.published == 2000
    assert out.closed
    out.release_lines()  # idempotent


async def test_job_output_stream_release_preserves_subscribers_and_limit():
    out = cronstable.job.JobOutputStream(limit=2)
    queue = out.subscribe()
    out.publish("stdout", "first")
    out.release_lines()
    for line in ("second", "third", "fourth"):
        out.publish("stdout", line)
    out.close()
    assert list(out.lines) == [("stdout", "third"), ("stdout", "fourth")]
    assert [queue.get_nowait() for _ in range(4)] == [
        ("stdout", line) for line in ("first", "second", "third", "fourth")
    ]
    assert queue.get_nowait() is None
    assert out.published == 4


async def test_job_output_stream_zero_limit_still_broadcasts():
    out = cronstable.job.JobOutputStream(limit=0)
    queue = out.subscribe()
    out.publish("stderr", "live only")
    assert queue.get_nowait() == ("stderr", "live only")
    assert out.published == 1
    assert not out.lines
    assert out._lines is None
    with pytest.raises(ValueError):
        cronstable.job.JobOutputStream(limit=-1)


async def test_job_output_stream_subscriber_queue_drops_oldest_when_full(
    monkeypatch,
):
    # A stalled subscriber (never draining its queue) must not grow without
    # bound: the queue is capped and overflow drops the OLDEST line so the
    # viewer keeps receiving the newest output.
    monkeypatch.setattr(cronstable.job, "LIVE_LOG_SUBSCRIBER_QUEUE_LIMIT", 3)
    out = cronstable.job.JobOutputStream()
    queue = out.subscribe()
    for i in range(5):
        out.publish("stdout", f"line {i}\n")
    assert queue.qsize() == 3
    assert out.dropped == 2
    # oldest two (line 0, line 1) were evicted; newest three remain in order
    assert queue.get_nowait() == ("stdout", "line 2\n")
    assert queue.get_nowait() == ("stdout", "line 3\n")
    assert queue.get_nowait() == ("stdout", "line 4\n")


async def test_job_output_stream_sentinel_delivered_to_saturated_queue(
    monkeypatch,
):
    # close()'s end sentinel must reach even a subscriber whose bounded queue is
    # already full, or that reader loop would never terminate.
    monkeypatch.setattr(cronstable.job, "LIVE_LOG_SUBSCRIBER_QUEUE_LIMIT", 2)
    out = cronstable.job.JobOutputStream()
    queue = out.subscribe()
    out.publish("stdout", "a\n")
    out.publish("stdout", "b\n")
    out.close()
    drained = []
    while not queue.empty():
        drained.append(queue.get_nowait())
    assert drained[-1] is None  # sentinel present despite the earlier overflow


async def test_stream_reader_publishes_to_output():
    # the on_line hook wires StreamReader output into a JobOutputStream so the
    # web UI can tail lines live as the job produces them.
    out = cronstable.job.JobOutputStream()
    fake_stream = asyncio.StreamReader()
    reader = cronstable.job.StreamReader(
        "cronjob-1", "stdout", fake_stream, "", 100, on_line=out.publish
    )
    fake_stream.feed_data(b"first\n")
    fake_stream.feed_data(b"second\n")
    fake_stream.feed_eof()
    await reader.join()
    assert list(out.lines) == [("stdout", "first\n"), ("stdout", "second\n")]


A_JOB = """
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    onSuccess:
      report:
        mail:
          from: example@foo.com
          to: example@bar.com
          smtpHost: smtp1
          smtpPort: 1025
          subject: >
            Cron job '{{name}}' {% if success %}completed{%
            else %}failed{% endif %}
          password:
            value: foobar
          username: thisisme
          tls: false
          starttls: true
          body: |
            {% if stdout and stderr -%}
            STDOUT:
            ---
            {{stdout}}
            ---
            STDERR:
            {{stderr}}
            {% elif stdout -%}
            {{stdout}}
            {% elif stderr -%}
            {{stderr}}
            {% else -%}
            (no output was captured)
            {% endif %}
"""


@pytest.mark.parametrize(
    "success, stdout, stderr, subject, body",
    [
        (
            True,
            "out",
            "err",
            "Cron job 'test' completed",
            "STDOUT:\n---\nout\n---\nSTDERR:\nerr\n",
        ),
        (
            False,
            "out",
            "err",
            "Cron job 'test' failed",
            "STDOUT:\n---\nout\n---\nSTDERR:\nerr\n",
        ),
        (
            False,
            None,
            None,
            "Cron job 'test' failed",
            "(no output was captured)\n",
        ),
        (False, None, "err", "Cron job 'test' failed", "err\n"),
        (False, "out", None, "Cron job 'test' failed", "out\n"),
    ],
)
async def test_report_mail(
    smtp_client_name, success, stdout, stderr, subject, body
):
    conf = cronstable.config.parse_config_string(A_JOB, "")
    job_config = conf.jobs[0]
    print(job_config.onSuccess["report"])
    job = Mock(
        config=job_config,
        stdout=stdout,
        stderr=stderr,
        template_vars={
            "name": job_config.name,
            "success": success,
            "stdout": stdout,
            "stderr": stderr,
        },
    )

    mail = cronstable.job.MailReporter()

    connect_calls = []
    start_tls_calls = []
    login_calls = []
    messages_sent = []

    async def connect(self):
        connect_calls.append(self)

    async def starttls(self):
        start_tls_calls.append(self)

    async def login(self, username, password):
        login_calls.append((username, password))

    async def send_message(self, message):
        messages_sent.append(message)

    real_init = aiosmtplib.SMTP.__init__
    smtp_init_args = None

    def init(self, *args, **kwargs):
        nonlocal smtp_init_args
        smtp_init_args = args, kwargs
        real_init(self, *args, **kwargs)

    with (
        patch("aiosmtplib.SMTP.__init__", init),
        patch("aiosmtplib.SMTP.connect", connect),
        patch("aiosmtplib.SMTP.send_message", send_message),
        patch("aiosmtplib.SMTP.login", login),
        patch("aiosmtplib.SMTP.starttls", starttls),
    ):
        await mail.report(success, job, job_config.onSuccess["report"])

    assert smtp_init_args == (
        (),
        {
            "hostname": "smtp1",
            "port": 1025,
            "use_tls": False,
            "start_tls": True,
            "validate_certs": True,
            "local_hostname": smtp_client_name,
        },
    )
    assert len(connect_calls) == 1
    # connect() performs the upgrade
    assert start_tls_calls == []
    assert login_calls == [("thisisme", "foobar")]
    assert len(messages_sent) == 1
    message = messages_sent[0]
    assert message["From"] == "example@foo.com"
    assert message["To"] == "example@bar.com"
    assert message["Subject"] == subject
    assert message.get_payload() == body


@pytest.mark.parametrize(
    "success, dsn_from, body, extra, expected_dsn, fingerprint, "
    "level_in, level_out",
    [
        (
            True,
            "value",
            "Cron job 'test' completed\n\n(job failed because reasons)"
            "\n\nSTDOUT:\n---\nout\n---\nSTDERR:\nerr\n",
            {
                "job": "test",
                "exit_code": 0,
                "command": "ls",
                "shell": DEFAULT_SHELL,
                "success": True,
            },
            "http://xxx:yyy@sentry/1",
            ["test"],
            "warning",
            "warning",
        ),
        (
            False,
            "file",
            "Cron job 'test' failed\n\n(job failed because reasons)"
            "\n\nSTDOUT:\n---\nout\n---\nSTDERR:\nerr\n",
            {
                "job": "test",
                "exit_code": 0,
                "command": "ls",
                "shell": DEFAULT_SHELL,
                "success": False,
            },
            "http://xxx:yyy@sentry/2",
            ["test"],
            None,
            "error",
        ),
        (
            False,
            "envvar",
            "Cron job 'test' failed\n\n(job failed because reasons)"
            "\n\nSTDOUT:\n---\nout\n---\nSTDERR:\nerr\n",
            {
                "job": "test",
                "exit_code": 0,
                "command": "ls",
                "shell": DEFAULT_SHELL,
                "success": False,
            },
            "http://xxx:yyy@sentry/3",
            ["test"],
            None,
            "error",
        ),
    ],
)
async def test_report_sentry(  # noqa: C901
    success,
    dsn_from,
    body,
    extra,
    expected_dsn,
    fingerprint,
    level_in,
    level_out,
    tmpdir,
    monkeypatch,
):
    conf = cronstable.config.parse_config_string(A_JOB, "")
    job_config = conf.jobs[0]

    p = tmpdir.join("sentry-secret-dsn")
    p.write("http://xxx:yyy@sentry/2")

    monkeypatch.setenv("TEST_SENTRY_DSN", "http://xxx:yyy@sentry/3")

    if dsn_from == "value":
        job_config.onSuccess["report"]["sentry"] = {
            "dsn": {
                "value": "http://xxx:yyy@sentry/1",
                "fromFile": None,
                "fromEnvVar": None,
            }
        }
    elif dsn_from == "file":
        job_config.onSuccess["report"]["sentry"] = {
            "dsn": {"value": None, "fromFile": str(p), "fromEnvVar": None}
        }
    elif dsn_from == "envvar":
        job_config.onSuccess["report"]["sentry"] = {
            "dsn": {
                "value": None,
                "fromFile": None,
                "fromEnvVar": "TEST_SENTRY_DSN",
            }
        }
    else:
        raise AssertionError

    job_config.onSuccess["report"]["sentry"]["body"] = (
        cronstable.config.DEFAULT_CONFIG["onFailure"]["report"]["sentry"][
            "body"
        ]
    )

    job_config.onSuccess["report"]["sentry"]["fingerprint"] = ["{{ name }}"]

    if level_in is not None:
        job_config.onSuccess["report"]["sentry"]["level"] = level_in

    job = Mock(
        config=job_config,
        stdout="out",
        stderr="err",
        retcode=0,
        template_vars={
            "fail_reason": "reasons",
            "name": job_config.name,
            "success": success,
            "stdout": "out",
            "stderr": "err",
        },
    )

    transports = []

    class FakeSentryTransport:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs
            self.messages_sent = []
            # sentry-sdk 2.x reads transport.parsed_dsn off the client; the
            # options dict is passed positionally as make_transport(options).
            options = args[0] if args else kwargs.get("options", {})
            dsn = options.get("dsn")
            self.parsed_dsn = Dsn(dsn) if dsn else None

        # sentry-sdk 2.x delivers events as envelopes, not bare events.
        def capture_envelope(self, envelope):
            event = envelope.get_event()
            if event is not None:
                self.messages_sent.append(event)

        def capture_event(self, event_opt):
            self.messages_sent.append(event_opt)

        def record_lost_event(self, *args, **kwargs):
            pass

        def is_healthy(self):
            return True

        def kill(self):
            pass

        def flush(self, *args, **kwargs):
            pass

    def make_transport(*args, **kwargs):
        transport = FakeSentryTransport(*args, **kwargs)
        transports.append(transport)
        return transport

    monkeypatch.setattr("sentry_sdk.client.make_transport", make_transport)

    sentry = cronstable.job.SentryReporter()
    await sentry.report(success, job, job_config.onSuccess["report"])
    for transport in transports:
        assert transport.args[0].get("dsn") == expected_dsn

    messages_sent = [
        msg for transport in transports for msg in transport.messages_sent
    ]

    assert len(messages_sent) == 1
    msg = messages_sent[0]
    msg1 = {
        key: msg[key] for key in {"message", "level", "fingerprint", "extra"}
    }
    msg1["extra"].pop("sys.argv", "")

    assert msg1 == {
        "message": body,
        "level": level_out,
        "fingerprint": fingerprint,
        "extra": extra,
    }


@pytest.mark.parametrize(
    "command, expected_output",
    [
        (
            'echo "foobar" && exit 123',
            'test - echo "foobar" && exit 123 - * * * * * - Error code 123',
        ),
        (
            "\n      - bad-cmd\n      - arg",
            "test - bad-cmd arg - * * * * * - Error code 123",
        ),
    ],
)
async def test_report_shell(command, expected_output):
    stdout, stderr = None, None
    with tempfile.TemporaryDirectory() as tmp:
        out_file_path = os.path.join(tmp, "unit_test_file")
        reporter = yaml_command(cmd_write_env(out_file_path), indent=10)

        conf = cronstable.config.parse_config_string(
            f"""
jobs:
  - name: test
    command: {command}
    schedule: "* * * * *"
    onFailure:
      report:
        shell:
{reporter}
""",
            "",
        )
        job_config = conf.jobs[0]

        job = Mock(
            config=job_config,
            stdout=stdout,
            stderr=stderr,
            template_vars={
                "name": job_config.name,
                "success": False,
                "stdout": stdout,
                "stderr": stderr,
            },
            retcode=123,
            fail_reason="",
            failed=True,
            run_id="run-mock",
            started_at=datetime(2026, 7, 22, 3, 0, 0, tzinfo=UTC),
        )

        shell_reporter = cronstable.job.ShellReporter()

        await shell_reporter.report(False, job, job_config.onFailure["report"])

        assert os.path.isfile(out_file_path)
        with open(out_file_path, "r") as file:
            data = file.read()
        assert data.strip() == expected_output


def _webhook_job_config(url_yaml: str, extra: str = "") -> str:
    return f"""
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    onFailure:
      report:
        webhook:
          url:
{url_yaml}
{extra}
"""


def _webhook_job(job_config, success=False, stdout="out", stderr="err"):
    fail_reason = None if success else "reasons"
    return Mock(
        config=job_config,
        stdout=stdout,
        stderr=stderr,
        template_vars={
            "name": job_config.name,
            "success": success,
            "fail_reason": fail_reason,
            "stdout": stdout,
            "stderr": stderr,
            "exit_code": 0 if success else 123,
            "command": job_config.command,
            "shell": job_config.shell,
            "environment": None,
        },
    )


def _url_value(url: str) -> str:
    """The pre-indented ``value: <url>`` source line for _webhook_setup."""
    return f"            value: {url}"


def _webhook_setup(url_yaml: str, extra: str = "", **job_over):
    """The webhook-test prologue (finding B15): parse _webhook_job_config's
    YAML, take its one job, and build the matching mock run.  Returns
    ``(job_config, job)``; ``job_over`` passes through to _webhook_job
    (e.g. ``success=``)."""
    conf = cronstable.config.parse_config_string(
        _webhook_job_config(url_yaml, extra), ""
    )
    job_config = conf.jobs[0]
    return job_config, _webhook_job(job_config, **job_over)


class _WebhookServer:
    """A local aiohttp server capturing every request the reporter makes."""

    def __init__(self, status: int = 200, headers=None) -> None:
        from aiohttp import web

        self.requests = []
        self.status = status
        self.headers = headers
        app = web.Application()
        app.router.add_route("*", "/hook", self._handler)
        self._app = app
        self._server = None

    async def _handler(self, request):
        from aiohttp import web

        self.requests.append(
            {
                "method": request.method,
                "headers": dict(request.headers),
                "body": await request.text(),
            }
        )
        return web.Response(
            status=self.status, text="a response body", headers=self.headers
        )

    async def __aenter__(self) -> str:
        from aiohttp.test_utils import TestServer

        self._server = TestServer(self._app)
        await self._server.start_server()
        return str(self._server.make_url("/hook"))

    async def __aexit__(self, *exc) -> None:
        await self._server.close()


@pytest.mark.parametrize(
    "success, expected_subject",
    [
        (False, "Cron job 'test' failed"),
        (True, "Cron job 'test' completed"),
    ],
)
async def test_report_webhook(success, expected_subject):
    import json

    server = _WebhookServer()
    async with server as url:
        job_config, job = _webhook_setup(
            _url_value(url),
            extra="          headers:\n            X-Custom: yes-hello",
            success=success,
        )

        reporter = cronstable.job.WebhookReporter()
        await reporter.report(success, job, job_config.onFailure["report"])

    (request,) = server.requests
    assert request["method"] == "POST"
    assert request["headers"]["Content-Type"] == "application/json"
    assert request["headers"]["X-Custom"] == "yes-hello"
    # the default body template must render valid JSON in the {"text": ...}
    # shape Slack-compatible webhooks accept
    payload = json.loads(request["body"])
    assert set(payload.keys()) == {"text"}
    assert payload["text"].startswith(expected_subject)
    assert "out" in payload["text"]
    assert "err" in payload["text"]
    if not success:
        assert "(job failed because reasons)" in payload["text"]


@pytest.mark.parametrize("url_source", ["fromFile", "fromEnvVar"])
async def test_report_webhook_url_sources(url_source, monkeypatch, tmp_path):
    server = _WebhookServer()
    async with server as url:
        if url_source == "fromFile":
            url_file = tmp_path / "hook-url"
            url_file.write_text(url + "\n")
            url_yaml = f"            fromFile: {url_file}"
        else:
            monkeypatch.setenv("TEST_WEBHOOK_URL", url)
            url_yaml = "            fromEnvVar: TEST_WEBHOOK_URL"
        job_config, job = _webhook_setup(url_yaml)

        await cronstable.job.WebhookReporter().report(
            False, job, job_config.onFailure["report"]
        )

    assert len(server.requests) == 1


async def test_report_webhook_bad_url_keeps_the_secret_out_of_the_log(caplog):
    # webhook.url is a secret in this model (config.py documents it as one:
    # a Slack/Discord URL embeds its token) and the schema does not check
    # its shape, so a spelling yarl rejects raises aiohttp's
    # InvalidUrlClientError, whose str() IS the url.  Left to
    # _report_common's catch-all that would be logged twice over, once as
    # the message and once in the traceback, so the reporter catches it
    # here and reports the failure kind alone.
    url = "https://hooks.slack.example:443x/services/T0/B0/s3cr3tTOKEN"
    job_config, job = _webhook_setup(_url_value(url))
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cronstable.job.WebhookReporter().report(
            False, job, job_config.onFailure["report"]
        )
    assert "s3cr3tTOKEN" not in caplog.text
    assert "hooks.slack.example" not in caplog.text
    assert (
        "webhook reporter of job test: request failed"
        " (InvalidUrlClientError); check webhook.url and the network"
    ) in caplog.text


def test_scrub_url_in():
    scrub = cronstable.job._scrub_url_in
    url = "https://hooks.example/services/T0/B0/s3cr3tTOKEN"
    assert scrub("Cannot POST /services/T0/B0/s3cr3tTOKEN", url) == (
        "Cannot POST <redacted>"
    )
    assert scrub("fetching " + url, url) == "fetching <redacted>"
    # an echoing server usually escapes what it echoes
    q_url = "https://hooks.example/hook?a=1&token=s3cr3tTOKEN"
    assert "s3cr3tTOKEN" not in scrub(
        "bad target /hook?a=1&amp;token=s3cr3tTOKEN", q_url
    )
    # a page can also quote one part, or escape what separates the parts
    assert scrub("bad token s3cr3tTOKEN", url) == "bad token <redacted>"
    assert "s3cr3tTOKEN" not in scrub("T0\\/B0\\/s3cr3tTOKEN", url)
    # aiohttp sends the "%2F" of a query as "/"; only long parts are left out
    s_url = "https://hooks.example/hook?sig=s3cr3ts%2Fs1gnatur"
    assert scrub("bad s3cr3ts/s1gnatur", s_url) == "bad s3cr3ts/<redacted>"
    # the token can hold another part of the path
    w_url = "https://hooks.example/webhooks/my-webhooks-s3cr3t"
    assert scrub("no my-webhooks-s3cr3t", w_url) == "no <redacted>"
    # a root-path webhook must not turn every slash into a redaction
    assert scrub("a/b/c not found", "https://hooks.example/") == (
        "a/b/c not found"
    )
    # an ordinary diagnostic body survives intact
    assert scrub("invalid_payload", url) == "invalid_payload"


async def test_report_webhook_error_body_cannot_echo_the_secret_url(caplog):
    # The response body is third-party text and the reporter logs it, so a
    # receiver that quotes the request target back (Express answers an
    # unrouted path with "Cannot POST /<path>") would otherwise write the
    # webhook's own token into the daemon log on every failing report.
    from aiohttp import web as aioweb
    from aiohttp.test_utils import TestServer

    secret_path = "/services/T00000/B00000/s3cr3tTOKEN"
    # The second copy crosses the 1,024 characters that the log shows.
    page = "<pre>Cannot POST {0}</pre>".format(secret_path)
    page = page.ljust(990, ".") + secret_path + "." * 99

    async def echoing(request):
        # The echoed target is the local constant, not request.path.  The
        # two are identical here (the route IS secret_path), and building
        # the body from the request would be a real reflected-XSS shape
        # that CodeQL flags as py/reflective-xss, in a fixture whose only
        # job is to put the secret path into a response body.
        return aioweb.Response(
            status=404,
            text=page,
            content_type="text/html",
        )

    app = aioweb.Application()
    app.router.add_route("*", secret_path, echoing)
    server = TestServer(app)
    await server.start_server()
    try:
        url = str(server.make_url(secret_path))
        job_config, job = _webhook_setup(_url_value(url))
        with caplog.at_level(logging.ERROR, logger="cronstable"):
            await cronstable.job.WebhookReporter().report(
                False, job, job_config.onFailure["report"]
            )
    finally:
        await server.close()
    assert caplog.messages == [
        "webhook reporter of job test: server returned HTTP 404: {!r}".format(
            page.replace(secret_path, "<redacted>")[:1024]
        )
    ]


@pytest.mark.parametrize(
    "encoding, content_type",
    [
        ("latin-1", "text/plain; charset=utf-8"),
        ("utf-16", "text/plain; charset=utf-16"),
        ("latin-1", "text/plain"),
        ("latin-1", "text/plain; charset=no-such"),
        # Python knows these two, but can't decode a page with them.
        ("latin-1", "text/plain; charset=hex"),
        ("latin-1", "text/plain; charset=idna"),
    ],
)
async def test_report_webhook_undecodable_error_body_keeps_the_status(
    encoding, content_type, caplog
):
    # A receiver whose error page does not match its own declared charset
    # (a latin-1 gateway page labelled utf-8) made aiohttp's strict
    # resp.text() raise UnicodeDecodeError.  That is NOT a ClientError,
    # so it lands in the same except arm as a connect failure, and a
    # request that completed with a served 500 would be reported as
    # "request failed ... check webhook.url and the network" with the
    # status dropped.  errors="replace" keeps the diagnostic truthful.
    from aiohttp import web as aioweb
    from aiohttp.test_utils import TestServer

    secret_path = "/services/T00000/B00000/s3cr3tTOKEN"

    async def mislabelled(request):
        return aioweb.Response(
            status=500,
            body="rejected: caf\xe9 at {}".format(request.path).encode(
                encoding
            ),
            headers={"Content-Type": content_type},
        )

    app = aioweb.Application()
    app.router.add_route("*", secret_path, mislabelled)
    server = TestServer(app)
    await server.start_server()
    try:
        url = str(server.make_url(secret_path))
        job_config, job = _webhook_setup(_url_value(url))
        with caplog.at_level(logging.ERROR, logger="cronstable"):
            await cronstable.job.WebhookReporter().report(
                False, job, job_config.onFailure["report"]
            )
    finally:
        await server.close()
    # the undecodable byte degrades to U+FFFD; the token still never
    # reaches the log, because the scrub runs on the decoded text
    cafe = "caf\xe9" if encoding == "utf-16" else "caf\ufffd"
    assert caplog.messages == [
        "webhook reporter of job test: server returned HTTP 500: "
        "'rejected: {} at <redacted>'".format(cafe)
    ]


async def test_report_webhook_unencodable_body_is_not_a_request_failure(
    caplog, monkeypatch
):
    # The request body's encode is deliberately OUTSIDE the reporter's
    # except arm: a template rendering a lone surrogate (a job env var
    # arriving through os.environ's surrogateescape) is a template bug
    # that belongs in _report_common's traceback, not a line telling the
    # operator to check webhook.url and the network for a request that
    # was never attempted.
    url = "https://hooks.example/services/T0/B0/s3cr3tTOKEN"
    job_config, job = _webhook_setup(_url_value(url))

    class _Surrogate:
        def render(self, *args, **kwargs):
            return "output \ud800 here"

    monkeypatch.setattr(
        cronstable.job, "_compiled_template", lambda body: _Surrogate()
    )
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        with pytest.raises(UnicodeEncodeError):
            await cronstable.job.WebhookReporter().report(
                False, job, job_config.onFailure["report"]
            )
    assert "request failed" not in caplog.text
    assert "s3cr3tTOKEN" not in caplog.text


async def test_report_webhook_idna_host_is_contained(caplog):
    # A host yarl accepts but idna rejects at connect time (a doubled dot)
    # raises UnicodeError out of getaddrinfo, which is NOT a ClientError,
    # so without it in the catch tuple it would reach _report_common's
    # catch-all and be logged with a traceback.
    url = "https://hooks..slack.example/services/T0/B0/s3cr3tTOKEN"
    job_config, job = _webhook_setup(_url_value(url))
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cronstable.job.WebhookReporter().report(
            False, job, job_config.onFailure["report"]
        )
    assert "s3cr3tTOKEN" not in caplog.text
    assert "webhook reporter of job test: request failed" in caplog.text
    # no traceback: the catch-all was never reached
    assert "Traceback" not in caplog.text
    assert "site-packages" not in caplog.text


async def test_report_webhook_disabled():
    # with no url source configured (the default), the reporter must return
    # early without opening any HTTP session
    conf = cronstable.config.parse_config_string(
        """
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
""",
        "",
    )
    job_config = conf.jobs[0]
    job = _webhook_job(job_config)

    def no_session(*args, **kwargs):
        raise AssertionError("ClientSession must not be created")

    with patch("aiohttp.ClientSession", no_session):
        await cronstable.job.WebhookReporter().report(
            False, job, job_config.onFailure["report"]
        )


async def test_report_webhook_env_var_not_set(monkeypatch, caplog):
    monkeypatch.delenv("TEST_WEBHOOK_URL", raising=False)
    job_config, job = _webhook_setup(
        "            fromEnvVar: TEST_WEBHOOK_URL"
    )

    def no_session(*args, **kwargs):
        raise AssertionError("ClientSession must not be created")

    with patch("aiohttp.ClientSession", no_session):
        with caplog.at_level(logging.ERROR, logger="cronstable"):
            await cronstable.job.WebhookReporter().report(
                False, job, job_config.onFailure["report"]
            )
    # the skip names the config key; the env var NAME is config-derived and
    # tied to a secret, so it must never be echoed (shared reporter rule).
    assert any("webhook.url" in rec.message for rec in caplog.records)
    assert not any(
        "TEST_WEBHOOK_URL" in rec.getMessage() for rec in caplog.records
    )


async def test_report_webhook_from_file_unreadable_skips_cleanly(
    tmp_path, caplog
):
    # an unreadable fromFile is a clean logged skip through the shared
    # secret resolver, never an OSError traceback out of the reporter
    missing = tmp_path / "nope" / "hook-url"
    job_config, job = _webhook_setup(
        "            fromFile: '{}'".format(missing.as_posix())
    )

    def no_session(*args, **kwargs):
        raise AssertionError("ClientSession must not be created")

    with patch("aiohttp.ClientSession", no_session):
        with caplog.at_level(logging.ERROR, logger="cronstable"):
            await cronstable.job.WebhookReporter().report(
                False, job, job_config.onFailure["report"]
            )
    assert any(
        "webhook.url.fromFile could not be read" in rec.getMessage()
        for rec in caplog.records
    )


async def test_report_webhook_http_error(caplog):
    # a non-2xx response is logged at ERROR (with the response text) but must
    # not raise out of the reporter
    server = _WebhookServer(status=500)
    async with server as url:
        job_config, job = _webhook_setup(_url_value(url))

        with caplog.at_level(logging.ERROR, logger="cronstable"):
            await cronstable.job.WebhookReporter().report(
                False, job, job_config.onFailure["report"]
            )

    assert len(server.requests) == 1
    assert any(
        "HTTP 500" in rec.getMessage()
        and "a response body" in rec.getMessage()
        for rec in caplog.records
    )


@pytest.mark.parametrize("status", [301, 307])
async def test_report_webhook_does_not_follow_a_redirect(status, caplog):
    # A receiver that redirects the daemon picks where the next request
    # goes.  After a 301, that would be a GET without the report.
    target = _WebhookServer()
    async with target as elsewhere:
        async with _WebhookServer(status, {"Location": elsewhere}) as url:
            job_config, job = _webhook_setup(_url_value(url))
            with caplog.at_level(logging.ERROR, logger="cronstable"):
                await cronstable.job.WebhookReporter().report(
                    False, job, job_config.onFailure["report"]
                )
    assert target.requests == []
    assert "HTTP {}: a redirect isn't followed".format(status) in caplog.text


async def test_report_webhook_reads_only_the_start_of_an_error_page(caplog):
    # The receiver picks the size of the page, and a small compressed one
    # can unpack to more than the daemon's memory.  This one never ends, and
    # the read stops near the end of a copy of the webhook's path.
    from aiohttp import web as aioweb
    from aiohttp.test_utils import TestServer

    secret_path = "/" + "s3cr3t&" * 100
    echo = html.escape(secret_path) + "\n"
    over = asyncio.Event()

    async def endless(request):
        response = aioweb.StreamResponse(status=500)
        await response.prepare(request)
        await response.write(b"no\n")
        await asyncio.sleep(0.01)  # so that the page arrives in pieces
        await response.write(b"." * 577 + echo.encode() * 20)
        await over.wait()
        return response

    app = aioweb.Application()
    app.router.add_post(secret_path, endless)
    server = TestServer(app)
    await server.start_server()
    try:
        job_config, job = _webhook_setup(
            _url_value(str(server.make_url(secret_path)))
        )
        with caplog.at_level(logging.ERROR, logger="cronstable"):
            await cronstable.job.WebhookReporter().report(
                False, job, job_config.onFailure["report"]
            )
    finally:
        over.set()
        await server.close()
    # Quoted, so that the text can't start a log line of its own.
    assert "HTTP 500: 'no\\n...." in caplog.text
    assert "s3cr3t" not in caplog.text


async def test_report_webhook_custom_method_and_body():
    server = _WebhookServer()
    async with server as url:
        job_config, job = _webhook_setup(
            _url_value(url),
            extra=(
                "          method: PUT\n"
                "          contentType: text/plain\n"
                '          body: "job {{ name }}: rc={{ exit_code }}"'
            ),
        )

        await cronstable.job.WebhookReporter().report(
            False, job, job_config.onFailure["report"]
        )

    (request,) = server.requests
    assert request["method"] == "PUT"
    assert request["headers"]["Content-Type"] == "text/plain"
    assert request["body"] == "job test: rc=123"


async def test_a_webhook_connection_closes_after_its_report():
    # Through a connection that stays open, the receiver could fill the
    # daemon's memory after the report.
    closed = asyncio.Event()

    async def receive(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        await reader.read()  # until the daemon closes the connection
        closed.set()
        writer.close()

    server = await asyncio.start_server(receive, "127.0.0.1", 0)
    async with server:
        port = server.sockets[0].getsockname()[1]
        url = "http://127.0.0.1:{}/hook".format(port)
        job_config, job = _webhook_setup(_url_value(url))
        await cronstable.job.WebhookReporter().report(
            False, job, job_config.onFailure["report"]
        )
        await asyncio.wait_for(closed.wait(), timeout=5)


#: More than the kernel's buffers hold.
_LARGE = 16 * 1024 * 1024


def _large_report(server, scheme="http"):
    """A webhook report of :data:`_LARGE` bytes to the socket ``server``."""
    url = "{}://127.0.0.1:{}/hook".format(scheme, server.getsockname()[1])
    body = "          body: \"{{{{ 'x' * {} }}}}\"\n".format(_LARGE)
    job_config, job = _webhook_setup(_url_value(url), body)
    return cronstable.job.WebhookReporter().report(
        False, job, job_config.onFailure["report"]
    )


@pytest.mark.filterwarnings("ignore:Sending a large body")
@pytest.mark.parametrize("in_time", [True, False])
async def test_a_receiver_can_read_a_report_for_30_seconds_more(
    monkeypatch, caplog, in_time
):
    # Closing the connection sends the rest of the report first.  A receiver
    # that never reads would keep it, and a file descriptor, forever.
    loop = asyncio.get_running_loop()
    clock = loop.time
    skipped = []
    monkeypatch.setattr(loop, "time", lambda: clock() + sum(skipped))
    with socket.create_server(("127.0.0.1", 0)) as server:
        server.setblocking(False)
        report = asyncio.create_task(_large_report(server))
        receiver, _ = await loop.sock_accept(server)
    with receiver:
        received = len(await loop.sock_recv(receiver, 1))
        skipped.append(60)  # more than the report's timeout
        await report
        if not in_time:
            skipped.append(30)
            await asyncio.sleep(0.01)
        with contextlib.suppress(ConnectionResetError):  # on Windows
            while data := await loop.sock_recv(receiver, 1024 * 1024):
                received += len(data)
    # Windows takes over the whole report at once, whatever its size, so the
    # daemon has closed its side by then.
    assert (received > _LARGE) is (in_time or IS_WINDOWS)
    skipped.append(30)
    await asyncio.sleep(0.01)
    assert not [r for r in caplog.records if r.name == "asyncio"]


@pytest.mark.filterwarnings("ignore:Sending a large body")
@pytest.mark.parametrize(
    "tls, farewell", [(False, "FIN"), (True, "FIN"), (True, "close_notify")]
)
async def test_a_receiver_that_ends_its_side_is_cut_off_too(
    monkeypatch, tmp_path, caplog, tls, farewell
):
    # With TLS, it also ends the limit of the event loop.
    if tls:
        material = _write_tls(tmp_path)
        context = server_ssl_context(material)
        monkeypatch.setattr(
            "aiohttp.connector._SSL_CONTEXT_VERIFIED",
            ssl.create_default_context(cafile=material["ca"]),
        )
    loop = asyncio.get_running_loop()
    clock, connect = loop.time, loop.sock_connect
    skipped, sockets = [], []

    async def sock_connect(sock, address):
        sockets.append(sock)
        await connect(sock, address)

    monkeypatch.setattr(loop, "time", lambda: clock() + sum(skipped))
    monkeypatch.setattr(loop, "sock_connect", sock_connect)

    def receive(server):
        receiver, _ = server.accept()
        if tls:
            receiver = context.wrap_socket(receiver, server_side=True)
        receiver.recv(1)
        receiver.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        if farewell == "FIN":
            receiver.shutdown(socket.SHUT_WR)
        else:
            with contextlib.suppress(ssl.SSLError):  # the report comes instead
                receiver.unwrap()
        return receiver

    with socket.create_server(("127.0.0.1", 0)) as server:
        server.settimeout(30)
        report = asyncio.create_task(
            _large_report(server, "https" if tls else "http")
        )
        receiver = await asyncio.to_thread(receive, server)
    with receiver:
        await report
        (sock,) = sockets
        await asyncio.sleep(0.05)
        assert sock.fileno() != -1 or IS_WINDOWS  # see the test above
        skipped.append(30)
        await _wait_until(lambda: sock.fileno() == -1)
    assert not [r for r in caplog.records if r.name == "asyncio"]


async def test_a_report_connection_has_a_small_receive_buffer(monkeypatch):
    # uvloop goes on reading while the data fills its buffer of 256 KB, so a
    # server that sends without a pause could use up the daemon's memory.
    loop = asyncio.get_running_loop()
    connect = loop.sock_connect
    sizes = []

    async def sock_connect(sock, address):
        sizes.append(sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF))
        await connect(sock, address)

    monkeypatch.setattr(loop, "sock_connect", sock_connect)
    server = _WebhookServer()
    async with server as url:
        job_config, job = _webhook_setup(_url_value(url))
        await cronstable.job.WebhookReporter().report(
            False, job, job_config.onFailure["report"]
        )
    assert len(server.requests) == 1
    (size,) = sizes
    assert size <= 32 * 1024  # Linux doubles the 16 KB


async def test_webhook_reports_share_one_name_lookup(monkeypatch):
    loop = asyncio.get_running_loop()
    lookup = loop.getaddrinfo
    names = []

    async def getaddrinfo(host, *args, **kwargs):
        if host == "hooks.test":
            names.append(host)
            host = "127.0.0.1"
        return await lookup(host, *args, **kwargs)

    monkeypatch.setattr(loop, "getaddrinfo", getaddrinfo)
    # with aiodns installed, the default resolver doesn't ask the loop
    monkeypatch.setattr(
        "aiohttp.connector.DefaultResolver", aiohttp.ThreadedResolver
    )
    server = _WebhookServer()
    async with server as url:
        url = url.replace("127.0.0.1", "hooks.test")
        job_config, job = _webhook_setup(_url_value(url))
        report = cronstable.job.WebhookReporter().report
        config = job_config.onFailure["report"]
        await asyncio.gather(*(report(False, job, config) for _ in range(3)))
    assert len(server.requests) == 3
    assert names == ["hooks.test"]
    assert cronstable.push.report_connector(loop).limit == 0


def test_template_vars_key_sets_stay_in_step():
    # Three classes hand-build the reporting contract: the job run, the SLA
    # breach and the notify event. The key set has to be the same in all
    # three, or a template written for onFailure stops rendering the same way
    # on onLate and on a notify: event, and that drift is invisible at
    # runtime, since jinja renders a missing name as empty rather than
    # raising. STANDARD_TEMPLATE_VARS names the shared keys once and this
    # binds all three to it; the per-context tests below still spell their
    # key sets out in full, which keeps the constant itself honest (dropping
    # a key from the constant AND from every context would otherwise go
    # unnoticed).
    standard = set(cronstable.job.STANDARD_TEMPLATE_VARS)
    conf = cronstable.config.parse_config_string(_SLA_PLAIN_JOB, "")
    job_config = conf.jobs[0]

    job = cronstable.job.RunningJob(job_config, None)
    assert set(job.template_vars) == standard

    breach = _breach_ctx(job_config)
    assert set(breach.template_vars) == standard | {
        "sla_check",
        "threshold_seconds",
        "observed_seconds",
        "last_success_at",
    }

    event = cronstable.job.NotifyEventContext(
        event="dagFailed",
        success=False,
        name="etl",
        subject="DAG etl failed",
        message="task extract failed",
    )
    assert set(event.template_vars) == standard | {
        "event",
        "subject",
        "message",
    }
    # no run, so no limits record in any of the three
    assert job.template_vars["limits"] is None
    assert breach.template_vars["limits"] is None
    assert event.template_vars["limits"] is None
    assert event.limits_record is None


@pytest.mark.parametrize(
    "shell, command, expected_type, expected_args",
    [
        ("", "Civ 6", "shell", _argv("Civ 6")),
        ("", ["echo", "hello"], "exec", _argv("echo", "hello")),
        ("bash", 'echo "hello"', "exec", _argv("bash", "-c", 'echo "hello"')),
    ],
)
async def test_job_run(
    monkeypatch, shell, command, expected_type, expected_args
):
    shell_commands = []
    exec_commands = []

    async def create_subprocess_common(*args, **kwargs):
        stdout = asyncio.StreamReader()
        stderr = asyncio.StreamReader()
        stdout.feed_data(b"out\n")
        stdout.feed_eof()
        stderr.feed_data(b"err\n")
        stderr.feed_eof()
        proc = Mock(stdout=stdout, stderr=stderr)

        async def wait():
            return

        proc.wait = wait
        return proc

    async def create_subprocess_shell(*args, **kwargs):
        shell_commands.append((args, kwargs))
        return await create_subprocess_common(*args, **kwargs)

    async def create_subprocess_exec(*args, **kwargs):
        exec_commands.append((args, kwargs))
        return await create_subprocess_common(*args, **kwargs)

    monkeypatch.setattr(
        "asyncio.create_subprocess_exec", create_subprocess_exec
    )
    monkeypatch.setattr(
        "asyncio.create_subprocess_shell", create_subprocess_shell
    )

    if isinstance(command, list):
        command_snippet = "\n".join(
            ["    command:"] + ["      - " + arg for arg in command]
        )
    else:
        command_snippet = "    command: " + command

    job = _running_job(
        """
jobs:
  - name: test
{command}
    schedule: "* * * * *"
    shell: {shell}
    captureStderr: true
    captureStdout: true
    environment:
      - key: FOO
        value: bar
""".format(command=command_snippet, shell=shell)
    )

    await job.start()
    await job.wait()

    if shell_commands:
        run_type = "shell"
        assert len(shell_commands) == 1
        args, kwargs = shell_commands[0]
    elif exec_commands:
        run_type = "exec"
        assert len(exec_commands) == 1
        args, kwargs = exec_commands[0]
    else:
        raise AssertionError

    assert kwargs["env"]["FOO"] == "bar"
    assert run_type == expected_type
    assert args == expected_args


@pytest.mark.skipif(IS_WINDOWS, reason="POSIX process groups")
@pytest.mark.parametrize(
    "code, own_session, fails_when, left",
    [
        # the next daemon can ask for the process group
        (0, False, "always: false", None),
        (3, False, "nonzeroReturn: false", None),
        (0, True, "always: false", True),
        (3, False, "always: false", False),
        (0, False, "always: true", False),
    ],
)
async def test_command_that_ends_before_its_output(
    monkeypatch, tmp_path, code, own_session, fails_when, left
):
    child = tmp_path / "child"
    script = (
        "import pathlib, subprocess, sys; "
        "p = subprocess.Popen(['sleep', '60'], "
        f"start_new_session={own_session}); "
        f"pathlib.Path({str(child)!r}).write_text(str(p.pid)); "
        f"sys.exit({code})"
    )
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command([PYTHON, "-c", script])
        + '\n    schedule: "* * * * *"\n'
        + f"    failsWhen:\n      {fails_when}\n"
    )
    asked, reported = [], []
    group_exists = cronstable.platform.process_group_exists

    def ask(pid):
        asked.append(pid)
        return group_exists(pid)

    monkeypatch.setattr(cronstable.platform, "process_group_exists", ask)
    job.on_left_process = reported.append
    await job.start()
    try:
        await _wait_until(lambda: asked or reported, tries=6000)
        assert job.left_process is left
        assert reported == ([] if left is None else [job])
    finally:
        os.kill(int(child.read_text()), signal.SIGKILL)
        await job.wait()


@pytest.mark.skipif(IS_WINDOWS, reason="POSIX process groups")
async def test_command_that_ends_before_the_watch():
    job = _running_job(
        "jobs:\n  - name: test\n    command: 'sleep 60 & exit 3'\n"
        "    schedule: '* * * * *'\n"
    )
    reported = []
    await job.start()
    try:
        await _wait_until(lambda: job.proc.returncode is not None, tries=6000)
        job._watch_exit(reported.append)
        await _wait_until(lambda: reported)
    finally:
        os.killpg(job.proc.pid, signal.SIGKILL)
        await job.wait()


@pytest.mark.skipif(IS_WINDOWS, reason="POSIX process groups")
@pytest.mark.parametrize("looks, left", [(3, True), (8, None)])
async def test_process_that_leaves_the_group_later(monkeypatch, looks, left):
    # the daemon looks for it for a minute
    loop = asyncio.get_running_loop()
    call_later = loop.call_later
    monkeypatch.setattr(
        loop,
        "call_later",
        lambda delay, *args, **kw: call_later(min(delay, 0.01), *args, **kw),
    )
    answers = [False] + [True] * (looks - 1)
    monkeypatch.setattr(
        cronstable.platform, "process_group_exists", lambda _: answers.pop()
    )
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(["sh", "-c", "sleep 60 &"])
        + '\n    schedule: "* * * * *"\n'
    )
    reported = []
    job.on_left_process = reported.append
    await job.start()
    try:
        await _wait_until(lambda: reported or len(answers) == 1, tries=3000)
        await asyncio.sleep(0.1)
        assert job.left_process is left
    finally:
        os.killpg(job.proc.pid, signal.SIGKILL)
        await job.wait()


async def test_capture_pipes_do_not_buffer_a_whole_maxlinelength():
    # The pipe's `limit` is asyncio's flow-control watermark, not a line cap:
    # asyncio pauses the child once twice that much output sits unread. It
    # used to be maxLineLength because the reader called readuntil, which
    # enforced the line cap against the stream's own limit; the chunked
    # reader enforces the cap itself, so at the 16 MiB default the watermark
    # was letting a chatty job park up to 32 MiB per stream in the daemon's
    # RSS. It is pinned to the read chunk now, and the cap rides on the
    # readers, which is where it is applied.
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print(out="hi"))
        + """
    schedule: "* * * * *"
    captureStdout: true
    captureStderr: true
    maxLineLength: 4194304
"""
    )
    await job.start()
    try:
        assert job.proc.stdout._limit == cronstable.job._READ_CHUNK
        assert job.proc.stderr._limit == cronstable.job._READ_CHUNK
        assert job._stdout_reader.max_line_length == 4194304
        assert job._stderr_reader.max_line_length == 4194304
    finally:
        await job.wait()
    assert job.stdout == "hi\n"


@pytest.mark.skipif(
    not IS_WINDOWS, reason="the Proactor pipe transport is Windows-only"
)
async def test_finished_run_frees_its_pipe_transports_without_the_collector():
    # A closed Proactor pipe transport and its protocol reference each other,
    # and the transport owns a 64 KiB read buffer. Only a full collection
    # frees that cycle, and an idle daemon rarely runs one, so a drained run
    # has to break it.
    import weakref

    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print(out="out", err="err"))
        + """
    schedule: "* * * * *"
    captureStdout: true
    captureStderr: true
"""
    )
    gc.collect()
    gc.disable()  # only refcounting may free the transports
    try:
        await job.start()
        pipes = [
            weakref.ref(job.proc._transport.get_pipe_transport(fd))
            for fd in (1, 2)
        ]
        await job.wait()
        assert (job.stdout, job.stderr) == ("out\n", "err\n")
        del job
        # let the loop drop its last handles on the closed transports
        for _ in range(5):
            await asyncio.sleep(0)
        assert [ref() for ref in pipes] == [None, None]
    finally:
        gc.enable()


def test_unlink_drained_pipes_leaves_a_pipe_with_connection_lost_pending():
    # A killed run's pipes are closed but their connection_lost has not run
    # yet, and that callback calls the protocol: only a drained pipe may
    # lose it. A stream the run did not capture has no pipe to ask for.
    job = _running_job(_CAPTURE_STDERR_JOB)
    job._stdout_reader = None
    job._stderr_reader = Mock()
    pipe = Mock()
    transport = Mock()
    transport.get_pipe_transport.return_value = pipe

    pipe.get_protocol.return_value = Mock(disconnected=False)
    job._unlink_drained_pipes(transport)
    pipe.set_protocol.assert_not_called()

    pipe.get_protocol.return_value = Mock(disconnected=True)
    job._unlink_drained_pipes(transport)
    pipe.set_protocol.assert_called_once_with(None)
    assert [c.args for c in transport.get_pipe_transport.call_args_list] == [
        (2,),
        (2,),
    ]


async def test_monitor_resources_populates_usage():
    # a monitored job records CPU time + peak RSS on the RunningJob, which the
    # reaper then folds into the run record / metrics.
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_sleep(0.4))
        + """
    monitorResources: true
    schedule: "* * * * *"
"""
    )
    # the monitor takes an immediate first sample when its task first runs
    # (during the wait below), so even this sub-second run is measured once.
    await job.start()
    await job.wait()
    assert job.resource_usage is not None
    assert job.resource_usage.samples >= 1
    assert job.resource_usage.max_rss_bytes > 0
    # exposed to report templates as well
    assert (
        job.template_vars["max_rss_bytes"] == job.resource_usage.max_rss_bytes
    )


async def test_monitor_resources_off_by_default():
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print(out="hi"))
        + '\n    schedule: "* * * * *"\n'
    )
    assert job.config.monitorResources is False
    await job.start()
    await job.wait()
    assert job.resource_usage is None
    assert job.template_vars["cpu_seconds"] is None


async def test_template_vars_carry_run_context(monkeypatch):
    # a report payload should identify the run: host, schedule, start instant,
    # and the durable-ledger run id (all new alongside the run's outcome).
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print(out="hi"))
        + '\n    schedule: "*/5 * * * *"\n',
        run_id="run-xyz",
    )
    # a sentinel host, so the assertion pins WHERE the value comes from
    # (comparing against report_hostname()'s own expression proves nothing).
    monkeypatch.setenv("HOSTNAME", "host-sentinel-1")
    tv = job.template_vars
    # host, schedule and the ledger id are known before the run starts.
    assert tv["host"] == "host-sentinel-1"
    assert tv["schedule"] == "*/5 * * * *"
    assert tv["run_id"] == "run-xyz"
    # nothing has started yet, so there is no start instant.
    assert tv["started_at"] is None

    await job.start()
    await job.wait()
    started = job.template_vars["started_at"]
    assert started is not None
    # surfaced as ISO-8601, matching the run-history field of the same name.
    assert started == job.started_at.isoformat()


async def test_template_vars_schedule_renders_object_form():
    # schedule_unparsed is Union[str, dict]; an object schedule must render to
    # its crontab line here just as it does for the shell reporter's
    # CRONSTABLE_JOB_SCHEDULE, so every report payload agrees.
    job = _running_job(
        "jobs:\n"
        "  - name: objsched\n"
        "    command: echo hi\n"
        "    schedule:\n"
        '      minute: "*/5"\n'
    )
    assert job.template_vars["schedule"] == "*/5 * * * *"


async def test_template_vars_schedule_keeps_the_configured_spelling():
    # a string schedule reaches the report payloads the way the config
    # spells it, and a reboot nickname in another letter case is no
    # exception: the lowercase form is the scheduler's own, not the report's
    job = _running_job(
        "jobs:\n"
        "  - name: boot\n"
        "    command: echo hi\n"
        '    schedule: "@REBOOT"\n'
    )
    assert job.config.schedule == "@reboot"
    assert job.template_vars["schedule"] == "@REBOOT"


async def test_execution_timeout():
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print_sleep_print("hello", 30, "world"))
        + """
    executionTimeout: 0.25
    schedule: "* * * * *"
    captureStderr: false
    captureStdout: true
"""
    )
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    await job.wait()
    assert job.retcode == -100
    assert job.stdout == "hello\n"


def _spawner_yaml(name="test", execution_timeout=0.25, kill_timeout=1):
    return (
        "jobs:\n  - name: {}\n".format(name)
        + yaml_command(cmd_spawn_helper_then_sleep(30))
        + """
    executionTimeout: {}
    killTimeout: {}
    schedule: "* * * * *"
    captureStderr: false
    captureStdout: true
""".format(execution_timeout, kill_timeout)
    )


async def _await_reaped(pid, timeout=10.0):
    """Wait for ``pid`` to disappear; return whether it did."""
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        if cronstable.platform.pid_alive(pid) is not True:
            return True
        await asyncio.sleep(0.05)
    return cronstable.platform.pid_alive(pid) is not True


@pytest.mark.skipif(
    IS_WINDOWS, reason="process groups (and killpg) are POSIX-only"
)
async def test_execution_timeout_kills_the_whole_process_group():
    # A job that leaves a helper behind (`sh -c 'helper & main'`) hits its
    # executionTimeout. Terminating only the process we spawned kills the
    # shell but not the helper, which still holds the job's stdout write-end
    # open -- so the pipe never reaches EOF and wait() never returns: the run
    # is stranded in running_jobs forever, and under concurrencyPolicy: Forbid
    # the job never runs again. Killing the whole process group reaps the
    # helper too, so the pipe closes and the run completes.
    job = _running_job(_spawner_yaml())
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    # before the fix this hangs forever, not for `timeout` seconds.
    await asyncio.wait_for(job.wait(), 20)
    assert job.retcode == -100  # cancelled by executionTimeout
    helper_pid = int(job.stdout.strip())
    # the helper went down WITH the group rather than outliving the job --
    # executionTimeout bounds the run's work, not just its root process.
    assert await _await_reaped(helper_pid), (
        "the helper outlived the group kill"
    )


async def test_killed_job_with_an_escaped_descendant_still_finishes(
    monkeypatch,
):
    # Defense in depth for the same wedge: where the group kill cannot reach a
    # descendant -- it made its own session, or Windows lost the orphan from
    # the process tree -- the job's pipe still never reaches EOF. The drain
    # must be bounded anyway, so the run always leaves running_jobs; the output
    # captured before the kill is kept.
    async def never_reaches_the_group(pid, *, force):
        return False  # simulate a descendant outside the group's reach

    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", never_reaches_the_group
    )
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 1.0)
    job = _running_job(_spawner_yaml())
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    # without the bound this hangs on the surviving helper's pipe forever.
    await asyncio.wait_for(job.wait(), 20)
    assert job.retcode == -100
    helper_pid = int(job.stdout.strip())  # partial output kept, not discarded
    # the helper really did survive (that is what made the drain hang), so
    # this test must not leak it into the rest of the run.
    os.kill(helper_pid, signal.SIGKILL if not IS_WINDOWS else signal.SIGTERM)


async def _never_reaches_the_group(pid, *, force):
    return False  # simulate a descendant outside the group's reach


async def test_cancelled_job_with_an_escaped_descendant_still_finishes(
    monkeypatch, caplog
):
    # The same wedge when cancel() ends a run that wait() is collecting (a
    # user cancel, a Replace, a lost pool lease): the surviving helper holds
    # the pipe open, and the run still finishes within the drain bound with
    # the output captured before the kill.
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", _never_reaches_the_group
    )
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 1.0)
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_spawn_helper_then_sleep(30))
        + """
    killTimeout: 1
    schedule: "* * * * *"
    captureStderr: false
    captureStdout: true
"""
    )
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    helper_pid = int(job.output.lines[0][1])
    try:
        collected = asyncio.ensure_future(job.wait())
        # wait() registers for the exit before the kill
        await asyncio.sleep(0)
        with caplog.at_level(logging.WARNING, logger="cronstable"):
            await asyncio.wait_for(job.cancel(), 20)
            await asyncio.wait_for(collected, 20)
        assert job.stopped
        assert job.stdout == "%d\n" % helper_pid
        assert "did not reach end-of-file" in caplog.text
    finally:
        os.kill(
            helper_pid, signal.SIGKILL if not IS_WINDOWS else signal.SIGTERM
        )


class _HeldPipeProcess:
    """A child whose output pipes a descendant holds open.

    Its exit wait resolves once the pipes close, as on an asyncio whose
    ``Process.wait()`` resolves only once every pipe has closed.  With
    ``wakes_at_exit`` it resolves when the process exits.  With
    ``closing_at_exit`` the transport also reports itself as closing from
    then on, as uvloop's does.  With ``exits`` false the process outlives
    both signals.
    """

    pid = 4321

    def __init__(self, exits=True, wakes_at_exit=False, closing_at_exit=False):
        self.returncode = None
        self.exits = exits
        self.closing_at_exit = closing_at_exit
        self.stdout = asyncio.StreamReader()
        self.stderr = asyncio.StreamReader()
        self._transport = self
        self._exited = asyncio.Event()
        self._pipes_closed = asyncio.Event()
        self._pipe = Mock(is_closing=self._pipes_closed.is_set)
        self._wakes = self._exited if wakes_at_exit else self._pipes_closed

    def exit(self, returncode):
        self.returncode = returncode
        self._exited.set()

    def terminate(self):
        if self.exits:
            self.exit(-15)

    def kill(self):
        pass

    def get_pipe_transport(self, fd):
        return self._pipe

    def is_closing(self):
        return self._pipes_closed.is_set() or (
            self.closing_at_exit and self.returncode is not None
        )

    def close(self):
        self._pipes_closed.set()
        self.stdout.feed_eof()
        self.stderr.feed_eof()

    async def wait(self):
        await self._wakes.wait()
        return self.returncode


def _held_pipe_job(monkeypatch, capture=(), **proc_kw):
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", _never_reaches_the_group
    )
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 0.05)
    monkeypatch.setattr(cronstable.job, "EXIT_POLL_INTERVAL", 0.01)
    job = _fresh_job()
    job.config.killTimeout = 0.01
    job.proc = _HeldPipeProcess(**proc_kw)
    for name in capture:
        reader = cronstable.job.StreamReader(
            "test", name, getattr(job.proc, name), "", 10
        )
        setattr(job, "_%s_reader" % name, reader)
    return job


async def test_cancel_bounds_an_exit_wait_that_needs_the_pipes_closed(
    monkeypatch, caplog
):
    # A descendant that holds a pipe keeps such an exit wait, and wait()
    # behind it, from the bounded drain.  cancel() closes the pipes once
    # the drain bound has passed, and wait() collects the run.
    job = _held_pipe_job(monkeypatch)
    collected = asyncio.ensure_future(job.wait())
    await asyncio.sleep(0)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        # awaited directly: a loop turn before the assertions below could
        # fire the bound's timer
        await job.cancel()
        assert job.stopped and not collected.done()
        assert not job.proc.is_closing()
        await asyncio.wait_for(collected, 10)
    assert job.proc.is_closing()
    assert job.retcode == -15
    assert "did not reach end-of-file" in caplog.text


async def test_exit_wait_bound_waits_for_a_process_that_outlives_the_kill(
    monkeypatch,
):
    # A process that outlives the kill keeps its pipes until it exits.
    job = _held_pipe_job(monkeypatch, exits=False)
    collected = asyncio.ensure_future(job.wait())
    await asyncio.sleep(0)
    await asyncio.wait_for(job.cancel(), 10)
    # four times the bound: timers fire in deadline order, so the bound
    # has passed when this sleep returns
    await asyncio.sleep(0.2)
    assert not job.proc.is_closing() and not collected.done()
    job.proc.returncode = -9
    await asyncio.wait_for(collected, 10)
    assert job.proc.is_closing()
    assert job.retcode == -9


async def test_exit_wait_bound_gives_a_late_exit_a_whole_bound(
    monkeypatch, caplog
):
    # The look that first finds the process gone leaves its pipes open:
    # wait() may be about to collect that exit in the same loop turn.  A
    # forced kill shows as an exit a moment after cancel() returns, so
    # the first look comes early.
    job = _held_pipe_job(monkeypatch, exits=False)
    loop = asyncio.get_running_loop()
    call_later = loop.call_later
    looks = []

    def spy(delay, callback, *args):
        if callback is cronstable.job.RunningJob._bound_exit_wait:
            looks.append((delay, args[1]))
        return call_later(delay, callback, *args)

    monkeypatch.setattr(loop, "call_later", spy)
    # the exit registers a loop turn after the kill, as a real one does
    job.proc.kill = lambda: loop.call_soon(job.proc.exit, -9)
    collected = asyncio.ensure_future(job.wait())
    await asyncio.sleep(0)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await asyncio.wait_for(job.cancel(), 10)
        await asyncio.wait_for(collected, 10)
    assert looks == [(0.01, False), (0.05, True)]
    assert caplog.text.count("did not reach end-of-file") == 1


@pytest.mark.parametrize("closing_at_exit", [False, True])
async def test_cancel_bounds_a_drain_that_began_before_the_kill(
    monkeypatch, caplog, closing_at_exit
):
    # wait() collected the exit before the cancel, so its drain has no
    # bound of its own while a descendant holds the pipe.
    job = _held_pipe_job(
        monkeypatch,
        capture=["stdout"],
        wakes_at_exit=True,
        closing_at_exit=closing_at_exit,
    )
    job.proc.stdout.feed_data(b"kept\n")
    job.proc.exit(0)
    collected = asyncio.ensure_future(job.wait())
    await _wait_until(lambda: job.retcode == 0)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await asyncio.wait_for(job.cancel(), 10)
        await asyncio.wait_for(collected, 10)
    assert job.retcode == 0
    assert job.stdout == "kept\n"
    assert "did not reach end-of-file" in caplog.text


async def test_cancelled_job_that_exited_with_an_escaped_descendant_finishes(
    monkeypatch, caplog
):
    # The same ordering with a real process: the job exits by itself, a
    # surviving helper holds its stdout, wait() collects the exit, and the
    # cancel comes afterwards.
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", _never_reaches_the_group
    )
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 1.0)
    code = (
        "import subprocess, sys; "
        "p = subprocess.Popen([sys.executable, '-c', "
        "'import time; time.sleep(30)']); "
        "sys.stdout.buffer.write(('%d\\n' % p.pid).encode()); "
        "sys.stdout.buffer.flush()"
    )
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command([PYTHON, "-c", code])
        + """
    killTimeout: 1
    schedule: "* * * * *"
    captureStderr: false
    captureStdout: true
"""
    )
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    helper_pid = int(job.output.lines[0][1])
    try:
        await _wait_until(
            lambda: job.proc.returncode is not None, tries=1000
        )
        # an exit wait that begins after the exit resolves at once
        collected = asyncio.ensure_future(job.wait())
        await _wait_until(lambda: job.retcode is not None)
        with caplog.at_level(logging.WARNING, logger="cronstable"):
            await asyncio.wait_for(job.cancel(), 20)
            await asyncio.wait_for(collected, 20)
        assert job.retcode == 0
        assert job.stdout == "%d\n" % helper_pid
        assert "did not reach end-of-file" in caplog.text
    finally:
        os.kill(
            helper_pid, signal.SIGKILL if not IS_WINDOWS else signal.SIGTERM
        )


async def test_run_that_wait_timed_out_keeps_a_drain_bound_per_stream(
    monkeypatch, caplog
):
    # executionTimeout: wait() kills the run and drains each stream under
    # its own bound, so cancel() adds none.
    job = _held_pipe_job(monkeypatch, capture=["stderr", "stdout"])
    job.config.executionTimeout = 0.01
    job.execution_deadline = time.perf_counter()
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await asyncio.wait_for(job.wait(), 10)
    assert job.retcode == -100
    assert "stderr did not reach end-of-file" in caplog.text
    assert "stdout did not reach end-of-file" in caplog.text
    assert "output did not reach end-of-file" not in caplog.text


async def test_execution_timeout_bounds_a_drain_that_a_descendant_holds(
    monkeypatch, caplog
):
    # The job's own process has exited and a descendant holds its stdout.
    # The deadline ends the run as it ends one whose process is running:
    # the timeout line, both group signals, and exit code -100.
    job = _held_pipe_job(monkeypatch, capture=["stdout"], wakes_at_exit=True)
    sent = []

    async def kill_process_group(pid, *, force):
        sent.append(force)
        return False

    monkeypatch.setattr(cronstable.platform, "pid_reused", lambda pid: False)
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", kill_process_group
    )
    job.proc.stdout.feed_data(b"kept\n")
    job.proc.exit(0)
    job.config.executionTimeout = 0.05
    job.execution_deadline = time.perf_counter() + 0.05
    with caplog.at_level(logging.INFO, logger="cronstable"):
        await asyncio.wait_for(job.wait(), 10)
    assert job.retcode == -100
    assert job.stdout == "kept\n"
    assert sent == [False, True]
    assert "Job test exceeded its executionTimeout" in caplog.text
    assert "stdout did not reach end-of-file" in caplog.text
    assert "output did not reach end-of-file" not in caplog.text


async def test_execution_timeout_leaves_a_drain_that_ends_in_time(
    monkeypatch, caplog
):
    # The output closes inside the deadline, so the run keeps its own exit
    # code and nothing is signaled.
    job = _held_pipe_job(monkeypatch, capture=["stdout"], wakes_at_exit=True)
    job.proc.stdout.feed_data(b"kept\n")
    job.proc.exit(0)
    job.config.executionTimeout = 30
    job.execution_deadline = time.perf_counter() + 30
    asyncio.get_running_loop().call_later(0.05, job.proc.close)
    with caplog.at_level(logging.INFO, logger="cronstable"):
        await asyncio.wait_for(job.wait(), 10)
    assert job.retcode == 0
    assert job.stdout == "kept\n"
    assert job._terminated is False
    assert "executionTimeout" not in caplog.text


async def test_execution_timeout_spares_output_that_closed_by_the_deadline(
    monkeypatch, caplog
):
    # At the deadline the pipe has closed and its reader has yet to see
    # the end-of-file.  Nothing holds the output, so the run keeps its
    # exit code.
    job = _held_pipe_job(monkeypatch, capture=["stdout"], wakes_at_exit=True)
    job.proc.stdout.feed_data(b"kept\n")
    job.proc.exit(0)
    job.proc._pipes_closed.set()
    job.config.executionTimeout = 0.05
    job.execution_deadline = time.perf_counter() + 0.05
    asyncio.get_running_loop().call_later(0.2, job.proc.stdout.feed_eof)
    with caplog.at_level(logging.INFO, logger="cronstable"):
        await asyncio.wait_for(job.wait(), 10)
    assert job.retcode == 0
    assert job.stdout == "kept\n"
    assert job._terminated is False
    assert "executionTimeout" not in caplog.text


def _exits_with_a_helper_yaml(execution_timeout=30):
    return (
        "jobs:\n  - name: test\n"
        + yaml_command(_cmd_leave_helper())
        + """
    executionTimeout: {}
    killTimeout: 1
    schedule: "* * * * *"
    captureStderr: false
    captureStdout: true
""".format(execution_timeout)
    )


async def test_execution_timeout_ends_a_run_whose_helper_holds_its_output(
    monkeypatch, caplog
):
    # The same with real processes: the job exits by itself inside the
    # deadline, and a helper that the group kill cannot reach holds its
    # stdout.  An exit wait that begins after the exit resolves at once
    # on every asyncio, so the deadline passes during the drain.
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", _never_reaches_the_group
    )
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 0.5)
    job = _running_job(_exits_with_a_helper_yaml())
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    helper_pid = int(job.output.lines[0][1])
    try:
        await _wait_until(
            lambda: job.proc.returncode is not None, tries=1000
        )
        job.execution_deadline = time.perf_counter() + 0.25
        with caplog.at_level(logging.INFO, logger="cronstable"):
            await asyncio.wait_for(job.wait(), 20)
        assert job.retcode == -100
        assert job.stopped
        assert job.stdout == "%d\n" % helper_pid
        assert "Job test exceeded its executionTimeout" in caplog.text
        assert "stdout did not reach end-of-file" in caplog.text
    finally:
        _kill_helper(helper_pid)


@pytest.mark.skipif(
    IS_WINDOWS, reason="process groups (and killpg) are POSIX-only"
)
async def test_execution_timeout_kills_the_group_of_a_leader_that_has_exited():
    # The helper shares the leader's group, so the group signal that the
    # deadline sends ends it and the output closes.
    job = _running_job(_exits_with_a_helper_yaml())
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    helper_pid = int(job.output.lines[0][1])
    try:
        await _wait_until(
            lambda: job.proc.returncode is not None, tries=1000
        )
        job.execution_deadline = time.perf_counter() + 0.25
        await asyncio.wait_for(job.wait(), 20)
        assert job.retcode == -100
        assert job.stdout == "%d\n" % helper_pid
        assert await _await_reaped(helper_pid), (
            "the helper outlived the group kill"
        )
    finally:
        _kill_helper(helper_pid)


async def test_cancel_reads_an_exit_that_the_exit_wait_withholds(
    monkeypatch, caplog
):
    # A descendant that holds a pipe keeps the exit wait unresolved after
    # the process has exited.  cancel() returns when the process exits.
    job = _held_pipe_job(monkeypatch, exits=False)
    job.config.killTimeout = 30
    asyncio.get_running_loop().call_later(0.05, job.proc.exit, -15)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await asyncio.wait_for(job.cancel(), 10)
    assert job.proc.returncode == -15
    assert "did not gracefully terminate" not in caplog.text


async def test_cancel_with_no_kill_timeout_lets_an_exit_register(
    monkeypatch,
):
    # kill() on a process whose exit the loop has yet to see collects the
    # exit status, so killTimeout 0 still yields to the loop once.
    job = _held_pipe_job(monkeypatch, exits=False)
    job.config.killTimeout = 0
    loop = asyncio.get_running_loop()
    # the exit registers a loop turn after the signal, as a real one does
    job.proc.terminate = lambda: loop.call_soon(job.proc.exit, -15)
    job.proc.kill = Mock()
    await asyncio.wait_for(job.cancel(), 10)
    assert job.proc.returncode == -15
    job.proc.kill.assert_not_called()


async def test_cancel_waits_out_kill_timeout_for_a_running_process(
    monkeypatch, caplog
):
    # A process that outlives the graceful signal gets the whole
    # killTimeout before the forced kill.
    job = _held_pipe_job(monkeypatch, exits=False)
    job.config.killTimeout = 0.3
    loop = asyncio.get_running_loop()
    deadline = loop.time() + job.config.killTimeout
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await asyncio.wait_for(job.cancel(), 10)
    assert loop.time() >= deadline
    assert "did not gracefully terminate after 0.3 seconds" in caplog.text


def _held_pipe_checks(monkeypatch, returncode=None, **proc_kw):
    """Give every verification check a :class:`_HeldPipeProcess`.

    Each of its streams holds one line.  With ``returncode`` the check
    has exited by the time it starts.
    """

    async def start(check):
        check.proc = _HeldPipeProcess(**proc_kw)
        if returncode is not None:
            check.proc.exit(returncode)
        for name in ("stderr", "stdout"):
            stream = getattr(check.proc, name)
            stream.feed_data(b"kept\n")
            reader = cronstable.job.StreamReader(
                "test", "verify." + name, stream, "", 10
            )
            setattr(check, "_%s_reader" % name, reader)

    monkeypatch.setattr(cronstable.job.RunningJob, "start", start)


async def test_verification_timeout_in_the_checks_drain_fails_the_run(
    monkeypatch, caplog
):
    # The check has exited and a descendant holds its output, so
    # verify.timeout expires while the check drains.  Each stream then
    # has the drain bound, as it has when the check is still running.
    job = _held_pipe_job(monkeypatch)
    _held_pipe_checks(monkeypatch, returncode=0, wakes_at_exit=True)
    job.config.verify = {"command": "true", "timeout": 0.05}
    verified = asyncio.ensure_future(job._verify_result())
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await asyncio.wait({verified}, timeout=10)
    assert verified.done() and not verified.cancelled()
    assert job.verification["exit_code"] == -100
    assert job.verification["stderr"] == "kept\n"
    assert job.verification["stdout"] == "kept\n"
    assert "verify.stderr did not reach end-of-file" in caplog.text
    assert "verify.stdout did not reach end-of-file" in caplog.text


async def test_cancelled_wait_closes_the_pipes_of_a_draining_check(
    monkeypatch,
):
    # The caller's own cancellation still ends wait(), after the check's
    # readers and pipes are closed.
    job = _held_pipe_job(monkeypatch)
    _held_pipe_checks(monkeypatch, returncode=0, wakes_at_exit=True)
    job.config.verify = {"command": "true", "timeout": 30}
    verified = asyncio.ensure_future(job._verify_result())
    # the check's exit is collected, so its drain has begun
    await _wait_until(
        lambda: job._verifier is not None and job._verifier.retcode == 0
    )
    check = job._verifier
    verified.cancel()
    await asyncio.wait({verified}, timeout=10)
    assert verified.cancelled()
    assert job.verification == {
        "outcome": "failure",
        "fail_reason": "verification interrupted",
    }
    assert check.proc.is_closing()
    assert check._stderr_reader._reader.done()
    assert check._stdout_reader._reader.done()


async def test_cancelled_wait_closes_the_pipes_of_a_timed_out_check(
    monkeypatch,
):
    # verify.timeout has expired and the killed check is draining when
    # the caller's cancellation arrives.
    job = _held_pipe_job(monkeypatch)
    _held_pipe_checks(monkeypatch, returncode=0, wakes_at_exit=True)
    # that drain lasts until the cancellation is in
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 30)
    job.config.verify = {"command": "true", "timeout": 0.05}
    verified = asyncio.ensure_future(job._verify_result())
    await _wait_until(
        lambda: job._verifier is not None and job._verifier.stopped
    )
    check = job._verifier
    verified.cancel()
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 0.05)
    await asyncio.wait({verified}, timeout=10)
    assert verified.cancelled()
    assert job.verification == {
        "outcome": "failure",
        "fail_reason": "verification interrupted",
    }
    assert check.proc.is_closing()
    assert check._stderr_reader._reader.done()
    assert check._stdout_reader._reader.done()


def _cmd_leave_helper(popen_kwargs=""):
    """argv that starts a helper, writes the helper's pid, and exits.

    The helper inherits the output pipes and outlives the command.
    """
    code = (
        "import subprocess, sys; "
        "p = subprocess.Popen([sys.executable, '-c', "
        "'import time; time.sleep(30)']{}); "
        "sys.stdout.buffer.write(('%d\\n' % p.pid).encode()); "
        "sys.stdout.buffer.flush()"
    ).format(popen_kwargs)
    return [PYTHON, "-c", code]


def _kill_helper(pid):
    try:
        os.kill(pid, signal.SIGKILL if not IS_WINDOWS else signal.SIGTERM)
    except OSError:
        pass


async def test_verification_timeout_with_the_checks_output_held_open(
    monkeypatch,
):
    # The same with real processes: the check exits, and a helper that it
    # started holds its output past verify.timeout.
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", _never_reaches_the_group
    )
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 0.25)
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command([PYTHON, "-c", "pass"])
        + "\n    verify:\n"
        + yaml_command(_cmd_leave_helper(), indent=6)
        + "\n      timeout: 2\n"
        + '    schedule: "* * * * *"\n'
    )

    async def check_has_exited():
        # An exit wait that begins after the exit resolves at once on
        # every asyncio, so the check goes on to drain its output.
        await _wait_until(
            lambda: job._verifier.proc.returncode is not None, tries=1000
        )

    job.on_verifying = check_has_exited
    await job.start()
    # a task of its own, as the reaper waits
    collected = asyncio.ensure_future(job.wait())
    try:
        await asyncio.wait({collected}, timeout=30)
        assert collected.done() and not collected.cancelled()
        assert job.stopped
        assert job.retcode == 0
        assert job.verification["exit_code"] == -100
        assert job.fail_reason == (
            "verification failed: command exited with code -100"
        )
        published = [
            line for name, line in job.output.lines if name == "verify.stdout"
        ]
        assert job.verification["stdout"] == "".join(published)
    finally:
        for name, line in job.output.lines:
            if name == "verify.stdout":
                _kill_helper(int(line))


async def test_cancel_during_verification_ends_the_run(monkeypatch):
    # cancel() has terminated the check, so the run has ended.  A
    # descendant holds the check's output, and wait() collects the check
    # and sends the stop metrics once the drain bound has passed.
    job = _held_pipe_job(monkeypatch)
    job.proc.exit(0)
    job.proc.close()
    _held_pipe_checks(monkeypatch)
    job.config.verify = {"command": "true", "timeout": 30}
    stops = []

    async def job_stopped(after):
        stops.append(job.failed)

    job.statsd_writer = Mock(job_stopped=job_stopped)
    collected = asyncio.ensure_future(job.wait())
    await _wait_until(
        lambda: job._verifier is not None and job._verifier.proc is not None
    )
    await job.cancel()
    assert job.stopped and job.ended
    ended_at = job.ended_at
    assert ended_at is not None
    assert not collected.done() and stops == []
    await asyncio.wait_for(collected, 10)
    assert job.verification["exit_code"] == -15
    assert stops == [True]
    assert job.ended_at is ended_at
    # a repeated cancel sends no second set of stop metrics
    await job.cancel()
    await cronstable.statsd.close_endpoints()
    assert stops == [True]
    assert job.ended_at is ended_at


async def test_cancel_before_the_check_spawns_ends_the_run_at_its_kill(
    monkeypatch,
):
    # The check has no process yet, so the cancel has nothing to signal.
    # The run ends once the check, spawned, is killed.
    job = _held_pipe_job(monkeypatch)
    job.proc.exit(0)
    job.proc.close()
    _held_pipe_checks(monkeypatch)
    # the check's output stays held until the test lets go of it
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 30)
    start = cronstable.job.RunningJob.start
    spawning = asyncio.Event()
    seen = []

    async def held_start(check):
        await spawning.wait()
        await start(check)

    async def on_verifying():
        seen.append((job._verifier.proc is not None, job.ended))

    monkeypatch.setattr(cronstable.job.RunningJob, "start", held_start)
    job.on_verifying = on_verifying
    job.config.verify = {"command": "true", "timeout": 30}
    collected = asyncio.ensure_future(job.wait())
    await _wait_until(lambda: job._verifier is not None)
    check = job._verifier
    await job.cancel()
    assert check.proc is None
    assert not job.stopped and not job.ended and job.ended_at is None
    spawning.set()
    await _wait_until(lambda: job.ended)
    assert seen == [(True, False)]
    assert check.stopped and job.ended_at is not None
    assert not collected.done()
    check.proc.close()
    await asyncio.wait_for(collected, 10)
    assert job.verification["exit_code"] == -15


@pytest.mark.parametrize("expires_in", ["on_verifying", "the_kill"])
async def test_cancel_before_the_check_spawns_ends_the_run_at_a_timeout_kill(
    monkeypatch, expires_in
):
    # verify.timeout expires before verify() has killed the check: in
    # on_verifying, or in a kill that the check outlives.  The run ends
    # once the timeout has killed the check.
    job = _held_pipe_job(monkeypatch)
    job.proc.exit(0)
    job.proc.close()
    _held_pipe_checks(monkeypatch, exits=expires_in == "on_verifying")
    # the check's output stays held until the test lets go of it
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 30)
    start = cronstable.job.RunningJob.start
    checks = []

    async def start_after_cancel(check):
        # the cancel arrives while the check has no process
        await job.cancel()
        checks.append((check, job.ended))
        await start(check)

    monkeypatch.setattr(
        cronstable.job.RunningJob, "start", start_after_cancel
    )
    if expires_in == "on_verifying":
        job.on_verifying = asyncio.Event().wait
    else:
        # longer than verify.timeout
        job.config.killTimeout = 0.2
    job.config.verify = {"command": "true", "timeout": 0.05}
    collected = asyncio.ensure_future(job.wait())
    # a poll shorter than the loop clock's tick (15.6 ms on Windows up
    # to Python 3.12) does not sleep beside the kill's 10 ms poll
    await _wait_until(
        lambda: checks and checks[0][0].stopped, interval=0.05
    )
    check, ended_at_cancel = checks[0]
    ended = (job.ended, job.ended_at is not None, collected.done())
    # let go of the check's output, so that wait() returns
    check.proc.close()
    await asyncio.wait_for(collected, 10)
    assert not ended_at_cancel
    assert ended == (True, True, False)
    assert job.verification["exit_code"] == -100


@pytest.mark.parametrize(
    "answer, signals",
    [
        (None, []),
        (PermissionError, []),
        (ProcessLookupError, [False, True]),
    ],
    ids=["a-process", "another-users-process", "no-process"],
)
async def test_cancel_spares_the_group_of_a_reused_pid(
    monkeypatch, answer, signals
):
    # The leader is reaped.  A process that answers to its pid is then an
    # unrelated one, and the group that it leads is left alone.
    job = _held_pipe_job(monkeypatch)
    job.proc.exit(0)
    probes = []
    sent = []

    def kill(pid, sig):
        probes.append((pid, sig))
        if answer is not None:
            raise answer()

    async def kill_process_group(pid, *, force):
        sent.append(force)
        return False

    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", False)
    monkeypatch.setattr(cronstable.platform.os, "kill", kill)
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", kill_process_group
    )
    await asyncio.wait_for(job.cancel(), 10)
    assert sent == signals
    assert probes == [(4321, 0), (4321, 0)]


async def test_cancel_signals_a_running_leaders_group_unprobed(monkeypatch):
    # A leader that is still running answers to its own pid, so the probe
    # is for a reaped leader only.
    job = _held_pipe_job(monkeypatch, exits=False)
    sent = []

    async def kill_process_group(pid, *, force):
        sent.append(force)
        return True

    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", False)
    monkeypatch.setattr(
        cronstable.platform.os, "kill", Mock(side_effect=AssertionError)
    )
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", kill_process_group
    )
    await asyncio.wait_for(job.cancel(), 10)
    assert sent == [False, True]


def test_pid_reused_is_never_probed_on_windows(monkeypatch):
    # os.kill(pid, 0) sends CTRL_C_EVENT there.
    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", True)
    monkeypatch.setattr(
        cronstable.platform.os, "kill", Mock(side_effect=AssertionError)
    )
    assert cronstable.platform.pid_reused(4321) is False


def _leaves_helper_yaml(popen_kwargs=""):
    return (
        "jobs:\n  - name: test\n"
        + yaml_command(_cmd_leave_helper(popen_kwargs))
        + """
    killTimeout: 1
    schedule: "* * * * *"
    captureStderr: false
    captureStdout: true
"""
    )


@pytest.mark.skipif(
    IS_WINDOWS, reason="process groups (and killpg) are POSIX-only"
)
async def test_cancel_reaches_the_group_of_a_leader_that_has_exited():
    # The leader is reaped and a helper in its group holds the output.
    # The group keeps the leader's pid out of use, so no process answers
    # to it and the group is signaled.
    job = _running_job(_leaves_helper_yaml())
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    helper_pid = int(job.output.lines[0][1])
    try:
        await _wait_until(
            lambda: job.proc.returncode is not None, tries=1000
        )
        await asyncio.wait_for(job.cancel(), 20)
        assert await _await_reaped(helper_pid), (
            "the helper outlived the group kill"
        )
        await asyncio.wait_for(job.wait(), 20)
        assert job.stdout == "%d\n" % helper_pid
    finally:
        _kill_helper(helper_pid)


@pytest.mark.skipif(
    IS_WINDOWS, reason="process groups (and killpg) are POSIX-only"
)
async def test_cancel_spares_a_process_that_took_a_reaped_leaders_pid(
    monkeypatch,
):
    # The helper left the leader's session and holds the output, so the
    # leader's pid is free.  A stranger that leads a group of its own
    # stands in for the process that the kernel gave the pid to.
    job = _running_job(_leaves_helper_yaml(", start_new_session=True"))
    await job.start()
    await _wait_until(lambda: bool(job.output.lines))
    helper_pid = int(job.output.lines[0][1])
    stranger = await asyncio.create_subprocess_exec(
        PYTHON, "-c", "import time; time.sleep(30)", start_new_session=True
    )
    sent = []
    killpg = os.killpg

    def recording(pgid, sig):
        sent.append((pgid, sig))
        killpg(pgid, sig)

    try:
        await _wait_until(
            lambda: job.proc.returncode is not None, tries=1000
        )
        monkeypatch.setattr(job.proc, "pid", stranger.pid)
        monkeypatch.setattr(os, "killpg", recording)
        await asyncio.wait_for(job.cancel(), 20)
        assert sent == []
        assert stranger.returncode is None
    finally:
        _kill_helper(helper_pid)
        if stranger.returncode is None:
            stranger.kill()
        await stranger.wait()
        await asyncio.wait_for(job.wait(), 20)


async def test_untouched_job_drain_is_not_bounded(monkeypatch):
    # The bound is only for a run we killed: a job left to exit on its own owns
    # its lifetime, and its output is not ours to cut short. Assert the gate,
    # not the timeout -- an unbounded join is the absence of a deadline.
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print(out="hi"))
        + '\n    schedule: "* * * * *"\n'
    )
    joined = []
    real_join = cronstable.job.StreamReader.join

    async def spy(self, timeout=None):
        joined.append(timeout)
        return await real_join(self, timeout)

    monkeypatch.setattr(cronstable.job.StreamReader, "join", spy)
    await job.start()
    await job.wait()
    assert job._terminated is False
    assert joined and all(t is None for t in joined)


async def test_error1():
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print_sleep_print("ready", 5, "done"))
        + '\n    schedule: "* * * * *"\n    captureStdout: true\n'
    )

    await job.start()
    try:
        await _wait_until(lambda: bool(job.output.lines))
        with pytest.raises(RuntimeError):
            await job.start()
    finally:
        await job.cancel()
        await job.wait()


async def test_error2():
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_sleep(5))
        + '\n    schedule: "* * * * *"\n'
    )

    with pytest.raises(RuntimeError):
        await job.wait()


async def test_error3():
    # cancel() with no process is a NO-OP, not a RuntimeError: callers cancel
    # whatever running_jobs holds (a failed spawn registers with proc=None),
    # and several of those paths run outside run()'s try/except -- a raise
    # here used to take the whole scheduler down (see
    # test_cancel_with_no_process_is_noop for the spawn-failed variant).
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_sleep(5))
        + '\n    schedule: "* * * * *"\n'
    )

    await job.cancel()  # never started: must not raise
    assert job.proc is None


def _statsd_job(port=9999, command=None, extra=""):
    """A RunningJob whose config carries the statsd block these tests
    repeated verbatim (finding B15).  ``extra`` is appended pre-indented
    (whole job fields) between the schedule line and the statsd block."""
    return _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print() if command is None else command)
        + """
    schedule: "* * * * *"
{extra}    statsd:
      host: 127.0.0.1
      port: {port}
      prefix: the.prefix
""".format(port=port, extra=extra)
    )


@pytest.mark.parametrize(
    "command", [cmd_print(out="hello"), cmd_print(code=1)]
)
async def test_statsd(command):
    loop = asyncio.get_event_loop()
    received = []

    async def run():
        class UDPServerProtocol:
            def connection_made(self, transport):
                self.transport = transport

            def datagram_received(self, data, addr):
                print("Statsd UDP packet received:", data)
                message = data.decode()
                received.extend(m for m in message.split("\n") if m)

            def connection_lost(*_):
                pass

        listen = loop.create_datagram_endpoint(
            UDPServerProtocol, local_addr=("127.0.0.1", 0)
        )
        transport, protocol = await listen

        host, port = transport.get_extra_info("sockname")
        print("Listening UDP on %s:%s" % (host, port))

        job = _statsd_job(port=port, command=command)

        await job.start()
        await job.wait()
        await asyncio.sleep(0.05)
        transport.close()
        await asyncio.sleep(0.05)
        return job

    job = await run()

    assert received
    assert len(received) == 4
    assert "the.prefix.start" in received[0]
    assert any("the.prefix.stop" in r for r in received[1:])
    success = 0 if job.failed else 1
    assert any("the.prefix.success:%i" % success in r for r in received[1:])
    assert any("the.prefix.duration" in r for r in received[1:])


async def test_statsd_resource_metrics():
    # with monitorResources on, job_stopped also ships cpu + max_rss gauges.
    loop = asyncio.get_event_loop()
    received = []

    class UDPServerProtocol:
        def connection_made(self, transport):
            self.transport = transport

        def datagram_received(self, data, addr):
            received.extend(m for m in data.decode().split("\n") if m)

        def connection_lost(*_):
            pass

    transport, _ = await loop.create_datagram_endpoint(
        UDPServerProtocol, local_addr=("127.0.0.1", 0)
    )
    _host, port = transport.get_extra_info("sockname")
    job = _statsd_job(
        port=port,
        # long enough for the first sample on a loaded runner
        command=cmd_sleep(2),
        extra="    monitorResources: true\n",
    )
    await job.start()
    await job.wait()
    await asyncio.sleep(0.05)
    transport.close()
    await asyncio.sleep(0.05)

    assert job.resource_usage is not None
    assert any("the.prefix.cpu:" in r for r in received)
    assert any("the.prefix.max_rss:" in r for r in received)


async def test_start_failure_reported_not_raised():
    # A command that cannot be launched (e.g. it does not exist) must be
    # treated as a normal job failure with exit code 127, not raise
    # RuntimeError (which the reaper logs as "please report this as a bug").
    job = _running_job(
        """
jobs:
  - name: test
    command:
      - /this/command/definitely/does/not/exist
    schedule: "* * * * *"
"""
    )

    await job.start()
    assert job.proc is None
    assert job.start_failed

    # must not raise; routed through normal failure handling instead
    await job.wait()
    assert job.retcode == 127
    assert job.failed


async def test_start_failure_bare_oserror_reported_not_raised(monkeypatch):
    # REBOOT-LAUNCH-OSERROR: a bare OSError from create_subprocess_exec (fd /
    # process exhaustion -- EMFILE/ENFILE/ENOMEM/EAGAIN -- or EPERM/EACCES) is
    # NOT a SubprocessError and NOT FileNotFoundError, so before the catch was
    # broadened it propagated out of the unguarded spawn_jobs /
    # _process_pending_reboots path and killed the whole scheduler. It must now
    # be treated as a normal start failure (start_failed set), not raised.
    async def boom(*args, **kwargs):
        raise OSError(24, "Too many open files")

    monkeypatch.setattr("asyncio.create_subprocess_exec", boom)
    job = _running_job(
        """
jobs:
  - name: test
    command:
      - /bin/true
    schedule: "* * * * *"
"""
    )

    await job.start()  # must NOT raise
    assert job.proc is None
    assert job.start_failed

    await job.wait()
    assert job.retcode == 127
    assert job.failed


async def test_start_failure_log_does_not_leak_the_child_environment(
    monkeypatch, caplog
):
    # The spawn kwargs carry a full os.environ copy plus the CRONSTABLE_*
    # loopback credentials, and the spawn-failure handler formats kwargs into
    # an ERROR record. Logging it verbatim published every environment secret
    # the daemon holds to journald/syslog and anything shipping from them.
    monkeypatch.setenv("SPAWN_LEAK_CANARY", "canary-from-os-environ")

    async def boom(*args, **kwargs):
        raise OSError(24, "Too many open files")

    monkeypatch.setattr("asyncio.create_subprocess_exec", boom)
    job = _running_job(
        """
jobs:
  - name: test
    command:
      - /bin/true
    schedule: "* * * * *"
    environment:
      - key: JOB_VAR
        value: job-value
"""
    )
    job.extra_env = {"CRONSTABLE_STATE_TOKEN": "tok-canary-deadbeef"}

    with caplog.at_level(logging.DEBUG, logger="cronstable"):
        await job.start()
    assert job.start_failed

    blob = caplog.text
    assert "canary-from-os-environ" not in blob
    assert "tok-canary-deadbeef" not in blob
    assert "job-value" not in blob
    # the diagnostic itself survives: the failure, the job, and the fact that
    # a custom environment was in play
    assert "Error launching subprocess of job test" in blob
    assert "vars, values omitted" in blob


def test_loggable_spawn_kwargs_passes_through_without_env():
    # no env in kwargs (the common case: a job with no `environment:` and no
    # control-channel injection) is returned untouched, same object.
    kwargs = {"limit": 4096}
    assert cronstable.job.loggable_spawn_kwargs(kwargs) is kwargs


def test_loggable_spawn_kwargs_leaves_other_keys_alone():
    kwargs = {"env": {"A": "secret-a", "B": "secret-b"}, "limit": 4096}
    out = cronstable.job.loggable_spawn_kwargs(kwargs)
    assert out["limit"] == 4096
    assert out["env"] == "<2 vars, values omitted>"
    # the caller's dict is not mutated: it is still the real env handed to the
    # subprocess
    assert kwargs["env"] == {"A": "secret-a", "B": "secret-b"}


async def test_statsd_failure_does_not_crash(monkeypatch):
    # statsd is best-effort: a send error (e.g. an unresolvable host) must be
    # swallowed and not propagate out of start()/wait() to crash the scheduler.
    async def boom(*args, **kwargs):
        raise OSError("statsd unreachable")

    monkeypatch.setattr(cronstable.statsd, "send_to_statsd", boom)

    job = _statsd_job()

    await job.start()
    await job.wait()
    assert job.retcode == 0


async def test_stalled_statsd_does_not_block_job_launch(monkeypatch):
    # Launches run under the daemon-wide 16-permit spawn gate; a statsd
    # host stalled in endpoint resolution (dead DNS, black-holed route)
    # used to hold a permit for the whole stall because start() awaited
    # the job_started send inline, so a dead statsd host drained a due-job
    # backlog 16 launches at a time and wedged DAG-task launches with no
    # statsd config of their own.  start() must return with the send still
    # pending.
    release = asyncio.Event()
    sends = []

    async def stalled(*args, **kwargs):
        sends.append(1)
        await release.wait()

    monkeypatch.setattr(cronstable.statsd, "send_to_statsd", stalled)

    job = _statsd_job()
    # generous bound for loaded runners; the pre-fix behavior hangs forever
    await asyncio.wait_for(job.start(), 30.0)
    release.set()
    await job.wait()
    assert job.retcode == 0
    assert sends  # the telemetry did go out once the host recovered


async def test_finished_telemetry_task_exception_is_retrieved(
    monkeypatch, caplog
):
    # The statsd endpoint machinery can raise more than OSError, for example
    # RuntimeError (a closing transport). Nothing awaits the spawned
    # job_started task for its outcome, so the task has to log the failure;
    # otherwise asyncio reports "Task exception was never retrieved"
    # through the loop exception handler at GC time, once per affected run.
    async def boom(host, port, message, after=None):
        if ".start:" in message:
            raise RuntimeError("transport is closing")

    monkeypatch.setattr(cronstable.statsd, "send_to_statsd", boom)

    job = _statsd_job()

    loop = asyncio.get_running_loop()
    unhandled = []
    old_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda lp, ctx: unhandled.append(ctx))
    try:
        with caplog.at_level(logging.WARNING, logger="cronstable"):
            await job.start()
            task = job._start_telemetry
            assert task is not None
            # asyncio.wait joins WITHOUT retrieving the exception, which is
            # the point under test.
            done, _ = await asyncio.wait({task}, timeout=5)
            assert task in done
            await job.wait()
        assert job.retcode == 0
        assert "failed to send statsd job_started metric" in caplog.text

        # drop the last reference and force finalization now, while our
        # handler is still installed: an unretrieved exception would be
        # reported from the task's destructor
        del task
        gc.collect()
        await asyncio.sleep(0)
        leaks = [
            ctx
            for ctx in unhandled
            if "never retrieved" in str(ctx.get("message", ""))
        ]
        assert not leaks
    finally:
        loop.set_exception_handler(old_handler)


async def test_stop_telemetry_runtime_error_does_not_propagate(
    monkeypatch, caplog
):
    # The stop-side sibling of the retrieval test above: the statsd
    # machinery can raise RuntimeError (a closing transport) from the
    # job_stopped send too. The send must be best-effort: log the warning,
    # finish the run normally.
    async def boom(host, port, message, after=None):
        if ".stop:" in message:
            raise RuntimeError("transport is closing")

    monkeypatch.setattr(cronstable.statsd, "send_to_statsd", boom)

    job = _statsd_job()

    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await job.start()
        await job.wait()
        await cronstable.statsd.close_endpoints()
    assert job.retcode == 0
    assert "failed to send statsd job_stopped metric" in caplog.text


@contextlib.asynccontextmanager
async def _slow_statsd(error=None):
    """A statsd server whose name lookup takes until ``answer`` is set.

    The lookup then fails with ``error``, if there is one.
    """
    loop = asyncio.get_running_loop()
    open_endpoint = loop.create_datagram_endpoint
    slow = SimpleNamespace(answer=asyncio.Event(), lookups=0, received=[])

    class Server(asyncio.DatagramProtocol):
        def datagram_received(self, data, addr):
            slow.received.append(data.decode())

    async def create_datagram_endpoint(*args, **kwargs):
        slow.lookups += 1
        await slow.answer.wait()
        if error is not None:
            raise error
        return await open_endpoint(*args, **kwargs)

    server, _ = await open_endpoint(Server, local_addr=("127.0.0.1", 0))
    slow.port = server.get_extra_info("sockname")[1]
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            loop, "create_datagram_endpoint", create_datagram_endpoint
        )
        try:
            yield slow
        finally:
            server.close()


async def test_a_run_does_not_wait_for_its_statsd_metrics(monkeypatch):
    # While a name server is down, the lookup of the statsd host takes
    # seconds.  The run ends meanwhile, and its metrics go out later.
    async with _slow_statsd() as slow:
        # the lookup is already under way for other runs
        others = [
            asyncio.create_task(
                cronstable.statsd.send_to_statsd("127.0.0.1", slow.port, "x")
            )
            for _ in range(10)
        ]
        job = _statsd_job(port=slow.port)
        began = time.perf_counter()
        await job.start()
        await asyncio.wait_for(job.wait(), 30)
        await asyncio.sleep(0)
        took = time.perf_counter() - began
        assert slow.received == []
        # a stop of the daemon waits for them, even if it takes a minute
        loop, skipped = asyncio.get_running_loop(), []
        clock = loop.time
        monkeypatch.setattr(loop, "time", lambda: clock() + sum(skipped))
        loop.call_later(0.1, skipped.append, 60)
        loop.call_later(60.2, slow.answer.set)
        cron = cronstable.cron.Cron(None)
        cron.signal_shutdown()
        await cron.run()
        assert all(other.done() for other in others)
        await _wait_until(lambda: len(slow.received) == 12)
    assert slow.received[:11] == ["x"] * 10 + ["the.prefix.start:1|g\n"]
    stop = dict(line.split(":") for line in slow.received[11].splitlines())
    assert stop["the.prefix.stop"] == "1|g"
    # the time that the run took, without the wait for the lookup
    duration = int(stop["the.prefix.duration"].removesuffix("|ms"))
    assert duration <= took * 1000 + 1


async def test_a_failed_statsd_lookup_ends_both_metrics_of_a_run(caplog):
    error = socket.gaierror("no name server answers")
    async with _slow_statsd(error) as slow:
        job = _statsd_job(port=slow.port)
        await job.start()
        await asyncio.wait_for(job.wait(), 30)
        slow.answer.set()
        await cronstable.statsd.close_endpoints()
    assert slow.lookups == 1
    for metric in ("job_started", "job_stopped"):
        assert f"failed to send statsd {metric} metric" in caplog.text


async def test_a_run_that_ends_with_its_statsd_lookup_keeps_the_order():
    # A send can find the endpoint open while the one before it has yet to
    # wake up.
    for turns in range(8):
        async with _slow_statsd() as slow:
            other = asyncio.create_task(
                cronstable.statsd.send_to_statsd("127.0.0.1", slow.port, "0")
            )
            job = _statsd_job(port=slow.port)
            await job.start()
            await job.proc.wait()
            slow.answer.set()
            for _ in range(turns):
                await asyncio.sleep(0)
            await job._on_stop()
            await cronstable.statsd.close_endpoints()
            await other
            await _wait_until(lambda: len(slow.received) == 3)
            await job.wait()
        kinds = [data.split(":")[0] for data in slow.received]
        assert kinds == ["0", "the.prefix.start", "the.prefix.stop"], turns


@pytest.mark.parametrize("failing", ["connect", "send_message"])
async def test_report_mail_closes_connection_on_error(failing):
    # if connecting (which includes STARTTLS) or sending fails, the SMTP
    # connection must still be closed (no leak).
    conf = cronstable.config.parse_config_string(A_JOB, "")
    job_config = conf.jobs[0]
    job = Mock(
        config=job_config,
        stdout="out",
        stderr="err",
        template_vars={
            "name": job_config.name,
            "success": False,
            "stdout": "out",
            "stderr": "err",
        },
    )

    mail = cronstable.job.MailReporter()
    close_calls = []

    async def ok(self, *args):
        pass

    async def boom(self, *args):
        raise RuntimeError("smtp boom")

    def close(self):
        close_calls.append(self)

    stubs = {"connect": ok, "login": ok, "send_message": ok}
    stubs[failing] = boom
    with (
        patch("aiosmtplib.SMTP.connect", stubs["connect"]),
        patch("aiosmtplib.SMTP.login", stubs["login"]),
        patch("aiosmtplib.SMTP.send_message", stubs["send_message"]),
        patch("aiosmtplib.SMTP.close", close),
    ):
        with pytest.raises(RuntimeError):
            await mail.report(False, job, job_config.onSuccess["report"])

    assert len(close_calls) == 1


# ---------------------------------------------------------------------------
# Privilege drop (_demote) -- POSIX only.
#
# The child drops supplementary groups BEFORE setuid (the classic "forgot
# setgroups() before setuid()" privilege-escalation bug). A refactor that
# reorders these syscalls, drops the setgroups([]) fallback, swaps initgroups
# for a plain setgid, or stops wrapping OSError, would re-open that hole
# or run the job as the wrong account. There is no test that catches it today,
# yet _demote runs on every POSIX deploy that uses user/group. These lock the
# exact syscall order, both group branches, and the error wrapping.
# ---------------------------------------------------------------------------

_SIMPLE_JOB = """
jobs:
  - name: t
    command: echo hi
    schedule: "* * * * *"
"""


def _make_job_with_ids(uid=None, gid=None, username=None):
    job = _running_job(_SIMPLE_JOB)
    job.config.uid = uid
    job.config.gid = gid
    job.config.username = username
    return job


def _record_priv_syscalls(monkeypatch, calls, failing=None):
    # Replace the four privilege-drop syscalls with recorders. The one named in
    # `failing` raises OSError instead, exercising the error-wrap branches.
    def make(name):
        def fake(*args):
            if name == failing:
                raise OSError("denied")
            calls.append((name, args))

        return fake

    for name in ("initgroups", "setgroups", "setgid", "setuid"):
        monkeypatch.setattr(os, name, make(name))


@pytest.mark.skipif(IS_WINDOWS, reason="privilege drop is POSIX-only")
def test_demote_drops_groups_before_setuid(monkeypatch):
    calls = []
    _record_priv_syscalls(monkeypatch, calls)

    job = _make_job_with_ids(uid=1000, gid=1000, username="svc")
    job._demote()

    # supplementary groups MUST be set before the gid, which MUST be set
    # before the uid: once the uid drops to non-root, setgid/setgroups fail.
    assert [name for name, _ in calls] == ["initgroups", "setgid", "setuid"]
    # a known user+gid uses initgroups (the user's groups), not setgroups([])
    assert calls[0] == ("initgroups", ("svc", 1000))
    assert calls[1] == ("setgid", (1000,))
    assert calls[2] == ("setuid", (1000,))


@pytest.mark.skipif(IS_WINDOWS, reason="privilege drop is POSIX-only")
def test_demote_clears_groups_when_no_username(monkeypatch):
    calls = []
    _record_priv_syscalls(monkeypatch, calls)

    # numeric uid with no resolved username: the user's own groups cannot be
    # enumerated, so ALL supplementary groups are dropped, never kept.
    job = _make_job_with_ids(uid=1000, gid=1000, username=None)
    job._demote()

    assert [name for name, _ in calls] == ["setgroups", "setgid", "setuid"]
    assert calls[0] == ("setgroups", ([],))


@pytest.mark.skipif(IS_WINDOWS, reason="privilege drop is POSIX-only")
@pytest.mark.parametrize(
    "platform_name, gid, initgroups_gid",
    [
        ("darwin", 4294967294, -2),
        ("darwin", 20, 20),
        ("linux", 4294967294, 4294967294),
    ],
)
def test_demote_passes_initgroups_a_signed_gid_on_macos(
    monkeypatch, platform_name, gid, initgroups_gid
):
    calls = []
    _record_priv_syscalls(monkeypatch, calls)

    job = _make_job_with_ids(uid=gid, gid=gid, username="nobody")
    monkeypatch.setattr(sys, "platform", platform_name)
    job._demote()

    # setgid and setuid reject a negative id, so only initgroups gets one
    assert calls == [
        ("initgroups", ("nobody", initgroups_gid)),
        ("setgid", (gid,)),
        ("setuid", (gid,)),
    ]


@pytest.mark.skipif(IS_WINDOWS, reason="privilege drop is POSIX-only")
def test_demote_logs_nothing(monkeypatch, caplog):
    # asyncio's loop calls _demote once stderr belongs to the job
    _record_priv_syscalls(monkeypatch, [])
    job = _make_job_with_ids(uid=1000, gid=1000, username="bob")
    with caplog.at_level(logging.DEBUG, logger="cronstable"):
        job._demote()
    assert not caplog.records


@pytest.mark.skipif(
    sys.platform != "darwin" or os.geteuid() == 0,
    reason="needs macOS, and would drop root",
)
def test_demote_passes_a_gid_that_macos_accepts_for_nobody():
    import pwd

    nobody = pwd.getpwnam("nobody")
    assert nobody.pw_gid == 4294967294
    job = _make_job_with_ids(nobody.pw_uid, nobody.pw_gid, "nobody")
    # The kernel refuses a caller other than root, but only after CPython
    # has accepted the gid
    with pytest.raises(RuntimeError, match=r"initgroups: \[Errno 1\]"):
        job._demote()


@pytest.mark.skipif(IS_WINDOWS, reason="privilege drop is POSIX-only")
@pytest.mark.parametrize(
    "failing_call, prefix",
    [
        ("initgroups", "setgroups/initgroups:"),
        ("setgid", "setgid:"),
        ("setuid", "setuid:"),
    ],
)
def test_demote_wraps_oserror(monkeypatch, failing_call, prefix):
    # every privilege-drop syscall that fails must surface as a RuntimeError
    # with a clear prefix, not a bare OSError the reaper would mislabel as an
    # internal cronstable bug.
    calls = []
    _record_priv_syscalls(monkeypatch, calls, failing=failing_call)

    job = _make_job_with_ids(uid=1000, gid=1000, username="svc")
    with pytest.raises(RuntimeError) as exc:
        job._demote()
    assert str(exc.value).startswith(prefix)


@pytest.mark.skipif(IS_WINDOWS, reason="preexec_fn is POSIX-only")
async def test_start_wires_preexec_fn_only_when_demoting(monkeypatch):
    captured = []

    async def fake_exec(*args, **kwargs):
        captured.append(kwargs)
        proc = Mock(stdout=None, stderr=None)

        async def wait():
            return 0

        proc.wait = wait
        return proc

    monkeypatch.setattr("asyncio.create_subprocess_exec", fake_exec)

    conf = cronstable.config.parse_config_string(
        """
jobs:
  - name: t
    command:
      - echo
      - hi
    schedule: "* * * * *"
    captureStdout: false
    captureStderr: false
""",
        "",
    )

    # with a uid to drop to, start() must wire preexec_fn -> _demote (bound
    # methods compare equal, not identical, so use ==).
    job = cronstable.job.RunningJob(conf.jobs[0], None)
    job.config.uid = 1000
    await job.start()
    assert captured[-1].get("preexec_fn") == job._demote

    # with neither uid nor gid, preexec_fn must NOT be passed: it is needless
    # overhead on every spawn and an outright error on some platforms.
    job2 = cronstable.job.RunningJob(conf.jobs[0], None)
    job2.config.uid = None
    job2.config.gid = None
    await job2.start()
    assert "preexec_fn" not in captured[-1]


# ---------------------------------------------------------------------------
# workingDirectory: the config key reaching the spawn as cwd.
#
# One place consumes it (RunningJob.start), but that place has two spawn
# calls, so the first test is parametrized over the argv form
# (create_subprocess_exec) and the string form, which reaches
# create_subprocess_shell directly or create_subprocess_exec through
# shell_spawn depending on the platform's shell default.  The string form is
# the one wiki/Running-on-Windows.md tells operators to use, so it has to be
# covered rather than assumed.  Between them these two tests are the runtime
# contract: the kwarg is present and correct whichever way the process is
# launched, the kwarg is absent when the key is unset, and a directory that
# does not exist fails the run in a way that says which directory it was.
# ---------------------------------------------------------------------------


_WD_COMMAND_FORMS = [
    # (the command config, the spawn callables that form can reach)
    pytest.param(
        "    command:\n      - echo\n      - hi\n", {"exec"}, id="argv"
    ),
    # With the platform's own shell default: /bin/sh -c through shell_spawn on
    # POSIX, %ComSpec% /c through create_subprocess_shell on Windows.
    pytest.param(
        "    command: echo hi\n", {"exec", "shell"}, id="string-default-shell"
    ),
    # An empty shell: is the Windows default spelled out, and takes the
    # create_subprocess_shell arm on every platform.
    pytest.param(
        '    command: echo hi\n    shell: ""\n', {"shell"}, id="string-comspec"
    ),
]


@pytest.mark.parametrize("command_config, spawns", _WD_COMMAND_FORMS)
async def test_start_passes_working_directory_as_cwd(
    monkeypatch, tmp_path, command_config, spawns
):
    captured = []

    def _recorder(kind):
        async def fake_spawn(*args, **kwargs):
            captured.append((kind, kwargs))
            proc = Mock(stdout=None, stderr=None)

            async def wait():
                return 0

            proc.wait = wait
            return proc

        return fake_spawn

    monkeypatch.setattr("asyncio.create_subprocess_exec", _recorder("exec"))
    monkeypatch.setattr("asyncio.create_subprocess_shell", _recorder("shell"))

    base = (
        "jobs:\n"
        "  - name: t\n"
        + command_config
        + '    schedule: "* * * * *"\n'
        "    captureStdout: false\n"
        "    captureStderr: false\n"
    )
    job = _running_job(base + "    workingDirectory: '{}'\n".format(tmp_path))
    await job.start()
    kind, kwargs = captured[-1]
    assert kind in spawns
    assert kwargs["cwd"] == str(tmp_path)

    # Without the key there must be no cwd kwarg at all, not cwd=None: the
    # child keeps inheriting the daemon's CWD byte for byte, which is what
    # every job did before the key existed.
    plain = _running_job(base)
    await plain.start()
    assert "cwd" not in captured[-1][1]


async def test_bad_working_directory_is_a_start_failure_naming_cwd(
    caplog, tmp_path
):
    # A directory that does not exist is the OS's call, not the config
    # layer's (load runs on hosts that are not the target), so it lands on
    # the ordinary start_failed path with exit 127 rather than failing the
    # whole load.
    missing = tmp_path / "gone"
    job = _running_job(
        "jobs:\n  - name: badwd\n"
        + yaml_command(cmd_print(out="hi"))
        + '\n    schedule: "* * * * *"\n'
        + "    workingDirectory: '{}'\n".format(missing)
    )
    with caplog.at_level(logging.ERROR):
        await job.start()
    assert job.proc is None
    assert job.start_failed
    await job.wait()
    assert job.retcode == 127

    # No platform split here on purpose.  job.py logs the failure with
    # logger.exception, so the OSError text lives in exc_info; the message
    # itself carries the directory only through the kwargs= repr, on both
    # platforms.  Windows never names it any other way (WinError 267 arrives
    # with filename=None), so this repr is the operator's only clue and a
    # future loggable_spawn_kwargs that drops non-env keys would silently
    # take it away.
    launch = [
        rec.getMessage()
        for rec in caplog.records
        if "Error launching subprocess" in rec.getMessage()
    ]
    assert launch, caplog.text
    assert "'cwd'" in launch[0]
    assert "gone" in launch[0]


# ---------------------------------------------------------------------------
# priority: the config key reaching both halves of the platform split.
#
# start() has to feed the level to two different places, because the
# platforms take it at different times: Windows at CreateProcess (so it
# rides on the spawn kwargs) and POSIX after the child exists (so it is a
# renice).  Both are asserted here from either OS, because start() itself is
# the same code on both and it is start() that has to get the wiring right.
# ---------------------------------------------------------------------------


def _priority_job_yaml(extra=""):
    return (
        "jobs:\n"
        "  - name: t\n"
        "    command:\n"
        "      - echo\n"
        "      - hi\n"
        '    schedule: "* * * * *"\n'
        "    captureStdout: false\n"
        "    captureStderr: false\n" + extra
    )


@pytest.mark.parametrize(
    "extra, expected",
    [
        pytest.param("    priority: idle\n", "idle", id="set"),
        # A job that says nothing still goes through the same two calls: the
        # skipping is platform.py's job, not a second code path here.
        pytest.param("", cronstable.platform.DEFAULT_PRIORITY, id="unset"),
    ],
)
async def test_start_carries_the_priority_to_both_platform_halves(
    monkeypatch, extra, expected
):
    captured = []
    reniced = []

    async def fake_exec(*args, **kwargs):
        captured.append(kwargs)
        proc = Mock(stdout=None, stderr=None)
        proc.pid = 4242

        async def wait():
            return 0

        proc.wait = wait
        return proc

    levels = []
    real_kwargs = cronstable.platform.new_process_group_kwargs

    def recording_kwargs(*args, **kwargs):
        # No default of its own: a start() that dropped the argument would
        # otherwise record the real function's default and look correct for
        # the id="unset" case, which is the case with no other coverage on a
        # POSIX runner.
        levels.append(args + tuple(kwargs.values()))
        return real_kwargs(*args, **kwargs)

    def recording_apply(pid, priority):
        reniced.append((pid, priority))
        return True

    monkeypatch.setattr("asyncio.create_subprocess_exec", fake_exec)
    monkeypatch.setattr(
        cronstable.platform, "new_process_group_kwargs", recording_kwargs
    )
    monkeypatch.setattr(
        cronstable.platform, "apply_priority", recording_apply
    )

    job = _running_job(_priority_job_yaml(extra))
    await job.start()

    # Windows half: the level reaches the flags builder, which is the only
    # race-free moment to set a priority class.
    assert levels == [(expected,)]
    # POSIX half: the renice targets the pid start() just spawned, which is
    # by construction the pgid of the job's whole tree.
    assert reniced == [(4242, expected)]
    # and whatever the platform uses to give the job its own process group
    # is still on the spawn: a priority must never cost a job its group.
    if cronstable.platform.IS_WINDOWS:
        assert captured[-1]["creationflags"] & 0x00000200
    else:
        assert captured[-1]["start_new_session"] is True


async def test_refused_priority_neither_fails_nor_re_logs_the_run(
    monkeypatch, caplog
):
    # A kernel that refuses the renice leaves the job running at the
    # priority it inherited, which is a preference not being met, not a
    # failure.  And the refusal is logged exactly once, inside
    # platform.apply_priority; start() deliberately says nothing, so an
    # unprivileged host does not get a per-run line from both layers.
    async def fake_exec(*args, **kwargs):
        proc = Mock(stdout=None, stderr=None)
        proc.pid = 4242

        async def wait():
            return 0

        proc.wait = wait
        return proc

    refusals = []

    def refuse(pid, priority):
        refusals.append((pid, priority))
        return False

    monkeypatch.setattr("asyncio.create_subprocess_exec", fake_exec)
    monkeypatch.setattr(cronstable.platform, "apply_priority", refuse)

    job = _running_job(_priority_job_yaml("    priority: high\n"))
    # The config layer's own load-time advisory about a raise is a different
    # message from a different layer; drop it and watch only start().
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger="cronstable"):
        await job.start()

    # A refusal really happened on the path under test.  Without this the
    # two claims below hold vacuously on a start() that never asks.
    assert refusals == [(4242, "high")]
    assert job.proc is not None
    assert job.start_failed is False
    assert [
        rec.getMessage()
        for rec in caplog.records
        if "priority" in rec.getMessage()
    ] == []


# ---------------------------------------------------------------------------
# Shell-reporter CRONSTABLE_* env contract.
#
# Users' alerting scripts read these exact variable names; a rename or typo,
# or an inverted truncation flag, breaks them silently with the suite green.
# The pre-existing shell-reporter test reads back only 4 of 10 variables and
# never exercises truncation. These lock the full name set, the values, and the
# 16 KiB truncation behavior.
# ---------------------------------------------------------------------------

GOLDEN_SHELL_ENV_KEYS = frozenset(
    {
        "CRONSTABLE_FAIL_REASON",
        "CRONSTABLE_JOB_NAME",
        "CRONSTABLE_JOB_COMMAND",
        "CRONSTABLE_JOB_SCHEDULE",
        "CRONSTABLE_FAILED",
        "CRONSTABLE_RETCODE",
        "CRONSTABLE_STDERR",
        "CRONSTABLE_STDOUT",
        "CRONSTABLE_STDERR_TRUNCATED",
        "CRONSTABLE_STDOUT_TRUNCATED",
        # resource accounting: always exported (empty when the run was not
        # monitored), see ShellReporter.report / cronstable.resources.
        "CRONSTABLE_CPU_SECONDS",
        "CRONSTABLE_MAX_RSS_BYTES",
        # resource limits: always exported, empty when the job has no caps.
        "CRONSTABLE_LIMITS_ENFORCED",
        "CRONSTABLE_MEMORY_LIMIT_EXCEEDED",
        # run context: the daemon host (always set), plus the run's ledger id
        # and start instant (empty on an onLate dispatch, which has no run).
        "CRONSTABLE_HOST",
        "CRONSTABLE_RUN_ID",
        "CRONSTABLE_STARTED_AT",
        # SLA breach detail: always exported, empty on run-completion
        # reports (only an onLate dispatch's SlaBreachContext carries
        # sla_vars).
        "CRONSTABLE_SLA_CHECK",
        "CRONSTABLE_SLA_THRESHOLD_SECONDS",
        "CRONSTABLE_SLA_OBSERVED_SECONDS",
        "CRONSTABLE_LAST_SUCCESS_AT",
    }
)

_MAX_ARG = 1024 * 16  # mirrors ShellReporter.max_length_arg

_SHELL_REPORTER_JOB = """
jobs:
  - name: test
    command: echo the-command
    schedule: "*/5 * * * *"
    onFailure:
      report:
        shell:
          command: "true"
"""


async def _capture_shell_reporter_env(
    monkeypatch,
    *,
    stdout,
    stderr,
    retcode=7,
    fail_reason="boom",
    failed=True,
    **job_over,
):
    # Drop any ambient CRONSTABLE_* so the exact-set assertion is deterministic
    # regardless of how the suite was launched.
    for key in [k for k in os.environ if k.startswith("CRONSTABLE_")]:
        monkeypatch.delenv(key, raising=False)

    captured = {}

    async def fake_create(*args, **kwargs):
        captured["env"] = kwargs["env"]
        proc = Mock()

        async def wait():
            return 0

        proc.wait = wait
        return proc

    # patch both spawn paths so the capture is robust to shell-vs-exec routing
    monkeypatch.setattr("asyncio.create_subprocess_shell", fake_create)
    monkeypatch.setattr("asyncio.create_subprocess_exec", fake_create)

    conf = cronstable.config.parse_config_string(_SHELL_REPORTER_JOB, "")
    job_config = conf.jobs[0]
    job = Mock(
        config=job_config,
        stdout=stdout,
        stderr=stderr,
        retcode=retcode,
        fail_reason=fail_reason,
        failed=failed,
        resource_usage=None,
        run_id="run-abc123",
        started_at=datetime(2026, 7, 22, 3, 0, 0, tzinfo=UTC),
        **job_over,
    )
    await cronstable.job.ShellReporter().report(
        False, job, job_config.onFailure["report"]
    )
    return captured["env"]


async def test_report_shell_full_env_contract(monkeypatch):
    # sentinel host: pins that CRONSTABLE_HOST is sourced from the daemon's
    # HOSTNAME rather than restating report_hostname()'s own expression.
    monkeypatch.setenv("HOSTNAME", "host-sentinel-3")
    env = await _capture_shell_reporter_env(
        monkeypatch, stdout="out", stderr="err"
    )

    # exactly these CRONSTABLE_* variables are exported, no more and no fewer:
    # a dropped, renamed, or added variable fails here.
    assert {
        k for k in env if k.startswith("CRONSTABLE_")
    } == GOLDEN_SHELL_ENV_KEYS

    assert env["CRONSTABLE_JOB_NAME"] == "test"
    assert env["CRONSTABLE_JOB_COMMAND"] == "echo the-command"
    assert env["CRONSTABLE_JOB_SCHEDULE"] == "*/5 * * * *"
    assert env["CRONSTABLE_FAILED"] == "1"
    assert env["CRONSTABLE_RETCODE"] == "7"
    # unmonitored run: resource vars present but empty
    assert env["CRONSTABLE_CPU_SECONDS"] == ""
    assert env["CRONSTABLE_MAX_RSS_BYTES"] == ""
    # no caps (and the Mock's auto limits_record is not a record): empty
    assert env["CRONSTABLE_LIMITS_ENFORCED"] == ""
    assert env["CRONSTABLE_MEMORY_LIMIT_EXCEEDED"] == ""
    # run context: host is the daemon's, run id and start instant come off the
    # (mocked) run.
    assert env["CRONSTABLE_HOST"] == "host-sentinel-3"
    assert env["CRONSTABLE_RUN_ID"] == "run-abc123"
    assert env["CRONSTABLE_STARTED_AT"] == "2026-07-22T03:00:00+00:00"
    assert env["CRONSTABLE_FAIL_REASON"] == "boom"
    assert env["CRONSTABLE_STDOUT"] == "out"
    assert env["CRONSTABLE_STDERR"] == "err"
    assert env["CRONSTABLE_STDOUT_TRUNCATED"] == "0"
    assert env["CRONSTABLE_STDERR_TRUNCATED"] == "0"
    # a run-completion report carries no SLA context (and the Mock's auto
    # sla_vars attribute is not a dict): present but empty
    assert env["CRONSTABLE_SLA_CHECK"] == ""
    assert env["CRONSTABLE_SLA_THRESHOLD_SECONDS"] == ""
    assert env["CRONSTABLE_SLA_OBSERVED_SECONDS"] == ""
    assert env["CRONSTABLE_LAST_SUCCESS_AT"] == ""


async def test_report_shell_env_when_succeeded(monkeypatch):
    # FAILED tracks job.failed; a success exports "0" and an empty FAIL_REASON
    # (job.fail_reason is None -> ""), and None stdout/stderr collapse to "".
    env = await _capture_shell_reporter_env(
        monkeypatch,
        stdout=None,
        stderr=None,
        retcode=0,
        fail_reason=None,
        failed=False,
    )
    assert env["CRONSTABLE_FAILED"] == "0"
    assert env["CRONSTABLE_RETCODE"] == "0"
    assert env["CRONSTABLE_FAIL_REASON"] == ""
    assert env["CRONSTABLE_STDOUT"] == ""
    assert env["CRONSTABLE_STDERR"] == ""


@pytest.mark.parametrize(
    "out_len, err_len, exp_out_trunc, exp_err_trunc, exp_out_len, exp_err_len",
    [
        # both small: nothing truncated
        (100, 100, "0", "0", 100, 100),
        # stdout alone exceeds the per-arg limit: only stdout is truncated
        (_MAX_ARG + 5000, 100, "1", "0", _MAX_ARG, 100),
        # stderr alone exceeds the limit: only stderr is truncated
        (100, _MAX_ARG + 5000, "0", "1", 100, _MAX_ARG),
    ],
)
async def test_report_shell_truncates_large_output(
    monkeypatch,
    out_len,
    err_len,
    exp_out_trunc,
    exp_err_trunc,
    exp_out_len,
    exp_err_len,
):
    env = await _capture_shell_reporter_env(
        monkeypatch, stdout="o" * out_len, stderr="e" * err_len
    )
    assert env["CRONSTABLE_STDOUT_TRUNCATED"] == exp_out_trunc
    assert env["CRONSTABLE_STDERR_TRUNCATED"] == exp_err_trunc
    assert len(env["CRONSTABLE_STDOUT"]) == exp_out_len
    assert len(env["CRONSTABLE_STDERR"]) == exp_err_len


# --- cancel() on a run that never spawned -----------------------------------


async def test_cancel_with_no_process_is_noop():
    # A job whose command fails to spawn registers with proc=None and
    # start_failed (see start()). The Replace branch of maybe_launch_job and
    # the cluster slot-renewer then await cancel() on whatever running_jobs
    # holds -- both OUTSIDE run()'s try/except -- so cancel() raising
    # RuntimeError("process is not running") here used to take down the whole
    # scheduler. It must be a no-op, and the reaper's wait() must still
    # complete the run afterwards.
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(["cronstable-no-such-binary-xyz"])
        + '\n    schedule: "* * * * *"\n'
    )
    await job.start()
    assert job.proc is None
    assert job.start_failed is True

    await job.cancel()  # must not raise
    await job.cancel()  # idempotent

    # the reaper path still pairs the finish: conventional 127 exit
    await job.wait()
    assert job.retcode == 127
    # no process ran, so the run has no end instant
    assert job.ended and job.ended_at is None


# --- shell reporter timeout --------------------------------------------------


_SHELL_REPORTER_HANG_JOB = (
    """
jobs:
  - name: test
    command: echo the-command
    schedule: "*/5 * * * *"
    onFailure:
      report:
        shell:
"""
    + yaml_command(cmd_sleep(120), indent=10)
    + """
          timeout: 0.5
"""
)


async def test_report_shell_hanging_reporter_is_killed():
    # report() runs INLINE on the reaper -- the daemon's only job-completion
    # loop -- so a reporter command that never exits used to freeze completion
    # handling for every job daemon-wide. The configured timeout must kill the
    # reporter's process group and let report() return.
    conf = cronstable.config.parse_config_string(_SHELL_REPORTER_HANG_JOB, "")
    job_config = conf.jobs[0]
    assert job_config.onFailure["report"]["shell"]["timeout"] == 0.5
    job = Mock(
        config=job_config,
        stdout="",
        stderr="",
        retcode=1,
        fail_reason="boom",
        failed=True,
        resource_usage=None,
    )
    started = time.monotonic()
    await asyncio.wait_for(
        cronstable.job.ShellReporter().report(
            False, job, job_config.onFailure["report"]
        ),
        60,
    )
    # returned because the 0.5s timeout killed the 120s sleeper, not because
    # the sleeper finished (generous bound: process spawn + kill + reap).
    assert time.monotonic() - started < 60


def test_report_shell_timeout_defaults_to_60():
    # the bound must exist even when the config never mentions it -- an
    # unbounded default is exactly the reaper-wedging posture this guards.
    conf = cronstable.config.parse_config_string(_SHELL_REPORTER_JOB, "")
    report = conf.jobs[0].onFailure["report"]
    assert report["shell"]["timeout"] == 60


async def test_report_shell_combined_over_limit_is_not_truncated(monkeypatch):
    # DOCUMENTS CURRENT BEHAVIOR (and a latent gap): when stdout and stderr are
    # each under the 16 KiB per-arg limit but whose SUM exceeds it, the code
    # flags args_too_long internally, yet the [:16 KiB] slice shortens neither
    # value, so neither *_TRUNCATED flag is set and the combined env block is
    # still ~2x the limit. If this is ever tightened, update this test
    # deliberately.
    each = 10000  # 2 * 10000 = 20000 > 16384, but each value < 16384
    env = await _capture_shell_reporter_env(
        monkeypatch, stdout="o" * each, stderr="e" * each
    )
    assert env["CRONSTABLE_STDOUT_TRUNCATED"] == "0"
    assert env["CRONSTABLE_STDERR_TRUNCATED"] == "0"
    assert len(env["CRONSTABLE_STDOUT"]) == each
    assert len(env["CRONSTABLE_STDERR"]) == each


# ===========================================================================
# Reporter / stream / cancel path behaviors: reporter secret-source and
# error/timeout branches, StreamReader passthrough-emit fallbacks,
# JobOutputStream teardown edges, RunningJob.cancel of a live process, the
# live-resource accessors, fail_reason, and _report_common exception handling.
# ===========================================================================

_SIMPLE_JOB_TEST = """
jobs:
  - name: test
    command: echo hi
    schedule: "* * * * *"
"""

_MAIL_JOB = """
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    onFailure:
      report:
        mail:
          from: from@example.com
          to: to@example.com
          smtpHost: smtp.example.com
          smtpPort: 1025
          username: theuser
"""

_SHELL_JOB = """
jobs:
  - name: test
    command: echo the-command
    schedule: "* * * * *"
    onFailure:
      report:
        shell:
          command: "true"
"""


def _fresh_job():
    return _running_job(_SIMPLE_JOB_TEST)


def _mail_report_config():
    conf = cronstable.config.parse_config_string(_MAIL_JOB, "")
    return conf.jobs[0], conf.jobs[0].onFailure["report"]


def _mail_job_mock(job_config, success=False, stdout="out", stderr="err"):
    return Mock(
        config=job_config,
        stdout=stdout,
        stderr=stderr,
        template_vars={
            "name": job_config.name,
            "success": success,
            "fail_reason": None if success else "reasons",
            "stdout": stdout,
            "stderr": stderr,
        },
    )


async def _run_mail_capturing(report, job, success=False):
    """Drive MailReporter with the SMTP conversation stubbed out."""
    login_calls = []
    messages = []

    async def connect(self):
        pass

    async def login(self, username, password):
        login_calls.append((username, password))

    async def send_message(self, message):
        messages.append(message)

    def close(self):
        pass

    with (
        patch("aiosmtplib.SMTP.connect", connect),
        patch("aiosmtplib.SMTP.login", login),
        patch("aiosmtplib.SMTP.send_message", send_message),
        patch("aiosmtplib.SMTP.close", close),
    ):
        await cronstable.job.MailReporter().report(success, job, report)
    return login_calls, messages


# ---------------------------------------------------------------------------
# StreamReader passthrough-emit fallbacks
# ---------------------------------------------------------------------------


def test_stream_reader_emit_falls_back_to_ascii_on_unicode_error():
    # _emit writes bytes to the console; when the console's buffer refuses the
    # bytes (UnicodeEncodeError), it must fall back to an ascii-replaced text
    # write rather than let the reader task die.
    class FakeBuffer:
        def write(self, data):
            raise UnicodeEncodeError("utf-8", "x", 0, 1, "nope")

    class FakeStream:
        def __init__(self):
            self.buffer = FakeBuffer()
            self.text_written = []
            self.flushed = 0

        def write(self, text):
            self.text_written.append(text)

        def flush(self):
            self.flushed += 1

    fs = FakeStream()
    cronstable.job.StreamReader._emit(fs, "hello\n")

    assert fs.text_written == ["hello\n"]  # ascii-replaced text path taken
    assert fs.flushed == 1


async def test_flush_emit_buffer_survives_broken_daemon_stream(
    caplog, monkeypatch
):
    # If the daemon's own stdout is a dead pipe, the mirror's writer thread
    # must swallow the OSError and log a warning: the job's capture is
    # unaffected, so the reader keeps going.
    import sys

    fake = asyncio.StreamReader()
    fake.feed_eof()
    reader = cronstable.job.StreamReader("j", "stdout", fake, "", 10)

    class BoomBuffer:
        def write(self, data):
            raise OSError("dead pipe")

    class BoomStream:
        buffer = BoomBuffer()

        def write(self, text):
            raise OSError("dead pipe")

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stdout", BoomStream())
    reader._emit_buffer = ["line\n"]

    with caplog.at_level(logging.WARNING, logger="cronstable"):
        reader._flush_emit_buffer()
        assert reader._emit_buffer == []  # handed off despite the dead pipe
        assert cronstable.job._MIRROR.drain(5.0)

    assert any(
        "could not mirror" in rec.getMessage() for rec in caplog.records
    )
    await reader.join()  # let the (already EOF) read task settle


async def test_mirror_says_it_once_when_the_daemon_has_no_streams(
    monkeypatch, caplog
):
    # A Windows service has no standard streams at all: sys.stdout is None,
    # not a closed file.  The mirrored write then raised AttributeError on
    # `out.buffer`, which the "could not mirror" arm turned into a WARNING
    # plus a full traceback for EVERY batch of EVERY job's output, i.e. the
    # loudest log the daemon can produce for a condition that is already
    # settled by the time the first batch arrives.
    import sys

    monkeypatch.setattr(sys, "stdout", None)
    mirror = cronstable.job._MIRROR
    # process-global latch: reset so this test does not depend on order
    monkeypatch.setattr(mirror, "_no_stream_logged", False)
    fake = asyncio.StreamReader()
    fake.feed_eof()
    reader = cronstable.job.StreamReader("j", "stdout", fake, "", 10)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        for i in range(5):
            reader._emit_buffer = ["line %d\n" % i]
            reader._flush_emit_buffer()
        assert mirror.drain(5.0)
    said = [
        rec
        for rec in caplog.records
        if "no stdout/stderr" in rec.getMessage()
    ]
    assert len(said) == 1
    assert said[0].exc_info is None
    assert not [
        rec
        for rec in caplog.records
        if "could not mirror" in rec.getMessage()
    ]
    await reader.join()


async def test_mirror_writes_off_the_event_loop_thread(monkeypatch):
    # The whole point of the writer thread: the passthrough write (and its
    # flush) must never run on the event-loop thread, where a full pipe (a
    # stopped `docker logs`, a Ctrl+S'd console) used to freeze the entire
    # daemon behind one wedged log consumer.
    import sys
    import threading

    writer_threads = []

    class SpyBuffer:
        def write(self, data):
            writer_threads.append(threading.current_thread())

    class SpyStream:
        buffer = SpyBuffer()

        def write(self, text):
            pass

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stdout", SpyStream())
    fake = asyncio.StreamReader()
    fake.feed_eof()
    reader = cronstable.job.StreamReader("j", "stdout", fake, "", 10)
    reader._emit_buffer = ["hello\n"]
    reader._flush_emit_buffer()
    assert cronstable.job._MIRROR.drain(5.0)
    assert writer_threads
    assert all(
        t is not threading.main_thread() for t in writer_threads
    )
    await reader.join()


async def test_wedged_mirror_consumer_sheds_oldest_batches(monkeypatch):
    # A consumer that stops reading must cost bounded memory, not unbounded
    # queue growth: past the cap the OLDEST batch is shed and counted.
    import sys
    import threading

    release = threading.Event()
    entered = threading.Event()

    class SlowBuffer:
        def write(self, data):
            entered.set()
            # Unbounded on purpose: a timeout here re-opens the swallow
            # race if a runner stall outlives it.  The finally below always
            # sets release, and the writer is a daemon thread with a
            # bounded atexit drain, so this cannot hang the run.
            release.wait()

    class SlowStream:
        buffer = SlowBuffer()

        def write(self, text):
            pass

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stdout", SlowStream())
    mirror = cronstable.job._MIRROR
    base_dropped = mirror.dropped_batches
    fake = asyncio.StreamReader()
    fake.feed_eof()
    reader = cronstable.job.StreamReader("j", "stdout", fake, "", 10)
    try:
        # Prime one batch and wait until the writer thread is provably
        # parked inside the wedged write.  Without this the storm below
        # races the writer's wake-up: _run drains the WHOLE deque in one
        # lock hold, so a writer that wins the GIL mid-storm (a loaded
        # runner does this) swallows everything queued so far, the deque
        # never reaches the cap, and nothing is shed.
        reader._emit_buffer = ["prime\n"]
        reader._flush_emit_buffer()
        assert entered.wait(10.0)
        for i in range(mirror.MAX_PENDING_BATCHES + 8):
            reader._emit_buffer = ["x%d\n" % i]
            reader._flush_emit_buffer()  # pure enqueue: returns at once
        assert mirror.dropped_batches - base_dropped >= 1
        with mirror._lock:
            assert len(mirror._batches) <= mirror.MAX_PENDING_BATCHES
    finally:
        release.set()
        assert mirror.drain(10.0)
    await reader.join()


async def test_mirror_shed_warning_never_logs_on_the_submit_thread(
    monkeypatch, caplog
):
    # The shed warning used to be logged from submit(), on the event-loop
    # thread, while holding the mirror lock.  In the exact scenario the
    # mirror exists for (a wedged shared-fd consumer, where stderr IS the
    # wedged fd) that synchronous root-handler write re-froze the whole
    # daemon.  The submit path now only flags the shed; the writer thread
    # logs it once a write has succeeded, i.e. once the consumer drains.
    import sys
    import threading

    release = threading.Event()
    entered = threading.Event()

    class SlowBuffer:
        def write(self, data):
            entered.set()
            release.wait()

    class SlowStream:
        buffer = SlowBuffer()

        def write(self, text):
            pass

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stdout", SlowStream())
    # a fresh writer, not the process singleton: its once-per-process
    # warn latch may already be spent by earlier tests
    mirror = cronstable.job._MirrorWriter()
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        mirror.submit("j", "stdout", "prime\n")
        assert entered.wait(10.0)
        for i in range(mirror.MAX_PENDING_BATCHES + 8):
            mirror.submit("j", "stdout", "x%d\n" % i)
        assert mirror.dropped_batches >= 1
        # nothing logged yet: the consumer is still wedged, and a log write
        # from the submit thread here is exactly the freeze being prevented
        assert not [
            r for r in caplog.records if "backed up" in r.getMessage()
        ]
        release.set()
        assert mirror.drain(10.0)
    # once the consumer drained, the writer thread reported the shed
    assert any("backed up" in r.getMessage() for r in caplog.records)


async def test_wedged_mirror_consumer_sheds_on_bytes_not_just_count(
    monkeypatch,
):
    # The count cap alone bounds nothing when batches are large (one batch
    # can carry a multi-megabyte line): a dozen 1 MiB batches sit far below
    # MAX_PENDING_BATCHES yet must still shed past the byte ceiling.
    import sys
    import threading

    release = threading.Event()
    entered = threading.Event()

    class SlowBuffer:
        def write(self, data):
            entered.set()
            release.wait()

    class SlowStream:
        buffer = SlowBuffer()

        def write(self, text):
            pass

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stdout", SlowStream())
    mirror = cronstable.job._MirrorWriter()
    big = "x" * (1024 * 1024)
    try:
        mirror.submit("j", "stdout", "prime\n")
        assert entered.wait(10.0)
        batches = mirror.MAX_PENDING_BYTES // len(big) + 4
        for _ in range(batches):
            mirror.submit("j", "stdout", big)
        assert mirror.dropped_batches >= 1
        with mirror._lock:
            assert mirror._pending_bytes <= mirror.MAX_PENDING_BYTES
            assert len(mirror._batches) < batches
    finally:
        release.set()
        assert mirror.drain(10.0)


async def test_mirror_thread_survives_unexpected_emit_errors(
    monkeypatch, caplog
):
    # _emit can raise more than (OSError, ValueError): an exotic replacement
    # stream can raise anything, and this is the process's ONE mirror
    # thread; an escaping exception killed it silently and ended the
    # passthrough for the daemon's life.  It must log and keep writing.
    import sys

    class BoomOnceBuffer:
        def __init__(self):
            self.wrote = []

        def write(self, data):
            if not self.wrote:
                self.wrote.append(b"")
                raise RuntimeError("exotic replacement stream")
            self.wrote.append(data)

    class Stream:
        buffer = BoomOnceBuffer()

        def write(self, text):
            pass

        def flush(self):
            pass

    stream = Stream()
    monkeypatch.setattr(sys, "stdout", stream)
    mirror = cronstable.job._MirrorWriter()
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        mirror.submit("j", "stdout", "first\n")
        assert mirror.drain(10.0)  # the thread survived the RuntimeError
        mirror.submit("j", "stdout", "second\n")
        assert mirror.drain(10.0)
    assert any(
        "could not mirror" in rec.getMessage() for rec in caplog.records
    )
    assert b"second\n" in Stream.buffer.wrote


# ---------------------------------------------------------------------------
# JobOutputStream teardown edges
# ---------------------------------------------------------------------------


def test_output_stream_unsubscribe_unknown_queue_is_noop():
    out = cronstable.job.JobOutputStream()
    queue = out.subscribe()
    out.unsubscribe(queue)
    # unsubscribing a queue that is no longer registered must not raise
    out.unsubscribe(queue)
    # a queue that was never registered at all is equally a no-op
    out.unsubscribe(asyncio.Queue())
    # the subscriber really is gone: a publish reaches no one
    out.publish("stdout", "x\n")
    assert queue.empty()


def test_output_stream_close_is_idempotent():
    out = cronstable.job.JobOutputStream()
    queue = out.subscribe()
    out.close()
    out.close()  # second close short-circuits, no second sentinel enqueued
    assert queue.get_nowait() is None
    assert queue.empty()


# ---------------------------------------------------------------------------
# SentryReporter
# ---------------------------------------------------------------------------


async def test_sentry_report_env_var_unset_is_skipped(monkeypatch, caplog):
    monkeypatch.delenv("TEST_SENTRY_UNSET", raising=False)
    conf = cronstable.config.parse_config_string(
        """
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    onFailure:
      report:
        sentry:
          dsn:
            fromEnvVar: TEST_SENTRY_UNSET
""",
        "",
    )
    report = conf.jobs[0].onFailure["report"]
    job = Mock(config=conf.jobs[0])

    # sentry_sdk must never be initialized down this path -- the early return
    # fires before the (expensive) import.
    def boom(*args, **kwargs):
        raise AssertionError("sentry_sdk.init must not be called")

    monkeypatch.setattr("sentry_sdk.init", boom)

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cronstable.job.SentryReporter().report(True, job, report)

    # the skip names the config key; the env var NAME stays out of the logs
    # (shared reporter rule, see MailReporter's original rationale).
    assert any("sentry.dsn" in rec.getMessage() for rec in caplog.records)
    assert not any(
        "TEST_SENTRY_UNSET" in rec.getMessage() for rec in caplog.records
    )


async def test_sentry_report_applies_environment_and_max_string_length(
    monkeypatch,
):
    conf = cronstable.config.parse_config_string(
        """
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    onFailure:
      report:
        sentry:
          dsn:
            value: http://xxx:yyy@sentry/9
          environment: staging
          maxStringLength: 4096
""",
        "",
    )
    job_config = conf.jobs[0]
    report = job_config.onFailure["report"]
    job = Mock(
        config=job_config,
        stdout="out",
        stderr="err",
        retcode=0,
        template_vars={
            "name": job_config.name,
            "success": False,
            "fail_reason": "reasons",
            "stdout": "out",
            "stderr": "err",
            "environment": {},
        },
    )

    transports = []

    class FakeSentryTransport:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs
            self.messages_sent = []
            options = args[0] if args else kwargs.get("options", {})
            dsn = options.get("dsn")
            self.parsed_dsn = Dsn(dsn) if dsn else None

        def capture_envelope(self, envelope):
            event = envelope.get_event()
            if event is not None:
                self.messages_sent.append(event)

        def capture_event(self, event_opt):
            self.messages_sent.append(event_opt)

        def record_lost_event(self, *args, **kwargs):
            pass

        def is_healthy(self):
            return True

        def kill(self):
            pass

        def flush(self, *args, **kwargs):
            pass

    def make_transport(*args, **kwargs):
        transport = FakeSentryTransport(*args, **kwargs)
        transports.append(transport)
        return transport

    monkeypatch.setattr("sentry_sdk.client.make_transport", make_transport)

    await cronstable.job.SentryReporter().report(False, job, report)

    # environment and maxStringLength reached sentry_sdk.init -> the client
    # options
    assert transports
    assert transports[-1].args[0].get("environment") == "staging"
    assert transports[-1].args[0].get("max_value_length") == 4096
    messages = [m for t in transports for m in t.messages_sent]
    assert len(messages) == 1
    msg = messages[0]
    assert msg["level"] == "error"  # default level
    assert msg["extra"]["job"] == "test"
    assert msg["extra"]["success"] is False


# ---------------------------------------------------------------------------
# MailReporter secret sources + skip/timeout branches
# ---------------------------------------------------------------------------


async def test_mail_report_password_from_file(tmp_path):
    pw = tmp_path / "smtp-pass"
    pw.write_text("filesecret\n")
    job_config, report = _mail_report_config()
    report["mail"]["password"] = {
        "value": None,
        "fromFile": str(pw),
        "fromEnvVar": None,
    }
    job = _mail_job_mock(job_config)

    login_calls, messages = await _run_mail_capturing(report, job)

    # the password read from the file (trailing newline stripped) is used
    assert login_calls == [("theuser", "filesecret")]
    assert len(messages) == 1


async def test_mail_report_html_body():
    job_config, report = _mail_report_config()
    report["mail"]["password"] = {
        "value": "pw",
        "fromFile": None,
        "fromEnvVar": None,
    }
    report["mail"]["html"] = True
    report["mail"]["body"] = "<b>hi</b>"
    job = _mail_job_mock(job_config)

    _login_calls, messages = await _run_mail_capturing(report, job)

    assert len(messages) == 1
    # html=True routes through set_content(..., subtype="html")
    assert messages[0].get_content_type() == "text/html"


async def test_mail_report_password_env_unset_is_skipped(monkeypatch, caplog):
    monkeypatch.delenv("TEST_SMTP_PW", raising=False)
    job_config, report = _mail_report_config()
    report["mail"]["password"] = {
        "value": None,
        "fromFile": None,
        "fromEnvVar": "TEST_SMTP_PW",
    }
    job = _mail_job_mock(job_config)

    def boom(*args, **kwargs):
        raise AssertionError("SMTP must not be constructed")

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        with patch("aiosmtplib.SMTP", boom):
            await cronstable.job.MailReporter().report(False, job, report)

    assert any(
        "mail.password" in rec.getMessage() for rec in caplog.records
    )
    # the rule this reporter always had, kept under the shared resolver:
    # the env var NAME is never echoed to the logs.
    assert not any(
        "TEST_SMTP_PW" in rec.getMessage() for rec in caplog.records
    )


async def test_mail_report_password_from_file_unreadable_skips(
    tmp_path, caplog
):
    # an unreadable fromFile is a clean logged skip through the shared
    # secret resolver, never an OSError traceback out of the reporter
    job_config, report = _mail_report_config()
    report["mail"]["password"] = {
        "value": None,
        "fromFile": str(tmp_path / "nope" / "smtp-pw"),
        "fromEnvVar": None,
    }
    job = _mail_job_mock(job_config)

    def boom(*args, **kwargs):
        raise AssertionError("SMTP must not be constructed")

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        with patch("aiosmtplib.SMTP", boom):
            await cronstable.job.MailReporter().report(False, job, report)

    assert any(
        "mail.password.fromFile could not be read" in rec.getMessage()
        for rec in caplog.records
    )


async def test_mail_report_skips_empty_body_on_success():
    job_config, report = _mail_report_config()
    # a body that renders to nothing on success: the reporter must skip sending
    report["mail"]["body"] = "{% if not success %}only-on-failure{% endif %}"
    job = _mail_job_mock(job_config, success=True)

    def boom(*args, **kwargs):
        raise AssertionError("SMTP must not be constructed for an empty body")

    with patch("aiosmtplib.SMTP", boom):
        await cronstable.job.MailReporter().report(True, job, report)


async def test_mail_report_times_out(monkeypatch, caplog):
    monkeypatch.setattr(cronstable.job, "MAIL_REPORT_TIMEOUT", 0.1)
    job_config, report = _mail_report_config()
    job = _mail_job_mock(job_config)

    async def slow_connect(self):
        await asyncio.sleep(5)

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        with patch("aiosmtplib.SMTP.connect", slow_connect):
            # must return (not raise) once the overall bound trips
            await asyncio.wait_for(
                cronstable.job.MailReporter().report(False, job, report), 10
            )

    assert any(
        "did not complete within" in rec.getMessage() for rec in caplog.records
    )


class _FakeEsmtpServer:
    """A loopback ESMTP server that accepts any message.

    ``commands`` records each command verb; ``ehlo_names`` records the name
    each EHLO gives; ``messages`` records each message's data and whether it
    arrived over TLS.  STARTTLS is offered only when ``material``
    (``_write_tls`` output) is given.
    """

    def __init__(self, material=None):
        self.ssl_context = material and server_ssl_context(material)
        self.commands = []
        self.ehlo_names = []
        self.messages = []
        self.upgrades = []
        self.port = None
        self._server = None

    async def __aenter__(self):
        self._server = await asyncio.get_running_loop().create_server(
            lambda: _FakeEsmtp(self), "127.0.0.1", 0
        )
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc_info):
        await asyncio.gather(*self.upgrades, return_exceptions=True)
        self._server.close()
        await self._server.wait_closed()


class _FakeEsmtp(asyncio.Protocol):
    """One connection to a :class:`_FakeEsmtpServer`."""

    def __init__(self, server):
        self.server = server
        self.transport = None
        self.buffer = b""
        self.data = None  # message lines, inside DATA
        self.tls = False
        self.upgrading = False

    def connection_made(self, transport):
        self.transport = transport
        self._reply(b"220 fake ESMTP")

    def data_received(self, data):
        self.buffer += data
        self._drain()

    def _drain(self):
        # lines that arrive mid-handshake wait for the TLS transport
        while not self.upgrading and b"\r\n" in self.buffer:
            line, self.buffer = self.buffer.split(b"\r\n", 1)
            self._handle(line)

    def _handle(self, line):
        if self.data is not None:
            if line == b".":
                self.server.messages.append(
                    (b"\r\n".join(self.data), self.tls)
                )
                self.data = None
                self._reply(b"250 queued")
            else:
                self.data.append(line)
            return
        word, _, argument = line.partition(b" ")
        verb = word.upper().decode()
        self.server.commands.append(verb)
        if verb == "EHLO":
            self.server.ehlo_names.append(argument.decode())
        if verb == "EHLO" and self.server.ssl_context and not self.tls:
            self._reply(b"250-fake\r\n250 STARTTLS")
        elif verb == "STARTTLS":
            self._reply(b"220 ready")
            self.upgrading = True
            self.server.upgrades.append(
                asyncio.ensure_future(self._upgrade())
            )
        elif verb == "DATA":
            self.data = []
            self._reply(b"354 go ahead")
        else:
            self._reply(b"250 ok")

    def _reply(self, text):
        self.transport.write(text + b"\r\n")

    async def _upgrade(self):
        self.transport = await asyncio.get_running_loop().start_tls(
            self.transport, self, self.server.ssl_context, server_side=True
        )
        self.tls = True
        self.upgrading = False
        self._drain()


@pytest.fixture(autouse=True)
def smtp_client_name(monkeypatch):
    """Pin the dotted host name mail reports give in EHLO.

    A report then skips the lookup of the runner's own name, which takes 35
    seconds or more on GitHub's macOS runners.
    """
    monkeypatch.setattr(cronstable.job, "gethostname", lambda: "client.test")
    return "client.test"


@pytest.mark.parametrize(
    ("system_name", "ehlo_name", "lookups"),
    [
        # A dotted hostname goes out as is, without a lookup.
        ("client.example.test", "client.example.test", []),
        # The reporter looks up one without a dot, which can qualify it.
        ("client", "client.example.test", [""]),
    ],
)
async def test_mail_report_ehlo_names_the_host(
    monkeypatch, system_name, ehlo_name, lookups
):
    looked_up = []

    def getfqdn(name=""):
        looked_up.append(name)
        return "client.example.test"

    monkeypatch.setattr(cronstable.job, "gethostname", lambda: system_name)
    monkeypatch.setattr(socket, "getfqdn", getfqdn)
    job_config, report = _mail_report_config()
    job = _mail_job_mock(job_config)
    async with _FakeEsmtpServer() as server:
        report["mail"].update(smtpHost="127.0.0.1", smtpPort=server.port)
        await cronstable.job.MailReporter().report(False, job, report)

    assert server.ehlo_names == [ehlo_name]
    assert looked_up == lookups
    assert len(server.messages) == 1


@pytest.mark.parametrize("own_name", ["client.test", "client"])
def test_mail_reports_hold_up_no_other_lookup_or_thread(monkeypatch, own_name):
    # While a name server is down, more mail reports wait than any pool has
    # threads, so they share a lookup.  A host whose name has no dot is looked
    # up before the server.
    job_config, report = _mail_report_config()
    job = _mail_job_mock(job_config)
    answer = threading.Event()
    waiting = []

    def wait():
        waiting.append(1)
        answer.wait()
        raise socket.gaierror

    def getaddrinfo(host, port, *, flags=0, **kwargs):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        return [host] if host == "hooks.test" else wait()

    monkeypatch.setattr(cronstable.job, "gethostname", lambda: own_name)
    monkeypatch.setattr(socket, "getfqdn", wait)
    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)

    async def run():
        loop = asyncio.get_running_loop()
        blocked = [
            loop.create_task(
                cronstable.job.MailReporter().report(False, job, report)
            )
            for _ in range(main._MAX_EXECUTOR_WORKERS + 1)
        ]
        threads = main.executor_workers()
        try:
            async with asyncio.timeout(10):
                while not waiting:
                    await asyncio.sleep(0.01)
                await asyncio.to_thread(bool)
                # A full default pool doesn't hold up a lookup either.
                for _ in range(threads):
                    blocked.append(loop.run_in_executor(None, answer.wait))
                found = await loop.getaddrinfo("hooks.test", 80)
                numeric = socket.NI_NUMERICHOST | socket.NI_NUMERICSERV
                name = await loop.getnameinfo(("127.0.0.1", 80), numeric)
            assert found == ["hooks.test"]
            assert name == ("127.0.0.1", "80")
            assert waiting == [1]
        finally:
            answer.set()
            await asyncio.gather(*blocked, return_exceptions=True)

    loop = asyncio.new_event_loop()
    cron = SimpleNamespace(config_arg=None, run=run)
    try:
        main._run_daemon(cron, loop, shutdown_handlers=False)
    finally:
        loop.close()


async def test_equal_name_lookups_share_one(monkeypatch, caplog):
    answer = threading.Event()
    asked = []

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            if host == "192.0.2.1":
                return [host]
            raise socket.gaierror
        asked.append(host)
        if (port, flags) != (80, 0):
            return [port, flags]
        answer.wait(30)
        if host == "down.test":
            raise socket.gaierror
        return [host]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    lookups = [
        loop.create_task(loop.getaddrinfo("up.test", 80)) for _ in range(3)
    ]
    try:
        for _ in range(2):
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.05):
                    await loop.getaddrinfo("down.test", 80)
        # uvloop asks for each address that it connects to.
        assert await loop.getaddrinfo("192.0.2.1", 80) == ["192.0.2.1"]
        await _wait_until(lambda: len(asked) == 2)
        # Another port or other flags have another answer.
        assert await loop.getaddrinfo("up.test", 443) == [443, 0]
        assert await loop.getaddrinfo("up.test", 80, flags=1) == [80, 1]
        lookups.pop().cancel()
    finally:
        answer.set()
    one, two = await asyncio.gather(*lookups)
    assert one == two == ["up.test"]
    assert one is not two
    assert sorted(asked) == ["down.test", *["up.test"] * 3]
    await asyncio.sleep(0.05)
    async with asyncio.timeout(10):
        while len(asked) == 4:  # the next caller asks again
            with pytest.raises(socket.gaierror):
                await loop.getaddrinfo("down.test", 80)
    gc.collect()
    assert not caplog.records
    await _lookup_threads_end()


async def _lookup_threads_end():
    # A container's process limit counts the threads.
    await _wait_until(
        lambda: not [
            thread
            for thread in threading.enumerate()
            if thread.name.startswith("cronstable-names")
        ]
    )


async def test_name_lookups_that_hang(monkeypatch):
    monkeypatch.setattr(main, "_MAX_LOOKUP_THREADS", 4)
    answer = threading.Event()
    hung = []

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        if host != "up.test" and (host != "once.test" or host not in hung):
            hung.append(host)
            answer.wait(30)
        return [host]

    def look_up(host):
        return loop.create_task(loop.getaddrinfo(host, 80))

    async def give_up(host):
        nonlocal late
        lookup = look_up(host)
        await asyncio.sleep(0)
        await _wait_until(lambda: host in hung)
        late += 61
        with pytest.raises(socket.gaierror):
            await lookup

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    late = 0
    clock = loop.time
    monkeypatch.setattr(loop, "time", lambda: clock() + late)
    try:
        await give_up("once.test")
        # The next caller asks again.
        assert await look_up("once.test") == ["once.test"]
        for _ in range(3):
            await give_up("hangs.test")
        # Half of the threads stay free for other names.
        assert hung == ["once.test", "hangs.test"]
        assert await look_up("up.test") == ["up.test"]
        # The threads that hang count too.
        lookups = [look_up(f"{number}.test") for number in range(3)]
        await _wait_until(lambda: len(hung) == 4)
        await asyncio.sleep(0.05)
        assert len(hung) == 4
    finally:
        answer.set()
    await asyncio.gather(*lookups)
    await _lookup_threads_end()


@pytest.mark.parametrize("over", [True, False])
async def test_name_lookups_after_a_shared_error(monkeypatch, over):
    asked, answer = [], threading.Event()

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        asked.append(host)
        answer.wait(30)
        if len(asked) == 1 or not over:
            raise socket.gaierror(socket.EAI_AGAIN, "down")
        return [host]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    lookups = asyncio.gather(
        *(loop.getaddrinfo("mail.test", 25) for _ in range(4)),
        return_exceptions=True,
    )
    await _wait_until(lambda: asked)
    answer.set()
    first, *others = await lookups
    assert isinstance(first, socket.gaierror)
    # They came after the lookup had begun, so its error can be out of date.
    for found in others:
        assert found == ["mail.test"] if over else isinstance(found, OSError)
    assert len(asked) == 2


async def test_a_late_answer_keeps_the_newer_name_lookup(monkeypatch):
    answers = [threading.Event(), threading.Event()]
    asked = []

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        asked.append(host)
        number = len(asked)
        answers[number - 1].wait(30)
        return [number]

    def look_up():
        return loop.create_task(loop.getaddrinfo("mail.test", 25))

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    late = 0
    clock = loop.time
    monkeypatch.setattr(loop, "time", lambda: clock() + late)
    try:
        first = look_up()
        await _wait_until(lambda: asked)
        late += 61
        with pytest.raises(socket.gaierror):
            await first
        lookups = [look_up()]
        await _wait_until(lambda: len(asked) == 2)
        answers[0].set()
        await asyncio.sleep(0.1)
        lookups.append(look_up())
        await asyncio.sleep(0.05)
        assert len(asked) == 2
    finally:
        for answer in answers:
            answer.set()
    assert await asyncio.gather(*lookups) == [[2], [2]]


async def test_name_lookups_while_no_thread_can_start(monkeypatch, caplog):
    # for example, because a job uses up a container's process limit
    asked, answer, second = [], threading.Event(), threading.Event()

    def refuse(thread):
        raise RuntimeError("can't start new thread")

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        asked.append(host)
        if host == "down.test":
            answer.wait(30)
        elif host == "2.hooks":
            second.set()
        elif host == "1.hooks":
            second.wait(30)  # The other one has a thread, too.
        return [host, threading.current_thread().name]

    def look_up(*names):
        return [loop.create_task(loop.getaddrinfo(n, 80)) for n in names]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    late = 0
    clock = loop.time
    monkeypatch.setattr(loop, "time", lambda: clock() + late)
    names = [f"{number}.test" for number in range(3)]
    other = asyncio.new_event_loop()
    try:
        with monkeypatch.context() as patch:
            patch.setattr(threading.Thread, "start", refuse)
            main._separate_name_lookups(other)  # a daemon starts even then
            found = await asyncio.gather(*look_up(*names))
            assert [name for name, _thread in found] == names
            down, *waiting = look_up("down.test", "1.hooks", "2.hooks")
            await _wait_until(lambda: "down.test" in asked)
        late += 5  # The spare thread is still busy.
        for name, thread in await asyncio.gather(*waiting):
            assert name.endswith("hooks")
            assert thread.startswith("cronstable-names")
    finally:
        answer.set()
        other.close()
    await down
    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", refuse)
        await loop.getaddrinfo("last.test", 80)
    late += 5  # It's done, so no thread starts for it.
    await asyncio.sleep(0.05)
    await _lookup_threads_end()
    hosts = [*names, "1.hooks", "2.hooks", "down.test", "last.test"]
    assert sorted(asked) == sorted(hosts)
    assert not caplog.records


async def test_name_lookup_once_threads_can_start_again(monkeypatch):
    asked, answer = [], threading.Event()

    def refuse(thread):
        raise RuntimeError("can't start new thread")

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        asked.append(host)
        if host.endswith("down"):
            answer.wait(30)
        return [host]

    def look_up(name):
        return loop.create_task(loop.getaddrinfo(name, 80))

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    late = 0
    clock = loop.time
    monkeypatch.setattr(loop, "time", lambda: clock() + late)
    down = [look_up("1.down")]
    try:
        await _wait_until(lambda: "1.down" in asked)
        with monkeypatch.context() as patch:
            patch.setattr(threading.Thread, "start", refuse)
            down += look_up("2.down"), look_up("3.down")
            await _wait_until(lambda: "2.down" in asked)
        alert = look_up("hooks")
        # The thread that starts for it takes an older lookup.
        await _wait_until(lambda: "3.down" in asked)
        late += 5
        assert await alert == ["hooks"]
        assert not any(lookup.done() for lookup in down)
    finally:
        answer.set()
    await asyncio.gather(*down)
    await _lookup_threads_end()


async def test_name_lookup_that_its_pool_starts_no_thread_for(monkeypatch):
    # Before Python 3.13, the pool can take a busy thread for a free one.
    asked, answer, items = [], threading.Event(), []
    submit = ThreadPoolExecutor.submit

    def count(pool, item):
        items.append(item)
        return submit(pool, item)

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        asked.append(host)
        if host == "down":
            answer.wait(30)
        return [host]

    def look_up(name):
        return loop.create_task(loop.getaddrinfo(name, 80))

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    late = 0
    clock = loop.time
    monkeypatch.setattr(loop, "time", lambda: clock() + late)
    down = look_up("down")
    try:
        await _wait_until(lambda: asked)
        with monkeypatch.context() as patch:
            patch.setattr(
                ThreadPoolExecutor, "_adjust_thread_count", lambda pool: None
            )
            alert = look_up("hooks")
            await asyncio.sleep(0.05)
        assert asked == ["down"]
        late += 5
        assert await alert == ["hooks"]
        # While all of them run, no other thread starts.
        monkeypatch.setattr(ThreadPoolExecutor, "submit", count)
        for _ in range(100):
            late += 5
            await asyncio.sleep(0.001)
        assert not items
        with pytest.raises(socket.gaierror):
            await down
    finally:
        answer.set()
    await _lookup_threads_end()


async def test_name_lookup_that_waits_too_long_for_a_thread(monkeypatch):
    monkeypatch.setattr(main, "_MAX_LOOKUP_THREADS", 1)
    answer = threading.Event()
    asked, items = [], []
    submit = ThreadPoolExecutor.submit

    def count(pool, item):
        items.append(item)
        return submit(pool, item)

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        asked.append(host)
        answer.wait(30)
        return [host]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    monkeypatch.setattr(ThreadPoolExecutor, "submit", count)
    late = 0
    clock = loop.time
    monkeypatch.setattr(loop, "time", lambda: clock() + late)
    try:
        lookups = [
            loop.create_task(loop.getaddrinfo(name, 80))
            for name in ("running", "waiting", "waiting")
        ]
        await _wait_until(lambda: asked)
        for _ in range(100):
            late += 5
            lookups.append(loop.create_task(loop.getaddrinfo("waiting", 80)))
            await asyncio.sleep(0.001)
        # One that hangs for good doesn't fill the queue.
        assert items.count(items[0]) < 20
        late += 61
        for lookup in lookups:
            # not CancelledError, which would end the caller
            with pytest.raises(socket.gaierror):
                await lookup
    finally:
        answer.set()
    await _lookup_threads_end()
    assert asked == ["running"]


async def test_queued_name_lookup_ends_with_its_last_caller(monkeypatch):
    monkeypatch.setattr(main, "_MAX_LOOKUP_THREADS", 1)
    answer = threading.Event()
    asked = []

    def getaddrinfo(host, port, *, flags=0):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror
        asked.append(host)
        answer.wait(30)
        return [host]

    def look_up(*names):
        return [loop.create_task(loop.getaddrinfo(n, 80)) for n in names]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    loop = asyncio.get_running_loop()
    main._separate_name_lookups(loop)
    lookups = look_up("running")
    try:
        await _wait_until(lambda: asked)
        stays, *leave = look_up("shared", "shared", "dropped", "again")
        await asyncio.sleep(0)
        for task in leave:
            task.cancel()
        lookups += [stays, *look_up("again")]
        await asyncio.wait(leave)
    finally:
        answer.set()
    found = await asyncio.gather(*lookups)
    assert found == [["running"], ["shared"], ["again"]]
    assert asked == ["running", "shared", "again"]


@pytest.mark.parametrize("starttls", [False, True])
async def test_mail_report_starttls_follows_the_config_key(
    tmp_path, smtp_client_name, starttls
):
    # The real connect() runs against a server that offers STARTTLS, so
    # aiosmtplib's own connect-time upgrade is under test too.
    job_config, report = _mail_report_config()
    job = _mail_job_mock(job_config)
    material = _write_tls(tmp_path, cn="smtp-ca")
    async with _FakeEsmtpServer(material) as server:
        report["mail"].update(
            smtpHost="127.0.0.1",
            smtpPort=server.port,
            starttls=starttls,
            validate_certs=False,
        )
        await cronstable.job.MailReporter().report(False, job, report)

    assert server.commands.count("STARTTLS") == int(starttls)
    assert [tls for _data, tls in server.messages] == [starttls]
    assert b"To: to@example.com" in server.messages[0][0]


async def test_mail_report_starttls_fails_without_server_support(
    smtp_client_name,
):
    job_config, report = _mail_report_config()
    job = _mail_job_mock(job_config)
    async with _FakeEsmtpServer() as server:
        report["mail"].update(
            smtpHost="127.0.0.1", smtpPort=server.port, starttls=True
        )
        with pytest.raises(aiosmtplib.SMTPException, match="STARTTLS"):
            await cronstable.job.MailReporter().report(False, job, report)

    assert server.messages == []


# ---------------------------------------------------------------------------
# ShellReporter: exec-with-shell, plain-shell, spawn error, timeout
# ---------------------------------------------------------------------------


def _shell_job_mock(job_config):
    return Mock(
        config=job_config,
        stdout="out",
        stderr="err",
        retcode=1,
        fail_reason="boom",
        failed=True,
        resource_usage=None,
        # a real RunningJob always carries these; set them so the mock encodes
        # to strings in the reporter's child env rather than raw Mock objects.
        run_id="run-mock",
        started_at=datetime(2026, 7, 22, 3, 0, 0, tzinfo=UTC),
    )


async def test_shell_report_exec_with_explicit_shell(tmp_path):
    # an explicit `shell` on a string command routes through the exec branch as
    # [shell, "-c", command]; using the test interpreter as the shell keeps
    # this deterministic on every platform.
    marker = tmp_path / "ran"
    conf = cronstable.config.parse_config_string(_SHELL_JOB, "")
    report = conf.jobs[0].onFailure["report"]
    report["shell"]["shell"] = PYTHON
    report["shell"]["command"] = (
        "import pathlib; pathlib.Path({}).write_text('ok')".format(
            repr(str(marker))
        )
    )
    job = _shell_job_mock(conf.jobs[0])

    await cronstable.job.ShellReporter().report(
        False, job, conf.jobs[0].onFailure["report"]
    )

    assert marker.read_text() == "ok"  # the exec branch really ran the command


async def test_shell_report_plain_shell_nonzero_is_logged(caplog):
    # with no explicit shell, a string command runs through the plain-shell
    # branch (create_subprocess_shell); a nonzero exit is logged, not raised.
    # `exit 3` is valid in both POSIX sh and Windows cmd.
    conf = cronstable.config.parse_config_string(_SHELL_JOB, "")
    report = conf.jobs[0].onFailure["report"]
    report["shell"]["shell"] = ""
    report["shell"]["command"] = "exit 3"
    job = _shell_job_mock(conf.jobs[0])

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cronstable.job.ShellReporter().report(
            False, job, conf.jobs[0].onFailure["report"]
        )

    assert any("return code 3" in rec.getMessage() for rec in caplog.records)


async def test_shell_report_spawn_error_is_logged(caplog):
    # a missing reporter binary raises FileNotFoundError (an OSError) at spawn;
    # the reporter logs it and returns rather than crashing the reaper.
    conf = cronstable.config.parse_config_string(_SHELL_JOB, "")
    report = conf.jobs[0].onFailure["report"]
    report["shell"]["command"] = ["cronstable-no-such-reporter-binary-xyz"]
    job = _shell_job_mock(conf.jobs[0])

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cronstable.job.ShellReporter().report(
            False, job, conf.jobs[0].onFailure["report"]
        )

    assert any(
        "Error executing shell reporter" in rec.getMessage()
        for rec in caplog.records
    )


async def test_shell_report_timeout_kills_hanging_reporter(caplog):
    # a reporter command that never exits is killed once its timeout trips, and
    # report() returns instead of wedging the reaper.
    conf = cronstable.config.parse_config_string(_SHELL_JOB, "")
    report = conf.jobs[0].onFailure["report"]
    report["shell"]["shell"] = PYTHON
    report["shell"]["command"] = "import time; time.sleep(120)"
    report["shell"]["timeout"] = 0.5
    job = _shell_job_mock(conf.jobs[0])

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await asyncio.wait_for(
            cronstable.job.ShellReporter().report(
                False, job, conf.jobs[0].onFailure["report"]
            ),
            30,
        )

    assert any(
        "did not finish within" in rec.getMessage() for rec in caplog.records
    )


async def test_shell_report_timeout_direct_kill_fallback(monkeypatch, caplog):
    # when the reporter times out and its process group cannot be signalled
    # (kill_process_group returns False), the reporter falls back to killing
    # the direct child.
    async def never_signalled(pid, *, force):
        return False

    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", never_signalled
    )
    # Spy on the fallback itself. Asserting on the "did not finish within" log
    # line cannot test this: job.py emits it BEFORE the kill_process_group
    # call the patch above replaces, so such an assertion holds even with the
    # whole fallback branch deleted. It is also exactly what the sibling test
    # above asserts with no patch at all, which is what gave this one away.
    killed = []
    real_kill = asyncio.subprocess.Process.kill

    def spy_kill(self):
        killed.append(self.pid)
        return real_kill(self)

    monkeypatch.setattr(asyncio.subprocess.Process, "kill", spy_kill)

    conf = cronstable.config.parse_config_string(_SHELL_JOB, "")
    report = conf.jobs[0].onFailure["report"]
    report["shell"]["shell"] = PYTHON
    report["shell"]["command"] = "import time; time.sleep(120)"
    report["shell"]["timeout"] = 0.5
    job = _shell_job_mock(conf.jobs[0])

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await asyncio.wait_for(
            cronstable.job.ShellReporter().report(
                False, job, conf.jobs[0].onFailure["report"]
            ),
            30,
        )

    assert killed, "direct-kill fallback did not run"
    assert any(
        "did not finish within" in rec.getMessage() for rec in caplog.records
    )


# ---------------------------------------------------------------------------
# RunningJob.cancel of a live process
# ---------------------------------------------------------------------------


async def test_cancel_terminates_a_running_job():
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_sleep(30))
        + '\n    schedule: "* * * * *"\n'
    )
    await job.start()
    assert job.proc is not None
    assert job.proc.returncode is None  # still running

    await asyncio.wait_for(job.cancel(), 20)

    # the child was signalled and reaped, so it is no longer running
    assert job.proc.returncode is not None
    assert job._terminated is True
    # draining afterwards completes the run without error
    await asyncio.wait_for(job.wait(), 20)


async def test_cancel_of_an_ended_run_signals_nothing(monkeypatch):
    # A run that wait() has collected is reaped, so its group id can belong
    # to an unrelated process. cancel() leaves it alone.
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print(out="hi"))
        + '\n    schedule: "* * * * *"\n'
    )
    await job.start()
    await asyncio.wait_for(job.wait(), 20)
    assert job.stopped
    signalled = []

    async def recording(pid, *, force):
        signalled.append((pid, force))
        return True

    monkeypatch.setattr(cronstable.platform, "kill_process_group", recording)
    await job.cancel()
    assert signalled == []
    assert job._terminated is False


async def test_cancel_falls_back_to_direct_kill(monkeypatch):
    # where the process group cannot be signalled at all, cancel() must fall
    # back to the direct child: a graceful terminate (guarded against a
    # ProcessLookupError on an already-dead pid), then, after killTimeout, a
    # hard kill. Drive it with a stubbed process so the timeout/fallback
    # branches fire deterministically on every platform.
    async def never_signalled(pid, *, force):
        return False

    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", never_signalled
    )
    job = _fresh_job()
    job.config.killTimeout = 0.3

    terminate_calls = []
    kill_calls = []

    proc = Mock()
    proc.pid = 4321
    proc.returncode = None

    def terminate():
        terminate_calls.append(True)
        raise ProcessLookupError()  # already reaped: must be swallowed

    def kill():
        kill_calls.append(True)

    async def wait():
        await asyncio.sleep(30)  # never returns before killTimeout

    proc.terminate = terminate
    proc.kill = kill
    proc.wait = wait
    job.proc = proc

    await asyncio.wait_for(job.cancel(), 10)

    assert terminate_calls == [True]  # graceful terminate attempted
    assert kill_calls == [True]  # then hard-killed after the timeout
    assert job._terminated is True


def _refused_signal():
    """A signal that fails with EPERM: another user owns the process."""
    return Mock(
        side_effect=PermissionError(errno.EPERM, "Operation not permitted")
    )


def _refuse_signals(monkeypatch, popen):
    """Make the system refuse every signal to the process of ``popen``.

    Depending on the Python version, asyncio signals a POSIX child
    through its ``Popen`` object or with ``os.kill``.
    """
    kill = os.kill

    def refused(pid, sig):
        if pid == popen.pid and sig:
            raise PermissionError(errno.EPERM, "Operation not permitted")
        return kill(pid, sig)

    monkeypatch.setattr(os, "kill", refused)
    monkeypatch.setattr(popen, "terminate", _refused_signal())
    monkeypatch.setattr(popen, "kill", _refused_signal())


async def test_cancel_carries_on_when_the_system_refuses_the_signal(
    monkeypatch, caplog
):
    # The system refuses a signal to a process that another user owns (a
    # command that sudo runs): neither the group nor the direct child can
    # be signaled.  The cancel sequence completes, and the run is collected
    # with the exit code of its process once that process exits.
    job = _held_pipe_job(monkeypatch, exits=False)
    job.proc.terminate = job.proc.kill = refused = _refused_signal()
    collected = asyncio.ensure_future(job.wait())
    await asyncio.sleep(0)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await asyncio.wait_for(job.cancel(), 10)
    assert refused.call_count == 2
    assert (
        caplog.text.count("Job test: could not signal its process (pid 4321)")
        == 2
    )
    assert "did not gracefully terminate" in caplog.text
    assert job.stopped and not collected.done()
    job.proc.exit(3)
    await asyncio.wait_for(collected, 10)
    assert job.retcode == 3


async def test_execution_timeout_records_a_run_that_refuses_the_signal(
    monkeypatch, caplog
):
    # executionTimeout on such a process: the run is recorded with exit
    # code -100 while the process runs on.
    job = _held_pipe_job(monkeypatch, capture=["stdout"], exits=False)
    job.proc.terminate = job.proc.kill = refused = _refused_signal()
    job.proc.stdout.feed_data(b"kept\n")
    job.config.executionTimeout = 0.01
    job.execution_deadline = time.perf_counter()
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await asyncio.wait_for(job.wait(), 10)
    assert refused.call_count == 2
    assert caplog.text.count("could not signal its process") == 2
    assert job.retcode == -100
    assert job.stopped
    assert job.stdout == "kept\n"
    assert job.proc.returncode is None


async def test_refused_kill_at_close_leaves_no_pipe_open(monkeypatch):
    # Closing the transport of a running process sends a kill as well.
    # uvloop sends it before it closes the pipes, so a refused kill
    # leaves them open.
    job = _held_pipe_job(monkeypatch, capture=["stdout"], exits=False)
    job.proc.terminate = job.proc.kill = _refused_signal()
    job.proc.close = _refused_signal()
    job.config.executionTimeout = 0.01
    job.execution_deadline = time.perf_counter()
    await asyncio.wait_for(job.wait(), 10)
    assert job.retcode == -100
    assert job.proc._pipe.close.called


async def test_timed_out_run_of_a_real_process_that_refuses_the_signal(
    monkeypatch, caplog
):
    # The same with a real process.  Closing the transport of a running
    # process sends a kill as well, and asyncio up to Python 3.12 raises
    # the refusal from there.
    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", _never_reaches_the_group
    )
    monkeypatch.setattr(cronstable.job, "KILLED_STREAM_DRAIN_TIMEOUT", 0.25)
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_print_sleep_print("hello", 30, "world"))
        + """
    executionTimeout: 0.25
    killTimeout: 0.1
    schedule: "* * * * *"
    captureStderr: false
    captureStdout: true
"""
    )
    await job.start()
    popen = job.proc._transport._proc
    try:
        with monkeypatch.context() as refusing:
            _refuse_signals(refusing, popen)
            await _wait_until(lambda: bool(job.output.lines))
            with caplog.at_level(logging.WARNING, logger="cronstable"):
                await asyncio.wait_for(job.wait(), 20)
            assert job.proc.returncode is None
        assert job.retcode == -100
        assert job.stopped
        assert job.stdout == "hello\n"
        assert caplog.text.count("could not signal its process") == 2
    finally:
        popen.kill()
        await job.proc.wait()


async def test_cancel_windows_graceful_break_then_forced_tree_kill(
    monkeypatch,
):
    # Windows cancel is a real two-step now, mirroring POSIX: the
    # non-forced call delivers a trappable CTRL_BREAK to the job's process
    # group, and the forced taskkill /F /T tree kill runs only after
    # killTimeout. A job that exits on the break is never taskkilled while
    # alive, and the root is never separately terminated. Windows semantics
    # are simulated so the contract is enforced on every platform.
    breaks = []
    taskkills = []

    async def fake_taskkill(pid):
        alive = proc.returncode is None
        taskkills.append((pid, alive))
        if alive:
            proc.returncode = 1
        return alive  # a dead tree reads as not-signalled, like taskkill 128

    def fake_break(pid, sig):
        breaks.append((pid, sig))
        proc.returncode = 3  # the job trapped the break and chose its exit

    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", True)
    monkeypatch.setattr(cronstable.platform, "_taskkill_tree", fake_taskkill)
    monkeypatch.setattr(
        cronstable.platform.signal, "CTRL_BREAK_EVENT", 99, raising=False
    )
    monkeypatch.setattr(cronstable.platform.os, "kill", fake_break)

    job = _fresh_job()
    job.config.killTimeout = 5

    touched_root = []
    proc = Mock()
    proc.pid = 4321
    proc.returncode = None
    proc.terminate = lambda: touched_root.append("terminate")
    proc.kill = lambda: touched_root.append("kill")

    async def wait():
        while proc.returncode is None:
            await asyncio.sleep(0.01)
        return proc.returncode

    proc.wait = wait
    job.proc = proc

    await asyncio.wait_for(job.cancel(), 10)

    # the graceful break went to the group, the job exited on it, and the
    # belt-and-braces forced pass then found the tree already gone.
    assert breaks == [(4321, 99)]
    assert taskkills == [(4321, False)]
    assert touched_root == []
    assert job._terminated is True


async def test_cancel_windows_no_console_tree_kills_before_the_root_dies(
    monkeypatch,
):
    # regression, preserved from the pre-CTRL_BREAK design: where no break
    # can be delivered (a service context has no shared console), the old
    # cancel() TerminateProcess'd the direct child first, then ran
    # taskkill /T against the now-dead pid: "process not found", no
    # descendant reached, and the job's real work (a grandchild, for every
    # string-form command routed through cmd.exe /c) survived
    # executionTimeout, Replace and manual cancel alike. The degraded
    # graceful step must therefore tree-kill while the root is still alive
    # to anchor the walk, and a root the tree kill took down must not be
    # separately terminated.
    taskkills = []

    async def fake_taskkill(pid):
        alive = proc.returncode is None
        taskkills.append((pid, alive))
        if alive:
            proc.returncode = 1  # the tree kill took the root down too
        return alive  # a second pass finds the tree gone, like taskkill 128

    def no_console(pid, sig):
        raise OSError("the handle is invalid")

    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", True)
    monkeypatch.setattr(cronstable.platform, "_taskkill_tree", fake_taskkill)
    monkeypatch.setattr(
        cronstable.platform.signal, "CTRL_BREAK_EVENT", 99, raising=False
    )
    monkeypatch.setattr(cronstable.platform.os, "kill", no_console)

    job = _fresh_job()
    job.config.killTimeout = 5

    touched_root = []
    proc = Mock()
    proc.pid = 4321
    proc.returncode = None
    proc.terminate = lambda: touched_root.append("terminate")
    proc.kill = lambda: touched_root.append("kill")

    async def wait():
        while proc.returncode is None:
            await asyncio.sleep(0.01)
        return proc.returncode

    proc.wait = wait
    job.proc = proc

    await asyncio.wait_for(job.cancel(), 10)

    # the graceful-step tree kill ran first, against a LIVE root; the
    # belt-and-braces second pass then found the tree already gone.
    assert taskkills == [(4321, True), (4321, False)]
    # the root was never separately terminated or killed: the dead-tree
    # second pass falls back only when the root still has no returncode.
    assert touched_root == []
    assert job._terminated is True


# ---------------------------------------------------------------------------
# live_resources / live_resource_series
# ---------------------------------------------------------------------------


def test_live_resources_none_without_monitor():
    job = _fresh_job()
    assert job._resource_monitor is None
    assert job.live_resources() is None
    assert job.live_resource_series() is None


def test_live_resources_delegate_to_monitor():
    job = _fresh_job()
    monitor = Mock()
    monitor.snapshot.return_value = {"cpu_seconds": 1.5}
    monitor.series.return_value = [[0.0, 1.0], [1.0, 2.0]]
    job._resource_monitor = monitor

    assert job.live_resources() == {"cpu_seconds": 1.5}
    assert job.live_resource_series() == [[0.0, 1.0], [1.0, 2.0]]


# ---------------------------------------------------------------------------
# fail_reason branches
# ---------------------------------------------------------------------------


def _set_fails_when(
    job, always=False, nonzero=False, stdout=False, stderr=False
):
    job.config.failsWhen = {
        "always": always,
        "nonzeroReturn": nonzero,
        "producesStdout": stdout,
        "producesStderr": stderr,
    }


def test_fail_reason_always():
    job = _fresh_job()
    _set_fails_when(job, always=True)
    assert (
        job.fail_reason
        == "configured to mark every run as failed (failsWhen.always)"
    )
    assert job.failed is True


def test_fail_reason_nonzero_return():
    job = _fresh_job()
    _set_fails_when(job, nonzero=True)
    job.retcode = 5
    assert job.fail_reason == ("command exited with code 5")


def test_fail_reason_produces_stdout():
    job = _fresh_job()
    _set_fails_when(job, stdout=True)
    job.retcode = 0
    job.stdout = "some output\n"
    assert job.fail_reason == (
        "command wrote to stdout (configured to count as a failure)"
    )


def test_fail_reason_produces_stdout_via_discarded_count():
    # even when stdout was all discarded (over saveLimit), the discard count
    # still counts as "produced output".
    job = _fresh_job()
    _set_fails_when(job, stdout=True)
    job.retcode = 0
    job.stdout = None
    job.stdout_discarded = 3
    assert job.fail_reason == (
        "command wrote to stdout (configured to count as a failure)"
    )


def test_fail_reason_produces_stderr():
    job = _fresh_job()
    _set_fails_when(job, stderr=True)
    job.retcode = 0
    job.stderr = "an error\n"
    assert job.fail_reason == (
        "command wrote to stderr (configured to count as a failure)"
    )


def test_fail_reason_none_when_no_condition_met():
    job = _fresh_job()
    _set_fails_when(job)  # all conditions off
    job.retcode = 0
    assert job.fail_reason is None
    assert job.failed is False


# ---------------------------------------------------------------------------
# successExitCodes: the exit codes that pass failsWhen.nonzeroReturn
# ---------------------------------------------------------------------------


def _exit_codes_job(*codes):
    """A fresh job that accepts ``codes``, judged on its exit code alone."""
    job = _fresh_job()
    _set_fails_when(job, nonzero=True)
    job.config.successExitCodes = codes
    return job


def test_fail_reason_accepts_the_listed_exit_codes():
    job = _exit_codes_job(0, 1, 24)
    for retcode in (0, 1, 24):
        job.retcode = retcode
        assert job.fail_reason is None
        assert job.failed is False
    # any other code fails, and the reason names the accepted ones
    job.retcode = 2
    assert job.fail_reason == (
        "command exited with code 2 (successExitCodes accepts 0, 1, 24)"
    )
    assert job.failed is True


def test_fail_reason_names_no_codes_for_the_default_list():
    # with the default list, the reason names the exit code alone
    job = _exit_codes_job(0)
    job.retcode = 2
    assert job.fail_reason == "command exited with code 2"


def test_fail_reason_success_exit_codes_are_exact():
    # a list that leaves 0 out makes a clean exit a failure
    job = _exit_codes_job(1)
    job.retcode = 0
    assert job.fail_reason == (
        "command exited with code 0 (successExitCodes accepts 1)"
    )
    job.retcode = 1
    assert job.fail_reason is None


def test_fail_reason_listed_code_leaves_the_other_tests_in_place():
    # nonzeroReturn: false keeps its meaning: the exit code never fails
    # the run, listed or not
    job = _exit_codes_job(1)
    _set_fails_when(job, nonzero=False)
    for retcode in (0, 1, 7):
        job.retcode = retcode
        assert job.fail_reason is None
    # an accepted code passes only the exit-code test
    job = _exit_codes_job(0, 1)
    job.retcode = 1
    _set_fails_when(job, nonzero=True, stderr=True)
    job.stderr = "an error\n"
    assert job.fail_reason == (
        "command wrote to stderr (configured to count as a failure)"
    )
    _set_fails_when(job, nonzero=True, stdout=True)
    job.stdout = "some output\n"
    assert job.fail_reason == (
        "command wrote to stdout (configured to count as a failure)"
    )
    _set_fails_when(job, nonzero=True, always=True)
    assert (
        job.fail_reason
        == "configured to mark every run as failed (failsWhen.always)"
    )
    _set_fails_when(job, nonzero=True)
    assert job.fail_reason is None
    job.verification = {"outcome": "failure", "fail_reason": "check failed"}
    assert job.fail_reason == "verification failed: check failed"


def test_fail_reason_listed_code_does_not_pass_a_failed_launch():
    # A launch failure is recorded as 127, which is also the code a shell
    # exits with by itself for a command it cannot find.
    job = _exit_codes_job(0, 127)
    job.retcode = 127
    assert job.fail_reason is None
    job.start_failed = True
    assert job.fail_reason == "command exited with code 127"
    assert job.failed is True


def test_fail_reason_listed_code_does_not_pass_a_terminated_run():
    # Windows gives a terminated process exit code 1, and a command can
    # exit with a listed code from its SIGTERM handler.
    job = _exit_codes_job(0, 1)
    job.retcode = 1
    assert job.fail_reason is None
    job._terminated = True
    assert job.fail_reason == "command exited with code 1"
    # the executionTimeout code and a kill by a signal, which no list holds
    for retcode in (-100, -15, -9):
        job.retcode = retcode
        assert job.fail_reason == "command exited with code {}".format(retcode)
    # exit code 0 passes, as it does for a job that sets no list
    job.retcode = 0
    assert job.fail_reason is None
    # and fails when the list leaves it out
    job.config.successExitCodes = (1,)
    assert job.fail_reason == "command exited with code 0"


def test_fail_reason_signal_kill_fails_under_any_list():
    # a run that a signal killed has a negative code, which no list holds
    job = _exit_codes_job(0, 1)
    job.retcode = -9
    assert job.fail_reason == (
        "command exited with code -9 (successExitCodes accepts 0, 1)"
    )


def test_fail_reason_listed_code_does_not_pass_a_limits_failure():
    job = _exit_codes_job(0, 1)
    job.retcode = 1
    job.limits_record = _limits_record(memory_exceeded=True)
    assert job.fail_reason == "memory limit exceeded (64 MiB)"
    job.limits_record = _limits_record()
    assert job.fail_reason is None


def test_fail_reason_skip_code_is_decided_ahead_of_the_listed_codes():
    job = _exit_codes_job(0, 1)
    job.skip_exit_codes = (99,)
    job.retcode = 99
    assert job.skipped and job.fail_reason is None
    job.retcode = 1
    assert not job.skipped and job.fail_reason is None
    job.retcode = 2
    assert not job.skipped
    assert job.fail_reason == (
        "command exited with code 2 (successExitCodes accepts 0, 1)"
    )


def _exit_codes_run_yaml(argv, codes, extra=""):
    return (
        "jobs:\n  - name: test\n"
        + yaml_command(argv)
        + '\n    schedule: "* * * * *"\n    successExitCodes:\n'
        + "".join("      - {}\n".format(code) for code in codes)
        + extra
    )


@pytest.mark.parametrize(
    "code, codes, fail_reason",
    [
        pytest.param(1, (0, 1), None, id="listed"),
        pytest.param(0, (0, 1), None, id="zero-still-listed"),
        pytest.param(
            2,
            (0, 1),
            "command exited with code 2 (successExitCodes accepts 0, 1)",
            id="unlisted",
        ),
        pytest.param(
            0,
            (1,),
            "command exited with code 0 (successExitCodes accepts 1)",
            id="zero-left-out",
        ),
    ],
)
async def test_run_is_judged_by_its_success_exit_codes(
    code, codes, fail_reason
):
    job = _running_job(_exit_codes_run_yaml(cmd_print(code=code), codes))
    await job.start()
    await job.wait()
    assert job.retcode == code
    assert job.fail_reason == fail_reason
    assert job.failed is (fail_reason is not None)


async def test_listed_exit_code_does_not_pass_a_command_that_cannot_start():
    job = _running_job(
        _exit_codes_run_yaml(["/no/such/cronstable-test-binary"], (0, 127))
    )
    await job.start()
    await job.wait()
    assert job.start_failed and job.retcode == 127
    assert job.fail_reason == "command exited with code 127"


async def test_listed_exit_code_does_not_pass_an_execution_timeout():
    job = _running_job(
        _exit_codes_run_yaml(
            cmd_sleep(30),
            (0, 1),
            "    executionTimeout: 0.25\n    killTimeout: 1\n",
        )
    )
    await job.start()
    await job.wait()
    assert job.retcode == -100
    assert job.fail_reason == "command exited with code -100"


async def test_listed_exit_code_does_not_pass_a_cancelled_run():
    job = _running_job(
        _exit_codes_run_yaml(cmd_sleep(30), (0, 1), "    killTimeout: 1\n")
    )
    await job.start()
    collected = asyncio.ensure_future(job.wait())
    await job.cancel()
    await asyncio.wait_for(collected, 20)
    # A signal leaves a negative code on POSIX. A process that Windows
    # terminates exits with 1, which the list holds.
    assert job.retcode != 0
    assert job.fail_reason == "command exited with code {}".format(job.retcode)


# ---------------------------------------------------------------------------
# _report_common exception handling
# ---------------------------------------------------------------------------


async def test_report_common_logs_reporter_exceptions(caplog):
    job = _fresh_job()

    class BoomReporter:
        async def report(self, success, job, config):
            raise RuntimeError("kaboom")

    class OkReporter:
        def __init__(self):
            self.calls = 0

        async def report(self, success, job, config):
            self.calls += 1

    ok = OkReporter()
    # shadow the class-level REPORTERS with our fakes for this instance
    job.REPORTERS = [BoomReporter(), ok]

    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await job._report_common({}, False)

    # the raising reporter is logged, and gather still runs the other reporter
    assert ok.calls == 1
    assert any(
        "Problem reporting job" in rec.getMessage() for rec in caplog.records
    )


# ---------------------------------------------------------------------------
# fuzzing findings: unspawnable argv must not kill the scheduler, and the
# object-form schedule must not disable the shell reporter
# ---------------------------------------------------------------------------


async def test_start_failure_embedded_nul_reported_not_raised():
    # create_subprocess_exec raises ValueError('embedded null byte') for a
    # NUL in an argument -- not a SubprocessError, not an OSError -- and it
    # used to escape start() through the unguarded spawn_jobs path and kill
    # the daemon.  The crontab front end now refuses NULs at parse time, so
    # build the config directly: any future unspawnable argv must land as
    # an ordinary start failure.
    job_config = cronstable.config.JobConfig(
        cronstable.config.mergedicts(
            cronstable.config.DEFAULT_CONFIG,
            {
                "name": "nul",
                "command": "echo\x00hi",
                "schedule": "* * * * *",
            },
        )
    )
    job = cronstable.job.RunningJob(job_config, None)

    await job.start()  # must NOT raise
    assert job.proc is None
    assert job.start_failed

    await job.wait()
    assert job.retcode == 127
    assert job.failed


async def test_shell_report_runs_for_object_form_schedule(tmp_path):
    # schedule_unparsed is Union[str, dict]; the dict used to be placed
    # verbatim into the reporter's child env, dying in os.fsencode at spawn
    # -- so onFailure/onSuccess shell reports never executed for ANY job
    # whose schedule: was written in the object form.  The env value is now
    # the rendered crontab line, same as every other consumer.
    marker = tmp_path / "reporter-ran"
    conf = cronstable.config.parse_config_string(
        "jobs:\n"
        "  - name: objsched\n"
        "    command: echo hi\n"
        "    schedule:\n"
        '      minute: "*/5"\n'
        "    onFailure:\n"
        "      report:\n"
        "        shell:\n"
        '          command: "true"\n',
        "",
    )
    report = conf.jobs[0].onFailure["report"]
    report["shell"]["shell"] = PYTHON
    report["shell"]["command"] = (
        "import os, pathlib; pathlib.Path({}).write_text("
        "os.environ['CRONSTABLE_JOB_SCHEDULE'])".format(repr(str(marker)))
    )
    job = _shell_job_mock(conf.jobs[0])

    await cronstable.job.ShellReporter().report(False, job, report)

    # the reporter really ran, and saw the rendered 5-field line
    assert marker.read_text() == "*/5 * * * *"


async def test_shell_report_sees_a_reboot_nickname_as_configured(tmp_path):
    # CRONSTABLE_JOB_SCHEDULE is the schedule string as the config spells
    # it, so a reboot job written in another letter case reports that
    # spelling
    marker = tmp_path / "reporter-ran"
    conf = cronstable.config.parse_config_string(
        "jobs:\n"
        "  - name: boot\n"
        "    command: echo hi\n"
        '    schedule: "@REBOOT"\n'
        "    onFailure:\n"
        "      report:\n"
        "        shell:\n"
        '          command: "true"\n',
        "",
    )
    assert conf.jobs[0].schedule == "@reboot"
    report = conf.jobs[0].onFailure["report"]
    report["shell"]["shell"] = PYTHON
    report["shell"]["command"] = (
        "import os, pathlib; pathlib.Path({}).write_text("
        "os.environ['CRONSTABLE_JOB_SCHEDULE'])".format(repr(str(marker)))
    )
    job = _shell_job_mock(conf.jobs[0])

    await cronstable.job.ShellReporter().report(False, job, report)

    assert marker.read_text() == "@REBOOT"


# ---------------------------------------------------------------------------
# SLA breach reporting: SlaBreachContext + report_sla_breach (the onLate
# hook). The context must satisfy all four reporters without a RunningJob.
# ---------------------------------------------------------------------------


_SLA_MAIL_JOB = """
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    sla:
      lateAfterSeconds: 120
    onLate:
      report:
        mail:
          from: example@foo.com
          to: example@bar.com
          smtpHost: smtp1
          smtpPort: 1025
"""

_SLA_SHELL_JOB = """
jobs:
  - name: test
    command: echo the-command
    schedule: "*/5 * * * *"
    sla:
      lateAfterSeconds: 120
    onLate:
      report:
        shell:
          command: "true"
"""

_SLA_PLAIN_JOB = """
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    sla:
      maxRuntimeSeconds: 60
"""


def _breach_ctx(job_config, check="lateAfter"):
    return cronstable.job.SlaBreachContext(
        job_config,
        check=check,
        threshold_seconds=120,
        observed_seconds=300.5,
        last_success_at="2020-01-01T10:00:00+00:00",
    )


def test_sla_breach_context_full_template_var_contract(monkeypatch):
    # the full standard key set with None/False fills, so operator templates
    # written for onFailure render unchanged on onLate, plus the breach vars.
    # A sentinel host pins where `host` comes from (asserting against
    # report_hostname()'s own expression would prove nothing). Set before the
    # context is built: SlaBreachContext captures env at construction.
    monkeypatch.setenv("HOSTNAME", "host-sentinel-2")
    conf = cronstable.config.parse_config_string(_SLA_MAIL_JOB, "")
    ctx = _breach_ctx(conf.jobs[0])
    tv = ctx.template_vars
    assert set(tv) == {
        "verification",
        "name",
        "success",
        "fail_reason",
        "stdout",
        "stderr",
        "exit_code",
        "command",
        "shell",
        "environment",
        "host",
        "schedule",
        "started_at",
        "run_id",
        "cpu_seconds",
        "cpu_user_seconds",
        "cpu_system_seconds",
        "max_rss_bytes",
        "limits",
        "sla_check",
        "threshold_seconds",
        "observed_seconds",
        "last_success_at",
    }
    assert tv["name"] == "test"
    assert tv["success"] is False
    assert tv["fail_reason"] == "sla: lateAfter breached"
    assert tv["stdout"] is None
    assert tv["stderr"] is None
    assert tv["exit_code"] is None
    assert tv["cpu_seconds"] is None
    assert tv["max_rss_bytes"] is None
    assert tv["limits"] is None
    # a breach describes a job that did NOT run: no start instant, no run id.
    assert tv["started_at"] is None
    assert tv["run_id"] is None
    assert tv["host"] == "host-sentinel-2"
    assert tv["schedule"] == "* * * * *"
    assert tv["sla_check"] == "lateAfter"
    assert tv["threshold_seconds"] == 120
    assert tv["observed_seconds"] == 300.5
    assert tv["last_success_at"] == "2020-01-01T10:00:00+00:00"
    # HOSTNAME rides env so the default sentry fingerprint's
    # {{ environment.HOSTNAME }} line keeps its host dimension.
    assert tv["environment"]["HOSTNAME"] == "host-sentinel-2"
    # the explicit run-shaped fills the reporters read directly
    assert ctx.failed is True
    assert ctx.retcode is None
    assert ctx.resource_usage is None
    assert ctx.limits_record is None
    assert ctx.stdout_discarded == 0
    assert ctx.stderr_discarded == 0


async def test_sla_breach_mail_report_renders_late_templates():
    # the onLate defaults swap the completed/failed wording for the overdue
    # templates; success=False means the empty-body suppression cannot bite.
    conf = cronstable.config.parse_config_string(_SLA_MAIL_JOB, "")
    job_config = conf.jobs[0]
    ctx = _breach_ctx(job_config)

    messages_sent = []

    async def connect(self):
        pass

    async def send_message(self, message):
        messages_sent.append(message)

    with (
        patch("aiosmtplib.SMTP.connect", connect),
        patch("aiosmtplib.SMTP.send_message", send_message),
    ):
        await cronstable.job.MailReporter().report(
            False, ctx, job_config.onLate["report"]
        )

    assert len(messages_sent) == 1
    message = messages_sent[0]
    assert message["Subject"] == "Cron job 'test' is overdue (lateAfter)"
    body = message.get_payload()
    assert "SLA check: lateAfter" in body
    assert "Threshold: 120 seconds" in body
    assert "Observed: 300.5 seconds" in body
    assert "Last success: 2020-01-01T10:00:00+00:00" in body


async def test_sla_breach_mail_body_without_last_success():
    conf = cronstable.config.parse_config_string(_SLA_MAIL_JOB, "")
    job_config = conf.jobs[0]
    ctx = cronstable.job.SlaBreachContext(
        job_config,
        check="maxTimeSinceSuccess",
        threshold_seconds=3600,
        observed_seconds=7200.0,
        last_success_at=None,
    )

    messages_sent = []

    async def connect(self):
        pass

    async def send_message(self, message):
        messages_sent.append(message)

    with (
        patch("aiosmtplib.SMTP.connect", connect),
        patch("aiosmtplib.SMTP.send_message", send_message),
    ):
        await cronstable.job.MailReporter().report(
            False, ctx, job_config.onLate["report"]
        )

    (message,) = messages_sent
    assert message["Subject"] == (
        "Cron job 'test' is overdue (maxTimeSinceSuccess)"
    )
    assert "Last success: (none recorded)" in message.get_payload()


async def test_sla_breach_shell_report_exports_sla_env(monkeypatch):
    for key in [k for k in os.environ if k.startswith("CRONSTABLE_")]:
        monkeypatch.delenv(key, raising=False)

    captured = {}

    async def fake_create(*args, **kwargs):
        captured["env"] = kwargs["env"]
        proc = Mock()

        async def wait():
            return 0

        proc.wait = wait
        return proc

    monkeypatch.setattr("asyncio.create_subprocess_shell", fake_create)
    monkeypatch.setattr("asyncio.create_subprocess_exec", fake_create)

    conf = cronstable.config.parse_config_string(_SLA_SHELL_JOB, "")
    job_config = conf.jobs[0]
    ctx = _breach_ctx(job_config)
    await cronstable.job.ShellReporter().report(
        False, ctx, job_config.onLate["report"]
    )

    env = captured["env"]
    assert env["CRONSTABLE_SLA_CHECK"] == "lateAfter"
    assert env["CRONSTABLE_SLA_THRESHOLD_SECONDS"] == "120"
    assert env["CRONSTABLE_SLA_OBSERVED_SECONDS"] == "300.5"
    assert env["CRONSTABLE_LAST_SUCCESS_AT"] == "2020-01-01T10:00:00+00:00"
    # the run-shaped variables render the breach context faithfully: failed
    # with the sla fail_reason, no retcode ("None" per str(None)), no output
    assert env["CRONSTABLE_FAILED"] == "1"
    assert env["CRONSTABLE_RETCODE"] == "None"
    assert env["CRONSTABLE_FAIL_REASON"] == "sla: lateAfter breached"
    assert env["CRONSTABLE_STDOUT"] == ""
    assert env["CRONSTABLE_STDERR"] == ""
    assert env["CRONSTABLE_CPU_SECONDS"] == ""


async def test_sla_breach_webhook_report_default_late_body():
    import json

    server = _WebhookServer()
    async with server as url:
        conf = cronstable.config.parse_config_string(
            f"""
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    sla:
      lateAfterSeconds: 120
    onLate:
      report:
        webhook:
          url:
            value: {url}
""",
            "",
        )
        job_config = conf.jobs[0]
        ctx = _breach_ctx(job_config)
        await cronstable.job.WebhookReporter().report(
            False, ctx, job_config.onLate["report"]
        )

    (request,) = server.requests
    assert request["method"] == "POST"
    # the default onLate webhook body renders the overdue subject + breach
    # detail as valid JSON in the Slack-compatible {"text": ...} shape
    payload = json.loads(request["body"])
    assert set(payload.keys()) == {"text"}
    assert payload["text"].startswith("Cron job 'test' is overdue (lateAfter)")
    assert "SLA check: lateAfter" in payload["text"]
    assert "Threshold: 120 seconds" in payload["text"]


_SLA_SENTRY_JOB = """
jobs:
  - name: test
    command: ls
    schedule: "* * * * *"
    sla:
      lateAfterSeconds: 120
    onLate:
      report:
        sentry:
          dsn:
            value: http://xxx:yyy@sentry/1
"""


async def test_sla_breach_sentry_report_uses_sla_fingerprint(monkeypatch):
    # the dsn must be declared in YAML: a parsed job's unoverridden report
    # subtrees alias DEFAULT_CONFIG, so an in-place dsn write here would
    # poison every config parsed later in the process
    conf = cronstable.config.parse_config_string(_SLA_SENTRY_JOB, "")
    job_config = conf.jobs[0]
    ctx = _breach_ctx(job_config)

    transports = []

    class FakeSentryTransport:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs
            self.messages_sent = []
            options = args[0] if args else kwargs.get("options", {})
            dsn = options.get("dsn")
            self.parsed_dsn = Dsn(dsn) if dsn else None

        def capture_envelope(self, envelope):
            event = envelope.get_event()
            if event is not None:
                self.messages_sent.append(event)

        def capture_event(self, event_opt):
            self.messages_sent.append(event_opt)

        def record_lost_event(self, *args, **kwargs):
            pass

        def is_healthy(self):
            return True

        def kill(self):
            pass

        def flush(self, *args, **kwargs):
            pass

    def make_transport(*args, **kwargs):
        transport = FakeSentryTransport(*args, **kwargs)
        transports.append(transport)
        return transport

    monkeypatch.setattr("sentry_sdk.client.make_transport", make_transport)

    await cronstable.job.SentryReporter().report(
        False, ctx, job_config.onLate["report"]
    )

    messages_sent = [
        msg for transport in transports for msg in transport.messages_sent
    ]
    assert len(messages_sent) == 1
    msg = messages_sent[0]
    # breaches group under their own default fingerprint, never folded into
    # this job's run failures, and success=False defaults the level to error
    assert msg["fingerprint"] == ["cronstable", "sla", "test"]
    assert msg["level"] == "error"
    assert msg["extra"]["job"] == "test"
    assert msg["extra"]["exit_code"] is None
    assert msg["extra"]["success"] is False


async def test_report_sla_breach_runs_all_four_real_reporters():
    # every real reporter accepts the context and early-returns on its null
    # default config: the whole default onLate block is a safe no-op.
    conf = cronstable.config.parse_config_string(_SLA_PLAIN_JOB, "")
    job_config = conf.jobs[0]
    ctx = _breach_ctx(job_config, check="maxRuntime")
    await cronstable.job.report_sla_breach(ctx, job_config.onLate["report"])


async def test_report_sla_breach_gathers_and_logs_exceptions(
    monkeypatch, caplog
):
    conf = cronstable.config.parse_config_string(_SLA_PLAIN_JOB, "")
    ctx = _breach_ctx(conf.jobs[0], check="maxRuntime")

    calls = []

    class BoomReporter:
        async def report(self, success, job, config):
            raise RuntimeError("kaboom")

    class OkReporter:
        async def report(self, success, job, config):
            calls.append((success, job, config))

    monkeypatch.setattr(
        cronstable.job.RunningJob, "REPORTERS", [BoomReporter(), OkReporter()]
    )
    report_config = {"marker": True}
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        await cronstable.job.report_sla_breach(ctx, report_config)

    # success=False throughout, the config passed along verbatim, and the
    # raising reporter logged without stopping the others
    assert calls == [(False, ctx, report_config)]
    assert any(
        "Problem reporting job" in rec.getMessage() for rec in caplog.records
    )


async def test_reporter_fromfile_secret_resolves_off_the_event_loop():
    # The reporters run from the completion path, so an ordinary open+read
    # of a fromFile secret on a hung mount (a Kubernetes secret volume,
    # NFS) blocked the whole scheduler. Same offload rule the launch path
    # already applied via jobapi.stage_secrets: only a file source pays
    # the thread hop.
    import threading

    loop_thread = threading.get_ident()
    seen = {}
    real = cronstable.job._resolve_secret

    def recording(spec, what):
        seen[what] = threading.get_ident()
        return real(spec, what)

    original = cronstable.job._resolve_secret
    cronstable.job._resolve_secret = recording
    try:
        with tempfile.NamedTemporaryFile(
            "w", suffix=".secret", delete=False
        ) as fobj:
            fobj.write("https://hooks.example/abc")
            path = fobj.name
        try:
            got = await cronstable.job._resolve_secret_async(
                {"value": None, "fromFile": path, "fromEnvVar": None},
                "webhook.url",
            )
            assert got == "https://hooks.example/abc"
            assert seen["webhook.url"] != loop_thread  # a worker thread
            # a value source is cheaper than the hop, so it stays inline
            got = await cronstable.job._resolve_secret_async(
                {"value": "inline", "fromFile": None, "fromEnvVar": None},
                "sentry.dsn",
            )
            assert got == "inline"
            assert seen["sentry.dsn"] == loop_thread
        finally:
            os.unlink(path)
    finally:
        cronstable.job._resolve_secret = original


# ---------------------------------------------------------------------------
# The PyInstaller scrub: what a frozen daemon's children inherit.
#
# A frozen daemon's environ carries the bootloader's _PYI_* process-linkage
# vars (and rewritten loader paths on POSIX). Inherited through a job's
# shell, they make any frozen binary the job invokes refuse to start with
# "parent process has different executable": on the packaged builds that is
# every `cronstable state|cursor|lock|xcom|secret` call, dying before the
# subcommand runs and usually silently (`|| true` swallows it). These tests
# pin the scrub, the spawn gate that applies it to jobs with no custom
# environment, and the report-template invariant that gate must keep.
# ---------------------------------------------------------------------------

_PYI_ENV = {
    "_PYI_ARCHIVE_FILE": "/opt/homebrew/bin/cronstable",
    "_PYI_APPLICATION_HOME_DIR": "/tmp/_MEI123",
    "_PYI_PARENT_PROCESS_LEVEL": "1",
}

_PLAIN_JOB = (
    "jobs:\n"
    "  - name: t\n"
    "    command: echo hi\n"
    '    schedule: "* * * * *"\n'
    "    captureStdout: false\n"
    "    captureStderr: false\n"
)


def _spawn_recorder(monkeypatch):
    """Both spawn callables faked; returns the list of (kind, kwargs)."""
    captured = []

    def _recorder(kind):
        async def fake_spawn(*args, **kwargs):
            captured.append((kind, kwargs))
            proc = Mock(stdout=None, stderr=None)

            async def wait():
                return 0

            proc.wait = wait
            return proc

        return fake_spawn

    monkeypatch.setattr("asyncio.create_subprocess_exec", _recorder("exec"))
    monkeypatch.setattr("asyncio.create_subprocess_shell", _recorder("shell"))
    return captured


def test_fixup_pyinstaller_env_strips_linkage_vars():
    env = {"PATH": "/usr/bin", "CRONSTABLE_STATE_URL": "http://l", **_PYI_ENV}
    cronstable.job.fixup_pyinstaller_env(env)
    assert env == {"PATH": "/usr/bin", "CRONSTABLE_STATE_URL": "http://l"}


def test_fixup_pyinstaller_env_strips_without_frozen():
    # the daemon itself need not be frozen: _PYI_* inherited from a frozen
    # ancestor is equally poisonous to any frozen binary a job launches.
    assert not getattr(sys, "frozen", False)
    env = dict(_PYI_ENV)
    cronstable.job.fixup_pyinstaller_env(env)
    assert env == {}


@pytest.mark.skipif(IS_WINDOWS, reason="loader-path restore is POSIX only")
def test_fixup_pyinstaller_env_frozen_restores_loader_paths(monkeypatch):
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    env = {
        "LD_LIBRARY_PATH": "/tmp/_MEI123",
        "LD_LIBRARY_PATH_ORIG": "/opt/lib",
        **_PYI_ENV,
    }
    cronstable.job.fixup_pyinstaller_env(env)
    assert env["LD_LIBRARY_PATH"] == "/opt/lib"
    # no _ORIG recorded: emptied rather than left pointing at the bundle
    assert env["LIBPATH"] == ""
    assert [k for k in env if k.startswith("_PYI_")] == []


def test_pyinstaller_env_leaks_tracks_environ(monkeypatch):
    for key in [k for k in os.environ if k.startswith("_PYI_")]:
        monkeypatch.delenv(key)
    assert not cronstable.job.pyinstaller_env_leaks()
    monkeypatch.setenv("_PYI_PARENT_PROCESS_LEVEL", "1")
    assert cronstable.job.pyinstaller_env_leaks()


def test_pyinstaller_env_leaks_true_when_frozen(monkeypatch):
    for key in [k for k in os.environ if k.startswith("_PYI_")]:
        monkeypatch.delenv(key)
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    assert cronstable.job.pyinstaller_env_leaks()


async def test_spawn_scrubs_env_for_plain_jobs_on_leak(monkeypatch):
    # no environment:/extra_env, but _PYI_* in the daemon's environ: the
    # spawn must pass an explicit scrubbed env rather than let the child
    # inherit the leak.
    captured = _spawn_recorder(monkeypatch)
    monkeypatch.setenv("_PYI_PARENT_PROCESS_LEVEL", "1")
    monkeypatch.setenv("_PYI_ARCHIVE_FILE", "/bin/cronstable")
    job = _running_job(_PLAIN_JOB)
    await job.start()
    _kind, kwargs = captured[-1]
    env = kwargs["env"]
    assert [k for k in env if k.startswith("_PYI_")] == []
    assert env["PATH"] == os.environ["PATH"]
    # report templates keep `environment: None` for a job that set none
    assert job.env is None


async def test_spawn_keeps_plain_inherit_without_leak(monkeypatch):
    # unfrozen and clean: no env kwarg at all, the child keeps inheriting
    # the daemon's environ byte for byte as it always has.
    captured = _spawn_recorder(monkeypatch)
    for key in [k for k in os.environ if k.startswith("_PYI_")]:
        monkeypatch.delenv(key)
    job = _running_job(_PLAIN_JOB)
    await job.start()
    _kind, kwargs = captured[-1]
    assert "env" not in kwargs


async def test_spawn_config_environment_wins_over_scrub(monkeypatch):
    # explicit environment: entries overlay after the strip, so a job can
    # still set a _PYI_* var deliberately; self.env keeps feeding templates.
    captured = _spawn_recorder(monkeypatch)
    monkeypatch.setenv("_PYI_PARENT_PROCESS_LEVEL", "1")
    job = _running_job(
        _PLAIN_JOB + "    environment:\n"
        "      - key: _PYI_PARENT_PROCESS_LEVEL\n"
        "        value: '7'\n"
    )
    await job.start()
    _kind, kwargs = captured[-1]
    assert kwargs["env"]["_PYI_PARENT_PROCESS_LEVEL"] == "7"
    assert job.env is kwargs["env"]


async def test_shell_reporter_env_scrubbed(monkeypatch):
    # reporter commands launch frozen binaries too; same scrub as jobs.
    captured = _spawn_recorder(monkeypatch)
    monkeypatch.setenv("_PYI_ARCHIVE_FILE", "/bin/cronstable")
    conf = cronstable.config.parse_config_string(
        """
jobs:
  - name: test
    command: foo
    schedule: "* * * * *"
    onFailure:
      report:
        shell:
          command: echo done
""",
        "",
    )
    job_config = conf.jobs[0]
    job = Mock(
        config=job_config,
        stdout="out",
        stderr="err",
        retcode=1,
        fail_reason="",
        failed=True,
        run_id="r",
        started_at=None,
        resource_usage=None,
    )
    await cronstable.job.ShellReporter().report(
        False, job, job_config.onFailure["report"]
    )
    env = captured[-1][1]["env"]
    assert env["CRONSTABLE_JOB_NAME"] == "test"
    assert [k for k in env if k.startswith("_PYI_")] == []


# ---------------------------------------------------------------------------
# resourceLimits: how a run uses its container.
#
# A fake backend stands behind a real LimitsManager, installed with
# limits.set_manager and restored afterwards, so nothing here creates a
# cgroup or a Job Object (the real Linux backend would move the pytest
# process into a delegated cgroup).  tests/test_limits_live.py runs the same
# paths on real kernels.
# ---------------------------------------------------------------------------

MIB = 1024 * 1024
_ALL_CAPS = frozenset({"cpu", "memory", "processes"})
_NO_CAPTURE = "    captureStdout: false\n    captureStderr: false\n"
_REFUSED = (
    "resource limits could not be enforced: {} "
    "(resourceLimits.required is set)"
)


class _Join:
    """The fake Linux ``preexec_fn``: joins, then calls the wrapped hook."""

    def __init__(self, events, then):
        self.events = events
        self.then = then

    def __call__(self):
        self.events.append("join")
        if self.then is not None:
            self.then()


class _FakeContainer:
    """One run's container (the backend interface); records its calls."""

    def __init__(self, backend, caps):
        self.backend = backend
        self.applied = frozenset(
            r for r in limits.RESOURCES if getattr(caps, r) is not None
        )
        self.unenforced = {}
        self.calls = []
        self.stats = dict(backend.stats)

    def spawn_kwargs(self, kwargs, *, required):
        self.calls.append(("spawn_kwargs", required))
        if self.backend.mode == "linux":
            kwargs["preexec_fn"] = _Join(
                self.backend.events, kwargs.get("preexec_fn")
            )
        elif self.backend.mode == "windows":
            cronstable.platform.suspend_at_spawn(kwargs, windows=True)

    def attach(self, pid, *, required):
        self.calls.append(("attach", pid, required))
        loses = self.backend.attach_loses
        if loses and required:
            return next(iter(loses.values()))
        self.unenforced.update(loses or {})
        return None

    def abort(self):
        self.calls.append(("abort",))
        self.unenforced.update(self.backend.abort_loses or {})

    def kill(self):
        self.calls.append(("kill",))
        return self.backend.kill_result

    def finish(self):
        self.calls.append(("finish",))
        gate = self.backend.finish_gate
        if gate is not None:
            assert gate.wait(10)
        return dict(self.stats)

    def members(self):
        return None

    def cpu_times(self):
        return None


class _FakeLimitsBackend:
    """A backend whose capability and container behavior tests set."""

    mechanism = "fake-mech"

    def __init__(self):
        self.cap = Capability(True, "fake-mech", _ALL_CAPS, None, None)
        # None leaves the spawn kwargs alone, so real processes can run
        self.mode = None
        self.events = []
        self.created = []
        self.attach_loses = None
        self.abort_loses = None
        self.kill_result = True
        self.finish_gate = None
        self.stats = {
            "memory_exceeded": False,
            "process_limit_hits": 0,
            "peak_memory_bytes": 4 * MIB,
            "cpu_throttled_seconds": None,
        }

    def capability(self):
        return self.cap

    def setup(self):
        return self.cap

    def create(self, caps, name, *, nice=None):
        container = _FakeContainer(self, caps)
        container.nice = nice
        self.created.append((caps, name, container))
        return container

    def collect(self):
        pass

    @property
    def container(self):
        """The only container created."""
        assert len(self.created) == 1, self.created
        return self.created[0][2]


@pytest.fixture
def fake_limits():
    backend = _FakeLimitsBackend()
    previous = limits._MANAGER
    limits.set_manager(limits.LimitsManager(backend))
    try:
        yield backend
    finally:
        limits.set_manager(previous)


def _capped_yaml(caps="      cpu: 1\n", command=None, extra=""):
    return (
        "jobs:\n  - name: capped\n"
        + yaml_command(cmd_print(out="hi") if command is None else command)
        + '\n    schedule: "* * * * *"\n'
        + extra
        + "    resourceLimits:\n"
        + caps
    )


def _fake_procs(monkeypatch, returncode=0, on_spawn=None):
    """Fake both spawns with a process (pid 4242) that exits ``returncode``.

    Returns the list of (kind, kwargs) spawned.  ``on_spawn()`` runs just
    before a spawn returns.
    """
    captured = []

    def recorder(kind):
        async def spawn(*args, **kwargs):
            captured.append((kind, kwargs))
            proc = Mock(stdout=None, stderr=None, pid=4242, returncode=None)

            async def wait():
                proc.returncode = returncode
                return returncode

            proc.wait = wait
            if on_spawn is not None:
                on_spawn()
            return proc

        return spawn

    monkeypatch.setattr("asyncio.create_subprocess_exec", recorder("exec"))
    monkeypatch.setattr("asyncio.create_subprocess_shell", recorder("shell"))
    return captured


def _limits_record(**over):
    fields = {
        "cpu": None,
        "memory_bytes": 64 * MIB,
        "processes": None,
        "required": False,
        "enforced": True,
        "mechanism": "fake-mech",
        "unenforced": (),
        "reason": None,
    }
    fields.update(over)
    return LimitsRecord(**fields)


async def test_a_capped_run_records_its_limits(fake_limits):
    job = _running_job(
        _capped_yaml("      cpu: 1.5\n      memory: 256M\n      processes: 16\n")
    )
    await job.start()
    await job.wait()
    assert fake_limits.created[0][1] == "capped"
    calls = fake_limits.container.calls
    assert calls == [
        ("spawn_kwargs", False),
        ("attach", job.proc.pid, False),
        ("finish",),
    ]
    assert job.limits_record == LimitsRecord(
        cpu=1.5,
        memory_bytes=256 * MIB,
        processes=16,
        required=False,
        enforced=True,
        mechanism="fake-mech",
        unenforced=(),
        reason=None,
        process_limit_hits=0,
        peak_memory_bytes=4 * MIB,
    )
    assert job.retcode == 0 and not job.failed
    assert not job.start_discarded
    assert job.template_vars["limits"] == job.limits_record.to_dict()


async def test_a_capped_run_hands_its_nice_to_its_container(
    fake_limits, monkeypatch
):
    # a backend that weighs CPU between runs is given the nice
    fake_limits.weighting = True
    _fake_procs(monkeypatch)
    # the fake pid names no group of this run's
    monkeypatch.setattr(
        cronstable.platform, "apply_priority", lambda pid, priority: True
    )
    job = _running_job(
        _capped_yaml(extra=_NO_CAPTURE + "    priority: below-normal\n")
    )
    await job.start()
    await job.wait()
    # the cgroup's CPU weight follows it; Windows has the priority class
    assert fake_limits.container.nice == (None if IS_WINDOWS else 10)
    assert job.limits_record.enforced


async def test_an_uncapped_run_gets_a_weight_only_container(
    fake_limits, monkeypatch
):
    fake_limits.weighting = True
    assert limits.weighting_active()
    _fake_procs(monkeypatch)
    job = _running_job(_PLAIN_JOB)
    await job.start()
    await job.wait()
    ((caps, name, container),) = fake_limits.created
    assert (caps, name) == (cronstable.config.ResourceLimits(), "t")
    # normal: the daemon's own nice
    nice = None if IS_WINDOWS else os.getpriority(os.PRIO_PROCESS, 0)
    assert container.nice == nice
    assert container.calls == [
        ("spawn_kwargs", False),
        ("attach", 4242, False),
        ("finish",),
    ]
    assert not job._limits.recorded
    assert job.limits_record is None and job.fail_reason is None
    assert job.template_vars["limits"] is None


async def test_a_run_whose_weight_cannot_apply_runs_as_if_unweighed(
    fake_limits, monkeypatch
):
    fake_limits.weighting = True
    real_create = fake_limits.create

    def create(caps, name, **kwargs):
        container = real_create(caps, name, **kwargs)
        container.weight_problem = "could not create a cgroup: no space"
        return container

    fake_limits.create = create
    _fake_procs(monkeypatch)
    job = _running_job(_PLAIN_JOB)
    await job.start()
    await job.wait()
    # the container is released before the spawn, which goes on without it
    assert fake_limits.container.calls == [("abort",)]
    assert job._limits is None and job.limits_record is None
    assert job.retcode == 0 and job.fail_reason is None


async def test_an_uncapped_run_never_touches_the_limits_module(monkeypatch):
    def untouched(*args, **kwargs):
        raise AssertionError("an uncapped run reached cronstable.limits")

    monkeypatch.setattr(limits, "get_manager", untouched)
    monkeypatch.setattr(limits, "prepare", untouched)
    # while cronstable weighs no CPU; the check reads a flag, no manager
    assert not limits.weighting_active()
    captured = _spawn_recorder(monkeypatch)
    job = _running_job(_PLAIN_JOB)
    await job.start()
    kwargs = captured[-1][1]
    # nothing beyond what the group isolation sets: no preexec_fn and no
    # extra creation flags
    assert "preexec_fn" not in kwargs
    plain = cronstable.platform.new_process_group_kwargs(job.config.priority)
    assert kwargs.get("creationflags") == plain.get("creationflags")
    for key, value in plain.items():
        assert kwargs[key] == value


async def test_an_uncapped_run_records_no_limits(monkeypatch):
    def untouched(*args, **kwargs):
        raise AssertionError("an uncapped run reached cronstable.limits")

    monkeypatch.setattr(limits, "get_manager", untouched)
    monkeypatch.setattr(limits, "prepare", untouched)
    job = _running_job(
        "jobs:\n  - name: test\n"
        + yaml_command(cmd_sleep(30))
        + '\n    schedule: "* * * * *"\n'
        + "    killTimeout: 5\n"
    )
    await job.start()
    collected = asyncio.ensure_future(job.wait())
    await asyncio.sleep(0)
    await asyncio.wait_for(job.cancel(), 30)
    await asyncio.wait_for(collected, 30)
    assert job.stopped
    assert job.limits_record is None
    assert job.template_vars["limits"] is None


class _WeightOnly:
    """What prepare returns for a run without caps while CPU is weighed.

    It has a container and no record: ``record`` raises, and ``finish``
    and ``abort`` return a failing record that the run must not keep.
    """

    recorded = False
    refused = False

    def __init__(self, order):
        self.container = object()
        self.events = []
        # every weight-only run's events, in the order they happened
        self.order = order

    def _log(self, event):
        self.events.append(event)
        self.order.append((self, event))

    @property
    def record(self):
        raise AssertionError("a weight-only run has no limits record")

    def spawn_kwargs(self, kwargs):
        self._log("spawn_kwargs")

    async def attach(self, pid):
        self._log(("attach", pid))

    async def kill(self):
        self._log("kill")
        return False

    async def finish(self):
        self._log("finish")
        return _limits_record(memory_exceeded=True)

    def abort(self):
        self._log("abort")
        return _limits_record(refused=True)


@pytest.fixture
def weighted(monkeypatch):
    """CPU weighting on, with prepare faked; holds its (name, nice, run)."""
    prepared = []
    order = []

    async def prepare(caps, name, *, nice=None):
        assert caps is None, caps
        run = _WeightOnly(order)
        prepared.append((name, nice, run))
        return run

    monkeypatch.setattr(limits, "weighting_active", lambda: True)
    monkeypatch.setattr(limits, "prepare", prepare)
    return prepared


_IDLE_JOB = _PLAIN_JOB + "    priority: idle\n"
_NO_LIMITS_ENV = {
    "CRONSTABLE_LIMITS_ENFORCED": "",
    "CRONSTABLE_MEMORY_LIMIT_EXCEEDED": "",
}


async def test_a_weighed_run_without_caps_records_no_limits(
    weighted, monkeypatch
):
    _fake_procs(monkeypatch)
    # the fake pid names no group of this run's
    monkeypatch.setattr(
        cronstable.platform, "apply_priority", lambda pid, priority: True
    )
    job = _running_job(_IDLE_JOB)
    stopped = []

    async def job_stopped(after):
        stopped.append(job.limits_record)

    await job.start()
    job.statsd_writer = Mock(job_stopped=job_stopped)
    await job.wait()
    await cronstable.statsd.close_endpoints()
    ((name, nice, run),) = weighted
    # the weight follows the run's priority; Windows has its class
    assert (name, nice) == ("t", None if IS_WINDOWS else 19)
    assert run.events == ["spawn_kwargs", ("attach", 4242), "finish"]
    assert job.limits_record is None and stopped == [None]
    assert job.fail_reason is None
    assert job.template_vars["limits"] is None
    assert cronstable.job._limits_env(job) == _NO_LIMITS_ENV


async def test_a_weighed_spawn_that_fails_records_no_limits(
    weighted, monkeypatch
):
    async def boom(*args, **kwargs):
        raise OSError(errno.EACCES, "denied")

    monkeypatch.setattr("asyncio.create_subprocess_exec", boom)
    monkeypatch.setattr("asyncio.create_subprocess_shell", boom)
    job = _running_job(_PLAIN_JOB)
    await job.start()
    ((_, _, run),) = weighted
    assert run.events == ["spawn_kwargs", "abort"]
    assert job.start_failed and job.limits_record is None
    await job.wait()
    assert job.fail_reason == "command exited with code 127"


async def test_a_weighed_start_cancelled_during_attach_records_no_limits(
    weighted, monkeypatch
):
    discarded = []

    async def attach(self, pid):
        raise asyncio.CancelledError

    async def read_job_streams(*, close_output=True):
        discarded.append(close_output)

    monkeypatch.setattr(_WeightOnly, "attach", attach)
    _fake_procs(monkeypatch)
    job = _running_job(_PLAIN_JOB)
    monkeypatch.setattr(job, "_signal_child", lambda *, force: None)
    monkeypatch.setattr(job, "_read_job_streams", read_job_streams)
    with pytest.raises(asyncio.CancelledError):
        await job.start()
    ((_, _, run),) = weighted
    assert run.events == ["spawn_kwargs", "kill", "abort"]
    assert job.start_discarded and job.limits_record is None


async def test_a_weighed_run_settles_after_its_check(weighted, monkeypatch):
    # only a capped run settles before its check (a memory kill skips the
    # check); a weighed one ends as an uncapped run does
    job = _running_job(
        "jobs:\n  - name: t\n"
        + yaml_command(cmd_print(out="main"))
        + "\n    verify:\n"
        + yaml_command(cmd_print(out="check"), indent=6)
        + "\n      timeout: 30\n"
        + '    schedule: "* * * * *"\n'
    )
    await job.start()
    await asyncio.wait_for(job.wait(), 30)
    (_, _, run), (_, _, check) = weighted
    assert run.events[-1] == check.events[-1] == "finish"
    finished = [r for r, event in run.order if event == "finish"]
    assert finished == [check, run]
    assert job.verification["outcome"] == "success"
    assert job.verification["limits"] is None
    assert job.limits_record is None and job.fail_reason is None


async def test_required_caps_the_host_lacks_refuse_the_run(
    fake_limits, monkeypatch
):
    reason = "cgroup /x does not offer the memory controller"
    fake_limits.cap = Capability(
        True, "fake-mech", frozenset({"cpu", "processes"}), reason, None
    )
    captured = _fake_procs(monkeypatch)
    job = _running_job(
        _capped_yaml("      memory: 64M\n      required: true\n")
    )
    await job.start()
    assert captured == []  # never spawned
    assert fake_limits.created == []  # and nothing was created
    assert job.proc is None and job.start_failed
    record = job.limits_record
    assert record.refused and not record.enforced
    assert record.unenforced == ("memory",)
    assert job.fail_reason == _REFUSED.format(reason)
    await job.wait()
    assert job.retcode == 127
    assert job.fail_reason == _REFUSED.format(reason)
    assert job.template_vars["limits"] == record.to_dict()
    await job.cancel()  # nothing to signal


async def test_caps_the_host_lacks_run_uncapped_and_say_so(
    fake_limits, monkeypatch
):
    reason = "cgroup /x does not offer the memory controller"
    fake_limits.cap = Capability(
        True, "fake-mech", frozenset({"cpu", "processes"}), reason, None
    )
    captured = _fake_procs(monkeypatch)
    job = _running_job(_capped_yaml("      memory: 64M\n", extra=_NO_CAPTURE))
    await job.start()
    await job.wait()
    assert len(captured) == 1
    assert fake_limits.created == []  # no cap could apply
    record = job.limits_record
    assert not record.enforced and not record.refused
    assert record.unenforced == ("memory",) and record.reason == reason
    assert record.mechanism is None
    assert job.fail_reason is None


@pytest.mark.parametrize("demote", [True, False], ids=["demote", "plain"])
async def test_the_join_runs_before_the_demote_hook(
    fake_limits, monkeypatch, demote
):
    # Linux semantics: the container wraps whatever preexec_fn start() has
    # put in place, and its join runs first (a demoted child can no longer
    # write the delegated cgroup.procs).
    fake_limits.mode = "linux"
    order = fake_limits.events
    monkeypatch.setattr(
        cronstable.job.RunningJob,
        "_demote",
        lambda self: order.append("demote"),
    )
    captured = _fake_procs(monkeypatch)
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE))
    if demote:
        job.config.uid = 1000
    await job.start()
    hook = captured[-1][1]["preexec_fn"]
    hook()
    assert order == (["join", "demote"] if demote else ["join"])


async def test_a_capped_spawn_starts_suspended_with_its_group(
    fake_limits, monkeypatch
):
    # Windows semantics: CREATE_SUSPENDED joins the group flags.
    fake_limits.mode = "windows"
    captured = _fake_procs(monkeypatch)
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE))
    await job.start()
    kwargs = captured[-1][1]
    plain = cronstable.platform.new_process_group_kwargs(job.config.priority)
    assert kwargs["creationflags"] == plain.get("creationflags", 0) | 0x4
    for key, value in plain.items():
        if key != "creationflags":
            assert kwargs[key] == value
    assert "preexec_fn" not in kwargs


@pytest.mark.parametrize(
    "required, joined",
    [
        pytest.param(False, False, id="optional-join-failed"),
        pytest.param(True, False, id="required-join-failed"),
        pytest.param(True, True, id="required-spawn-failed"),
    ],
)
async def test_a_failed_spawn_aborts_the_container(
    fake_limits, monkeypatch, caplog, required, joined
):
    async def boom(*args, **kwargs):
        raise OSError(errno.EACCES, "denied")

    monkeypatch.setattr("asyncio.create_subprocess_exec", boom)
    lost = "could not move the job into its cgroup"
    if not joined:
        # what a child that failed its join leaves behind
        fake_limits.abort_loses = {"cpu": lost}
    refused = required and not joined
    caps = "      cpu: 1\n" + ("      required: true\n" if required else "")
    job = _running_job(_capped_yaml(caps))
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await job.start()
    assert fake_limits.container.calls.count(("abort",)) == 1
    assert fake_limits.container.calls[-1] == ("abort",)
    assert job.proc is None and job.start_failed
    assert job.limits_record.refused is refused
    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    warnings = [
        r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
    ]
    if refused:
        # a refused join is a limits failure, not a launch error
        assert errors == []
        assert warnings == [
            "resource limits could not be applied to a run of capped: "
            + lost
            + " (each distinct failure is logged once)"
        ]
    else:
        (error,) = errors
        assert error.getMessage().startswith(
            "Error launching subprocess of job capped"
        )
    await job.wait()
    if refused:
        assert job.fail_reason == _REFUSED.format(lost)
    else:
        assert job.fail_reason == "command exited with code 127"


async def test_a_cancelled_spawn_aborts_the_container(
    fake_limits, monkeypatch
):
    async def cancelled(*args, **kwargs):
        raise asyncio.CancelledError

    monkeypatch.setattr("asyncio.create_subprocess_exec", cancelled)
    job = _running_job(_capped_yaml())
    with pytest.raises(asyncio.CancelledError):
        await job.start()
    assert fake_limits.container.calls[-1] == ("abort",)
    assert job.limits_record is not None
    assert not job.start_failed
    # no child to discard: proc stays None
    assert job.proc is None and not job.start_discarded


@pytest.mark.parametrize("contained", [True, False])
async def test_a_start_cancelled_during_attach_leaves_no_process(
    fake_limits, monkeypatch, contained
):
    # Callers register a run only once start() returns, so a start
    # cancelled after the spawn must end the child itself.
    entered = threading.Event()
    gate = threading.Event()
    real_create = fake_limits.create

    def create(caps, name, **kwargs):
        container = real_create(caps, name, **kwargs)
        attach = container.attach

        def blocking_attach(pid, *, required):
            entered.set()
            assert gate.wait(10)
            return attach(pid, required=required)

        def kill():
            # a container kill reaches the child; one that missed does not
            container.calls.append(("kill",))
            if contained:
                (pid,) = [c[1] for c in container.calls if c[0] == "attach"]
                os.kill(pid, signal.SIGTERM if IS_WINDOWS else signal.SIGKILL)
            return contained

        container.attach = blocking_attach
        container.kill = kill
        return container

    fake_limits.create = create
    job = _running_job(
        _capped_yaml(command=cmd_sleep(30), extra="    captureStdout: true\n")
    )
    direct = []
    real_signal = job._signal_child

    def signal_child(*, force):
        direct.append(force)
        real_signal(force=force)

    monkeypatch.setattr(job, "_signal_child", signal_child)
    starting = asyncio.ensure_future(job.start())
    try:
        while not entered.is_set():
            await asyncio.sleep(0.01)
        starting.cancel()
        await asyncio.sleep(0.05)
        # the attach still runs on its thread; the child waits for it
        assert not starting.done()
    finally:
        gate.set()
    with pytest.raises(asyncio.CancelledError):
        await starting
    proc = job.proc
    assert proc is not None
    # a 30 s sleeper: it exits this soon only because it was killed
    await asyncio.wait_for(proc.wait(), 10)
    calls = fake_limits.container.calls
    assert calls[-2:] == [("kill",), ("abort",)]
    # the leader alone is signaled only when the container kill missed it
    assert direct == ([] if contained else [True])
    record = job.limits_record
    assert record is not None and record.enforced and not record.refused
    # no reader started, and the pipes are closed
    assert job._stdout_reader is None and job._stderr_reader is None
    assert proc._transport.is_closing()
    assert not job.start_failed
    # callers read this as a launch that never happened
    assert job.start_discarded


async def test_attach_follows_the_spawn_with_no_await_between(
    fake_limits, monkeypatch
):
    # A capped Windows child is suspended until attach resumes it, so
    # nothing may yield to the loop between the spawn and the attach.
    events = fake_limits.events
    loop = asyncio.get_running_loop()

    def spawned():
        # runs at the first loop turn after the spawn returns
        loop.call_soon(events.append, "loop turn")
        events.append("spawned")

    def apply_priority(pid, priority):
        events.append("priority")
        return True

    real_attach = limits.RunLimits.attach

    async def attach(self, pid):
        events.append(("attach", pid))
        await real_attach(self, pid)

    _fake_procs(monkeypatch, on_spawn=spawned)
    monkeypatch.setattr(cronstable.platform, "apply_priority", apply_priority)
    monkeypatch.setattr(limits.RunLimits, "attach", attach)
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE))
    await job.start()
    assert events[:4] == ["spawned", "priority", ("attach", 4242), "loop turn"]
    assert ("attach", 4242, False) in fake_limits.container.calls


async def test_a_child_that_cannot_be_contained_fails_a_required_run(
    fake_limits, monkeypatch
):
    lost = "could not move the job into its cgroup"
    fake_limits.attach_loses = {"cpu": lost}
    # the container has killed the child
    _fake_procs(monkeypatch, returncode=-9)
    job = _running_job(
        _capped_yaml("      cpu: 1\n      required: true\n", extra=_NO_CAPTURE)
    )
    # a limits failure whatever failsWhen says
    _set_fails_when(job)
    await job.start()
    assert job.proc is not None and not job.start_failed
    assert job.limits_record.refused
    await job.wait()
    assert job.retcode == -9
    assert job.fail_reason == _REFUSED.format(lost)
    assert job.limits_record.refused  # the final record keeps it
    assert fake_limits.container.calls.count(("finish",)) == 1


async def test_a_lost_containment_runs_uncapped_and_says_so(
    fake_limits, monkeypatch
):
    lost = "could not move the job into its cgroup"
    fake_limits.attach_loses = {"cpu": lost}
    _fake_procs(monkeypatch)
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE))
    await job.start()
    assert job.limits_record is None  # set when the run ends
    await job.wait()
    record = job.limits_record
    assert not record.enforced and not record.refused
    assert record.reason == lost
    assert job.fail_reason is None


@pytest.mark.parametrize("windows", [False, True], ids=["posix", "windows"])
@pytest.mark.parametrize("contained", [True, False])
async def test_a_forced_kill_goes_to_the_container_first(
    fake_limits, monkeypatch, contained, windows
):
    fake_limits.kill_result = contained
    group_kills = []

    async def kill_process_group(pid, *, force):
        group_kills.append(force)
        return True

    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", kill_process_group
    )
    _fake_procs(monkeypatch)
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE))
    await job.start()
    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", windows)
    calls = fake_limits.container.calls
    # the graceful step is the group's alone
    assert await job._kill_group(force=False) is True
    assert group_kills == [False] and ("kill",) not in calls
    assert await job._kill_group(force=True) is True
    assert calls.count(("kill",)) == 1
    # On POSIX the group kill follows, for a process that left the
    # container but kept the group.  A Job Object kill ends the whole job.
    assert group_kills == ([False] if contained and windows else [False, True])


@pytest.mark.parametrize("contained", [True, False])
async def test_a_forced_kill_spares_a_reused_leader_pid(
    fake_limits, monkeypatch, contained
):
    fake_limits.kill_result = contained
    group_kills = []

    async def kill_process_group(pid, *, force):
        group_kills.append(force)
        return True

    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", kill_process_group
    )
    _fake_procs(monkeypatch)
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE))
    await job.start()
    # the leader is reaped and its pid now names an unrelated process
    job.proc.returncode = 0
    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", False)
    monkeypatch.setattr(cronstable.platform, "pid_reused", lambda pid: True)
    assert await job._kill_group(force=True) is contained
    assert fake_limits.container.calls.count(("kill",)) == 1
    assert group_kills == []


async def test_a_racing_stop_waits_for_the_one_limits_finish(
    fake_limits, monkeypatch
):
    # cancel() and wait() both reach _on_stop; the reaper records the run
    # when wait() returns, so the second stop must wait for the record
    gate = threading.Event()
    fake_limits.finish_gate = gate
    _fake_procs(monkeypatch)
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE))
    await job.start()
    calls = fake_limits.container.calls
    sampled = asyncio.Event()

    class Monitor:
        async def stop(self):
            await sampled.wait()

    job._resource_monitor = Monitor()
    first = asyncio.ensure_future(job._on_stop())
    second = asyncio.ensure_future(job._on_stop())
    try:
        await asyncio.sleep(0.05)
        # the monitor's last sample reads the container, so no finish yet
        assert ("finish",) not in calls
        sampled.set()
        await _wait_until(lambda: ("finish",) in calls)
        await asyncio.sleep(0.05)
        assert not first.done() and not second.done()
    finally:
        sampled.set()
        gate.set()
    await asyncio.wait_for(asyncio.gather(first, second), 10)
    assert calls.count(("finish",)) == 1
    assert job.limits_record.peak_memory_bytes == 4 * MIB


async def test_cancel_racing_wait_finishes_the_limits_once(fake_limits):
    fake_limits.kill_result = False  # the group kill does the work
    job = _running_job(
        _capped_yaml(command=cmd_sleep(30), extra="    killTimeout: 5\n")
    )
    await job.start()
    collected = asyncio.ensure_future(job.wait())
    await asyncio.sleep(0)
    await asyncio.wait_for(job.cancel(), 30)
    await asyncio.wait_for(collected, 30)
    calls = fake_limits.container.calls
    assert calls.count(("kill",)) == 1
    assert calls.count(("finish",)) == 1
    assert job.limits_record is not None


async def test_a_limits_finish_error_never_breaks_completion(
    fake_limits, monkeypatch, caplog
):
    _fake_procs(monkeypatch)
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE))
    await job.start()

    async def broken():
        raise RuntimeError("boom")

    monkeypatch.setattr(job._limits, "finish", broken)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await job.wait()
    assert job.stopped
    # the caps view, without the kernel's counters
    record = job.limits_record
    assert record == job._limits.record
    assert record.cpu == 1.0 and record.enforced
    assert record.peak_memory_bytes is None
    assert job.template_vars["limits"] == record.to_dict()
    assert "failed to finalize resource limits" in caplog.text


@pytest.mark.parametrize("capped", [False, True], ids=["plain", "capped"])
async def test_a_monitor_error_never_breaks_completion(
    fake_limits, monkeypatch, caplog, capped
):
    _fake_procs(monkeypatch)
    yaml = _capped_yaml(extra=_NO_CAPTURE) if capped else _PLAIN_JOB
    job = _running_job(yaml)
    await job.start()

    class Monitor:
        async def stop(self):
            raise RuntimeError("boom")

    job._resource_monitor = Monitor()
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await job.wait()
    assert job.stopped and job._resource_monitor is None
    assert job.resource_usage is None
    assert "failed to finalize resource monitoring" in caplog.text
    # the limits record is still read
    assert (job.limits_record is not None) is capped


async def test_stop_metrics_see_the_final_limits_record(fake_limits):
    fake_limits.stats["memory_exceeded"] = True
    job = _running_job(_capped_yaml("      memory: 64M\n"))
    await job.start()
    seen = []

    async def job_stopped(after):
        seen.append(job.limits_record)

    job.statsd_writer = Mock(job_stopped=job_stopped)
    await job.wait()
    await cronstable.statsd.close_endpoints()
    assert seen == [job.limits_record]
    assert seen[0].memory_exceeded
    # exit 0, failed anyway
    assert job.retcode == 0
    assert job.fail_reason == "memory limit exceeded (64 MiB)"


def test_fail_reason_puts_a_limits_failure_first():
    job = _fresh_job()
    _set_fails_when(job)
    job.retcode = 0
    assert job.fail_reason is None
    job.limits_record = _limits_record(memory_exceeded=True)
    assert job.fail_reason == "memory limit exceeded (64 MiB)"
    # whatever failsWhen and the verification say
    _set_fails_when(job, always=True, nonzero=True)
    job.retcode = -9
    job.verification = {"outcome": "failure", "fail_reason": "check failed"}
    assert job.fail_reason == "memory limit exceeded (64 MiB)"
    refused = _limits_record(refused=True, enforced=False, reason="no cgroup")
    job.limits_record = refused
    assert job.fail_reason == _REFUSED.format("no cgroup")
    # a record without a failure leaves the other reasons in place
    job.limits_record = _limits_record()
    assert job.fail_reason == "verification failed: check failed"


async def test_the_monitor_reads_a_capped_runs_container(
    fake_limits, monkeypatch
):
    made = []

    class Monitor:
        def __init__(self, pid, **kwargs):
            made.append(kwargs)

        def start(self):
            pass

    monkeypatch.setattr(cronstable.job, "ResourceMonitor", Monitor)
    _fake_procs(monkeypatch)
    monitored = "    monitorResources: true\n"
    job = _running_job(_capped_yaml(extra=_NO_CAPTURE + monitored))
    await job.start()
    assert made[-1]["container"] is fake_limits.container
    plain = _running_job(_PLAIN_JOB + monitored)
    await plain.start()
    assert made[-1]["container"] is None


async def test_a_verify_check_inherits_the_caps_in_its_own_container(
    fake_limits,
):
    job = _running_job(
        "jobs:\n  - name: capped\n"
        + yaml_command(cmd_print(out="main"))
        + "\n    verify:\n"
        + yaml_command(cmd_print(out="check"), indent=6)
        + "\n      timeout: 30\n"
        + '    schedule: "* * * * *"\n'
        + "    resourceLimits:\n      cpu: 1\n      processes: 8\n"
    )
    await job.start()
    await asyncio.wait_for(job.wait(), 30)
    assert job.verification["outcome"] == "success"
    assert len(fake_limits.created) == 2
    (main_caps, _, main), (check_caps, name, check) = fake_limits.created
    assert check_caps == main_caps == job.config.resourceLimits
    assert name == "capped" and check is not main
    attached = [
        [c[1] for c in container.calls if c[0] == "attach"]
        for container in (main, check)
    ]
    assert attached[0] == [job.proc.pid]
    assert len(attached[1]) == 1
    assert main.calls[-1] == check.calls[-1] == ("finish",)


def _verified_capped_yaml():
    """A memory-capped job whose exit code never fails it, with a check."""
    return _capped_yaml(
        "      memory: 64M\n",
        command=cmd_print(out="main", code=3),
        extra=(
            "    failsWhen:\n"
            "      producesStdout: false\n"
            "      producesStderr: false\n"
            "      nonzeroReturn: false\n"
            "    verify:\n"
            + yaml_command(cmd_print(out="check"), indent=6)
            + "\n      timeout: 30\n"
        ),
    )


@pytest.mark.parametrize("exceeded", [True, False], ids=["hit", "within"])
async def test_a_capped_run_settles_its_limits_before_its_check(
    fake_limits, exceeded
):
    # a run killed at its memory cap has failed, so its check never runs
    fake_limits.stats["memory_exceeded"] = exceeded
    order = []
    real_create = fake_limits.create

    def create(caps, name, **kwargs):
        container = real_create(caps, name, **kwargs)
        order.append("create")
        real_finish = container.finish

        def finish():
            order.append("finish")
            return real_finish()

        container.finish = finish
        return container

    fake_limits.create = create
    job = _running_job(_verified_capped_yaml())
    await job.start()
    await asyncio.wait_for(job.wait(), 30)
    assert job.retcode == 3
    if exceeded:
        assert order == ["create", "finish"]
        assert job.verification == {
            "outcome": "skipped",
            "fail_reason": "command failed",
        }
        assert job.fail_reason == "memory limit exceeded (64 MiB)"
    else:
        # the run's container is done before its check's is made
        assert order == ["create", "finish", "create", "finish"]
        assert job.verification["outcome"] == "success"
        assert job.fail_reason is None
    assert job.stopped
    main = fake_limits.created[0][2]
    assert main.calls.count(("finish",)) == 1


async def test_a_check_killed_at_its_memory_cap_keeps_its_own_record(
    fake_limits,
):
    # the run's record covers the run alone; the check's rides in the
    # verification result
    real_create = fake_limits.create

    def create(caps, name, **kwargs):
        container = real_create(caps, name, **kwargs)
        # every container made after the run's is the check's
        fake_limits.stats["memory_exceeded"] = True
        return container

    fake_limits.create = create
    job = _running_job(_verified_capped_yaml())
    await job.start()
    await asyncio.wait_for(job.wait(), 30)
    assert len(fake_limits.created) == 2
    assert not job.limits_record.memory_exceeded
    check = job.verification["limits"]
    assert check["memory_exceeded"] and check["memory_bytes"] == 64 * MIB
    assert check == LimitsRecord.from_dict(check).to_dict()
    assert job.verification["outcome"] == "failure"
    assert job.fail_reason == (
        "verification failed: memory limit exceeded (64 MiB)"
    )


async def test_an_uncapped_check_has_no_limits_record(monkeypatch):
    def untouched(*args, **kwargs):
        raise AssertionError("an uncapped run reached the limits manager")

    monkeypatch.setattr(limits, "get_manager", untouched)
    monkeypatch.setattr(limits, "prepare", untouched)
    job = _running_job(
        "jobs:\n  - name: plain\n"
        + yaml_command(cmd_print(out="main"))
        + "\n    verify:\n"
        + yaml_command(cmd_print(out="check"), indent=6)
        + "\n      timeout: 30\n"
        + '    schedule: "* * * * *"\n'
    )
    await job.start()
    await asyncio.wait_for(job.wait(), 30)
    assert job.verification["outcome"] == "success"
    assert job.verification["limits"] is None


def test_no_nice_rides_to_the_container_on_windows(monkeypatch):
    # the priority class orders a Windows run
    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", True)
    assert cronstable.job._run_nice("idle") is None
    assert cronstable.job._run_nice("normal") is None


def test_the_container_nice_is_the_absolute_nice_of_the_priority(
    monkeypatch,
):
    monkeypatch.setattr(cronstable.platform, "IS_WINDOWS", False)
    asked = []

    def getpriority(which, who):
        asked.append((which, who))
        return 7  # a daemon started under nice 7

    # Windows has neither
    prio_process = getattr(os, "PRIO_PROCESS", 0)
    monkeypatch.setattr(os, "PRIO_PROCESS", prio_process, raising=False)
    monkeypatch.setattr(os, "getpriority", getpriority, raising=False)
    nice = cronstable.job._run_nice
    assert (nice("idle"), nice("below-normal")) == (19, 10)
    assert (nice("above-normal"), nice("high")) == (-5, -10)
    assert asked == []
    # normal is the daemon's own nice, which the run's process inherits
    assert nice("normal") == 7
    assert asked == [(prio_process, 0)]


async def test_a_cancel_while_the_limits_settle_skips_the_check(
    fake_limits, monkeypatch
):
    async def kill_process_group(pid, *, force):
        return True

    monkeypatch.setattr(
        cronstable.platform, "kill_process_group", kill_process_group
    )
    gate = threading.Event()
    fake_limits.finish_gate = gate
    job = _running_job(_verified_capped_yaml())
    await job.start()
    calls = fake_limits.container.calls
    collected = asyncio.ensure_future(job.wait())
    try:
        await _wait_until(lambda: ("finish",) in calls, tries=3000)
        cancelling = asyncio.ensure_future(job.cancel())
        await _wait_until(lambda: job._terminated)
    finally:
        gate.set()
    await asyncio.wait_for(asyncio.gather(collected, cancelling), 30)
    assert job.stopped
    assert job.verification is None
    assert len(fake_limits.created) == 1  # no check was prepared
    assert calls.count(("finish",)) == 1
    assert job.limits_record is not None


async def test_a_leftover_in_the_cgroup_does_not_hold_up_the_check(
    tmp_path, monkeypatch
):
    # The cgroup v2 backend over the kernel model.  A process the run
    # leaves behind keeps its cgroup busy: the settle before the check
    # reads the counters and, after one rmdir, queues the cgroup for
    # collect.
    from cronstable import _cgroups
    from tests._fake_cgroupfs import FakeKernel

    kernel = FakeKernel(tmp_path)
    backend = _cgroups.Backend(kernel)
    assert backend.setup().available
    monkeypatch.setattr(limits, "_MANAGER", limits.LimitsManager(backend))
    paths = []
    create = backend.create

    def recorded(caps, name, **kwargs):
        container = create(caps, name, **kwargs)
        paths.append(container.path)
        return container

    backend.create = recorded
    leftover = 900
    spawned = []

    async def spawn(*args, **kwargs):
        pid = 500 + len(spawned)
        # the run's child, and a background process it leaves behind
        for member in (pid,) if spawned else (pid, leftover):
            kernel.spawn(member, kernel.own + "/daemon")
            kernel.join(member, paths[-1])
        spawned.append((list(kernel.rmdirs), backend.pending))
        proc = Mock(pid=pid, returncode=None)
        for name in ("stdout", "stderr"):
            stream = asyncio.StreamReader()
            stream.feed_eof()
            setattr(proc, name, stream)

        async def wait():
            if proc.returncode is None:
                kernel.exit(pid)
                proc.returncode = 0
            return 0

        proc.wait = wait
        return proc

    monkeypatch.setattr("asyncio.create_subprocess_exec", spawn)
    monkeypatch.setattr("asyncio.create_subprocess_shell", spawn)
    job = _running_job(_verified_capped_yaml())
    await job.start()
    await asyncio.wait_for(job.wait(), 30)
    assert job.verification["outcome"] == "success"
    run, check = paths
    # before the check spawned, the run's cgroup was queued after one
    # rmdir from finish and one from each collect pass (the finish's and
    # the check's prepare)
    assert spawned == [([], frozenset()), ([run] * 3, {run})]
    assert job.limits_record.enforced
    assert backend.pending == {run}
    assert not os.path.exists(check)
    kernel.exit(leftover)
    backend.collect()
    assert backend.pending == frozenset()
    assert not os.path.exists(run)


@pytest.mark.parametrize(
    "enforced, exceeded, expected",
    [
        (True, False, ("1", "")),
        (True, True, ("1", "1")),
        (False, False, ("0", "")),
    ],
)
async def test_report_shell_exports_the_limits_record(
    monkeypatch, enforced, exceeded, expected
):
    record = _limits_record(enforced=enforced, memory_exceeded=exceeded)
    env = await _capture_shell_reporter_env(
        monkeypatch, stdout="", stderr="", limits_record=record
    )
    assert (
        env["CRONSTABLE_LIMITS_ENFORCED"],
        env["CRONSTABLE_MEMORY_LIMIT_EXCEEDED"],
    ) == expected

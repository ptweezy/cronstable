"""The job-facing CLI (`cronstable state|cursor|lock|artifact|...`).

Drives the commands the way a shell in a job would: through
``cronstable.__main__.main_loop`` with a fake ``sys.argv`` and the injected
``CRONSTABLE_STATE_*`` environment, so it exercises the real argument parsing
and the __main__ routing that tells a job-facing ``state get`` from an admin
``state gc``.  The one HTTP seam (``cronstable.jobcli._http``) is monkeypatched
with a recorder, so every verb's request-building, output, and exit code are
asserted deterministically without a live server (the real wire is covered in
test_state_job_api.py).
"""

import argparse
import http.server
import io
import json
import ssl
import sys
import threading
import urllib.error
import urllib.request

import pytest

from cronstable import jobcli, webclient
from tests._helpers import LoopbackHTTPServer


class _FakeHTTP:
    """Stand-in for jobcli._http: canned responses keyed by path, recorded."""

    def __init__(self, responses=None):
        self.responses = responses or {}
        self.calls = []

    def __call__(
        self,
        method,
        path,
        *,
        query=None,
        json_body=None,
        data=None,
        timeout=None,
    ):
        self.calls.append(
            {
                "method": method,
                "path": path,
                "query": query,
                "json": json_body,
                "data": data,
                "timeout": timeout,
            }
        )
        status, body = self.responses.get(path, (200, {}))
        payload = (
            body if isinstance(body, bytes) else json.dumps(body).encode()
        )
        return status, {}, payload


@pytest.fixture
def job_cli(cli_runner, monkeypatch):
    """This file's runner (finding B12): the conftest ``cli_runner`` plus the
    injected ``CRONSTABLE_STATE_*`` environment and the optional
    ``jobcli._http`` recorder seam; only that wrapper stays local."""

    def run(argv, http=None, url="http://127.0.0.1:1"):
        if http is not None:
            monkeypatch.setattr(jobcli, "_http", http)
        return cli_runner(
            argv,
            env={
                "CRONSTABLE_STATE_URL": url,
                "CRONSTABLE_STATE_TOKEN": "tok",
            },
        )

    return run


# --------------------------------------------------------------------------
# KV (state get/set/delete/keys) coexisting with the admin `state` actions
# --------------------------------------------------------------------------


def test_state_set_builds_request(job_cli, capsys):
    http = _FakeHTTP({"/v1/kv/set": (200, {"ok": True})})
    assert job_cli(["state", "set", "k", "v"], http) == 0
    call = http.calls[0]
    assert call["method"] == "POST" and call["path"] == "/v1/kv/set"
    assert call["json"] == {"scope": None, "key": "k", "value": "v"}


def test_state_get_prints_value(job_cli, capsys):
    http = _FakeHTTP({"/v1/kv/get": (200, {"value": "hello"})})
    assert job_cli(["state", "get", "k"], http) == 0
    assert capsys.readouterr().out == "hello\n"


def test_state_get_missing_exit_4(job_cli, capsys):
    http = _FakeHTTP({"/v1/kv/get": (404, {})})
    assert job_cli(["state", "get", "k"], http) == 4


def test_state_set_json_flag(job_cli):
    http = _FakeHTTP({"/v1/kv/set": (200, {"ok": True})})
    job_cli(["state", "set", "k", '{"a": 1}', "--json"], http)
    assert http.calls[0]["json"]["value"] == {"a": 1}


def test_state_global_scope(job_cli):
    http = _FakeHTTP({"/v1/kv/get": (200, {"value": "x"})})
    job_cli(["state", "get", "k", "--global"], http)
    assert http.calls[0]["query"] == {"scope": "global", "key": "k"}


def test_state_keys_lists(job_cli, capsys):
    http = _FakeHTTP(
        {"/v1/kv/list": (200, {"keys": [{"key": "a"}, {"key": "b"}]})}
    )
    assert job_cli(["state", "keys"], http) == 0
    assert capsys.readouterr().out == "a\nb\n"


def test_state_delete_absent_exit_4(job_cli):
    http = _FakeHTTP({"/v1/kv/delete": (200, {"existed": False})})
    assert job_cli(["state", "delete", "k"], http) == 4


def test_error_surfaced_exit_1(job_cli, capsys):
    http = _FakeHTTP({"/v1/kv/set": (413, {"error": "value too large"})})
    assert job_cli(["state", "set", "k", "v"], http) == 1
    assert "value too large" in capsys.readouterr().err


def test_state_admin_still_routes(job_cli, capsys, tmp_path):
    # a non-job `state` action must still reach the offline admin dispatcher,
    # not the job CLI. `check` on a missing state section exits 1 via admin.
    cfg = tmp_path / "c.yaml"
    cfg.write_text(
        "jobs:\n  - name: j\n    command: 'true'\n    schedule: '* * * * *'\n"
    )
    code = job_cli(["state", "check", "-c", str(cfg)])
    assert code == 1
    assert "no `state:` section" in capsys.readouterr().err


# --------------------------------------------------------------------------
# cursor
# --------------------------------------------------------------------------


def test_cursor_advance_typed_int(job_cli, capsys):
    http = _FakeHTTP({"/v1/cursor/advance": (200, {"value": 100})})
    assert job_cli(["cursor", "advance", "wm", "100"], http) == 0
    assert http.calls[0]["json"]["value"] == 100  # parsed as int, not "100"
    assert capsys.readouterr().out == "100\n"


def test_cursor_advance_iso_string(job_cli):
    http = _FakeHTTP({"/v1/cursor/advance": (200, {"value": "x"})})
    job_cli(["cursor", "advance", "ts", "2026-07-01T00:00:00"], http)
    assert http.calls[0]["json"]["value"] == "2026-07-01T00:00:00"


def test_cursor_get_missing_exit_4(job_cli):
    http = _FakeHTTP({"/v1/cursor/get": (404, {})})
    assert job_cli(["cursor", "get", "wm"], http) == 4


def test_cursor_no_action_exit_2(job_cli):
    assert job_cli(["cursor"], _FakeHTTP()) == 2


# --------------------------------------------------------------------------
# idempotent (exit 0 fresh / 5 duplicate / 1 error)
# --------------------------------------------------------------------------


def test_idempotent_fresh_exit_0(job_cli):
    http = _FakeHTTP({"/v1/idempotency/claim": (200, {"fresh": True})})
    assert job_cli(["idempotent", "order-1"], http) == 0


def test_idempotent_duplicate_exit_5(job_cli):
    # "a prior caller did the work" must not share exit 1 with transport/
    # store errors, or an outage masquerades as "already done" to a guard
    # script; the duplicate outcome has its own code.
    http = _FakeHTTP({"/v1/idempotency/claim": (200, {"fresh": False})})
    assert job_cli(["idempotent", "order-1"], http) == 5


def test_idempotent_store_error_exit_1(job_cli, capsys):
    # a state endpoint failure is a real error (1), distinct from the
    # duplicate skip (5), so `if cronstable idempotent K; then ...` cannot
    # silently drop the side effect for the length of a store outage.
    http = _FakeHTTP({"/v1/idempotency/claim": (503, {"error": "store down"})})
    assert job_cli(["idempotent", "order-1"], http) == 1
    assert "store down" in capsys.readouterr().err


def test_idempotent_release(job_cli):
    http = _FakeHTTP({"/v1/idempotency/release": (200, {"released": True})})
    assert job_cli(["idempotent", "order-1", "--release"], http) == 0
    assert http.calls[0]["path"] == "/v1/idempotency/release"


# --------------------------------------------------------------------------
# lock
# --------------------------------------------------------------------------


def test_lock_acquire_prints_token(job_cli, capsys):
    http = _FakeHTTP(
        {"/v1/lock/acquire": (200, {"acquired": True, "token": "h1"})}
    )
    assert job_cli(["lock", "acquire", "L"], http) == 0
    assert capsys.readouterr().out == "h1\n"


def test_lock_acquire_denied_exit_3(job_cli):
    http = _FakeHTTP({"/v1/lock/acquire": (200, {"acquired": False})})
    assert job_cli(["lock", "acquire", "L"], http) == 3


def test_lock_run_wraps_command(job_cli):
    http = _FakeHTTP(
        {
            "/v1/lock/acquire": (200, {"acquired": True, "token": "h1"}),
            "/v1/lock/release": (200, {"released": True}),
        }
    )
    argv = [
        "lock",
        "run",
        "L",
        "--",
        sys.executable,
        "-c",
        "import sys; sys.exit(7)",
    ]
    assert job_cli(argv, http) == 7
    # the lock was released after the wrapped command.
    assert any(c["path"] == "/v1/lock/release" for c in http.calls)


def test_lock_run_scrubs_pyinstaller_env(job_cli, tmp_path, monkeypatch):
    # The wrapped command may invoke a frozen binary (this CLI included), so
    # the bootloader's _PYI_* linkage vars must not follow it: the frozen
    # CLI's own would make a wrapped script's `cronstable xcom` die with
    # "parent process has different executable" (_spawn_environment, the
    # stdlib-only twin of cronstable.job.fixup_pyinstaller_env).
    monkeypatch.setenv("_PYI_PARENT_PROCESS_LEVEL", "1")
    monkeypatch.setenv("_PYI_ARCHIVE_FILE", "/bin/cronstable")
    out = tmp_path / "env.txt"
    http = _FakeHTTP(
        {
            "/v1/lock/acquire": (200, {"acquired": True, "token": "h1"}),
            "/v1/lock/release": (200, {"released": True}),
        }
    )
    code = (
        "import os, sys; "
        "open(sys.argv[1], 'w').write("
        "','.join(sorted(k for k in os.environ if k.startswith('_PYI_'))))"
    )
    argv = ["lock", "run", "L", "--", sys.executable, "-c", code, str(out)]
    assert job_cli(argv, http) == 0
    # the real child saw none of them; everything else came through (the
    # write itself proves PATH/SystemRoot survived enough to run Python).
    assert out.read_text() == ""


def test_lock_run_denied_does_not_run(job_cli):
    http = _FakeHTTP({"/v1/lock/acquire": (200, {"acquired": False})})
    argv = [
        "lock",
        "run",
        "L",
        "--",
        sys.executable,
        "-c",
        "import sys; sys.exit(0)",
    ]
    assert job_cli(argv, http) == 3
    assert not any(c["path"] == "/v1/lock/release" for c in http.calls)


def test_lock_acquire_wait_passes_client_deadline(job_cli):
    # a --wait long poll is ended by the server (blockSeconds); the client
    # deadline is that plus margin, so a wedged daemon still cannot hang
    # the job forever while a healthy long poll is never cut short.
    http = _FakeHTTP(
        {"/v1/lock/acquire": (200, {"acquired": True, "token": "h1"})}
    )
    argv = ["lock", "acquire", "L", "--wait", "--timeout", "300"]
    assert job_cli(argv, http) == 0
    assert http.calls[0]["timeout"] == 300.0 + jobcli._DEFAULT_TIMEOUT


def test_lock_acquire_non_wait_uses_default_deadline(job_cli):
    # without --wait no explicit deadline is passed; _http applies
    # _DEFAULT_TIMEOUT (every request must have one).
    http = _FakeHTTP(
        {"/v1/lock/acquire": (200, {"acquired": True, "token": "h1"})}
    )
    assert job_cli(["lock", "acquire", "L"], http) == 0
    assert http.calls[0]["timeout"] is None


def test_lock_run_parses_flags_before_command(job_cli):
    # the documented form puts our flags BEFORE the `--`:
    #   lock run NAME --wait --timeout 300 -- cmd
    # argparse must PARSE --wait/--timeout/--ttl (nargs=REMAINDER swallowed
    # them into the command, leaving the lock non-blocking and mis-execing
    # "--wait") AND still run the wrapped command after `--`.
    http = _FakeHTTP(
        {
            "/v1/lock/acquire": (200, {"acquired": True, "token": "h1"}),
            "/v1/lock/release": (200, {"released": True}),
        }
    )
    argv = [
        "lock",
        "run",
        "L",
        "--wait",
        "--timeout",
        "300",
        "--ttl",
        "42",
        "--",
        sys.executable,
        "-c",
        "import sys; sys.exit(7)",
    ]
    assert job_cli(argv, http) == 7  # the wrapped command ran
    acquire = next(c for c in http.calls if c["path"] == "/v1/lock/acquire")
    assert acquire["json"]["wait"] is True
    assert acquire["json"]["blockSeconds"] == 300.0
    assert acquire["json"]["ttl"] == 42.0


@pytest.mark.parametrize("verb", ["acquire", "run"])
@pytest.mark.parametrize("value", ["nan", "inf", "-inf", "1e999", "soon", ""])
def test_lock_timeout_that_is_not_a_finite_number_is_a_usage_error(
    job_cli, capsys, verb, value
):
    # a socket refuses a deadline that is not a number, so the parser
    # refuses the flag before the command takes the lock.  The `=` form
    # hands argparse a leading minus as the value on every Python.
    http = _FakeHTTP(_LOCK_OK)
    argv = ["lock", verb, "L", "--wait", "--timeout=" + value]
    if verb == "run":
        argv += ["--", sys.executable, "-c", "pass"]
    assert job_cli(argv, http) == 2  # the usage exit code
    assert (
        "argument --timeout: SECONDS must be a finite number, "
        "not {!r}".format(value)
    ) in capsys.readouterr().err
    assert http.calls == []


@pytest.mark.parametrize(
    "value, seconds", [("0", 0.0), ("0.5", 0.5), ("1e300", 1e300)]
)
def test_lock_timeout_takes_a_finite_wait_from_0_up(job_cli, value, seconds):
    http = _FakeHTTP(
        {"/v1/lock/acquire": (200, {"acquired": True, "token": "h1"})}
    )
    argv = ["lock", "acquire", "L", "--wait", "--timeout", value]
    assert job_cli(argv, http) == 0
    assert http.calls[0]["json"]["blockSeconds"] == seconds
    assert http.calls[0]["timeout"] == seconds + jobcli._DEFAULT_TIMEOUT


@pytest.mark.parametrize("value", ["-1", "-0.5", "-100", "-0.0"])
def test_lock_timeout_below_0_is_no_wait(job_cli, value):
    # the daemon reads a negative blockSeconds as no wait, so the client
    # sends 0 and keeps its own deadline above the socket's floor
    http = _FakeHTTP(
        {"/v1/lock/acquire": (200, {"acquired": True, "token": "h1"})}
    )
    argv = ["lock", "acquire", "L", "--wait", "--timeout=" + value]
    assert job_cli(argv, http) == 0
    assert http.calls[0]["json"]["blockSeconds"] == 0.0
    assert http.calls[0]["timeout"] == jobcli._DEFAULT_TIMEOUT


def test_lock_run_with_a_timeout_below_0_runs_its_command(job_cli):
    http = _FakeHTTP(_LOCK_OK)
    argv = ["lock", "run", "L", "--timeout=-1", "--"]
    argv += [sys.executable, "-c", "import sys; sys.exit(7)"]
    assert job_cli(argv, http) == 7  # the wrapped command ran


# --------------------------------------------------------------------------
# artifact + secret
# --------------------------------------------------------------------------


def test_artifact_put_from_file(job_cli, capsys, tmp_path):
    src = tmp_path / "a.txt"
    src.write_bytes(b"payload")
    http = _FakeHTTP({"/v1/artifact/put": (200, {"sha256": "abc", "size": 7})})
    assert job_cli(["artifact", "put", "a.txt", str(src)], http) == 0
    assert http.calls[0]["data"] == b"payload"
    assert capsys.readouterr().out == "abc\n"


def test_artifact_get_to_file(job_cli, tmp_path):
    http = _FakeHTTP({"/v1/artifact/get": (200, b"the-bytes")})
    out = tmp_path / "out.bin"
    assert (
        job_cli(["artifact", "get", "a", "-o", str(out)], http) == 0
    )
    assert out.read_bytes() == b"the-bytes"


def test_artifact_list(job_cli, capsys):
    http = _FakeHTTP(
        {"/v1/artifact/list": (200, {"artifacts": [{"name": "x"}]})}
    )
    assert job_cli(["artifact", "list"], http) == 0
    assert capsys.readouterr().out == "x\n"


def test_artifact_get_plaintext_error_body_clean_error(job_cli, capsys):
    # a PLAINTEXT error body, not JSON. This daemon's endpoint now wraps
    # even its reasonless 401 in the envelope (jobapi error_mw), so the
    # shape below comes from a daemon older than that arm, a reverse proxy,
    # or a transport-level failure aiohttp answers itself. It must surface
    # as the endpoint's HTTP error (a clean _CliError), never a
    # JSONDecodeError traceback -- the binary artifact/xcom verbs used to
    # parse error bodies unguarded, unlike every _json-routed verb.
    http = _FakeHTTP({"/v1/artifact/get": (401, b"401: Unauthorized")})
    assert job_cli(["artifact", "get", "a"], http) == 1
    assert "HTTP 401" in capsys.readouterr().err


def test_artifact_put_plaintext_error_body_clean_error(
    job_cli, capsys, tmp_path
):
    src = tmp_path / "a.txt"
    src.write_bytes(b"payload")
    http = _FakeHTTP({"/v1/artifact/put": (401, b"401: Unauthorized")})
    assert job_cli(["artifact", "put", "a.txt", str(src)], http) == 1
    assert "HTTP 401" in capsys.readouterr().err


def test_secret_get(job_cli, capsys):
    http = _FakeHTTP({"/v1/secret/get": (200, {"value": "sekret"})})
    assert job_cli(["secret", "get", "TOKEN"], http) == 0
    assert capsys.readouterr().out == "sekret\n"


def test_secret_get_missing_exit_4(job_cli):
    http = _FakeHTTP({"/v1/secret/get": (404, {})})
    assert job_cli(["secret", "get", "NOPE"], http) == 4


# --------------------------------------------------------------------------
# no environment (not inside a job)
# --------------------------------------------------------------------------


def test_no_env_errors(monkeypatch, cli_runner, capsys):
    # the bare conftest cli_runner, not job_cli: the point is the
    # CRONSTABLE_STATE_* environment being absent.
    monkeypatch.delenv("CRONSTABLE_STATE_URL", raising=False)
    monkeypatch.delenv("CRONSTABLE_STATE_TOKEN", raising=False)
    assert cli_runner(["state", "get", "k"]) == 1
    assert "job state connection is unavailable" in capsys.readouterr().err


def test_typed_value_parsing():
    assert jobcli._typed_value("100") == 100
    assert jobcli._typed_value("1.5") == 1.5
    assert jobcli._typed_value("2026-07-01") == "2026-07-01"


def test_http_opener_carries_no_proxies():
    # the CLI's opener is built with ProxyHandler({}): urllib drops the
    # no-op handler entirely, so no handler in the chain carries a proxy
    # map -- the default opener would honor http_proxy env vars and route
    # loopback state calls (bearer run token included) through an external
    # proxy.  The live-wire proof is test_cli_subprocess_ignores_proxy_env
    # in test_state_job_api.py.
    assert not any(
        getattr(h, "proxies", None) for h in jobcli._OPENER.handlers
    )
    assert not any(
        isinstance(h, urllib.request.ProxyHandler)
        for h in jobcli._OPENER.handlers
    )


# --------------------------------------------------------------------------
# clean errors instead of raw tracebacks (review findings)
# --------------------------------------------------------------------------


def test_state_set_bad_json_clean_error(job_cli, capsys):
    http = _FakeHTTP()
    code = job_cli(["state", "set", "k", "not json", "--json"], http)
    assert code == 1
    assert "not valid JSON" in capsys.readouterr().err
    assert http.calls == []  # failed before any request


def test_lock_run_no_command_exit_1(job_cli, capsys):
    http = _FakeHTTP(
        {"/v1/lock/acquire": (200, {"acquired": True, "token": "h"})}
    )
    # `lock run L --` with nothing after -- leaves an empty command.
    assert job_cli(["lock", "run", "L", "--"], http) == 1
    assert "needs a command" in capsys.readouterr().err
    # rejected before taking the lock.
    assert not any(c["path"] == "/v1/lock/acquire" for c in http.calls)


def test_lock_run_bad_command_clean_error(job_cli, capsys):
    http = _FakeHTTP(
        {
            "/v1/lock/acquire": (200, {"acquired": True, "token": "h"}),
            "/v1/lock/release": (200, {"released": True}),
        }
    )
    argv = ["lock", "run", "L", "--", "/no/such/command-xyz"]
    assert job_cli(argv, http) == 1
    assert "cannot run" in capsys.readouterr().err
    # the lock is still released despite the failure.
    assert any(c["path"] == "/v1/lock/release" for c in http.calls)


def test_artifact_put_bad_file_clean_error(job_cli, capsys, tmp_path):
    http = _FakeHTTP()
    missing = str(tmp_path / "does-not-exist.bin")
    assert job_cli(["artifact", "put", "n", missing], http) == 1
    assert "cannot read" in capsys.readouterr().err
    assert http.calls == []  # failed before any request


def test_response_timeout_clean_error(monkeypatch, job_cli, capsys):
    # a daemon that ACCEPTS the connection but never answers (state store
    # wedged on a dead mount -- the exact case the request deadline was
    # added for) must fail like every other transport error: exit 1 with
    # the one-line "cannot reach" message.  urllib wraps only request-SEND
    # errors in URLError; the timeout waiting for the response escapes as
    # a raw TimeoutError, which used to crash the CLI with a traceback.
    # Driven over a real socket, NOT the _http seam, so the whole urllib
    # path is exercised.
    import socket

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)  # never accepted: the backlog completes the connect,
    # the request is sent, and no response ever comes back.
    port = srv.getsockname()[1]
    monkeypatch.setattr(jobcli, "_DEFAULT_TIMEOUT", 0.25)
    try:
        code = job_cli(
            ["state", "get", "k"],
            url="http://127.0.0.1:{}".format(port),
        )
    finally:
        srv.close()
    assert code == 1  # the transport-error exit code, not a crash
    err = capsys.readouterr().err
    assert "cannot reach the cronstable state endpoint" in err
    assert "Traceback" not in err

# ===========================================================================
# The _http seam itself (fake opener), plus the branches the
# happy-path sections skip: artifact/xcom IO, lock run failures.
# ===========================================================================

# ---------------------------------------------------------------------------
# the _http seam itself
# ---------------------------------------------------------------------------


class _FakeResponse:
    def __init__(self, status, body, headers=None):
        self.status = status
        self.headers = headers or {"X-One": "1"}
        self._body = body

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _FakeOpener:
    def __init__(self, outcome):
        self._outcome = outcome
        self.request = None

    def open(self, req, timeout=None):
        self.request = req
        if isinstance(self._outcome, Exception):
            raise self._outcome
        return self._outcome


def _post(monkeypatch, outcome, **kwargs):
    monkeypatch.setenv("CRONSTABLE_STATE_URL", "http://127.0.0.1:1")
    monkeypatch.setenv("CRONSTABLE_STATE_TOKEN", "tok")
    opener = _FakeOpener(outcome)
    monkeypatch.setattr(jobcli, "_OPENER", opener)
    result = jobcli._http("POST", "/v1/kv/set", **kwargs)
    return result, opener


def test_http_json_body_and_headers(monkeypatch):
    (status, headers, body), opener = _post(
        monkeypatch,
        _FakeResponse(200, b'{"ok": 1}'),
        json_body={"key": "k"},
    )
    assert (status, body) == (200, b'{"ok": 1}')
    assert headers == {"X-One": "1"}
    req = opener.request
    assert req.get_header("Content-type") == "application/json"
    assert json.loads(req.data) == {"key": "k"}
    assert req.get_header("Authorization") == "Bearer tok"


def test_http_raw_data_is_octet_stream(monkeypatch):
    _result, opener = _post(
        monkeypatch, _FakeResponse(200, b"{}"), data=b"\x00\x01"
    )
    req = opener.request
    assert req.get_header("Content-type") == "application/octet-stream"
    assert req.data == b"\x00\x01"


def test_http_error_response_keeps_status(monkeypatch):
    err = urllib.error.HTTPError(
        "http://x", 409, "conflict", None, io.BytesIO(b'{"error": "busy"}')
    )
    (status, headers, body), _ = _post(monkeypatch, err)
    assert status == 409
    assert headers == {}
    assert body == b'{"error": "busy"}'


def test_http_unreachable_raises_cli_error(monkeypatch):
    err = urllib.error.URLError(ConnectionRefusedError(61, "refused"))
    with pytest.raises(jobcli._CliError, match="cannot reach"):
        _post(monkeypatch, err)


# ---------------------------------------------------------------------------
# CRONSTABLE_STATE_CACERT: verifying the endpoint the daemon handed us
# ---------------------------------------------------------------------------


def _write_ca(tmp_path):
    """Mint a self-signed CA under ``tmp_path``; return its path.

    Only a CA is needed, and no handshake is ever completed here: the whole
    requirement is a file ``ssl.create_default_context()`` can actually
    parse.  The ``importorskip`` lives in the helper so every caller
    self-skips, matching tests/test_web_tls.py (cryptography has no
    win-arm64 wheel and cannot build from source on that runner).
    """
    pytest.importorskip(
        "cryptography",
        reason="cryptography unavailable on this platform (e.g. win-arm64)",
    )
    import datetime

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    now = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "job-ca")])
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=3650))
        .add_extension(
            x509.BasicConstraints(ca=True, path_length=None), critical=True
        )
        .sign(key, hashes.SHA256())
    )
    path = tmp_path / "job-ca.pem"
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return str(path)


def test_opener_without_cacert_is_the_shared_opener(monkeypatch):
    # the plaintext loopback path must be EXACTLY what it was before the
    # endpoint could speak TLS: the same module-global opener object, not a
    # freshly built equivalent (which would be a second place for the
    # no-proxy posture to drift out of).
    monkeypatch.delenv(jobcli.ENV_CACERT, raising=False)
    assert jobcli._opener() is jobcli._OPENER


def test_opener_with_cacert_verifies_against_it(monkeypatch, tmp_path):
    ca = _write_ca(tmp_path)
    monkeypatch.setenv(jobcli.ENV_CACERT, ca)
    # a proxy in the environment while the opener is built: urllib registers
    # a ProxyHandler only when a proxy is configured, so without one the
    # no-proxy assertion below also passes for an opener that reads its
    # proxies from the environment.
    for name in ("http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.setenv(name, "http://127.0.0.1:1")
    opener = jobcli._opener()
    assert opener is not jobcli._OPENER
    https = [
        h
        for h in opener.handlers
        if isinstance(h, urllib.request.HTTPSHandler)
    ]
    assert len(https) == 1
    # the injected CA is the ENTIRE trust set: create_default_context(cafile=)
    # skips load_default_certs(), so a certificate signed by some public root
    # cannot verify by accident.
    assert "job-ca" in str(https[0]._context.get_ca_certs())
    # and _OPENER's no-proxy posture survives: a verifying opener must not
    # quietly regain the http_proxy honoring that would route the bearer run
    # token to an external proxy (see test_http_opener_carries_no_proxies).
    assert not any(
        isinstance(h, urllib.request.ProxyHandler) for h in opener.handlers
    )
    # built once per CA path: `lock run` makes two requests (acquire, then
    # release in its finally) and must not re-parse the PEM for the second.
    assert jobcli._opener() is opener


def test_opener_verifies_strictly_on_every_python(monkeypatch, tmp_path):
    # Python 3.13 and later set these flags by default; the opener sets them
    # on every version, as the daemon's own contexts do.
    flags = ssl.VERIFY_X509_STRICT | ssl.VERIFY_X509_PARTIAL_CHAIN
    real = ssl.create_default_context

    def like_python_312(*args, **kwargs):
        ctx = real(*args, **kwargs)
        ctx.verify_flags &= ~flags
        return ctx

    monkeypatch.setattr(ssl, "create_default_context", like_python_312)
    monkeypatch.setattr(jobcli, "_TLS_OPENERS", {})
    monkeypatch.setenv(jobcli.ENV_CACERT, _write_ca(tmp_path))
    (https,) = [
        h
        for h in jobcli._opener().handlers
        if isinstance(h, urllib.request.HTTPSHandler)
    ]
    assert https._context.verify_flags & flags == flags


def test_opener_with_unloadable_cacert_is_a_clean_error(monkeypatch, tmp_path):
    # a CA path that does not resolve is the job environment's problem, and
    # the message names the bundle.
    monkeypatch.setenv(jobcli.ENV_CACERT, str(tmp_path / "no-such-ca.pem"))
    with pytest.raises(jobcli._CliError, match="cannot load the CA bundle"):
        jobcli._opener()


def test_tls_verification_failure_has_its_own_message(monkeypatch):
    # a certificate that does not verify reaches the transport WRAPPED
    # (urllib turns the OSError the handshake raised into a URLError). The
    # endpoint answered, so the message leaves out "cannot reach" and names
    # the env var whose value is in question.
    monkeypatch.delenv(jobcli.ENV_CACERT, raising=False)
    err = urllib.error.URLError(
        ssl.SSLCertVerificationError(
            1, "certificate verify failed: self-signed certificate"
        )
    )
    with pytest.raises(jobcli._CliError) as ei:
        _post(monkeypatch, err)
    message = str(ei.value)
    assert "TLS verification failed" in message
    assert jobcli.ENV_CACERT in message
    assert "cannot reach" not in message
    # the transport's advice names flags that the job commands lack
    assert "--cacert" not in message and "--insecure" not in message


def test_http_refuses_a_redirect(monkeypatch):
    # urllib resends every header to a redirect's target, the run token
    # included, so the reply is an error and nothing follows it
    moved = _FakeResponse(
        307, b"", {"Location": "http://203.0.113.9/v1/kv/set"}
    )
    with pytest.raises(jobcli._CliError) as ei:
        _post(monkeypatch, moved)
    message = str(ei.value)
    assert "the cronstable state endpoint at http://127.0.0.1:1" in message
    assert "redirects to 'http://203.0.113.9/v1/kv/set'" in message
    assert "--url" not in message


def test_shared_opener_follows_no_redirect():
    assert jobcli._OPENER is webclient.OPENER
    assert any(
        isinstance(h, webclient.NoRedirect) for h in jobcli._OPENER.handlers
    )


def test_http_reply_that_is_not_http_is_a_clean_error(monkeypatch):
    import http.client

    with pytest.raises(jobcli._CliError, match="no HTTP reply from"):
        _post(monkeypatch, http.client.BadStatusLine("SSH-2.0-OpenSSH"))


def test_http_sends_the_given_method(monkeypatch):
    # an empty body still goes out as the POST that the caller named
    _result, opener = _post(monkeypatch, _FakeResponse(200, b"{}"), data=b"")
    assert opener.request.get_method() == "POST"


def test_http_timeout_that_no_socket_takes_raises_cli_error(monkeypatch):
    # the transport refuses the value before it opens a connection
    with pytest.raises(jobcli._CliError) as ei:
        _post(monkeypatch, _FakeResponse(200, b"{}"), timeout=float("nan"))
    assert str(ei.value) == (
        "cannot send a request to the cronstable state endpoint at "
        "http://127.0.0.1:1: the timeout of nan seconds is not greater "
        "than 0"
    )


def test_parse_body_wraps_non_object_json():
    assert jobcli._parse_body(b"[1, 2]") == {"value": [1, 2]}
    assert jobcli._parse_body(b"") == {}
    assert jobcli._parse_body(b"401: Unauthorized") == {}


# ---------------------------------------------------------------------------
# a reply outside 2xx is a failure
# ---------------------------------------------------------------------------


def test_ok_returns_a_2xx_body_and_raises_for_every_other_status():
    assert jobcli._ok(200, {"value": 1}) == {"value": 1}
    assert jobcli._ok(204, {}) == {}
    for status in (199, 300, 302, 304, 400, 503):
        with pytest.raises(jobcli._CliError, match="HTTP {}".format(status)):
            jobcli._ok(status, {})
    # the endpoint's own error text replaces the status
    with pytest.raises(jobcli._CliError, match="^store down$"):
        jobcli._ok(302, {"error": "store down"})


@pytest.mark.parametrize("status", [302, 304])
@pytest.mark.parametrize(
    "argv",
    [
        ["state", "get", "k"],
        ["state", "set", "k", "v"],
        ["state", "delete", "k"],
        ["state", "keys"],
        ["cursor", "get", "c"],
        ["cursor", "advance", "c", "5"],
        ["idempotent", "order-1"],
        ["idempotent", "order-1", "--release"],
        ["secret", "get", "s"],
        ["secret", "list"],
        ["artifact", "get", "a"],
        ["artifact", "list"],
        ["lock", "acquire", "L"],
        ["lock", "release", "T"],
        ["xcom", "pull", "--task", "b", "--key", "k"],
        ["xcom", "list"],
    ],
    ids=" ".join,
)
def test_3xx_that_names_no_target_is_an_error_for_every_verb(
    monkeypatch, job_cli, capsysbinary, status, argv
):
    # the transport returns a 3xx with no Location header as a status, and
    # no verb reads it as success: `state set` stored nothing, `idempotent`
    # claimed nothing (so exit 5 would tell a guard script to skip its
    # work), and `artifact get` has no artifact to write.  The test drives
    # the real _http with what the redirect-free opener raises for the reply.
    _xcom_env(monkeypatch)
    monkeypatch.delenv(jobcli.ENV_CACERT, raising=False)
    reply = urllib.error.HTTPError(
        "http://x", status, "moved", None, io.BytesIO(b"<html>moved</html>")
    )
    monkeypatch.setattr(jobcli, "_OPENER", _FakeOpener(reply))
    assert job_cli(argv) == 1
    captured = capsysbinary.readouterr()
    assert captured.out == b""
    assert (
        "the state endpoint returned HTTP {}".format(status).encode()
        in captured.err
    )


def test_3xx_that_names_no_target_from_a_real_server_is_an_error(
    monkeypatch, job_cli, capsysbinary
):
    # A real socket, not the _http seam, so the test exercises urllib's own
    # handling of the reply.
    body = b"<html>moved</html>"

    class _Moved(http.server.BaseHTTPRequestHandler):
        def _answer(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.send_response(302)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = _answer

        def log_message(self, *args):
            pass

    monkeypatch.delenv(jobcli.ENV_CACERT, raising=False)
    server = LoopbackHTTPServer(("127.0.0.1", 0), _Moved)
    # a short poll, so that shutdown returns at once
    thread = threading.Thread(
        target=server.serve_forever, args=(0.01,), daemon=True
    )
    thread.start()
    try:
        url = "http://127.0.0.1:{}".format(server.server_port)
        for argv in (
            ["state", "set", "k", "v"],
            ["idempotent", "order-1"],
            ["artifact", "get", "a"],
        ):
            assert job_cli(argv, url=url) == 1
            captured = capsysbinary.readouterr()
            assert captured.out == b""
            assert b"the state endpoint returned HTTP 302" in captured.err
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


# ---------------------------------------------------------------------------
# cursor / secret branches
# ---------------------------------------------------------------------------


def test_cursor_get_prints_value(job_cli, capsys):
    http = _FakeHTTP({"/v1/cursor/get": (200, {"value": 42})})
    assert job_cli(["cursor", "get", "c"], http) == 0
    assert capsys.readouterr().out.strip() == "42"


def test_secret_list_prints_names(job_cli, capsys):
    http = _FakeHTTP({"/v1/secret/list": (200, {"names": ["db", "api"]})})
    assert job_cli(["secret", "list"], http) == 0
    assert capsys.readouterr().out.splitlines() == ["db", "api"]


# ---------------------------------------------------------------------------
# artifact: stdin/put, 404, stdout and file output
# ---------------------------------------------------------------------------


def test_artifact_put_reads_stdin(monkeypatch, job_cli):
    http = _FakeHTTP({"/v1/artifact/put": (200, {"ok": True})})

    class _Stdin:
        buffer = io.BytesIO(b"payload-bytes")

    monkeypatch.setattr(jobcli.sys, "stdin", _Stdin())
    assert job_cli(["artifact", "put", "report"], http) == 0
    assert http.calls[0]["data"] == b"payload-bytes"


def test_artifact_put_reads_file(job_cli, tmp_path):
    http = _FakeHTTP({"/v1/artifact/put": (200, {"ok": True})})
    src = tmp_path / "blob.bin"
    src.write_bytes(b"\x01\x02")
    code = job_cli(
        ["artifact", "put", "report", str(src)], http
    )
    assert code == 0
    assert http.calls[0]["data"] == b"\x01\x02"


def test_artifact_put_unreadable_file(job_cli, tmp_path):
    http = _FakeHTTP()
    code = job_cli(
        ["artifact", "put", "report", str(tmp_path / "ghost")],
        http,
    )
    assert code == 1


def test_artifact_get_not_found(job_cli, capsys):
    http = _FakeHTTP({"/v1/artifact/get": (404, b"")})
    code = job_cli(["artifact", "get", "report"], http)
    assert code == 4
    assert "artifact not found" in capsys.readouterr().err


def test_artifact_get_writes_stdout(job_cli, capsysbinary):
    http = _FakeHTTP({"/v1/artifact/get": (200, b"blob-bytes")})
    assert job_cli(["artifact", "get", "report"], http) == 0
    assert b"blob-bytes" in capsysbinary.readouterr().out


def test_artifact_get_writes_file(job_cli, tmp_path):
    http = _FakeHTTP({"/v1/artifact/get": (200, b"blob-bytes")})
    out = tmp_path / "out.bin"
    code = job_cli(
        ["artifact", "get", "report", "-o", str(out)], http
    )
    assert code == 0
    assert out.read_bytes() == b"blob-bytes"


def test_artifact_get_unwritable_output(job_cli, tmp_path):
    http = _FakeHTTP({"/v1/artifact/get": (200, b"blob")})
    # the output path is a directory: open(..., "wb") fails with OSError
    code = job_cli(
        ["artifact", "get", "report", "-o", str(tmp_path)],
        http,
    )
    assert code == 1


# ---------------------------------------------------------------------------
# xcom: list, pull errors, missing task identity
# ---------------------------------------------------------------------------


def _xcom_env(monkeypatch, taskkey="a"):
    monkeypatch.setenv(jobcli.ENV_DAG_XCOM_SCOPE, "dag:etl/2026")
    if taskkey is not None:
        monkeypatch.setenv(jobcli.ENV_DAG_TASKKEY, taskkey)


def test_xcom_push_requires_taskkey(monkeypatch, job_cli):
    _xcom_env(monkeypatch, taskkey=None)
    monkeypatch.delenv(jobcli.ENV_DAG_TASKKEY, raising=False)
    code = job_cli(["xcom", "push", "--key", "k"], _FakeHTTP())
    assert code == 1


def test_xcom_pull_server_error_is_cli_error(monkeypatch, job_cli):
    _xcom_env(monkeypatch)
    http = _FakeHTTP({"/v1/artifact/get": (500, {"error": "boom"})})
    code = job_cli(
        ["xcom", "pull", "--task", "b", "--key", "k"],
        http,
    )
    assert code == 1


def test_xcom_list_prints_names(monkeypatch, job_cli, capsys):
    _xcom_env(monkeypatch)
    http = _FakeHTTP(
        {
            "/v1/artifact/list": (
                200,
                {"artifacts": [{"name": "a/k"}, {"name": "b/j"}]},
            )
        }
    )
    assert job_cli(["xcom", "list"], http) == 0
    assert capsys.readouterr().out.splitlines() == ["a/k", "b/j"]


def test_xcom_outside_dag_task(monkeypatch, job_cli):
    monkeypatch.delenv(jobcli.ENV_DAG_XCOM_SCOPE, raising=False)
    assert job_cli(["xcom", "list"], _FakeHTTP()) == 1


def test_xcom_push_from_stdin(monkeypatch, job_cli):
    _xcom_env(monkeypatch)
    http = _FakeHTTP({"/v1/artifact/put": (200, {"ok": True})})

    class _Stdin:
        buffer = io.BytesIO(b"result-bytes")

    monkeypatch.setattr(jobcli.sys, "stdin", _Stdin())
    assert job_cli(["xcom", "push", "--key", "k"], http) == 0
    call = http.calls[0]
    assert call["data"] == b"result-bytes"
    assert call["query"]["name"] == "a/k"


def test_xcom_push_from_file(monkeypatch, job_cli, tmp_path):
    _xcom_env(monkeypatch)
    http = _FakeHTTP({"/v1/artifact/put": (200, {"ok": True})})
    src = tmp_path / "out.json"
    src.write_bytes(b'{"rows": 3}')
    code = job_cli(
        ["xcom", "push", "--key", "k", str(src)], http
    )
    assert code == 0
    assert http.calls[0]["data"] == b'{"rows": 3}'


def test_xcom_push_unreadable_file(monkeypatch, job_cli, tmp_path):
    _xcom_env(monkeypatch)
    code = job_cli(
        ["xcom", "push", "--key", "k", str(tmp_path / "ghost")],
        _FakeHTTP(),
    )
    assert code == 1


def test_xcom_pull_not_found(monkeypatch, job_cli, capsys):
    _xcom_env(monkeypatch)
    http = _FakeHTTP({"/v1/artifact/get": (404, b"")})
    code = job_cli(
        ["xcom", "pull", "--task", "b", "--key", "k"],
        http,
    )
    assert code == 4
    assert "no xcom" in capsys.readouterr().err


def test_xcom_pull_to_stdout_and_map_index(monkeypatch, job_cli, capsysbinary):
    _xcom_env(monkeypatch)
    http = _FakeHTTP({"/v1/artifact/get": (200, b"payload")})
    code = job_cli(
        ["xcom", "pull", "--task", "b", "--key", "k", "--map-index", "2"],
        http,
    )
    assert code == 0
    assert b"payload" in capsysbinary.readouterr().out
    assert http.calls[0]["query"]["name"] == "b#2/k"


def test_xcom_pull_to_file(monkeypatch, job_cli, tmp_path):
    _xcom_env(monkeypatch)
    http = _FakeHTTP({"/v1/artifact/get": (200, b"payload")})
    out = tmp_path / "in.bin"
    code = job_cli(
        ["xcom", "pull", "--task", "b", "--key", "k", "-o", str(out)],
        http,
    )
    assert code == 0
    assert out.read_bytes() == b"payload"


def test_xcom_pull_unwritable_output(monkeypatch, job_cli, tmp_path):
    _xcom_env(monkeypatch)
    http = _FakeHTTP({"/v1/artifact/get": (200, b"payload")})
    code = job_cli(
        ["xcom", "pull", "--task", "b", "--key", "k", "-o", str(tmp_path)],
        http,
    )
    assert code == 1


# ---------------------------------------------------------------------------
# lock run failure modes
# ---------------------------------------------------------------------------

_LOCK_OK = {
    "/v1/lock/acquire": (200, {"acquired": True, "token": "T"}),
    "/v1/lock/release": (200, {"released": True}),
}


def test_lock_run_requires_a_command(job_cli):
    code = job_cli(["lock", "run", "l"], _FakeHTTP(_LOCK_OK))
    assert code == 1


def test_lock_run_unrunnable_command_releases(job_cli):
    http = _FakeHTTP(_LOCK_OK)
    code = job_cli(
        ["lock", "run", "l", "--", "definitely-not-a-command-xyz"],
        http,
    )
    assert code == 1
    # the hold was released in the finally despite the failed spawn
    assert [c["path"] for c in http.calls] == [
        "/v1/lock/acquire",
        "/v1/lock/release",
    ]


def test_lock_release_verb(job_cli):
    http = _FakeHTTP(_LOCK_OK)
    assert job_cli(["lock", "release", "T"], http) == 0
    assert http.calls[0]["path"] == "/v1/lock/release"
    assert http.calls[0]["json"] == {"token": "T"}


def test_lock_run_release_reads_a_renewed_ca_file(job_cli, monkeypatch):
    # a renewal can replace the CA file while the wrapped command runs. The
    # opener from the acquire comes first, because the listener serves the
    # previous certificate until the daemon's next reload pass.
    monkeypatch.setattr(jobcli, "_TLS_OPENERS", {"ca.pem": object()})
    http = _FakeHTTP(_LOCK_OK)
    openers = []

    def renewed(method, path, **kwargs):
        if path == "/v1/lock/release":
            openers.append(len(jobcli._TLS_OPENERS))
            if len(openers) == 1:
                raise jobcli._CliError("x") from webclient.TLSError("x")
        return http(method, path, **kwargs)

    argv = ["lock", "run", "l", "--", sys.executable, "-c", "pass"]
    assert job_cli(argv, renewed) == 0
    assert openers == [1, 0]
    assert http.calls[-1]["path"] == "/v1/lock/release"


def test_lock_run_swallows_release_failure(job_cli):
    import sys as real_sys

    http = _FakeHTTP(
        {
            "/v1/lock/acquire": (200, {"acquired": True, "token": "T"}),
            "/v1/lock/release": (500, {"error": "gone"}),
        }
    )
    code = job_cli(
        ["lock", "run", "l", "--", real_sys.executable, "-c", "pass"],
        http,
    )
    # the wrapped command's exit code wins; the failed release is swallowed
    assert code == 0
    # the hold was released in the finally despite the failed spawn
    assert [c["path"] for c in http.calls] == [
        "/v1/lock/acquire",
        "/v1/lock/release",
    ]


# ---------------------------------------------------------------------------
# defensive unknown-action raises (unreachable through argparse)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "func,ns",
    [
        (jobcli._cmd_state, {"state_command": "bogus"}),
        (jobcli._cmd_cursor, {"cursor_command": "bogus"}),
        (jobcli._cmd_secret, {"secret_command": "bogus"}),
        (jobcli._cmd_artifact, {"artifact_command": "bogus"}),
        (jobcli._cmd_lock, {"lock_command": "bogus"}),
    ],
)
def test_unknown_actions_raise(monkeypatch, func, ns):
    monkeypatch.setenv("CRONSTABLE_STATE_URL", "http://127.0.0.1:1")
    monkeypatch.setenv("CRONSTABLE_STATE_TOKEN", "tok")
    with pytest.raises(jobcli._CliError, match="unknown"):
        func(argparse.Namespace(**ns))


def test_unknown_xcom_action_raises(monkeypatch):
    monkeypatch.setenv(jobcli.ENV_DAG_XCOM_SCOPE, "dag:x/1")
    with pytest.raises(jobcli._CliError, match="unknown xcom action"):
        jobcli._cmd_xcom(argparse.Namespace(xcom_command="bogus"))


# --------------------------------------------------------------------------
# param
# --------------------------------------------------------------------------

_PARAMS = {"target": "prod", "batch_size": 500, "dry": False}


@pytest.mark.parametrize(
    "value,printed",
    [
        ("prod", "prod\n"),
        ("", "\n"),
        (500, "500\n"),
        (0.5, "0.5\n"),
        (True, "true\n"),
        (False, "false\n"),
    ],
)
def test_param_get_prints_the_value_as_the_variable_holds_it(
    job_cli, capsys, value, printed
):
    http = _FakeHTTP({"/v1/param/get": (200, {"value": value})})
    assert job_cli(["param", "get", "target"], http) == 0
    assert capsys.readouterr().out == printed
    assert http.calls[0]["query"] == {"name": "target"}
    assert http.calls[0]["method"] == "GET"


def test_param_get_missing_exit_4(job_cli, capsys):
    http = _FakeHTTP({"/v1/param/get": (404, {})})
    assert job_cli(["param", "get", "nope"], http) == 4
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "this run has no parameter: nope" in captured.err


def test_param_list_prints_sorted_names(job_cli, capsys):
    http = _FakeHTTP({"/v1/param/list": (200, {"params": _PARAMS})})
    assert job_cli(["param", "list"], http) == 0
    assert capsys.readouterr().out == "batch_size\ndry\ntarget\n"


def test_param_dump_prints_one_json_object(job_cli, capsys):
    http = _FakeHTTP({"/v1/param/list": (200, {"params": _PARAMS})})
    assert job_cli(["param", "dump"], http) == 0
    assert json.loads(capsys.readouterr().out) == _PARAMS
    # a run with no parameters dumps an empty object and lists nothing
    http = _FakeHTTP({"/v1/param/list": (200, {"params": {}})})
    assert job_cli(["param", "dump"], http) == 0
    assert capsys.readouterr().out == "{}\n"
    assert job_cli(["param", "list"], http) == 0
    assert capsys.readouterr().out == ""


def test_param_without_an_action_and_endpoint_errors(job_cli, capsys):
    assert job_cli(["param"]) == 2
    assert "no action given" in capsys.readouterr().err
    http = _FakeHTTP({"/v1/param/list": (500, {"error": "boom"})})
    assert job_cli(["param", "dump"], http) == 1
    assert "boom" in capsys.readouterr().err


def test_unknown_param_action_raises(monkeypatch):
    monkeypatch.setenv("CRONSTABLE_STATE_URL", "http://127.0.0.1:1")
    monkeypatch.setenv("CRONSTABLE_STATE_TOKEN", "tok")
    with pytest.raises(jobcli._CliError, match="unknown param action"):
        jobcli._cmd_param(argparse.Namespace(param_command="bogus"))

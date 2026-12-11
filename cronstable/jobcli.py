"""Job state commands: ``cronstable state|cursor|lock|artifact|...``.

Jobs use these commands to access durable key-value storage, processing
cursors, distributed locks, artifacts, idempotency keys, and run-scoped
secrets. Each command reads ``CRONSTABLE_STATE_URL`` and
``CRONSTABLE_STATE_TOKEN`` from the job's environment and calls the
loopback API (:mod:`cronstable.jobapi`) through
:mod:`cronstable.webclient`, the standard-library transport of
``cronstable mcp`` and ``cronstable pair``. The client needs neither
aiohttp nor an event loop.

These commands use a running daemon. The ``cronstable state`` admin
commands, such as ``backup``, ``restore``, ``gc``, and ``check``, operate
directly on the store configured with ``-c``.
``cronstable.__main__`` selects the handler by action name.

The default scope for key-value, cursor, artifact, and lock operations is
the calling job's name. To coordinate across jobs, use ``--global`` or
``--scope NAME`` to select a shared namespace.
"""

import argparse
import json
import os
import ssl
import sys
import urllib.parse
import urllib.request
from typing import Any

from cronstable import cryptoprofile, webclient

# The env vars the daemon injects (see cronstable.jobapi); the job CLI is the
# consumer.  Hardcoded here rather than imported so the CLI never pulls aiohttp
# into its import graph; these three names are a stable wire contract.
ENV_URL = "CRONSTABLE_STATE_URL"
ENV_TOKEN = "CRONSTABLE_STATE_TOKEN"
# Injected too, but only when state.jobApi.tls.ca is set: the trust anchor to
# verify the endpoint against, because an internally-issued certificate is
# signed by nothing the job's Python already trusts.  It rides in on the
# environment rather than a flag for two reasons: it is the same kind of fact
# as the URL and the token (where the endpoint is, how to speak to it), and a
# per-subcommand --cacert would have to be threaded through every job-facing
# verb.  There is deliberately no way to disable verification from here:
# nothing running inside a job's environment should be able to downgrade the
# channel that carries that job's own secrets.
ENV_CACERT = "CRONSTABLE_STATE_CACERT"

# Injected into every DAG task so `cronstable xcom` knows this task's own
# key and the run's shared XCom scope (an artifact scope; XCom is a thin,
# task-keyed convention over the durable artifact store).  Hardcoded for the
# same reason as above: a stable wire contract (see cronstable.dag).
ENV_DAG_XCOM_SCOPE = "CRONSTABLE_DAG_XCOM_SCOPE"
ENV_DAG_TASKKEY = "CRONSTABLE_DAG_TASKKEY"

# Exit codes: 0 success, 1 a real error, 2 usage, 3 lock not acquired, 4 the
# looked-up thing does not exist (so a script can branch on "missing"), 5 an
# idempotency key already claimed.  "Duplicate" gets its own code rather than
# sharing 1 with errors: a store outage must never masquerade as "a prior
# caller already did the work" to a guard script.
EXIT_ERROR = 1
EXIT_NOT_ACQUIRED = 3
EXIT_NOT_FOUND = 4
EXIT_DUPLICATE = 5


class _CliError(Exception):
    """A user-facing failure: printed to stderr, exits non-zero."""


# The shared opener, which uses no proxy and follows no redirect.  The
# default urllib opener honors http_proxy/HTTP_PROXY, which would route every
# state call, bearer run token included, to an external proxy that cannot
# reach the daemon's 127.0.0.1 endpoint anyway (CPython's bypass logic does
# not exempt loopback).  It also resends that token to a redirect's target.
_OPENER = webclient.OPENER

# Every request gets a deadline so a wedged daemon (state store on a dead
# mount) cannot hang the calling job forever.  Every verb but a blocking lock
# acquire is answered in milliseconds, so this is generous; the long poll
# passes its own deadline (blockSeconds plus this margin).
_DEFAULT_TIMEOUT = 30.0


# --------------------------------------------------------------------------
# HTTP transport (stdlib only, monkeypatchable in tests via _http)
# --------------------------------------------------------------------------


def _endpoint() -> tuple[str, str]:
    url = os.environ.get(ENV_URL)
    token = os.environ.get(ENV_TOKEN)
    if not url or not token:
        raise _CliError(
            "job state connection is unavailable: {} is not set. Run this "
            "command inside a cronstable job and configure a `state` "
            "section with state.jobApi.enabled set to true.".format(ENV_URL)
        )
    return url, token


# The verifying openers, keyed by the CA path that produced them.  Built once
# each for the same reason _OPENER is a module global: `lock run` makes two
# requests (the acquire, then the release in its finally), and re-reading and
# re-parsing the CA PEM for the second one buys nothing, since the injected
# environment cannot change under a running CLI process.  Keyed by path rather
# than held in a single slot so the cache can never hand back an opener built
# for a DIFFERENT CA than the one the environment currently names.
_TLS_OPENERS: dict[str, urllib.request.OpenerDirector] = {}


def _opener(url: str = "") -> urllib.request.OpenerDirector:
    """The opener a request to ``url`` goes through: verifying, or the plain
    one.

    With ENV_CACERT unset this is _OPENER itself under the ``default``
    cryptographic profile, and under any profile for an ``http://`` endpoint,
    which has no TLS to restrict.  Otherwise
    :func:`cronstable.webclient.build_opener` pairs the same no-proxy,
    no-redirect handlers with an HTTPSHandler pinned to that CA and held to
    the profile.

    ``ssl`` is imported at module scope rather than deferred into here
    because deferring it would buy nothing: ``urllib.request`` already pulls
    it in transitively (through ``http.client``), so it is resident before
    this module's first line runs.
    """
    cacert = os.environ.get(ENV_CACERT)
    try:
        # The daemon names its cryptographic profile in each run's
        # environment, so this call negotiates what the endpoint requires.
        profile = cryptoprofile.active()
    except cryptoprofile.ProfileError as ex:
        raise _CliError(str(ex)) from ex
    plaintext = url[:7].lower() == "http://"
    if not cacert and (plaintext or not cryptoprofile.restricted(profile)):
        return _OPENER
    cache_key = "{}\0{}".format(profile, cacert or "")
    cached = _TLS_OPENERS.get(cache_key)
    if cached is not None:
        return cached
    # deferred: a plaintext call loads only the client modules
    from cronstable import tlsutil

    try:
        ctx = tlsutil.apply_profile(
            tlsutil.verify_strictly(
                ssl.create_default_context(cafile=cacert or None)
            )
        )
    except tlsutil.TLSProfileError as ex:
        raise _CliError(str(ex)) from ex
    except (OSError, ssl.SSLError) as ex:
        # A missing or malformed CA file is the job environment's problem and
        # must read as one.
        raise _CliError(
            "cannot load the CA bundle {} points at ({}): {}".format(
                ENV_CACERT, cacert, ex
            )
        ) from ex
    opener = webclient.build_opener(ctx)
    _TLS_OPENERS[cache_key] = opener
    return opener


def _http(
    method: str,
    path: str,
    *,
    query: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    data: bytes | None = None,
    timeout: float | None = None,
) -> tuple[int, dict[str, str], bytes]:
    """One request to the endpoint; return ``(status, headers, body)``.

    The single seam the whole CLI goes through, so a test monkeypatches this
    to drive every verb without a live server.  ``timeout`` overrides the
    default deadline so the server ends a blocking lock acquire's long poll
    before the socket times out.
    """
    url, token = _endpoint()
    full = url.rstrip("/") + path
    if query:
        pairs = {k: v for k, v in query.items() if v is not None}
        if pairs:
            # POSIX argv is decoded with surrogateescape, so a key sourced
            # from a filename or an upstream tool's output can hold lone
            # surrogates; urlencode re-encodes with strict utf-8 and raises
            # UnicodeEncodeError, which no arm below catches: catch it here
            # to report a clean CLI error instead of a traceback.
            try:
                full += "?" + urllib.parse.urlencode(pairs)
            except UnicodeEncodeError as ex:
                raise _CliError(
                    # repr, so the escaped surrogates cannot in turn blow up
                    # writing this very message to the terminal.
                    "{!r} is not valid UTF-8, so it cannot be sent to the "
                    "state endpoint".format(ex.object)
                ) from ex
    headers = {"Authorization": "Bearer " + token}
    body = None
    if json_body is not None:
        body = json.dumps(json_body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    elif data is not None:
        body = data
        headers["Content-Type"] = "application/octet-stream"
    if timeout is None:
        timeout = _DEFAULT_TIMEOUT
    try:
        status, reply, payload = webclient.send(
            full,
            _opener(url),
            timeout,
            "the cronstable state endpoint at {}".format(url),
            headers=headers,
            data=body,
            method=method,
        )
    except webclient.ProfileRefused as ex:
        # The detail names the profile and what it refuses.
        raise _CliError(ex.detail) from ex
    except webclient.TLSError as ex:
        # The endpoint answered and its certificate did not verify, so the
        # message names the variable that sets the CA.  ``detail`` leaves
        # out the transport's advice, which names flags that this client
        # lacks.
        raise _CliError(
            "{} (does {} point at the CA that signed the daemon's "
            "certificate?)".format(ex.detail, ENV_CACERT)
        ) from ex
    except webclient.ClientError as ex:
        raise _CliError(ex.detail) from ex
    return status, dict(reply), payload


def _parse_body(body: bytes) -> dict[str, Any]:
    """A response body as a dict, tolerating non-JSON.

    Error bodies are not always JSON.  This daemon's endpoint wraps
    every error it serves in the ``{"error": ...}`` envelope, but the CLI
    may be talking to one older than that arm, and a reverse proxy or a
    transport-level failure aiohttp answers itself still renders as
    plaintext (``401: Unauthorized``).  A parse failure must degrade to
    ``{}`` so the caller's ``_ok`` raises the endpoint's HTTP status as a
    clean ``_CliError``, never a ``JSONDecodeError`` traceback.
    """
    try:
        parsed = json.loads(body) if body else {}
    except ValueError:
        parsed = {}
    if not isinstance(parsed, dict):
        parsed = {"value": parsed}
    return parsed


def _json(
    method: str,
    path: str,
    *,
    query: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    timeout: float | None = None,
) -> tuple[int, dict[str, Any]]:
    # timeout is forwarded only when explicitly set: _http applies the
    # default itself, and test fakes of the _http seam predate the kwarg.
    kwargs: dict[str, Any] = {}
    if timeout is not None:
        kwargs["timeout"] = timeout
    status, _headers, body = _http(
        method, path, query=query, json_body=json_body, **kwargs
    )
    return status, _parse_body(body)


def _ok(status: int, data: dict[str, Any]) -> dict[str, Any]:
    """Return the body of a 2xx reply, or raise the endpoint's error.

    Every other status is a failure. That includes a 3xx that names no
    redirect target, which the transport returns as a status.
    """
    if not 200 <= status < 300:
        raise _CliError(
            data.get("error")
            or "the state endpoint returned HTTP {}".format(status)
        )
    return data


# --------------------------------------------------------------------------
# small helpers
# --------------------------------------------------------------------------


def _scope_of(args: argparse.Namespace) -> str | None:
    """The scope to send, or ``None`` to let the daemon default to the job."""
    if getattr(args, "use_global", False):
        return "global"
    return getattr(args, "scope", None)


def _emit(value: Any) -> None:
    """Print a value: strings verbatim, everything else as compact JSON."""
    if isinstance(value, str):
        sys.stdout.write(value + "\n")
    else:
        sys.stdout.write(json.dumps(value) + "\n")


def _typed_value(raw: str) -> Any:
    """Parse a cursor value: int, then float, else the raw string.

    So a numeric watermark compares numerically (``9 < 10``) and an ISO
    timestamp compares as the string it is (``2026-06 < 2026-07``).
    """
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        return raw


# --------------------------------------------------------------------------
# verb handlers
# --------------------------------------------------------------------------


def _cmd_state(args: argparse.Namespace) -> int:
    scope = _scope_of(args)
    action = args.state_command
    if action == "get":
        status, data = _json(
            "GET", "/v1/kv/get", query={"scope": scope, "key": args.key}
        )
        if status == 404:
            print("key not found: {}".format(args.key), file=sys.stderr)
            return EXIT_NOT_FOUND
        _emit(_ok(status, data).get("value"))
        return 0
    if action == "set":
        if args.json:
            try:
                value = json.loads(args.value)
            except ValueError as ex:
                raise _CliError(
                    "--json was given but VALUE is not valid JSON: {}".format(
                        ex
                    )
                ) from ex
        else:
            value = args.value
        status, data = _json(
            "POST",
            "/v1/kv/set",
            json_body={"scope": scope, "key": args.key, "value": value},
        )
        _ok(status, data)
        return 0
    if action == "delete":
        status, data = _json(
            "POST",
            "/v1/kv/delete",
            json_body={"scope": scope, "key": args.key},
        )
        return 0 if _ok(status, data).get("existed") else EXIT_NOT_FOUND
    if action == "keys":
        status, data = _json("GET", "/v1/kv/list", query={"scope": scope})
        for entry in _ok(status, data).get("keys", []):
            sys.stdout.write(str(entry.get("key")) + "\n")
        return 0
    raise _CliError("unknown state action {!r}".format(action))


def _cmd_cursor(args: argparse.Namespace) -> int:
    scope = _scope_of(args)
    if args.cursor_command == "get":
        status, data = _json(
            "GET", "/v1/cursor/get", query={"scope": scope, "name": args.name}
        )
        if status == 404:
            print("cursor not set: {}".format(args.name), file=sys.stderr)
            return EXIT_NOT_FOUND
        _emit(_ok(status, data).get("value"))
        return 0
    if args.cursor_command == "advance":
        status, data = _json(
            "POST",
            "/v1/cursor/advance",
            json_body={
                "scope": scope,
                "name": args.name,
                "value": _typed_value(args.value),
                "force": args.force,
            },
        )
        _emit(_ok(status, data).get("value"))
        return 0
    raise _CliError("unknown cursor action {!r}".format(args.cursor_command))


def _cmd_idempotent(args: argparse.Namespace) -> int:
    scope = _scope_of(args)
    if args.release:
        status, data = _json(
            "POST",
            "/v1/idempotency/release",
            json_body={"scope": scope, "key": args.key},
        )
        _ok(status, data)
        return 0
    status, data = _json(
        "POST",
        "/v1/idempotency/claim",
        json_body={"scope": scope, "key": args.key, "ttl": args.ttl},
    )
    # exit 0 when this caller won the claim (fresh: do the work), 5 when a
    # prior caller already claimed it (a duplicate: skip). Made for a shell
    # guard: `cronstable idempotent "$KEY" && do-the-side-effect`.  Distinct
    # from EXIT_ERROR (1, used for transport/store failures) so an outage
    # is detectable instead of reading as "already done".
    return 0 if _ok(status, data).get("fresh") else EXIT_DUPLICATE


def _cmd_secret(args: argparse.Namespace) -> int:
    if args.secret_command == "get":
        status, data = _json(
            "GET", "/v1/secret/get", query={"name": args.name}
        )
        if status == 404:
            print("secret not staged: {}".format(args.name), file=sys.stderr)
            return EXIT_NOT_FOUND
        _emit(_ok(status, data).get("value"))
        return 0
    if args.secret_command == "list":
        status, data = _json("GET", "/v1/secret/list")
        for name in _ok(status, data).get("names", []):
            sys.stdout.write(str(name) + "\n")
        return 0
    raise _CliError("unknown secret action {!r}".format(args.secret_command))


def _cmd_param(args: argparse.Namespace) -> int:
    if args.param_command == "get":
        status, data = _json("GET", "/v1/param/get", query={"name": args.name})
        if status == 404:
            print(
                "this run has no parameter: {}".format(args.name),
                file=sys.stderr,
            )
            return EXIT_NOT_FOUND
        _emit(_ok(status, data).get("value"))
        return 0
    if args.param_command not in ("list", "dump"):
        raise _CliError("unknown param action {!r}".format(args.param_command))
    status, data = _json("GET", "/v1/param/list")
    params = _ok(status, data).get("params") or {}
    if args.param_command == "dump":
        sys.stdout.write(json.dumps(params) + "\n")
        return 0
    for name in sorted(params):
        sys.stdout.write(str(name) + "\n")
    return 0


def _verify_payload(headers: dict[str, str], body: bytes, what: str) -> None:
    """Check a downloaded payload against the daemon's SHA-384 digest.

    The daemon sends ``X-Cronstable-Sha384`` with an artifact published
    under a restricted cryptographic profile. A reply with no such header
    passes unchecked.
    """
    expected = ""
    for key, value in headers.items():
        if key.lower() == "x-cronstable-sha384":
            expected = value.strip().lower()
    if not expected:
        return
    import hashlib

    if hashlib.sha384(body).hexdigest() != expected:
        raise _CliError(
            "{} failed its SHA-384 integrity check: the bytes received do "
            "not match the digest the daemon sent".format(what)
        )


def _cmd_artifact(args: argparse.Namespace) -> int:
    scope = _scope_of(args)
    if args.artifact_command == "put":
        if args.file in (None, "-"):
            payload = sys.stdin.buffer.read()
        else:
            try:
                with open(args.file, "rb") as fobj:
                    payload = fobj.read()
            except OSError as ex:
                raise _CliError(
                    "cannot read {}: {}".format(args.file, ex)
                ) from ex
        status, _headers, body = _http(
            "POST",
            "/v1/artifact/put",
            query={"scope": scope, "name": args.name},
            data=payload,
        )
        data = _ok(status, _parse_body(body))
        # The daemon adds sha384 under a restricted cryptographic profile.
        digest = data.get("sha384") or data.get("sha256", "")
        sys.stdout.write(str(digest) + "\n")
        return 0
    if args.artifact_command == "get":
        status, _headers, body = _http(
            "GET",
            "/v1/artifact/get",
            query={"scope": scope, "name": args.name},
        )
        if status == 404:
            print("artifact not found: {}".format(args.name), file=sys.stderr)
            return EXIT_NOT_FOUND
        if not 200 <= status < 300:
            _ok(status, _parse_body(body))
        _verify_payload(_headers, body, "artifact {!r}".format(args.name))
        if args.output in (None, "-"):
            sys.stdout.buffer.write(body)
        else:
            try:
                with open(args.output, "wb") as fobj:
                    fobj.write(body)
            except OSError as ex:
                raise _CliError(
                    "cannot write {}: {}".format(args.output, ex)
                ) from ex
        return 0
    if args.artifact_command == "list":
        status, data = _json(
            "GET", "/v1/artifact/list", query={"scope": scope}
        )
        for entry in _ok(status, data).get("artifacts", []):
            sys.stdout.write(str(entry.get("name")) + "\n")
        return 0
    raise _CliError(
        "unknown artifact action {!r}".format(args.artifact_command)
    )


def _xcom_scope() -> str:
    scope = os.environ.get(ENV_DAG_XCOM_SCOPE)
    if not scope:
        raise _CliError(
            "workflow task context is unavailable: {} is not set. "
            "Run xcom inside a task started by a cronstable workflow "
            "to share outputs with other tasks in that run.".format(
                ENV_DAG_XCOM_SCOPE
            )
        )
    return scope


def _cmd_xcom(args: argparse.Namespace) -> int:
    scope = _xcom_scope()
    if args.xcom_command == "push":
        my = os.environ.get(ENV_DAG_TASKKEY)
        if not my:
            raise _CliError(
                "cannot determine this task's id ({} unset)".format(
                    ENV_DAG_TASKKEY
                )
            )
        payload = _read_input(args.file)
        status, _headers, body = _http(
            "POST",
            "/v1/artifact/put",
            query={"scope": scope, "name": my + "/" + args.key},
            data=payload,
        )
        _ok(status, _parse_body(body))
        return 0
    if args.xcom_command == "pull":
        upstream = args.task
        if args.map_index is not None:
            upstream = "{}#{}".format(upstream, args.map_index)
        status, _headers, body = _http(
            "GET",
            "/v1/artifact/get",
            query={"scope": scope, "name": upstream + "/" + args.key},
        )
        if status == 404:
            print(
                "no xcom {!r} from task {!r}".format(args.key, upstream),
                file=sys.stderr,
            )
            return EXIT_NOT_FOUND
        if not 200 <= status < 300:
            _ok(status, _parse_body(body))
        _verify_payload(_headers, body, "xcom {!r}".format(args.key))
        _write_output(args.output, body)
        return 0
    if args.xcom_command == "list":
        status, data = _json(
            "GET", "/v1/artifact/list", query={"scope": scope}
        )
        for entry in _ok(status, data).get("artifacts", []):
            sys.stdout.write(str(entry.get("name")) + "\n")
        return 0
    raise _CliError("unknown xcom action {!r}".format(args.xcom_command))


def _read_input(path: str | None) -> bytes:
    if not path or path == "-":
        return sys.stdin.buffer.read()
    try:
        with open(path, "rb") as fobj:
            return fobj.read()
    except OSError as ex:
        raise _CliError("cannot read {}: {}".format(path, ex)) from ex


def _write_output(path: str | None, data: bytes) -> None:
    if not path or path == "-":
        sys.stdout.buffer.write(data)
        return
    try:
        with open(path, "wb") as fobj:
            fobj.write(data)
    except OSError as ex:
        raise _CliError("cannot write {}: {}".format(path, ex)) from ex


def _lock_acquire(args: argparse.Namespace) -> tuple[bool, str | None]:
    scope = _scope_of(args)
    # a --wait long poll is server-bounded by blockSeconds: the client
    # deadline is that plus margin, so the server (not the socket) ends it.
    # The transport caps the deadline at the longest wait a socket takes.
    deadline = args.timeout + _DEFAULT_TIMEOUT if args.wait else None
    status, data = _json(
        "POST",
        "/v1/lock/acquire",
        json_body={
            "scope": scope,
            "name": args.name,
            "permits": args.permits,
            "wait": args.wait,
            "blockSeconds": args.timeout,
            "ttl": args.ttl,
        },
        timeout=deadline,
    )
    data = _ok(status, data)
    return bool(data.get("acquired")), data.get("token")


def _lock_release(token: str) -> None:
    status, data = _json(
        "POST", "/v1/lock/release", json_body={"token": token}
    )
    _ok(status, data)


def _spawn_environment() -> dict[str, str]:
    """:data:`os.environ` for a wrapped command, PyInstaller scrub applied.

    Mirrors :func:`cronstable.job.fixup_pyinstaller_env`, inline because this
    module stays stdlib-only (see the module docstring): restore the loader
    paths a frozen bootloader rewrote and strip its ``_PYI_*`` linkage vars,
    so the wrapped command can itself invoke a frozen binary (this CLI
    included) without the bootloader's parent-process check killing it.
    """
    env = dict(os.environ)
    if getattr(sys, "frozen", False) and sys.platform != "win32":
        for env_var in ("LD_LIBRARY_PATH", "LIBPATH"):
            env[env_var] = env.get(env_var + "_ORIG", "")
    for key in [k for k in env if k.startswith("_PYI_")]:
        del env[key]
    return env


def _cmd_lock(args: argparse.Namespace) -> int:
    if args.lock_command == "acquire":
        acquired, token = _lock_acquire(args)
        if not acquired:
            print("lock not acquired: {}".format(args.name), file=sys.stderr)
            return EXIT_NOT_ACQUIRED
        # print the hold token so a later `cronstable lock release TOKEN` (or a
        # wrapper script) can free it.
        sys.stdout.write(str(token) + "\n")
        return 0
    if args.lock_command == "release":
        _lock_release(args.token)
        return 0
    if args.lock_command == "run":
        # reject a missing command before taking the lock, so a usage mistake
        # does not needlessly acquire (and immediately release) it.
        if not args.run_command:
            raise _CliError(
                "lock run needs a command to run (put it after `--`)"
            )
        # lazy import: only this branch spawns, and subprocess drags in
        # threading, selectors, and signal, a startup cost every other
        # verb (`cronstable state get` inside a job) skips.
        import subprocess

        acquired, token = _lock_acquire(args)
        if not acquired:
            print("lock not acquired: {}".format(args.name), file=sys.stderr)
            return EXIT_NOT_ACQUIRED
        try:
            completed = subprocess.run(
                args.run_command, env=_spawn_environment()
            )
            return completed.returncode
        except OSError as ex:
            # a bad argv (command not found, not executable): report it
            # cleanly rather than leaking the raw OSError traceback. The
            # finally below still releases the lock.
            raise _CliError(
                "cannot run {!r}: {}".format(args.run_command[0], ex)
            ) from ex
        finally:
            # release even if the wrapped command raised or was signalled;
            # the daemon would also free the lease when the run ends, but
            # prompt release lets a peer proceed at once.
            if token is not None:
                try:
                    _lock_release(token)
                except _CliError:
                    pass
    raise _CliError("unknown lock action {!r}".format(args.lock_command))


_DISPATCH = {
    "state": _cmd_state,
    "cursor": _cmd_cursor,
    "lock": _cmd_lock,
    "artifact": _cmd_artifact,
    "idempotent": _cmd_idempotent,
    "secret": _cmd_secret,
    "param": _cmd_param,
    "xcom": _cmd_xcom,
}


def dispatch(args: argparse.Namespace) -> int:
    """Run a parsed job-facing command; return its exit code."""
    handler = _DISPATCH.get(args.command)
    if handler is None:  # pragma: no cover - routed by __main__
        print("cronstable: unknown command", file=sys.stderr)
        return 2
    # a bare `cronstable cursor` (no action) prints help via a missing
    # sub-action
    action_attr = {
        "cursor": "cursor_command",
        "lock": "lock_command",
        "artifact": "artifact_command",
        "secret": "secret_command",
        "param": "param_command",
        "xcom": "xcom_command",
    }.get(args.command)
    if action_attr is not None and getattr(args, action_attr, None) is None:
        print(
            "cronstable {}: no action given (see --help)".format(args.command),
            file=sys.stderr,
        )
        return 2
    try:
        return handler(args)
    except _CliError as ex:
        print("cronstable {}: {}".format(args.command, ex), file=sys.stderr)
        return EXIT_ERROR

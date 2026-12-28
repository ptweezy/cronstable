"""Canonical copies of helpers duplicated across test files (finding B7).

A leaf module like tests/_commands.py: it imports only the stdlib, pytest,
and the cronstable package, never a tests/test_*.py module, so importing it
can never create the circular in-function imports it exists to kill.

Consumers switch over file by file; until a file converts, its local copy
keeps working side by side with the one here.  Where two source files had
diverging variants of the same helper, the version here is a superset and
the parameter differences are documented on the helper itself.
"""

import ast
import asyncio
import datetime
import errno
import http.server
import importlib.util
import json
import os
import socket
import socketserver
import time
import types
import zlib
from zoneinfo import ZoneInfo

import pytest

from cronstable import cronexpr, state
from cronstable.config import parse_config_string
from cronstable.state import FilesystemStateBackend

_UTC = datetime.UTC

# Cert validity anchor. Both source files (tests/test_cluster.py and
# tests/test_web_tls.py) pin the same NOW = 2026-01-01 UTC for cert
# validity windows (not_valid_before NOW-1d, not_valid_after NOW+3650d).
TLS_NOW = datetime.datetime(2026, 1, 1, tzinfo=_UTC)


# --- Resource cleanup -------------------------------------------------------
# Helpers register cleanup callbacks for resources that callers cannot manage
# with a context manager, such as event loops or state store listeners.
# tests/conftest.py runs these callbacks before fixture teardown closes the
# test's event loop. The registry does nothing if no callbacks were registered.


_AT_TEST_END: list = []


def close_at_test_end(closer):
    """Register ``closer()`` to run when the current test ends.

    If the callback returns a coroutine or future, await it on the event
    loop captured during registration. If that loop is closed or no loop
    was active, await the result with ``asyncio.run``.
    Return ``closer`` so the caller can retain the callback.
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    _AT_TEST_END.append((closer, loop))
    return closer


def run_test_end_closers():
    """Run cleanup callbacks in reverse registration order.

    Run every callback even if one fails, then raise the first exception.
    """
    failure = None
    while _AT_TEST_END:
        closer, loop = _AT_TEST_END.pop()
        try:
            result = closer()
            if asyncio.iscoroutine(result) or asyncio.isfuture(result):
                if loop is not None and not loop.is_closed():
                    loop.run_until_complete(result)
                else:
                    asyncio.run(_await(result))
        except BaseException as ex:  # noqa: BLE001 - re-raised below
            failure = failure or ex
    if failure is not None:
        raise failure


async def _await(awaitable):
    return await awaitable


async def start_state(cron, cfg):
    """Start state storage and register cleanup for the end of the test.

    Register cleanup before calling ``cron.start_stop_state(cfg)`` so the
    listener closes even if startup fails.
    """
    if not getattr(cron, "_test_end_stop_registered", False):
        cron._test_end_stop_registered = True
        close_at_test_end(lambda: stop_cron_state(cron))
    return await cron.start_stop_state(cfg)


async def stop_cron_state(cron):
    """Stop the state backend and its loopback job API listener."""
    await cron.start_stop_state(None)


# --- the host clock ---------------------------------------------------------
# LOCAL_ZONE reads the host's zone through cronexpr's two C-library seams;
# pin them to a ZoneInfo so a local-clock test is deterministic on any host.
# ``years`` gives the pinned library the MS CRT's shape: OSError outside it.


def _pin_host_zone(monkeypatch, name, years=None):
    zone = ZoneInfo(name)

    def check(year):
        if years is not None and not years[0] <= year <= years[1]:
            raise OSError(errno.EINVAL, "Invalid argument")

    def civil(utc):
        check(utc.year)
        local = utc.astimezone(zone)
        return local.replace(
            tzinfo=datetime.timezone(local.utcoffset(), local.tzname())
        )

    def instant(civil):
        check(civil.year)
        return civil.replace(tzinfo=zone).astimezone(_UTC)

    monkeypatch.setattr(cronexpr, "_host_civil", civil)
    monkeypatch.setattr(cronexpr, "_host_instant", instant)
    # the fixed-offset frames LOCAL_ZONE keeps were sampled on the real
    # host; the pinned zone starts with none, and the real ones return
    # with the undo
    monkeypatch.setattr(cronexpr.LOCAL_ZONE, "_frames", [])
    # the lint memos key the host clock on a reading held for a minute;
    # the pinned zone starts with a fresh one
    from cronstable import croninfo

    monkeypatch.setattr(croninfo, "_host_key", None)
    return zone


# --- config parsing shims ---------------------------------------------------
# the one home: every consumer (test_state.py, test_state_dag_run.py,
# test_ui_endpoints.py, ...) imports it from here.


def _state_cfg(yaml):
    return parse_config_string(yaml, "").state_config


# --- the filesystem state-backend factory -----------------------------------
# the one home: test_state.py and test_perf_invariants.py import it from
# here (test_backend_filesystem.py's variant with node/jsid parameters
# stays local).


def _backend(tmp_path, **over):
    cfg = {
        "path": str(tmp_path),
        "topology": "single-node",
        "deploymentId": None,
    }
    cfg.update(over)
    return FilesystemStateBackend(cfg, lambda: "jobset-abc")  # type: ignore[arg-type]


async def _drain_state_writes(cron):
    # canonical: tests/test_state.py
    await asyncio.gather(*list(cron._pending_state_writes))


# --- quiescing a DAG cron ---------------------------------------------------
# the one home: tests/test_state_dag_run.py's drive pump and both DAG
# teardowns (its _teardown and conftest's dag_cron) import them from here.


async def _drain_pending(cron):
    # run every spawned state-write (advances launch the next tasks); advances
    # spawn further advances, so loop until the set is quiet.
    for _ in range(50):
        pend = [t for t in list(cron._pending_state_writes) if not t.done()]
        if not pend:
            return
        await asyncio.gather(*pend, return_exceptions=True)


async def _reap_running(cron):
    """Await every currently-running task and route its completion."""
    rjs = [
        rj for jobs in list(cron.running_jobs.values()) for rj in list(jobs)
    ]
    for rj in rjs:
        await rj.wait()
        await cron._handle_finished_job(rj)
    # The reaper batches DAG-task completions and records them once per run
    # after draining a batch of finished jobs; mirror that flush here (the
    # completions are only buffered until it runs).
    await cron._dag.flush_completions()
    return bool(rjs)


async def _settle_dag_cron(cron):
    """Quiesce a DAG cron's in-flight work, BEFORE tearing it down.

    A teardown that skips this leaves whatever the test's last DAG action
    spawned -- `DagScheduler._spawn_advance` tracks an `advance_one` through
    `Cron._track_state_write`, and that advance launches the next task's
    subprocess -- running past the end of the test.  `_dag.shutdown()` does
    not cancel tracked writes (the daemon's own shutdown bound-waits them
    instead, see `Cron._stop_state`), so the leftover task survives into
    pytest-asyncio's loop close, where `asyncio.runners._cancel_all_tasks`
    cancels EVERY live task at once.

    That is unsurvivable when the advance happens to be inside
    `create_subprocess_exec`: cancelling it sends asyncio's
    `_make_subprocess_transport` into `transp.close(); await transp._wait()`,
    an unbounded await in a cancellation cleanup path, and `_wait()` is only
    resolved via `_try_finish()`, which needs every pipe connected -- but
    asyncio's own `_connect_pipes` helper task was cancelled in the same
    sweep, so one pipe stays None and the wait never resolves.  The task
    wedges in "cancelling" forever, the loop close never returns, and the
    run dies at pytest's `faulthandler_timeout` (CI runs 605/613/626, on
    ubuntu 3.11/3.12 and windows 3.12 alike).

    Draining alone stops the hang but still orphans the launched child, so
    reap the running tasks too, then drain the completions that reaping
    records. Drain report/retry completion tasks as well: settling a pool
    retry can restart its service after the fixture has closed the pool.
    """
    await _drain_pending(cron)
    while True:
        await _reap_running(cron)
        await cron._drain_completions()
        await _drain_pending(cron)
        # Completion writes can launch downstream tasks that also need
        # reaping before the event loop closes.
        if not any(cron.running_jobs.values()):
            return


# --- polling ----------------------------------------------------------------


async def _wait_until(
    pred, tries=1000, interval=0.01, *, raise_on_timeout=True
):
    """Poll a predicate instead of sleeping a fixed time.

    Superset of the six per-file variants, so the tests stay fast and do not
    flake under CI load, and a never-true predicate fails cleanly instead of
    hanging.  Returns True as soon as ``pred()`` is true.  On timeout it
    raises AssertionError by default, or (``raise_on_timeout=False``) returns
    one final ``pred()`` so a boundary-true predicate still reads True.

    Source variants and how to reproduce them:
    - test_cluster.py / test_prometheus.py and the test_cron_* split
      files: tries=300 (raising).
    - test_state.py's merged lifecycle-hardening tests: the defaults
      (tries=1000, interval=0.01, raising).
    - test_state.py (``timeout=3.0`` = 300 x 0.01): tries=300 with
      raise_on_timeout=False (it returned a final predicate() check).
    - test_state_fleet_ha.py: tries=300, interval=0.05,
      raise_on_timeout=False (it returned False flat; the final re-check
      here is strictly more forgiving, never stricter).
    """
    # On Windows before Python 3.13, the loop's clock ticks every 15.6 ms, so a
    # busy loop doesn't sleep, and all tries can fall into one tick.
    end = time.perf_counter() + tries * interval
    tried = 0
    while tried < tries or time.perf_counter() < end:
        if pred():
            return True
        await asyncio.sleep(interval)
        tried += 1
    if raise_on_timeout:
        raise AssertionError(
            "condition not met within {} tries".format(tried)
        )
    return pred()


def _instant_sleep(monkeypatch):
    # canonical: identical copies in tests/test_state_dag_run.py and
    # tests/test_state_job_api.py; collapse every awaited delay to a yield.
    # Returns the list of delays.
    real_sleep, delays = asyncio.sleep, []

    async def fast(delay):
        delays.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fast)
    return delays


def _slow_first_renewal(monkeypatch):
    # RenewalPace sees the first try to renew a lease take ten seconds.
    ticks = iter([0, 0, 0])
    clock = types.SimpleNamespace(
        time=time.time, monotonic=lambda: next(ticks, 10)
    )
    monkeypatch.setattr(state, "time", clock)


# --- state-store record plumbing ----------------------------------------


def _write_raw_record(backend, stream, name, payload):
    # canonical: tests/test_state.py (byte-identical body in
    # tests/test_state_admin.py): drop a record wrapper straight onto disk so
    # the migrate walk sees a chosen schemaVersion verbatim.
    stream_dir = backend._stream_dir(stream)
    os.makedirs(stream_dir, exist_ok=True)
    with open(os.path.join(stream_dir, name), "wb") as fobj:
        fobj.write(json.dumps(payload).encode())


async def _newest(cron, stream):
    # canonical: identical copies in tests/test_state_fleet_ha.py and
    # tests/test_state_scheduler_durability.py
    recs = await cron.state_backend.list_records(
        stream, limit=1, newest_first=True
    )
    return recs[0] if recs else None


async def _seed_orphan_open(
    cron,
    name,
    *,
    pid=None,
    started_at="2026-07-01T10:00:00+00:00",
    **fields,
):
    # an open in-flight record left by a PREVIOUS daemon on this host (same
    # host, a different proc token): exactly what the boot reconciliation
    # judges -- close it (pid absent, dead, or recycled), or leave it open
    # and, for an @reboot job, remember the survivor.
    await cron.state_backend.append_record(
        cron._inflight_stream(name),
        {
            "kind": "open",
            "host": cron._state_host,
            "proc": "a-dead-daemon",
            "pid": pid,
            "startedAt": started_at,
            **fields,
        },
    )


def _utc_now_plus(seconds):
    # canonical: identical copies in tests/test_backend_etcd.py and
    # tests/test_backend_kubernetes.py
    return datetime.datetime.now(datetime.UTC) + datetime.timedelta(
        seconds=seconds
    )


# --- CLI exit capture ---------------------------------------------------
# canonical: tests/test_state_admin.py; test_main.py's base class is the same
# RuntimeError, test_state_job_cli.py subclassed Exception (RuntimeError IS an
# Exception, so this one satisfies every existing except/raises site).


class ExitError(RuntimeError):
    pass


def _exit(code=0):
    # the default mirrors test_state_job_cli.py (a bare sys.exit());
    # test_state_admin.py and test_main.py always pass the code explicitly.
    raise ExitError(code)


# --- the X-Wing (post-quantum) probe ---------------------------------------
# the one home: tests/test_push.py and tests/test_push_vectors.py import
# both names from here.
#
# This is the module's one cryptography touch outside a function body, and
# it stays a probe for that reason.  find_spec answers "is it findable",
# not "does it import": it imports the parent packages to read their
# __path__ and stops there, so it loads no key material, and a cell
# without the wheel gets the ImportError caught right below instead of a
# collection error.  The TLS helpers further down keep their real imports
# inside function bodies behind _write_tls's importorskip, which is the
# discipline an import needs.  The answer here has to exist at import time
# because requires_xwing is a marker, and pytest resolves a skipif marker
# at collection, before any test body runs.

try:
    # The same find_spec probe push.HAVE_XWING runs, done independently so
    # a broken daemon probe fails the tests that ride on it instead of
    # silently skipping them.
    _xwing_findable = (
        importlib.util.find_spec("cryptography.hazmat.primitives.hpke")
        is not None
    )
except (ImportError, ValueError):  # pragma: no cover - no cryptography
    _xwing_findable = False

#: Skips a test that touches X-Wing key material.  The probe names the HPKE
#: module rather than cryptography itself, so the reason does too: a
#: cryptography old enough to ship no HPKE is installed and still cannot
#: seal.
requires_xwing = pytest.mark.skipif(
    not _xwing_findable,
    reason="cryptography 48 or newer (its HPKE module) is not installed",
)


# --- TLS cert cluster -----------------------------------------------------
# Reconciled from the two 145-line copies in tests/test_cluster.py:460-595
# and tests/test_web_tls.py:42-192.  _gen_ca and _free_port were
# byte-identical; _gen_leaf and _write_tls carry the differences as keyword
# parameters, documented on each.


#: Ports :func:`_free_port` has already returned in this process.
_handed_out_ports: set[int] = set()


def _free_port():
    """A loopback TCP port that no earlier call returned.

    The kernel can give ``bind(0)`` a port it released a moment ago, so
    without the record two back-to-back calls can return one port for both
    nodes of a test.
    """
    while True:
        s = socket.socket()
        try:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        finally:
            s.close()
        if port not in _handed_out_ports:
            _handed_out_ports.add(port)
            return port


async def begin_request(port, path, headers="", ssl=None):
    """Send a POST without its two-byte body, and return its reader.

    The server answers ``100 Continue`` as the request's handler starts, so
    the handler is waiting for the body when this returns.
    """
    reader, writer = await asyncio.open_connection("127.0.0.1", port, ssl=ssl)
    close_at_test_end(writer.close)
    writer.write(
        "POST {} HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n"
        "Expect: 100-continue\r\n{}\r\n".format(path, headers).encode()
    )
    await reader.readuntil(b"\r\n\r\n")
    return reader


class LoopbackHTTPServer(http.server.HTTPServer):
    """An ``http.server.HTTPServer`` that skips the lookup of its own name.

    ``HTTPServer.server_bind`` fills ``server_name``, which no test reads,
    with ``socket.getfqdn`` of the bound address. On GitHub's macOS runners
    the first such lookup in a process takes about 35 seconds.
    """

    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


def _gen_ca(cn):
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(TLS_NOW - datetime.timedelta(days=1))
        .not_valid_after(TLS_NOW + datetime.timedelta(days=3650))
        .add_extension(
            x509.BasicConstraints(ca=True, path_length=None), critical=True
        )
        .add_extension(
            # OpenSSL 3.x rejects a CA with no key-usage extension ("CA cert
            # does not include key usage extension"), so keyCertSign has to be
            # spelled out.
            x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(key.public_key()),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    return key, cert


def _gen_leaf(ca_key, ca_cert, hostname, *, ip_sans=False):
    """A leaf for ``hostname``, optionally also covering the loopback IPs.

    Parameter difference between the two source copies: test_cluster.py's
    leaf carries only a ``DNSName(hostname)`` SAN, which is enough for a peer
    dialled by name (``ip_sans=False``, the default here).  test_web_tls.py's
    leaf adds ``127.0.0.1`` and ``::1`` IP SANs because a listener test dials
    ``https://127.0.0.1:PORT`` and hostname verification (on by default, and
    what an operator actually gets) needs an IP SAN to match that
    (``ip_sans=True``).

    One further reconciliation: test_cluster.py's leaf carries a critical
    KeyUsage(digitalSignature) extension that test_web_tls.py's leaf omitted.
    It is kept here unconditionally; digitalSignature is exactly what an
    ECDSA handshake uses, so the web-listener handshakes are unaffected.
    """
    import ipaddress

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    sans = [x509.DNSName(hostname)]
    if ip_sans:
        sans += [
            x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
            x509.IPAddress(ipaddress.ip_address("::1")),
        ]
    key = ec.generate_private_key(ec.SECP256R1())
    cert = (
        x509.CertificateBuilder()
        .subject_name(
            x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, hostname)])
        )
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(TLS_NOW - datetime.timedelta(days=1))
        .not_valid_after(TLS_NOW + datetime.timedelta(days=3650))
        .add_extension(
            x509.SubjectAlternativeName(sans),
            critical=False,
        )
        .add_extension(
            # OpenSSL 3.x refuses a chain whose leaf carries no authority key
            # identifier ("Missing Authority Key Identifier"), so this is not
            # decoration.
            x509.AuthorityKeyIdentifier.from_issuer_public_key(
                ca_key.public_key()
            ),
            critical=False,
        )
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=False,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.ExtendedKeyUsage(
                [
                    ExtendedKeyUsageOID.SERVER_AUTH,
                    ExtendedKeyUsageOID.CLIENT_AUTH,
                ]
            ),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    return key, cert


def _write_tls(dirpath, cn="web-ca", *, suffix="leaf", ip_sans=True):
    """Mint a CA plus one localhost leaf under ``dirpath``; return the paths.

    The ``importorskip`` lives here so every caller self-skips: cryptography
    has no win-arm64 wheel and cannot build from source on that CI runner, so
    it is not installed there; the crypto-free tiers of both source files
    still cover the pure logic on that platform.

    ``cn`` prefixes the filenames, so a second, untrusted CA can be minted
    into the same ``tmp_path`` for the rejection tests.

    Parameter differences between the two source copies:
    - test_web_tls.py: the defaults (cn="web-ca", files ``<cn>-leaf.pem`` /
      ``<cn>-leaf.key``, leaf with loopback IP SANs).
    - test_cluster.py: ``_write_tls(d, cn="cluster-ca", suffix="node",
      ip_sans=False)`` (files ``<cn>-node.pem`` / ``<cn>-node.key``, leaf
      with the DNS SAN only).
    """
    pytest.importorskip(
        "cryptography",
        reason="cryptography unavailable on this platform (e.g. win-arm64)",
    )
    from cryptography.hazmat.primitives import serialization

    ca_key, ca_cert = _gen_ca(cn)
    leaf_key, leaf_cert = _gen_leaf(
        ca_key, ca_cert, "localhost", ip_sans=ip_sans
    )
    ca_path = dirpath / (cn + "-ca.pem")
    cert_path = dirpath / (cn + "-" + suffix + ".pem")
    key_path = dirpath / (cn + "-" + suffix + ".key")
    ca_path.write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))
    cert_path.write_bytes(leaf_cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        leaf_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return {
        "ca": str(ca_path),
        "cert": str(cert_path),
        "key": str(key_path),
    }


# --- source invariant: no bare `web.HTTP*` error responses ------------------
#
# The published contract is that every 4xx/5xx body the daemon's application
# serves is one `{"error": "<reason>"}` envelope with a reason the caller can
# act on.  A bare `raise web.HTTPNotFound()` breaks it twice: aiohttp's own
# body is `text/plain`, and its text is the useless `"404: Not Found"`, which
# survives even where an outermost middleware rewraps the body as JSON.  A
# bare `return web.HTTPNotFound()` is worse still, because the error
# middlewares rescue a RAISED `web.HTTPException` only: a returned one is a
# `Response` the chain hands straight to the wire, so it reaches the caller as
# `404 text/plain`.  Both shapes are the defect; a handler builds its error
# response through one of the named helpers below.
#
# There is deliberately no `content_type="application/json"` escape hatch:
# exempting a raise that passes it would admit
# `raise web.HTTPNotFound(text="nope", content_type="application/json")`,
# which is application/json carrying a body that is not the envelope.
#
# Two files own this rule and each pins it in its own test home:
# cronstable/cron.py (tests/test_cron_web.py) and cronstable/jobapi.py
# (tests/test_state_job_api.py).

# The ONE class a REASONLESS raise may name.  An auth failure deliberately
# carries no reason, and the rationale is written at all seven raise sites
# (four in cron.auth_middleware, three in JobStateAPI._run): a 401 that
# distinguished a missing header from a wrong scheme from an unknown token
# would confirm to an unauthenticated caller which half of a guess was right.
# The exemption is for a raise whose only argument is `headers=` (the 401's
# WWW-Authenticate challenge) BECAUSE that is what keeps the body reasonless:
# `raise web.HTTPUnauthorized(text="unknown token")` puts the oracle back and
# is flagged like any other bare error.  Both modules' outermost error
# middleware still gives the reasonless body the JSON envelope, so only the
# reason is withheld.  The allowlist covers raises only: a RETURNED 401 is
# rescued by nothing and is always a defect.
BARE_HTTP_RAISE_ALLOWED = frozenset({"HTTPUnauthorized"})

# How an error response is built instead, per scanned module.  Load-bearing:
# `bare_http_raises` reports a module that no longer binds one of its helpers,
# so a rename lands as a test failure instead of quietly leaving the comment
# above describing a rule nothing implements.
ERROR_ENVELOPE_HELPERS = {
    "cron.py": (
        "_api_error",
        "_action_http_error",
        "_http_for_action_error",
        "_push_store_unavailable",
    ),
    "jobapi.py": ("JobStateError",),
}


def bare_http_raises(path):
    """Every bare ``web.HTTP*`` error response in ``path``.

    Returns a list of ``(filename, lineno, enclosing function)`` triples,
    which is empty on a conforming file.  Three shapes are reported: a
    ``raise`` naming a ``web.HTTP*`` class with any argument but ``headers``,
    a reasonless ``raise`` of a class outside ``BARE_HTTP_RAISE_ALLOWED``,
    and a ``return`` of a ``web.HTTP*`` instance (never allowlisted, since no
    middleware rescues one).  Both the attribute spelling
    (``web.HTTPNotFound``) and the direct-import spelling
    (``from aiohttp.web import HTTPNotFound``) count.
    The module's entry in ``ERROR_ENVELOPE_HELPERS`` is checked too: a helper
    the file no longer binds is reported at line 0.

    A tripwire for the easy regression, not a proof.  What still escapes it,
    and what no site in the tree uses today: a class reached through an alias
    (``NotFound = web.HTTPNotFound``), one held in a variable or a lookup
    table, and one whose name does not start with ``HTTP``.
    """

    def http_class(expr):
        """``(class name, carries no reason)`` for an aiohttp error expr.

        Covers ``web.HTTPNotFound()``, the class-only ``web.HTTPNotFound``
        and the direct-import ``HTTPNotFound()`` alike.  ``(None, False)``
        when the expression is not one of them, which is the case for every
        conforming site: the helpers are plain names, and the two that pick a
        class do it through a ``factory`` variable.
        """
        bare = True
        if isinstance(expr, ast.Call):
            bare = not expr.args and all(
                kw.arg == "headers" for kw in expr.keywords
            )
            expr = expr.func
        if isinstance(expr, ast.Attribute) and expr.attr.startswith("HTTP"):
            return expr.attr, bare
        if isinstance(expr, ast.Name) and expr.id.startswith("HTTP"):
            return expr.id, bare
        return None, False

    offenders = []
    bound = set()
    filename = os.path.basename(str(path))
    with open(path, encoding="utf-8") as fh:
        tree = ast.parse(fh.read())

    def walk(node, stack):
        if isinstance(
            node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
        ):
            bound.add(node.name)
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                bound.add(alias.asname or alias.name.split(".")[0])
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            stack = stack + [node.name]
        where = stack[-1] if stack else "<module>"
        if isinstance(node, ast.Raise) and node.exc is not None:
            name, bare = http_class(node.exc)
            if name is not None and not (
                bare and name in BARE_HTTP_RAISE_ALLOWED
            ):
                offenders.append((filename, node.lineno, where))
        if isinstance(node, ast.Return) and node.value is not None:
            # no allowlist here: a returned web.HTTPUnauthorized() is a
            # Response the middleware never sees, so it would reach the
            # caller as text/plain.
            name, _ = http_class(node.value)
            if name is not None:
                offenders.append((filename, node.lineno, where))
        for child in ast.iter_child_nodes(node):
            walk(child, stack)

    walk(tree, [])
    for helper in ERROR_ENVELOPE_HELPERS.get(filename, ()):
        if helper not in bound:
            offenders.append((filename, 0, "missing helper " + helper))
    return offenders


class RecordingZlib:
    """A zlib-compatible stand-in that records each compressor's level."""

    DEFLATED = zlib.DEFLATED

    def __init__(self, best):
        self.Z_BEST_COMPRESSION = best
        self.levels = []

    def compressobj(self, level, *args):
        self.levels.append(level)
        return zlib.compressobj(level, *args)

"""Shared TLS contexts and certificate checks for listeners and clients.

The cluster, web listeners, job state API, and CLI clients use these
helpers:

* :func:`build_listener_ssl_context` creates a server context that requires
  client certificates when a client CA is configured.
* :func:`build_mutual_client_ssl_context` creates a client context for the
  cluster's mutual TLS connections. :func:`build_verifying_client_ssl_context`
  creates a client context that verifies server certificates and can use
  a private CA.
* :func:`tls_file_signature` detects changes to certificate files.
  :func:`listener_tls_loadable` checks replacement certificates before
  restarting a listener.

Every context verifies certificates with :data:`VERIFY_FLAGS`, and a
listener context given a ``label`` logs its failed handshakes.

This module imports only the standard library. Other cronstable modules
can import it without creating circular dependencies.
"""

import logging
import os
import ssl
import time
from collections.abc import Callable, Mapping, Sequence
from typing import (
    Any,
)

logger = logging.getLogger("cronstable.tls")

#: OpenSSL's strict X.509 checks, and chains that may end at an intermediate
#: CA in the trust file: Python 3.13's defaults, set on every version.
VERIFY_FLAGS = ssl.VERIFY_X509_STRICT | ssl.VERIFY_X509_PARTIAL_CHAIN

#: Seconds between two failed-handshake warnings from one listener.
REFUSAL_LOG_INTERVAL = 60.0

# OpenSSL reasons that read better in plain words.
_REFUSAL_WORDS = {
    "PEER_DID_NOT_RETURN_A_CERTIFICATE": "the client sent no certificate",
    "HTTP_REQUEST": "the client sent plain HTTP",
}

# The keys of a listener `tls:` block, in the order the rotation check stats
# them. `clientCa` is optional, which is why tls_file_signature tolerates a
# missing/None entry rather than indexing.
LISTENER_TLS_KEYS = ("cert", "key", "clientCa")

# The server-side files of a `state.jobApi.tls` block, in signature order.
# `ca` is deliberately excluded: unlike `cert`/`key` it is never loaded into
# the listener's SSLContext.  It is handed to jobs as a PATH (via
# CRONSTABLE_STATE_CACERT) and read fresh by each job, so the daemon caches
# nothing an in-place `ca` rotation would stale, and watching it here would
# restart the listener for no reason.  See
# cronstable.cron.Cron._job_api_tls_files_changed.
JOB_API_TLS_KEYS = ("cert", "key")


def listener_tls_configured(tls: Mapping[str, Any] | None) -> bool:
    """Whether a ``tls`` block actually names material to serve.

    A `tls:` block can be PRESENT but empty of values: strictyaml maps a
    blank scalar (``cert:`` with nothing after it, which is what a template
    rendering an unset variable produces) to ``None``, giving a truthy dict
    of falsy values.  Callers must not treat that as "TLS is configured", so
    every path that reaches for ``tls["cert"]`` gates on this first rather
    than on the dict's own truthiness.
    """
    if not tls:
        return False
    return bool(tls.get("cert")) and bool(tls.get("key"))


def verify_strictly(ctx: ssl.SSLContext) -> ssl.SSLContext:
    """Set :data:`VERIFY_FLAGS` on ``ctx`` and return it."""
    ctx.verify_flags |= VERIFY_FLAGS
    return ctx


# --------------------------------------------------------------------------
# failed handshakes
# --------------------------------------------------------------------------


def _refusal_reason(exc: ssl.SSLError) -> str:
    if isinstance(exc, ssl.SSLCertVerificationError):
        return "client certificate rejected: {}".format(
            exc.verify_message or "verification failed"
        )
    reason = exc.reason
    if not reason:
        return str(exc.strerror or (exc.args[0] if exc.args else exc))
    return _REFUSAL_WORDS.get(reason, reason.replace("_", " ").lower())


class _RefusalLog:
    """The warning for one listener's failed handshakes, at most one a
    :data:`REFUSAL_LOG_INTERVAL`, with a count of those in between."""

    def __init__(self, label: str) -> None:
        self.label = label
        self.logged_at: float | None = None
        self.held = 0

    def note(self, exc: ssl.SSLError) -> None:
        now = time.monotonic()
        if (
            self.logged_at is not None
            and now - self.logged_at < REFUSAL_LOG_INTERVAL
        ):
            self.held += 1
            return
        more = (
            " ({} more since the last report)".format(self.held)
            if self.held
            else ""
        )
        logger.warning(
            "%s: TLS handshake failed: %s%s",
            self.label,
            _refusal_reason(exc),
            more,
        )
        self.logged_at = now
        self.held = 0


def _refusal_logging(label: str) -> type[ssl.SSLObject]:
    """An ``SSLObject`` class that logs each failed handshake.

    asyncio logs a failed server handshake only in debug mode, since
    :exc:`ssl.SSLError` is an :exc:`OSError`.
    """
    log = _RefusalLog(label)

    class _LoggedSSLObject(ssl.SSLObject):
        def do_handshake(self) -> None:
            try:
                super().do_handshake()
            except (
                # a handshake in progress, or a client that hung up
                ssl.SSLWantReadError,
                ssl.SSLWantWriteError,
                ssl.SSLEOFError,
                ssl.SSLZeroReturnError,
            ):
                raise
            except ssl.SSLError as exc:
                log.note(exc)
                raise

    return _LoggedSSLObject


# --------------------------------------------------------------------------
# server contexts
# --------------------------------------------------------------------------


def build_listener_ssl_context(
    cert: str,
    key: str,
    *,
    client_ca: str | None = None,
    label: str | None = None,
) -> ssl.SSLContext:
    """A server context serving ``cert``/``key``.

    Client certificates are REQUIRED if and only if ``client_ca`` is given
    (mutual TLS); with it unset the context does no client authentication at
    all.  The tri-state is deliberate: "optional client CA" means the CA is
    optional, not that a presented client certificate is.
    :data:`ssl.CERT_OPTIONAL` would complete the handshake for a client that
    presents nothing, and aiohttp offers no ergonomic hook to reject it
    afterwards, so ``client_ca`` would silently become a no-op for an
    operator who set it expecting caller authentication.

    With ``client_ca`` set, that CA file IS the caller allowlist: a server
    cannot do hostname verification, so any certificate the CA ever signed is
    accepted.  Point it at a dedicated CA, never a shared organisational one.

    ``label`` names the listener in the warning for a failed handshake;
    without it, failures are not logged.

    Raises :exc:`OSError` (missing or unreadable file) or
    :exc:`ssl.SSLError` (malformed PEM, certificate/key mismatch); callers
    decide whether that is fatal.  See :func:`listener_tls_loadable` for the
    side-effect-free dry run.
    """
    # The CA must go in through cafile= at CONSTRUCTION.  With cafile None,
    # create_default_context() calls load_default_certs() and the context
    # trusts the system root store; adding the CA afterwards with
    # load_verify_locations() would widen the trust set from "the configured
    # CA" to "the configured CA plus every public root on the box", which for
    # the cluster is a membership-boundary break (see
    # cronstable.cluster.build_server_ssl_context).
    ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile=client_ca)
    ctx.load_cert_chain(cert, key)
    # When client_ca is None the system roots create_default_context just
    # loaded are never consulted (verify_mode is CERT_NONE), so that load is
    # wasted work once per listener start, not a trust widening.  Do not
    # "fix" it by passing cafile=None and calling load_verify_locations
    # later: that is the dangerous shape the comment above describes.
    ctx.verify_mode = ssl.CERT_REQUIRED if client_ca else ssl.CERT_NONE
    if label is not None:
        ctx.sslobject_class = _refusal_logging(label)
    return verify_strictly(ctx)


# --------------------------------------------------------------------------
# client contexts
# --------------------------------------------------------------------------


def build_mutual_client_ssl_context(
    ca: str, cert: str, key: str
) -> ssl.SSLContext:
    """A client context that verifies the peer against ``ca``, presents
    ``cert``/``key``, and pins the hostname.

    The strict mutual-TLS posture the cluster peer channel requires: every
    field mandatory, verification and hostname checking always on. Raises
    :exc:`ValueError` on an empty ``ca``.
    """
    if not ca:
        # create_default_context(cafile='') loads the system root store,
        # widening the trust set from the one CA to every public root.
        raise ValueError("a mutual-TLS client context requires a CA path")
    ctx = ssl.create_default_context(cafile=ca)
    ctx.load_cert_chain(cert, key)
    # create_default_context already sets check_hostname=True and
    # verify_mode=CERT_REQUIRED for the client purpose; be explicit anyway.
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return verify_strictly(ctx)


def build_verifying_client_ssl_context(
    *,
    ca: str | None = None,
    cert: str | None = None,
    key: str | None = None,
    insecure: bool = False,
) -> ssl.SSLContext | None:
    """A client context for the CLI clients, or ``None`` for "library default".

    ``ca`` pins a private trust anchor (an internally-issued or self-signed
    certificate); ``cert``/``key`` present a client certificate to a listener
    configured with ``web.tls.clientCa``; ``insecure`` disables verification
    entirely.

    Returns ``None`` when no option is set, so a caller keeps its existing
    default transport untouched rather than paying for a context that changes
    nothing.

    Raises :exc:`ValueError` for ``key`` without ``cert``. A private key
    alone cannot present an identity, so honouring it is impossible; failing
    is the only alternative to accepting the flag and silently ignoring it,
    which would leave the caller believing it had presented a client
    certificate to an mTLS listener that in fact refused it.
    """
    if key and not cert:
        raise ValueError(
            "a client key needs its certificate: pass both, or neither"
        )
    if not (ca or cert or key or insecure):
        return None
    ctx = ssl.create_default_context(cafile=ca)
    if insecure:
        # check_hostname must go first: setting verify_mode to CERT_NONE
        # while check_hostname is still True raises ValueError.
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    if cert:
        ctx.load_cert_chain(cert, key)
    return verify_strictly(ctx)


# --------------------------------------------------------------------------
# rotation detection
# --------------------------------------------------------------------------


def file_signature(path: str) -> tuple[int, int] | None:
    """``(st_mtime_ns, st_size)`` for ``path``, or ``None`` if it cannot be
    stat'ed.

    ``os.stat`` follows symlinks, so the atomic symlink swap Kubernetes uses
    for a mounted secret is picked up.  A stat error (a file briefly absent
    mid-rotation) records ``None`` and simply compares unequal once the file
    is back, which is the safe direction: a spurious restart, not a missed
    one.
    """
    try:
        st = os.stat(path)
    except (OSError, ValueError):
        return None
    return (st.st_mtime_ns, st.st_size)


def tls_file_signature(
    tls: Mapping[str, Any], keys: Sequence[str]
) -> dict[str, tuple[str, tuple[int, int] | None] | None]:
    """A cheap on-disk fingerprint of the ``keys`` named in ``tls``.

    An SSL context is built once and loads the certificate and key into
    memory, so an *in-place* rotation (same paths, new bytes, which is
    exactly how cert-manager, Vault and Kubernetes secret refreshes renew) is
    otherwise invisible to a long-running process: it keeps serving the old
    certificate until that expires.  Comparing this mapping across reloads is
    how a listener notices.

    An absent or ``None`` entry (an optional ``clientCa``) records ``None``
    rather than raising, so an optional-material block is safe to pass whole.
    """
    out: dict[str, tuple[str, tuple[int, int] | None] | None] = {}
    for key in keys:
        path = tls.get(key)
        # with the path, because another file can have the same size and time
        out[key] = (path, file_signature(path)) if path else None
    return out


def contexts_loadable(*builders: Callable[[], ssl.SSLContext]) -> bool:
    """True if every builder runs without :exc:`OSError`, which includes
    :exc:`ssl.SSLError`, and without the :exc:`ValueError` for a path that a
    system call can't take.

    A side-effect-free dry run: the contexts are built and discarded.  Used
    before tearing a running listener down for new material, because a
    cert-manager / Vault / Kubernetes refresh is not atomic across the files
    and can be observed half-written.  Stopping and then failing to rebuild
    would leave nothing serving; retrying next reload leaves the valid old
    certificate up.
    """
    for build in builders:
        try:
            build()
        except (OSError, ValueError):
            return False
    return True


def listener_tls_loadable(tls: Mapping[str, Any] | None) -> bool:
    """Whether a ``{cert, key, clientCa?}`` block loads into a server context
    right now.

    ``None`` or empty is vacuously loadable: there is nothing on disk to
    pre-validate, so a plaintext listener never defers a restart on this.
    """
    if not tls:
        return True
    if not listener_tls_configured(tls):
        # A half-configured or blank-valued block cannot build a context.
        # Answer "not loadable" rather than raising KeyError out of what is
        # only a "can we restart yet?" probe. A block in this shape never
        # gets as far as being served: listener_tls_configured also gates the
        # build path (see cronstable.cron.Cron.start_stop_web_app).
        return False
    return contexts_loadable(
        lambda: build_listener_ssl_context(
            tls["cert"], tls["key"], client_ca=tls.get("clientCa")
        )
    )

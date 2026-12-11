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

Every context also runs under the active cryptographic profile (see
:mod:`cronstable.cryptoprofile`). :func:`apply_profile` restricts a context
to the profile's TLS version, cipher suite, key-establishment groups, and
signature algorithms, and each connection is checked again once its
handshake completes. :func:`check_certificate_file` reads the algorithms of
the certificates this process presents. A context or connection outside
the profile raises :exc:`TLSProfileError`.

This module imports the standard library and
:mod:`cronstable.cryptoprofile`, which imports only the standard library.
Other cronstable modules can import it without creating circular
dependencies.
"""

import base64
import logging
import os
import re
import ssl
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from typing import (
    Any,
    NamedTuple,
)

from cronstable import cryptoprofile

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
    if isinstance(exc, TLSProfileError):
        return str(exc)
    if isinstance(exc, ssl.SSLCertVerificationError):
        return "client certificate rejected: {}".format(
            exc.verify_message or "verification failed"
        )
    # OpenSSL sets ``reason``; an SSLError raised in Python has none.
    reason: str | None = getattr(exc, "reason", None)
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
            except _HANDSHAKE_IN_PROGRESS:
                raise
            except ssl.SSLError as exc:
                log.note(exc)
                raise

    return _LoggedSSLObject


# --------------------------------------------------------------------------
# certificate algorithms
# --------------------------------------------------------------------------

# Public-key algorithm OIDs, and the name each one reads as.
_KEY_OIDS = {
    "2.16.840.1.101.3.4.3.17": "ML-DSA-44",
    "2.16.840.1.101.3.4.3.18": "ML-DSA-65",
    "2.16.840.1.101.3.4.3.19": "ML-DSA-87",
    "1.3.101.112": "Ed25519",
    "1.3.101.113": "Ed448",
}
_OID_EC_KEY = "1.2.840.10045.2.1"
_OID_RSA_KEY = "1.2.840.113549.1.1.1"
_OID_RSA_PSS = "1.2.840.113549.1.1.10"
_CURVE_OIDS = {
    "1.2.840.10045.3.1.7": "P-256",
    "1.3.132.0.34": "P-384",
    "1.3.132.0.35": "P-521",
}
# Certificate signature algorithm OIDs, and the name each one reads as.
_SIGNATURE_OIDS = {
    "2.16.840.1.101.3.4.3.17": "ML-DSA-44",
    "2.16.840.1.101.3.4.3.18": "ML-DSA-65",
    "2.16.840.1.101.3.4.3.19": "ML-DSA-87",
    "1.3.101.112": "Ed25519",
    "1.3.101.113": "Ed448",
    "1.2.840.10045.4.1": "ECDSA with SHA-1",
    "1.2.840.10045.4.3.1": "ECDSA with SHA-224",
    "1.2.840.10045.4.3.2": "ECDSA with SHA-256",
    "1.2.840.10045.4.3.3": "ECDSA with SHA-384",
    "1.2.840.10045.4.3.4": "ECDSA with SHA-512",
    "1.2.840.113549.1.1.4": "RSA with MD5",
    "1.2.840.113549.1.1.5": "RSA with SHA-1",
    "1.2.840.113549.1.1.14": "RSA with SHA-224",
    "1.2.840.113549.1.1.11": "RSA with SHA-256",
    "1.2.840.113549.1.1.12": "RSA with SHA-384",
    "1.2.840.113549.1.1.13": "RSA with SHA-512",
}
_HASH_OIDS = {
    "1.3.14.3.2.26": "SHA-1",
    "2.16.840.1.101.3.4.2.4": "SHA-224",
    "2.16.840.1.101.3.4.2.1": "SHA-256",
    "2.16.840.1.101.3.4.2.2": "SHA-384",
    "2.16.840.1.101.3.4.2.3": "SHA-512",
}

_DER_SEQUENCE = 0x30
_DER_INTEGER = 0x02
_DER_BIT_STRING = 0x03
_DER_OID = 0x06
_DER_CONTEXT_0 = 0xA0

# OpenSSL loads a certificate from a PEM block under any of three labels.
_PEM_CERTIFICATE = re.compile(
    r"-----BEGIN ((?:X509 |TRUSTED )?CERTIFICATE)-----(.*?)-----END \1-----",
    re.DOTALL,
)


class CertificateInfo(NamedTuple):
    """The algorithms of one X.509 certificate.

    ``key`` names the subject's public key, such as ``ML-DSA-87``,
    ``ECDSA P-384`` or ``RSA-3072``. ``key_family`` is ``key`` without the
    RSA size, and ``key_bits`` is the RSA modulus size, or 0 for another
    family. ``signature`` names the algorithm the issuer signed with, such
    as ``ML-DSA-87`` or ``ECDSA with SHA-384``.
    """

    key: str
    key_family: str
    key_bits: int
    signature: str


def _der_element(data: bytes, pos: int, limit: int) -> tuple[int, int, int]:
    """``(tag, content start, content end)`` of the DER element at ``pos``.

    The element must end at or before ``limit``, the end of its parent.
    """
    if pos + 2 > limit:
        raise ValueError("truncated DER")
    tag = data[pos]
    length = data[pos + 1]
    pos += 2
    if length & 0x80:
        count = length & 0x7F
        if not 1 <= count <= 4 or pos + count > limit:
            raise ValueError("unsupported DER length")
        length = int.from_bytes(data[pos : pos + count], "big")
        pos += count
    end = pos + length
    if end > limit:
        raise ValueError("truncated DER")
    return tag, pos, end


def _der_children(
    data: bytes, start: int, end: int
) -> list[tuple[int, int, int]]:
    """The elements a constructed DER element holds between two offsets."""
    children = []
    pos = start
    while pos < end:
        tag, content, pos = _der_element(data, pos, end)
        children.append((tag, content, pos))
    return children


def _der_oid(data: bytes, element: tuple[int, int, int]) -> str:
    """The dotted form of an OBJECT IDENTIFIER element."""
    tag, start, end = element
    if tag != _DER_OID or start == end:
        raise ValueError("expected an OBJECT IDENTIFIER")
    arcs: list[int] = []
    value = 0
    for byte in data[start:end]:
        value = (value << 7) | (byte & 0x7F)
        if byte & 0x80:
            continue
        if arcs:
            arcs.append(value)
        else:
            first = min(value // 40, 2)
            arcs.extend((first, value - 40 * first))
        value = 0
    return ".".join(str(arc) for arc in arcs)


def _algorithm(
    data: bytes, element: tuple[int, int, int]
) -> tuple[str, tuple[int, int, int] | None]:
    """``(OID, parameters element or None)`` of an AlgorithmIdentifier."""
    tag, start, end = element
    if tag != _DER_SEQUENCE:
        raise ValueError("expected an AlgorithmIdentifier")
    parts = _der_children(data, start, end)
    return _der_oid(data, parts[0]), parts[1] if len(parts) > 1 else None


def _rsa_bits(data: bytes, key: tuple[int, int, int]) -> int:
    """The modulus size of the RSAPublicKey inside a BIT STRING element."""
    tag, start, end = key
    if tag != _DER_BIT_STRING:
        raise ValueError("expected a BIT STRING")
    # The first content byte counts the unused bits, which a key leaves at 0.
    seq_tag, seq_start, seq_end = _der_element(data, start + 1, end)
    if seq_tag != _DER_SEQUENCE:
        raise ValueError("expected an RSAPublicKey")
    mod_tag, mod_start, mod_end = _der_children(data, seq_start, seq_end)[0]
    if mod_tag != _DER_INTEGER:
        raise ValueError("expected the RSA modulus")
    return int.from_bytes(data[mod_start:mod_end], "big").bit_length()


def _pss_hash(data: bytes, params: tuple[int, int, int] | None) -> str:
    """The hash an RSASSA-PSS AlgorithmIdentifier names; SHA-1 by default."""
    if params is None or params[0] != _DER_SEQUENCE:
        return "SHA-1"
    for tag, start, end in _der_children(data, params[1], params[2]):
        if tag == _DER_CONTEXT_0:
            oid, _ = _algorithm(data, _der_element(data, start, end))
            return _HASH_OIDS.get(oid, "hash {}".format(oid))
    return "SHA-1"


def inspect_certificate(der: bytes) -> CertificateInfo:
    """Read the key and signature algorithms of a DER X.509 certificate.

    Reads only the fields that name algorithms, and verifies nothing: the
    TLS library validates the certificate. Raises :exc:`ValueError` for
    bytes that are not a certificate.
    """
    try:
        tag, start, end = _der_element(der, 0, len(der))
        if tag != _DER_SEQUENCE:
            raise ValueError("expected a Certificate")
        tbs, signature_algorithm = _der_children(der, start, end)[:2]
        fields = _der_children(der, tbs[1], tbs[2])
        if fields[0][0] == _DER_CONTEXT_0:  # the optional version
            fields = fields[1:]
        # serialNumber, signature, issuer, validity, subject, then the key
        spki = _der_children(der, fields[5][1], fields[5][2])
        key_oid, key_params = _algorithm(der, spki[0])
        bits = 0
        if key_oid == _OID_EC_KEY:
            curve = _der_oid(der, key_params) if key_params else ""
            family = "ECDSA {}".format(
                _CURVE_OIDS.get(curve, "curve {}".format(curve))
            )
        elif key_oid in (_OID_RSA_KEY, _OID_RSA_PSS):
            family = "RSA"
            bits = _rsa_bits(der, spki[1])
        else:
            family = _KEY_OIDS.get(key_oid, "key algorithm {}".format(key_oid))
        sig_oid, sig_params = _algorithm(der, signature_algorithm)
        if sig_oid == _OID_RSA_PSS:
            signature = "RSA-PSS with {}".format(_pss_hash(der, sig_params))
        else:
            signature = _SIGNATURE_OIDS.get(
                sig_oid, "signature algorithm {}".format(sig_oid)
            )
    except (ValueError, IndexError, TypeError) as exc:
        raise ValueError(
            "not a DER X.509 certificate: {}".format(exc)
        ) from None
    key = "RSA-{}".format(bits) if family == "RSA" else family
    return CertificateInfo(key, family, bits, signature)


# --------------------------------------------------------------------------
# cryptographic profiles
# --------------------------------------------------------------------------


class TLSProfileError(ssl.SSLError):
    """A TLS context, certificate, or connection outside the active profile.

    A subclass of :exc:`ssl.SSLError`, so the callers that handle unloadable
    TLS material handle this the same way: the listener stays down, and the
    client reports the reason. ``str()`` gives the message alone.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message
        # What an SSLError from OpenSSL carries. aiohttp reports
        # ``strerror``, and a handler written for OpenSSL's errors reads
        # the other two.
        self.strerror = message
        self.library = "cronstable"
        self.reason = "CRYPTO_PROFILE"

    def __str__(self) -> str:
        return self.message


class _TLSProfile(NamedTuple):
    """What one restricted profile permits in a TLS 1.3 connection.

    ``sigalgs`` is the list offered to the peer, in preference order.
    ``handshake_sigalgs`` holds the members of that list that may sign a
    handshake; the others sign certificates only. ``keys`` and
    ``signatures`` name the certificate algorithms in
    :class:`CertificateInfo` terms, and ``rsa_min_bits`` is the smallest
    RSA key, or 0 where the profile permits no RSA.
    """

    groups: tuple[str, ...]
    ciphersuites: tuple[str, ...]
    sigalgs: tuple[str, ...]
    handshake_sigalgs: frozenset[str]
    keys: frozenset[str]
    signatures: frozenset[str]
    rsa_min_bits: int


_CNSA_CIPHERSUITES = ("TLS_AES_256_GCM_SHA384",)

_TLS_PROFILES = {
    # draft-becker-cnsa2-tls-profile: ML-KEM-1024, ML-DSA-87, and
    # TLS_AES_256_GCM_SHA384, with nothing else offered or accepted.
    cryptoprofile.CNSA2: _TLSProfile(
        groups=("MLKEM1024",),
        ciphersuites=_CNSA_CIPHERSUITES,
        sigalgs=("mldsa87",),
        handshake_sigalgs=frozenset({"mldsa87"}),
        keys=frozenset({"ML-DSA-87"}),
        signatures=frozenset({"ML-DSA-87"}),
        rsa_min_bits=0,
    ),
    # The CNSA 2.0 algorithms come first, so two peers that both support
    # them use them. The RFC 10024 hybrid whose two halves are both CNSA
    # algorithms follows, then the CNSA 1.0 signatures of RFC 9151. TLS 1.3
    # signs handshakes with RSA-PSS only; the PKCS #1 entries let a peer
    # present a certificate that its CA signed that way.
    cryptoprofile.CNSA2_TRANSITION: _TLSProfile(
        groups=("MLKEM1024", "SecP384r1MLKEM1024"),
        ciphersuites=_CNSA_CIPHERSUITES,
        sigalgs=(
            "mldsa87",
            "ecdsa_secp384r1_sha384",
            "rsa_pss_rsae_sha384",
            "rsa_pss_pss_sha384",
            "rsa_pss_rsae_sha512",
            "rsa_pss_pss_sha512",
            "rsa_pkcs1_sha384",
            "rsa_pkcs1_sha512",
        ),
        handshake_sigalgs=frozenset(
            {
                "mldsa87",
                "ecdsa_secp384r1_sha384",
                "rsa_pss_rsae_sha384",
                "rsa_pss_pss_sha384",
                "rsa_pss_rsae_sha512",
                "rsa_pss_pss_sha512",
            }
        ),
        keys=frozenset({"ML-DSA-87", "ECDSA P-384", "RSA"}),
        signatures=frozenset(
            {
                "ML-DSA-87",
                "ECDSA with SHA-384",
                "RSA with SHA-384",
                "RSA with SHA-512",
                "RSA-PSS with SHA-384",
                "RSA-PSS with SHA-512",
            }
        ),
        rsa_min_bits=3072,
    ),
}


def _runtime() -> str:
    return "Python {} with {}".format(
        sys.version.split()[0], ssl.OPENSSL_VERSION
    )


def _configure(ctx: ssl.SSLContext, name: str, profile: _TLSProfile) -> None:
    """Restrict ``ctx`` to ``profile``, or raise :exc:`TLSProfileError`."""
    sigalgs = ":".join(profile.sigalgs)
    # The four setters are Python 3.15 API. The type checker reads the
    # package as Python 3.11, and the AttributeError arm serves a runtime
    # that lacks them.
    try:
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        ctx.set_ciphersuites(  # type: ignore[attr-defined]
            ":".join(profile.ciphersuites)
        )
        ctx.set_groups(":".join(profile.groups))  # type: ignore[attr-defined]
        # OpenSSL keeps one list for the server's handshake signature and
        # another for the client's. Each side offers and accepts with the
        # one, and falls back to it for the other, so both are set.
        ctx.set_server_sigalgs(sigalgs)  # type: ignore[attr-defined]
        ctx.set_client_sigalgs(sigalgs)  # type: ignore[attr-defined]
    except AttributeError:
        raise TLSProfileError(
            "the {} cryptographic profile needs Python 3.15 or later, "
            "which can select TLS groups and signature algorithms; this "
            "is {}".format(name, _runtime())
        ) from None
    except (ssl.SSLError, NotImplementedError, ValueError) as exc:
        # str() of an SSLError built from one argument is a tuple's repr.
        answer = getattr(exc, "strerror", None) or (
            exc.args[-1] if exc.args else type(exc).__name__
        )
        raise TLSProfileError(
            "the {} cryptographic profile needs an OpenSSL with ML-KEM-1024 "
            "and ML-DSA-87 (3.5 or later); this is {}, which answered: "
            "{}".format(name, _runtime(), answer)
        ) from None


def profile_unsupported_reason(name: str | None = None) -> str | None:
    """Why this runtime cannot enforce the profile, or ``None`` if it can.

    ``name`` defaults to the active profile. The ``default`` profile is
    always enforceable. The answer comes from configuring a scratch context,
    so it covers the Python API and the OpenSSL underneath together.
    """
    if name is None:
        name = cryptoprofile.active()
    profile = _TLS_PROFILES.get(name)
    if profile is None:
        return None
    for method in ("group", "server_sigalg", "client_sigalg"):
        if not hasattr(ssl.SSLObject, method):
            return (
                "the {} cryptographic profile needs Python 3.15 or later, "
                "which reports the negotiated group and signature "
                "algorithm; this is {}".format(name, _runtime())
            )
    try:
        _configure(ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT), name, profile)
    except TLSProfileError as exc:
        return str(exc)
    return None


def _certificate_violation(
    info: CertificateInfo, profile: _TLSProfile
) -> str | None:
    """What about a certificate the profile refuses, or ``None``."""
    if info.key_family not in profile.keys:
        return "its key is {}".format(info.key)
    if info.key_family == "RSA" and info.key_bits < profile.rsa_min_bits:
        return "its key is {}, under the {}-bit minimum".format(
            info.key, profile.rsa_min_bits
        )
    if info.signature not in profile.signatures:
        return "its issuer signed it with {}".format(info.signature)
    return None


def _permitted(profile: _TLSProfile) -> str:
    keys = sorted(profile.keys - {"RSA"})
    if profile.rsa_min_bits:
        keys.append("RSA of {} bits or more".format(profile.rsa_min_bits))
    return "keys: {}; signatures: {}".format(
        ", ".join(keys), ", ".join(sorted(profile.signatures))
    )


def check_certificate_file(path: str, what: str = "certificate") -> None:
    """Check every certificate in the PEM file ``path`` against the active
    profile.

    A daemon or client calls this for the certificate chain it presents.
    Under the ``default`` profile it reads nothing. Raises
    :exc:`TLSProfileError` naming ``what``, the first certificate outside
    the profile, and what the profile permits. Raises :exc:`OSError` for an
    unreadable file.
    """
    name = cryptoprofile.active()
    profile = _TLS_PROFILES.get(name)
    if profile is None:
        return
    with open(path, encoding="ascii", errors="replace") as handle:
        blocks = _PEM_CERTIFICATE.findall(handle.read())
    if not blocks:
        raise TLSProfileError(
            "{} {} holds no PEM certificate".format(what, path)
        )
    for index, (_label, body) in enumerate(blocks, 1):
        try:
            # A TRUSTED CERTIFICATE block holds trust settings after the
            # certificate, and the reader takes the first element alone.
            info = inspect_certificate(
                base64.b64decode("".join(body.split()), validate=True)
            )
        except ValueError as exc:
            raise TLSProfileError(
                "{} {}: certificate {} is unreadable ({})".format(
                    what, path, index, exc
                )
            ) from None
        problem = _certificate_violation(info, profile)
        if problem is not None:
            raise TLSProfileError(
                "the {} cryptographic profile refuses {} {}: {} "
                "(certificate {} of {}); it permits {}".format(
                    name,
                    what,
                    path,
                    problem,
                    index,
                    len(blocks),
                    _permitted(profile),
                )
            )


def _sent_certificates(sslobj: Any) -> list[bytes]:
    """The DER certificates the peer sent in this handshake."""
    chain = list(sslobj.get_unverified_chain() or ())
    # The chain starts with the peer's own certificate. The insert keeps
    # that certificate in the check under a TLS library that reports the
    # issuers alone.
    leaf = sslobj.getpeercert(binary_form=True)
    if leaf and leaf not in chain:
        chain.insert(0, leaf)
    return chain


def _trusted_certificates(sslobj: Any, sent: list[bytes]) -> list[bytes]:
    """The DER certificates of the verified chain that the peer left out.

    The TLS library builds the verified chain from what the peer sent and
    from the local trust store, and the chain ends at the trust anchor. A
    peer leaves the anchor out of what it sends, and a signature algorithm
    such as ECDSA with SHA-384 names no issuer key, so this chain is where
    the anchor's key shows. A connection that verifies no peer certificate
    has no certificates here.
    """
    return [
        der for der in sslobj.get_verified_chain() or () if der not in sent
    ]


def _negotiation_violation(sslobj: Any, profile: _TLSProfile) -> str | None:
    """What about a completed handshake the profile refuses, or ``None``."""
    version = sslobj.version()
    if version != "TLSv1.3":
        return "it negotiated {}, and the profile requires TLS 1.3".format(
            version
        )
    cipher = sslobj.cipher()
    suite = cipher[0] if cipher else None
    if suite not in profile.ciphersuites:
        return "it negotiated the cipher suite {}".format(suite)
    group = sslobj.group()
    if group is None or group.lower() not in {
        permitted.lower() for permitted in profile.groups
    }:
        return "it negotiated the key-establishment group {}".format(group)
    if sslobj.session_reused:
        # A resumed session carries no signature or certificate. Its first
        # handshake passed this check under the same context.
        return None
    for side, sigalg in (
        ("server", sslobj.server_sigalg()),
        ("client", sslobj.client_sigalg()),
    ):
        if sigalg is not None and (
            sigalg.lower() not in profile.handshake_sigalgs
        ):
            return "the {} signed the handshake with {}".format(side, sigalg)
    sent = _sent_certificates(sslobj)
    for origin, chain in (
        ("the peer sent a certificate", sent),
        (
            "the peer's certificate chain rests on a certificate",
            _trusted_certificates(sslobj, sent),
        ),
    ):
        for der in chain:
            try:
                info = inspect_certificate(der)
            except ValueError:
                return "{} that cannot be read".format(origin)
            problem = _certificate_violation(info, profile)
            if problem is not None:
                return "{} outside the profile: {}".format(origin, problem)
    return None


_HANDSHAKE_IN_PROGRESS = (
    # a handshake that needs more bytes, or a peer that hung up
    ssl.SSLWantReadError,
    ssl.SSLWantWriteError,
    ssl.SSLEOFError,
    ssl.SSLZeroReturnError,
)


def _checked_classes(
    name: str, profile: _TLSProfile, label: str | None
) -> tuple[type[ssl.SSLObject], type[ssl.SSLSocket]]:
    """``SSLObject`` and ``SSLSocket`` classes that hold each connection to
    ``profile``.

    The context settings already keep a handshake inside the profile. These
    classes read what the handshake negotiated and every certificate of the
    peer's chain, the trust anchor included, and raise
    :exc:`TLSProfileError` before any application data moves if either
    falls outside it. With a ``label``, the ``SSLObject`` class also logs
    failed handshakes, as :func:`_refusal_logging` does.
    """
    log = _RefusalLog(label) if label is not None else None

    def check(sslobj: Any) -> None:
        problem = _negotiation_violation(sslobj, profile)
        if problem is not None:
            raise TLSProfileError(
                "the {} cryptographic profile refuses this connection: "
                "{}".format(name, problem)
            )

    class _CheckedSSLObject(ssl.SSLObject):
        def do_handshake(self) -> None:
            try:
                super().do_handshake()
                check(self)
            except _HANDSHAKE_IN_PROGRESS:
                raise
            except ssl.SSLError as exc:
                if log is not None:
                    log.note(exc)
                raise

    class _CheckedSSLSocket(ssl.SSLSocket):
        def do_handshake(self, block: bool = False) -> None:
            super().do_handshake(block)
            check(self)

    return _CheckedSSLObject, _CheckedSSLSocket


def apply_profile(
    ctx: ssl.SSLContext, *, label: str | None = None
) -> ssl.SSLContext:
    """Hold ``ctx`` to the active cryptographic profile and return it.

    Under the ``default`` profile the context keeps the library's settings.
    Under a restricted profile it negotiates TLS 1.3 only, with the
    profile's cipher suite, groups, and signature algorithms, and every
    connection is checked again after its handshake (see
    :func:`_checked_classes`). ``label`` names a listener in the warning
    for a failed handshake.

    Raises :exc:`TLSProfileError` when this runtime cannot enforce the
    profile (see :func:`profile_unsupported_reason`).
    """
    name = cryptoprofile.active()
    profile = _TLS_PROFILES.get(name)
    if profile is None:
        if label is not None:
            ctx.sslobject_class = _refusal_logging(label)
        return ctx
    reason = profile_unsupported_reason(name)
    if reason is not None:
        raise TLSProfileError(reason)
    _configure(ctx, name, profile)
    ctx.sslobject_class, ctx.sslsocket_class = _checked_classes(
        name, profile, label
    )
    return ctx


def load_identity(
    ctx: ssl.SSLContext, cert: str, key: str | None, what: str
) -> None:
    """Load the certificate chain ``ctx`` presents, and check it against the
    active profile.

    ``what`` names the certificate in a :exc:`TLSProfileError`, such as
    ``the web listener certificate``.
    """
    ctx.load_cert_chain(cert, key)
    check_certificate_file(cert, what)


# One client context for each restricted profile, for the connections that
# name no trust material of their own.
_DEFAULT_CLIENT_CONTEXTS: dict[str, ssl.SSLContext] = {}


def default_client_ssl_context() -> ssl.SSLContext | None:
    """The context for an outbound connection with no TLS settings of its
    own, or ``None`` under the ``default`` profile.

    ``None`` leaves the HTTP or SMTP library on its own default context.
    Under a restricted profile the context trusts the system certificate
    store and holds the connection to the profile, so a server without the
    profile's algorithms fails the handshake.
    """
    name = cryptoprofile.active()
    if not cryptoprofile.restricted(name):
        return None
    ctx = _DEFAULT_CLIENT_CONTEXTS.get(name)
    if ctx is None:
        ctx = apply_profile(ssl.create_default_context())
        _DEFAULT_CLIENT_CONTEXTS[name] = ctx
    return ctx


def follows_redirects() -> bool:
    """Whether an outbound HTTPS request follows a redirect.

    A redirect can name an ``http://`` address, and a request that follows
    it there leaves TLS. Under a restricted profile the webhook reporter
    and the push relay client leave every redirect unfollowed and report
    it as a failure.
    """
    return not cryptoprofile.restricted()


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
    load_identity(
        ctx, cert, key, "the {} listener certificate".format(label or "TLS")
    )
    # When client_ca is None the system roots create_default_context just
    # loaded are never consulted (verify_mode is CERT_NONE), so that load is
    # wasted work once per listener start, not a trust widening.  Do not
    # "fix" it by passing cafile=None and calling load_verify_locations
    # later: that is the dangerous shape the comment above describes.
    ctx.verify_mode = ssl.CERT_REQUIRED if client_ca else ssl.CERT_NONE
    return apply_profile(verify_strictly(ctx), label=label)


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
    load_identity(ctx, cert, key, "the client certificate")
    # create_default_context already sets check_hostname=True and
    # verify_mode=CERT_REQUIRED for the client purpose; be explicit anyway.
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return apply_profile(verify_strictly(ctx))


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

    Returns ``None`` when no option is set and the cryptographic profile is
    ``default``, so a caller keeps its existing default transport untouched
    rather than paying for a context that changes nothing. Under a
    restricted profile every call returns a context, because the profile
    applies to a connection that sets no other option.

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
    if not (ca or cert or key or insecure or cryptoprofile.restricted()):
        return None
    ctx = ssl.create_default_context(cafile=ca)
    if insecure:
        # check_hostname must go first: setting verify_mode to CERT_NONE
        # while check_hostname is still True raises ValueError.
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    if cert:
        load_identity(ctx, cert, key, "the client certificate")
    return apply_profile(verify_strictly(ctx))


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
    except OSError:
        return None
    return (st.st_mtime_ns, st.st_size)


def tls_file_signature(
    tls: Mapping[str, Any], keys: Sequence[str]
) -> dict[str, tuple[int, int] | None]:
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
    out: dict[str, tuple[int, int] | None] = {}
    for key in keys:
        path = tls.get(key)
        out[key] = file_signature(path) if path else None
    return out


def contexts_loadable(*builders: Callable[[], ssl.SSLContext]) -> bool:
    """True if every builder runs without :exc:`OSError` / :exc:`ssl.SSLError`.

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
        except (OSError, ssl.SSLError):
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

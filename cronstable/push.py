"""End-to-end encrypted push alerts: the ``push`` reporter's engine.

The daemon seals a compact alert payload to each paired device's public
key and hands the ciphertext, plus an opaque coalescing id, to a hosted
relay that forwards it to the platform push service (APNs).  X25519
devices get libsodium sealed boxes (PyNaCl); X-Wing and ML-KEM-1024
devices get single-shot HPKE over a post-quantum KEM (cryptography).  The
relay never sees plaintext: it learns only a device token, a ciphertext
and a hash, so a self-hosted daemon can use a shared relay without
trusting it with job names, log lines or hostnames.  See
wiki/Push-Notifications.md and docs/relay-protocol.md.

Three pieces live here:

- sealing and payload sizing (:func:`seal_to_device`,
  :func:`build_payload`, :func:`fit_payload`), bounded so the relay's
  final APNs JSON stays under the 4096-byte APNs cap;
- the paired-device registry: :class:`FileDeviceStore` (a small local
  JSON file, atomic replace-on-write) and :class:`StateDeviceStore`
  (one document per device on the durable state store, so every node
  sharing the store sees the same pairings);
- :class:`PushService`: the daemon-global object shared by the
  ``push`` reporter, the ``notify:`` fan-out and the ``/push/devices``
  web handlers, published through :func:`set_service` /
  :func:`get_service` (reporters are stateless singletons, so they
  reach the daemon's service through this module seam, the same way
  the loop reaches the daemon's config).

Both crypto libraries ride the ``push`` extra
(``pip install "cronstable[push]"``): PyNaCl seals X25519 on every
platform, and cryptography adds X-Wing and ML-KEM-1024 wherever it
publishes a wheel.  Both imports are guarded and both gates fail closed:
config validation refuses a ``push:`` block when the library its profile
needs is absent, and pairing refuses a suite the running daemon cannot
seal.  On purpose: an alerting channel that silently self-disables is a
missed page, the one failure mode a paging feature must never have.

A restricted cryptographic profile (:mod:`cronstable.cryptoprofile`)
permits the ``mlkem1024`` suite only.  Under one, the daemon advertises
that suite alone, refuses a pairing under another, and seals nothing to a
device paired under another.
"""

import asyncio
import base64
import binascii
import contextlib
import datetime
import hashlib
import hmac
import importlib.util
import json
import logging
import os
import secrets
import threading
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, TypeGuard
from urllib.parse import urlparse

from cronstable import cryptoprofile, tlsutil

if TYPE_CHECKING:
    # aiohttp is the relay client, and nothing else here touches it.  Importing
    # it at module scope taxed every daemon start (cron.py imports this module
    # unconditionally) with ~144 ms and ~14 MB of RSS for a reporter that only
    # a paired deployment ever uses, so the real import lives at the two send
    # sites and this block exists only to resolve the ClientSession annotation
    # under the type checker.
    import aiohttp

try:
    # Probed, not imported: cron.py imports this module unconditionally, so
    # every daemon start paid ~10 ms and ~1 MB of RSS pulling nacl.bindings
    # and the cffi _sodium extension in for a reporter almost nobody
    # configures.  find_spec is not free either (a dotted name makes
    # importlib import the parent package to read its __path__) but it is
    # an order of magnitude cheaper.  It answers "is it findable", not
    # "does it import", so the real import lives at the two use sites,
    # inside the try that already turns a broken PyNaCl into a PushError
    # rather than an ImportError escaping a never-raises contract.
    HAVE_PYNACL = importlib.util.find_spec("nacl.public") is not None
except (ImportError, ValueError):  # pragma: no cover - no-push baseline
    HAVE_PYNACL = False

try:
    # Probed, not imported, for the same start-cost reasons as PyNaCl
    # above.  find_spec answers "is it findable", not "can it seal": the
    # real import lives in :func:`_hpke_sealer`, inside the try that
    # turns a cryptography too old or too broken to seal into a PushError
    # rather than an ImportError out of a never-raises path.  The flag
    # gates both HPKE suites, ``xwing`` and ``mlkem1024``.
    HAVE_XWING = (
        importlib.util.find_spec("cryptography.hazmat.primitives.hpke")
        is not None
    )
except (ImportError, ValueError):  # pragma: no cover - no-pq baseline
    HAVE_XWING = False

logger = logging.getLogger("cronstable")

#: Version stamp inside every sealed plaintext and relay envelope, so the
#: app and relay can evolve the format without guessing.
PUSH_PROTOCOL_VERSION = 1


class PushError(Exception):
    """A push operation failed (bad device material, store trouble)."""


class PairingError(PushError):
    """A pairing body that :func:`validate_pairing` refuses.

    ``message`` is the sentence the caller reads, and the web API returns
    it in the 400.  A store failure stays a plain :class:`PushError`: its
    text can name a path or an errno, so it belongs in the log.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


#: APNs rejects notifications whose final JSON exceeds 4096 bytes.
APNS_PAYLOAD_MAX = 4096

#: What the relay's own APNs envelope costs: ``apnsPayload()`` in the
#: relay's src/apns.ts, serialized the way ``JSON.stringify`` emits it,
#: with an empty ciphertext and the ``x25519`` suite token, is 189
#: bytes.  A measurement, not an estimate -- the relay's
#: tests/apns-size.spec.ts asserts it against the payload that function
#: really builds, which is what lets the cap below be derived.
RELAY_ENVELOPE_BYTES = 189

#: Slack kept between the two above and the cap, so a protocol field added
#: later (or a longer suite token) cannot silently push a max-length
#: notification over the APNs limit and start bouncing alerts.  The
#: ``mlkem1024`` token is three bytes longer than ``x25519`` and draws on
#: this slack.
RELAY_ENVELOPE_RESERVE = 107

#: What the APNs frame leaves for the ciphertext once the relay's envelope
#: and the reserve are taken out.
_CIPHERTEXT_FRAME = (
    APNS_PAYLOAD_MAX - RELAY_ENVELOPE_BYTES - RELAY_ENVELOPE_RESERVE
)

#: The largest base64 ciphertext a daemon hands the relay.  The reserve
#: above is sized so this lands on a round, quotable 3800: both sides
#: hard-code that number (the relay's MAX_CIPHERTEXT_CHARS) because it is
#: part of docs/relay-protocol.md, not a negotiated value, and the tests
#: pin it.
CIPHERTEXT_B64_MAX = _CIPHERTEXT_FRAME

#: The smallest ciphertext cap a conforming relay enforces
#: (docs/relay-protocol.md, "Relay and daemon versions").  Self-hosted
#: relays are part of the design, each enforces the cap it was built
#: with, and a relay answering 400 to a ciphertext over this floor is one
#: that has yet to be updated.  ``PushService._send_to_device`` re-fits
#: that alert to the floor and posts it once more: a page trimmed harder
#: still reaches the phone, where a bounced one does not.
CIPHERTEXT_B64_FLOOR = 3000

#: Sealing suites.  ``suite`` names the public-key algorithm a paired
#: device registered under; it rides in the pairing record, the relay
#: envelope and (via the relay) the APNs payload, so daemon, relay and app
#: never have to infer a key's algorithm from its length.
#:
#: ``x25519`` seals as a libsodium sealed box (PyNaCl).  ``xwing`` seals
#: as single-shot HPKE base mode over the X-Wing hybrid KEM, ML-KEM-768 +
#: X25519, and ``mlkem1024`` as single-shot HPKE base mode over
#: ML-KEM-1024 with HKDF-SHA384 (cryptography, which the ``push`` extra
#: carries wherever a wheel exists).  Each entry's ``sealable`` flag
#: records what this runtime can actually do, and pairing refuses a suite
#: whose flag is down: a paging channel accepting a device it cannot
#: deliver to would be a silently missed page, so the gate fails closed.
SUITE_X25519 = "x25519"
SUITE_XWING = "xwing"
SUITE_MLKEM1024 = "mlkem1024"

#: The suites a restricted cryptographic profile permits: the one whose
#: every algorithm is in CNSA 2.0 (ML-KEM-1024, SHA-384, AES-256).
PROFILE_SUITES = frozenset({SUITE_MLKEM1024})

#: The suite a pairing that names none belongs to.  A record or envelope
#: carrying no suite is X25519: that is what an app omitting the field
#: registers, and what a daemon omitting it seals.
DEFAULT_SUITE = SUITE_X25519


class _Suite:
    """One sealing suite's wire dimensions.

    ``public_key_bytes`` is what a device's registered public key must
    decode to; ``overhead`` is what sealing adds to the plaintext, which
    is what the size fitting has to budget for.
    """

    __slots__ = ("name", "public_key_bytes", "overhead", "sealable")

    def __init__(
        self,
        name: str,
        public_key_bytes: int,
        overhead: int,
        sealable: bool,
    ) -> None:
        self.name = name
        self.public_key_bytes = public_key_bytes
        self.overhead = overhead
        self.sealable = sealable


SUITES: dict[str, _Suite] = {
    # A libsodium sealed box adds an ephemeral X25519 public key (32
    # bytes) and a Poly1305 MAC (16 bytes) to the plaintext.
    SUITE_X25519: _Suite(SUITE_X25519, 32, 48, True),
    # X-Wing: a 1216-byte encapsulation key (ML-KEM-768's 1184 plus
    # X25519's 32), a 1120-byte HPKE ``enc`` (1088 + 32) and a 16-byte
    # AEAD tag.  draft-connolly-cfrg-xwing-kem-10.
    SUITE_XWING: _Suite(SUITE_XWING, 1216, 1136, HAVE_XWING),
    # ML-KEM-1024 (FIPS 203): a 1568-byte encapsulation key, a 1568-byte
    # HPKE ``enc`` (the KEM ciphertext) and a 16-byte AEAD tag.
    SUITE_MLKEM1024: _Suite(SUITE_MLKEM1024, 1568, 1584, HAVE_XWING),
}


def permitted_suites(profile: str | None = None) -> frozenset[str]:
    """The suites ``profile`` (default: the active one) lets a device use."""
    if cryptoprofile.restricted(profile):
        return PROFILE_SUITES
    return frozenset(SUITES)


def suite_or_error(name: str | None) -> _Suite:
    """The named suite, or a :class:`PushError` naming the known ones.

    ``None`` means "unspecified" and resolves to :data:`DEFAULT_SUITE`.
    A present-but-empty name is malformed input instead, so a client
    sending ``"suite": ""`` gets the same rejection the relay gives it.
    Callers reading a stored record pass
    ``record.get("suite") or DEFAULT_SUITE``, which is where a record
    carrying no suite resolves.
    """
    suite = SUITES.get(DEFAULT_SUITE if name is None else name)
    if suite is None:
        raise PushError(
            "unknown suite {!r}; this daemon knows {}".format(
                name, ", ".join(sorted(SUITES))
            )
        )
    return suite


def sealable_suites(profile: str | None = None) -> list[str]:
    """Sorted names of the suites this daemon can and may seal to.

    What ``GET /whoami`` advertises, and what the app picks a fresh
    pairing's suite from, so the answer must be proven rather than
    assumed: an HPKE suite's ``sealable`` flag only says the HPKE module
    is findable, and a cryptography built against an OpenSSL without
    ML-KEM is findable yet cannot seal.  Advertising it would steer every
    fresh pairing into a 400.  :func:`_xwing_probe` and
    :func:`_mlkem1024_probe` settle the question with one real seal each
    (cached for the life of the process).

    The list holds only what ``profile`` permits (default: the active
    cryptographic profile), so a daemon under a restricted profile
    advertises ``mlkem1024`` alone.
    """
    permitted = permitted_suites(profile)
    names = [n for n, s in SUITES.items() if s.sealable and n in permitted]
    if SUITE_XWING in names and not _xwing_probe():
        names.remove(SUITE_XWING)
    if SUITE_MLKEM1024 in names and not _mlkem1024_probe():
        names.remove(SUITE_MLKEM1024)
    return sorted(names)


async def sealable_suites_async() -> list[str]:
    """:func:`sealable_suites` without blocking the event loop.

    The probe behind the answer is an ML-KEM keygen plus a seal, which
    costs milliseconds warm but up to a fifth of a second on the first
    call of a process (it imports the cryptography extension too).
    ``GET /whoami`` serves this on every daemon that runs the web app,
    including one with no ``push:`` section, where no
    :class:`PushService` exists to have warmed it at start-up.  The
    cached case answers inline; only the cold one pays for a thread.  A
    suite that the active profile leaves out is never probed, so its
    empty cache counts as warm.
    """
    permitted = permitted_suites()
    cold = HAVE_XWING and any(
        cached is None and suite in permitted
        for suite, cached in (
            (SUITE_XWING, _XWING_PROBE),
            (SUITE_MLKEM1024, _MLKEM1024_PROBE),
        )
    )
    if cold:
        return await asyncio.to_thread(sealable_suites)
    return sealable_suites()


def max_plaintext_bytes(
    suite: str = DEFAULT_SUITE, cap: int = CIPHERTEXT_B64_MAX
) -> int:
    """The largest plaintext whose sealed, base64 form fits ``cap``.

    Suite-dependent: X-Wing's ciphertext is 1088 bytes wider than a sealed
    box's and ML-KEM-1024's is 1536 bytes wider, so a device paired under
    either has that much less room for log lines.  The fan-out fits each
    device's payload to its own suite rather than to the narrowest one
    present, so a v1 device keeps its full tail while a v2 device sits
    beside it.

    ``cap`` is the base64 ciphertext cap to fit under; the fallback post to
    a relay enforcing :data:`CIPHERTEXT_B64_FLOOR` passes that.
    """
    return cap // 4 * 3 - suite_or_error(suite).overhead


#: The X25519 budget, kept as a module constant because it is the
#: default suite's budget and the tests quote it directly.
MAX_PLAINTEXT_BYTES = max_plaintext_bytes(SUITE_X25519)

#: Durable-state document namespace holding one document per paired
#: device, keyed by device id.  Documents are never swept by state GC,
#: so a pairing survives until it is explicitly revoked.
PUSH_DOC_NAMESPACE = "pushdevice"

#: Namespace for push metadata that is not a device (today: the one
#: ``collapse`` document holding the installation's coalescing salt).
#: Separate from the device namespace so registry listings and revokes
#: can never see or delete it.
PUSH_META_NAMESPACE = "pushmeta"

#: How long the in-memory device mirror is trusted before the next send
#: or listing re-reads the store (a pairing made on another node sharing
#: the state store becomes visible within this window).
REGISTRY_REFRESH_SECONDS = 60.0

#: How long a *failed* registry read is remembered before the reporting
#: path tries again.  Without it a wedged store charges every alert its
#: own :data:`STORE_OP_TIMEOUT`, serialized behind the refresh lock: a
#: burst of 100 alerts would leave the last one roughly 100 timeouts
#: late, on the one channel whose whole job is to page someone now.  Far
#: shorter than the success window, so a store that comes back is
#: visible again within a few seconds rather than a minute.
REGISTRY_RETRY_SECONDS = 5.0

#: Bound every store operation the same way cron's state writes are
#: bounded, so a wedged shared mount cannot stall a report fan-out or a
#: pairing request forever.
STORE_OP_TIMEOUT = 10.0

#: How old an abandoned devices-file write-temp must be before a later
#: write sweeps it.  Unique temp names (see
#: :meth:`FileDeviceStore._write`) mean a process killed mid-write leaves
#: one behind that nothing would ever reuse, so without a sweep the
#: registry directory accretes them one per event forever.  Matches
#: :data:`cronstable.state.TMP_MAX_AGE`, and far longer than any write
#: could legitimately take, so a live write is never a candidate.
TMP_MAX_AGE = 86400.0

#: How long a devices-file operation waits for the one ahead of it to
#: leave the file (see :attr:`FileDeviceStore._file_lock`).  Half the op
#: budget, so an operation that does win the fence still has half its
#: time left to do its own work.  Waiting the full budget instead would
#: be waiting on a predecessor that is wedged by definition: the fence is
#: only ever contended after an earlier op already blew its own
#: :data:`STORE_OP_TIMEOUT`, and the awaiter would time out at the same
#: instant anyway, so it bought nothing and reported the wrong cause.
STORE_LOCK_WAIT = STORE_OP_TIMEOUT / 2

#: How many trailing captured output lines a job alert starts from
#: before size trimming; the fit loop drops oldest-first from there.
LOG_TAIL_MAX_LINES = 40

_FIELD_LIMITS = {"name": 64, "platform": 32, "pushToken": 512}


# urlsplit deletes exactly these three characters from a URL before it
# parses (urllib.parse._UNSAFE_URL_BYTES_TO_REMOVE), so a userinfo read
# back out of a parse has already lost any the operator embedded, while
# the exception text quoting the URL still carries them and a literal
# match in _redact_userinfo_in would find nothing.  Both the text and
# the needle are stripped of these three there, which is what lets the
# two match; it also keeps a CR out of a line headed for the daemon log.
_URL_DELETED_CHARS = {ord(c): None for c in "\t\r\n"}


def _userinfo_of(url: str) -> str:
    """The ``user[:pass]`` userinfo of ``url``, or ``""`` if it has none.

    ``push.relay.url`` is the one URL the config accepts with embedded
    credentials (unlike ``cluster.etcd.endpoints``, which refuses them
    outright), because a self-hosted relay behind HTTP Basic auth is a
    legitimate deployment.  Accepting it means every string that may
    quote the URL back has to be scrubbed first: see
    :func:`_redact_userinfo_in`.

    Answers ``""`` for a userinfo urlparse cannot name, which is NOT the
    same as "no credentials": a password containing an unescaped ``/``,
    ``?`` or ``#`` ends the authority early, so the netloc read back is
    a truncated ``user:p`` with no ``@`` in it at all.  Callers must
    treat an empty answer as "unknown", never as "nothing to hide";
    :func:`_redact_userinfo_in` is what closes that case.
    """
    # The config gate (_build_push_config) has already established a
    # http/https scheme and a non-empty netloc, so urlparse reads the
    # authority correctly here for any well-formed URL, and the
    # scheme-less ambiguity that config._redact_userinfo exists to
    # handle cannot arise.
    netloc = urlparse(url).netloc
    # rsplit, not split: userinfo ends at the LAST '@', so a password
    # containing '@' is not cut short, which would leave a tail of the
    # secret behind in the redacted output.
    return netloc.rsplit("@", 1)[0] if "@" in netloc else ""


def _redact_userinfo_in(text: str, url: str) -> str:
    """``text`` with ``url``'s credentials taken out.

    Scrubs a whole message rather than a bare URL, because the leak this
    prevents is an exception whose text merely *contains* the relay URL:
    aiohttp raises ``InvalidUrlClientError`` for a URL yarl rejects (an
    out-of-range port, an empty host, an unescaped ``/`` in the
    password) and its ``str()`` is the configured URL verbatim,
    credentials included.  That instance is an ``aiohttp.ClientError``,
    so it lands in a per-device outcome and from there in both the
    daemon log and a test alert's 502 body.  The needle is matched
    literally because that exception quotes the configured string
    untouched, even where yarl would have normalized it.

    Two passes, because one is not enough.  The precise pass replaces
    the parsed ``userinfo@`` with ``***@``, keeping the host and path
    readable, and covers every URL urlparse can read an authority out
    of.  The blunt pass takes out the whole URL, and exists for the
    inputs :func:`_userinfo_of` cannot name: a password carrying an
    unescaped ``/``, ``?`` or ``#`` truncates the authority, so the
    precise pass has no needle to match and would otherwise leave the
    password in the message intact.  Those URLs are exactly the ones
    yarl refuses, which is to say exactly the ones that reach here.
    The blunt pass is gated on an ``@`` being present at all, so a
    credential-free relay URL keeps its diagnostic in one piece; when
    the precise pass fired it finds nothing left to do.
    """
    out = text.translate(_URL_DELETED_CHARS)
    needle = url.translate(_URL_DELETED_CHARS)
    userinfo = _userinfo_of(url)
    if userinfo:
        out = out.replace(userinfo + "@", "***@")
    if "@" in needle:
        out = out.replace(needle, "<relay url>")
    return out


def _sealed_box(raw: bytes) -> Any:
    """A libsodium sealed box over a raw 32-byte X25519 public key.

    The one place PyNaCl is actually imported (see :data:`HAVE_PYNACL`).
    A library that is findable but not importable (the half-installed
    case the PyInstaller spec calls out: libsodium present and
    ``_cffi_backend`` missing) becomes a :class:`PushError` here, so it
    still reaches an operator as a 400 or a logged alert failure instead
    of an ImportError out of a documented never-raises path.
    """
    try:
        from nacl.public import PublicKey, SealedBox
    except ImportError as exc:
        # The ImportError names the install layout (the missing extension
        # module's absolute path, or a loader/SONAME string), and this
        # PushError's text is returned to a client verbatim in two places:
        # the pairing 400 (Cron._web_push_pair) and the test-alert 502
        # (via seal_to_device and the per-device outcome).  So the reason
        # goes to the log an operator reads and the raised sentence is
        # fixed, matching how the store-backed PushErrors either side of
        # that handler are already treated.
        logger.warning("push: PyNaCl is findable but will not import: %s", exc)
        raise PushError(
            "PyNaCl is installed but cannot be imported; the reason is in "
            "the cronstable log (reinstall the push extra: pip install "
            '"cronstable[push]")'
        ) from None
    return SealedBox(PublicKey(raw))


#: HPKE ``info`` for each HPKE suite.  Daemon and app bind to these
#: exact ASCII bytes (docs/relay-protocol.md); a ciphertext sealed
#: under any other info string does not open.
_XWING_INFO = b"cronstable-push-xwing"
_MLKEM1024_INFO = b"cronstable-push-mlkem1024"

#: What the log and the fixed sentences call each HPKE suite's KEM.
_KEM_NAMES = {SUITE_XWING: "X-Wing", SUITE_MLKEM1024: "ML-KEM-1024"}


def _hpke_broken(suite: str) -> str:
    """The sentence for a cryptography that is findable but cannot seal
    ``suite``.  Fixed because pairing 400s and test-alert 502s return it
    verbatim; the library's own reason goes to the log instead."""
    return (
        "cryptography is installed but cannot seal {}; the reason is in "
        "the cronstable log (reinstall cryptography 50.0.2 or newer: "
        'pip install "cryptography>=50.0.2,<51")'.format(_KEM_NAMES[suite])
    )


_XWING_BROKEN = _hpke_broken(SUITE_XWING)
_MLKEM1024_BROKEN = _hpke_broken(SUITE_MLKEM1024)


def _hpke_library_failure(suite: str, exc: BaseException) -> PushError:
    """Log a library failure's reason; return the fixed PushError for it."""
    logger.warning(
        "push: cryptography is findable but cannot seal %s: %s",
        _KEM_NAMES[suite],
        exc,
    )
    return PushError(_hpke_broken(suite))


def _xwing_library_failure(exc: BaseException) -> PushError:
    return _hpke_library_failure(SUITE_XWING, exc)


def _xwing_sealer() -> Callable[[bytes, bytes], bytes]:
    """A ``seal(raw_key, plaintext)`` over the HPKE X-Wing suite.

    The one place cryptography is imported (see :data:`HAVE_XWING`).
    ``raw_key`` is the decoded 1216-byte wire key (ML-KEM-768
    encapsulation key, then X25519 key); the result is single-shot HPKE
    base mode (X-Wing KEM, HKDF-SHA256, AES-256-GCM) bound to
    :data:`_XWING_INFO`.  A library that cannot seal X-Wing raises
    :class:`PushError` with :data:`_XWING_BROKEN`, on
    :func:`_sealed_box`'s contract.  An OpenSSL without ML-KEM surfaces
    as ``UnsupportedAlgorithm`` from the key builder, not from the import
    (the 47.0.0 wheel constructs the suite and fails at keygen), so the
    sealer classifies it there.  Every other exception a seal raises is
    the key's and is left to the caller.
    """
    try:
        from cryptography.exceptions import UnsupportedAlgorithm
        from cryptography.hazmat.primitives.asymmetric import (
            mlkem,
            x25519,
        )
        from cryptography.hazmat.primitives.hpke import (
            AEAD,
            KDF,
            KEM,
            MLKEM768X25519PublicKey,
            Suite,
        )

        suite = Suite(KEM.MLKEM768_X25519, KDF.HKDF_SHA256, AEAD.AES_256_GCM)
    except Exception as exc:  # noqa: BLE001 - a library failure
        # Broad on purpose: no key material is in scope yet, so anything
        # this block raises is a library failure, never a device's fault.
        raise _xwing_library_failure(exc) from None

    def seal(raw_key: bytes, plaintext: bytes) -> bytes:
        try:
            key = MLKEM768X25519PublicKey(
                mlkem.MLKEM768PublicKey.from_public_bytes(raw_key[:1184]),
                x25519.X25519PublicKey.from_public_bytes(raw_key[1184:]),
            )
            # Named so the bare mypy env (no cryptography, so `suite` is
            # Any) sees a declared bytes rather than an Any return.
            sealed: bytes = suite.encrypt(plaintext, key, info=_XWING_INFO)
            return sealed
        except UnsupportedAlgorithm as exc:
            raise _xwing_library_failure(exc) from None

    return seal


def _mlkem1024_sealer() -> Callable[[bytes, bytes], bytes]:
    """A ``seal(raw_key, plaintext)`` over the HPKE ML-KEM-1024 suite.

    ``raw_key`` is the decoded 1568-byte ML-KEM-1024 encapsulation key;
    the result is single-shot HPKE base mode (ML-KEM-1024, HKDF-SHA384,
    AES-256-GCM) bound to :data:`_MLKEM1024_INFO`.  Library failures
    surface as they do in :func:`_xwing_sealer`.
    """
    try:
        from cryptography.exceptions import UnsupportedAlgorithm
        from cryptography.hazmat.primitives.asymmetric import mlkem
        from cryptography.hazmat.primitives.hpke import AEAD, KDF, KEM, Suite

        suite = Suite(KEM.MLKEM1024, KDF.HKDF_SHA384, AEAD.AES_256_GCM)
    except Exception as exc:  # noqa: BLE001 - a library failure
        # No key material is in scope yet, so this is the library's.
        raise _hpke_library_failure(SUITE_MLKEM1024, exc) from None

    def seal(raw_key: bytes, plaintext: bytes) -> bytes:
        try:
            key = mlkem.MLKEM1024PublicKey.from_public_bytes(raw_key)
            sealed: bytes = suite.encrypt(plaintext, key, info=_MLKEM1024_INFO)
            return sealed
        except UnsupportedAlgorithm as exc:
            raise _hpke_library_failure(SUITE_MLKEM1024, exc) from None

    return seal


#: :func:`_xwing_probe`'s cached verdict: None until the first call, then
#: whether one real probe seal succeeded.  Process-lifetime on purpose: a
#: broken install does not heal without a reinstall and a restart.
_XWING_PROBE: bool | None = None


def _xwing_probe() -> bool:
    """Whether this install actually seals X-Wing, proven by one seal.

    :data:`HAVE_XWING` answers "findable"; this seals a probe message to
    a throwaway generated key through the same suite the alert path
    uses, so the verdict covers the whole stack: the HPKE module, the
    X-Wing KEM, and the OpenSSL underneath.  Cached for the life of the
    process because the advertisement in :func:`sealable_suites` reads
    it on every ``/whoami``, because a broken library then logs its
    reason once (in :func:`_xwing_library_failure`) rather than per
    request, and because nothing the seal can hit changes under a running
    daemon: :data:`HAVE_XWING` freezes at import, so a library installed
    after start is never a candidate here, and an OpenSSL without ML-KEM
    stays without it for as long as cryptography sits in ``sys.modules``.
    Sealing never consults the cache (:func:`seal_to_device` builds its
    sealer fresh per seal), so the verdict steers the advertisement only,
    never a page.
    """
    global _XWING_PROBE
    if _XWING_PROBE is None:
        try:
            seal = _xwing_sealer()
            from cryptography.hazmat.primitives.asymmetric import (
                mlkem,
                x25519,
            )

            wire = (
                mlkem.MLKEM768PrivateKey.generate()
                .public_key()
                .public_bytes_raw()
                + x25519.X25519PrivateKey.generate()
                .public_key()
                .public_bytes_raw()
            )
            seal(wire, b"probe")
            _XWING_PROBE = True
        except PushError:
            _XWING_PROBE = False  # the sealer already logged the reason
        except Exception as exc:  # noqa: BLE001 - a library failure
            # No device key is in play, so this too is the library's.
            _xwing_library_failure(exc)
            _XWING_PROBE = False
    return _XWING_PROBE


#: :func:`_mlkem1024_probe`'s cached verdict, on :data:`_XWING_PROBE`'s
#: terms.
_MLKEM1024_PROBE: bool | None = None


def _mlkem1024_probe() -> bool:
    """Whether this install actually seals ML-KEM-1024, proven by one seal.

    The same contract as :func:`_xwing_probe`: one probe seal to a
    throwaway key through the suite the alert path uses, with the verdict
    cached for the life of the process.
    """
    global _MLKEM1024_PROBE
    if _MLKEM1024_PROBE is None:
        try:
            seal = _mlkem1024_sealer()
            from cryptography.hazmat.primitives.asymmetric import mlkem

            wire = (
                mlkem.MLKEM1024PrivateKey.generate()
                .public_key()
                .public_bytes_raw()
            )
            seal(wire, b"probe")
            _MLKEM1024_PROBE = True
        except PushError:
            _MLKEM1024_PROBE = False  # the sealer already logged the reason
        except Exception as exc:  # noqa: BLE001 - a library failure
            _hpke_library_failure(SUITE_MLKEM1024, exc)
            _MLKEM1024_PROBE = False
    return _MLKEM1024_PROBE


def _profile_refusal(suite: str) -> str | None:
    """Why the active cryptographic profile refuses ``suite``, or ``None``."""
    if suite in permitted_suites():
        return None
    return (
        "the {} cryptographic profile does not permit suite {}; pair the "
        "device under suite {}".format(
            cryptoprofile.active(), suite, ", ".join(sorted(PROFILE_SUITES))
        )
    )


def _utcnow_iso() -> str:
    return (
        datetime.datetime.now(datetime.UTC).replace(microsecond=0).isoformat()
    )


def validate_public_key(value: Any, suite: str = DEFAULT_SUITE) -> str:
    """Normalize and validate a device public key for ``suite``.

    Returns the canonical (re-encoded) base64 form; raises
    :class:`PushError` with an operator-readable reason otherwise.  The
    expected length comes from the suite, so an X-Wing key is checked
    against its own 1216 bytes rather than X25519's 32.  A suite outside
    the active cryptographic profile is refused before the key is read.
    """
    spec = suite_or_error(suite)
    refusal = _profile_refusal(spec.name)
    if refusal is not None:
        raise PushError(refusal)
    if not isinstance(value, str) or not value.strip():
        raise PushError(
            "publicKey is required (base64 {} key)".format(spec.name)
        )
    try:
        raw = base64.b64decode(value.strip(), validate=True)
    except (binascii.Error, ValueError):
        raise PushError("publicKey is not valid base64") from None
    if len(raw) != spec.public_key_bytes:
        raise PushError(
            "publicKey must decode to exactly {} bytes for suite {}, "
            "got {}".format(spec.public_key_bytes, spec.name, len(raw))
        )
    if not spec.sealable:
        # Refuse the pairing rather than store a record every later alert
        # would fail on.  Same fail-closed reasoning as the library gate
        # in config: a paging channel must never accept something it
        # cannot actually deliver through.  The HPKE suites are the ones
        # whose flag can be down (X25519 is sealable by construction),
        # and one library carries both, so its remedy is the message.
        # The X25519 fallback is offered only where the profile permits
        # it.
        fallback = (
            "pair with suite {} instead, or ".format(DEFAULT_SUITE)
            if DEFAULT_SUITE in permitted_suites()
            else ""
        )
        raise PushError(
            "suite {} is not sealable by this daemon; {}install "
            "cryptography 50.0.2 or newer "
            '(pip install "cryptography>=50.0.2,<51")'.format(
                spec.name, fallback
            )
        )
    if HAVE_PYNACL and spec.name == SUITE_X25519:
        # Length is one check of two: libsodium refuses to seal to
        # all-zero / low-order points, and it does so at encrypt time, not
        # at key construction. Probe a real seal here so an unusable key
        # is a 400 at pairing instead of a persistent registry record that
        # fails on every alert until an operator revokes it.
        try:
            _sealed_box(raw).encrypt(b"probe")
        except PushError:
            raise  # a broken PyNaCl, not a broken key: keep its wording
        except Exception:  # noqa: BLE001 - an unusable key
            raise PushError(
                "publicKey is not a usable X25519 public key"
            ) from None
    if HAVE_XWING and spec.name == SUITE_XWING:
        # The same probe-at-pairing rule for X-Wing: what the seal
        # catches (an unusable X25519 point, an out-of-range ML-KEM key,
        # a library that cannot seal) becomes a 400 here instead of a
        # registry record that fails on every alert.
        try:
            _xwing_sealer()(raw, b"probe")
        except PushError:
            # a broken cryptography, not a broken key: keep its wording
            raise
        except Exception as exc:  # noqa: BLE001 - an unusable key
            # The 400 stays generic (the caller sent the key and has it),
            # but the operator log keeps the library's reason: "is not
            # usable" alone is undebuggable from the daemon side.
            logger.warning("push: X-Wing pairing key rejected: %s", exc)
            raise PushError(
                "publicKey is not a usable X-Wing public key"
            ) from None
    if HAVE_XWING and spec.name == SUITE_MLKEM1024:
        # And for ML-KEM-1024: FIPS 203 has the sender check the
        # encapsulation key's encoding, which a seal does.
        try:
            _mlkem1024_sealer()(raw, b"probe")
        except PushError:
            raise  # a broken cryptography, not a broken key
        except Exception as exc:  # noqa: BLE001 - an unusable key
            logger.warning("push: ML-KEM-1024 pairing key rejected: %s", exc)
            raise PushError(
                "publicKey is not a usable ML-KEM-1024 public key"
            ) from None
    return base64.b64encode(raw).decode("ascii")


def _validate_field(payload: dict[str, Any], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise PushError("{} is required".format(field))
    value = value.strip()
    if len(value) > _FIELD_LIMITS[field]:
        raise PushError(
            "{} is longer than {} characters".format(
                field, _FIELD_LIMITS[field]
            )
        )
    return value


def validate_pairing(payload: Any) -> dict[str, str]:
    """Validate a ``POST /push/devices`` body into a clean field dict.

    Raises :class:`PairingError`, whose ``message`` is safe to return in a
    400.

    ``suite`` is optional and defaults to :data:`DEFAULT_SUITE`: an app
    that names no suite is registering an X25519 key.
    """
    if not isinstance(payload, dict):
        raise PairingError("body must be a JSON object")
    suite = payload.get("suite")
    if suite is not None and not isinstance(suite, str):
        raise PairingError("suite must be a string")
    try:
        spec = suite_or_error(suite)
        return {
            "name": _validate_field(payload, "name"),
            "platform": _validate_field(payload, "platform"),
            "pushToken": _validate_field(payload, "pushToken"),
            "publicKey": validate_public_key(
                payload.get("publicKey"), spec.name
            ),
            "suite": spec.name,
        }
    except PushError as exc:
        # The helpers raise PushError, the type suite_or_error shares with
        # the seal path.  Each message they raise is fixed or quotes the
        # caller's own body, which is what PairingError promises.
        raise PairingError(str(exc)) from exc


def seal_to_device(
    public_key_b64: str, plaintext: bytes, suite: str = DEFAULT_SUITE
) -> str:
    """Seal ``plaintext`` to a device public key; return base64 text.

    An X25519 device gets a libsodium sealed box; an X-Wing or
    ML-KEM-1024 device gets single-shot HPKE base mode over its key (see
    :func:`_xwing_sealer` and :func:`_mlkem1024_sealer`).  Every
    construction is anonymous-sender: a fresh ephemeral key pair (sealed
    box) or encapsulation (HPKE) per message, so the daemon holds no
    long-lived sending secret and only the device's private key (which
    never leaves the phone) can open the result.  Everything around the
    dispatch (pairing validation, size fitting, the wire envelope, the
    registry) is suite-driven.

    Raises :class:`PushError` for a suite outside the active cryptographic
    profile, so a device paired under another suite gets no alert sealed
    with an algorithm the profile excludes.
    """
    spec = suite_or_error(suite)
    refusal = _profile_refusal(spec.name)
    if refusal is not None:
        raise PushError(
            "cannot seal to suite {}: {}".format(spec.name, refusal)
        )
    if not spec.sealable:
        raise PushError(
            "cannot seal to suite {}: no implementation in this daemon; "
            "install cryptography 50.0.2 or newer "
            '(pip install "cryptography>=50.0.2,<51")'.format(spec.name)
        )
    try:
        raw = base64.b64decode(public_key_b64, validate=True)
        # encrypt stays INSIDE the try for both suites: the libraries
        # reject bad keys at encrypt time (libsodium refuses all-zero /
        # low-order points, HPKE raises on a key it cannot encapsulate
        # to), and one bad registry record must surface as a per-device
        # PushError, never escape a whole-fleet fan-out.
        if spec.name == SUITE_XWING:
            sealed = _xwing_sealer()(raw, plaintext)
        elif spec.name == SUITE_MLKEM1024:
            sealed = _mlkem1024_sealer()(raw, plaintext)
        else:
            # The PyNaCl gate sits inside the X25519 arm so a missing
            # PyNaCl can never masquerade as the diagnosis for an X-Wing
            # seal failure.
            if not HAVE_PYNACL:  # pragma: no cover - config gates this
                raise PushError(
                    "PyNaCl is not installed; install the push extra "
                    '(pip install "cronstable[push]")'
                )
            sealed = _sealed_box(raw).encrypt(plaintext)
    except PushError:
        raise  # a broken library, not a broken key: keep its wording
    except Exception as exc:  # noqa: BLE001 - an unusable key
        raise PushError(
            "device public key is unusable: {}".format(exc)
        ) from None
    return base64.b64encode(sealed).decode("ascii")


# json.dumps builds a fresh encoder per call for non-default options, and a
# fit encodes each alert several times.
_PLAINTEXT_ENCODER = json.JSONEncoder(
    separators=(",", ":"), ensure_ascii=False
)


def _encode(payload: dict[str, Any]) -> bytes:
    return _PLAINTEXT_ENCODER.encode(payload).encode("utf-8")


def build_payload(
    ctx: Any, success: bool, include_log_tail: bool
) -> dict[str, Any]:
    """The sealed plaintext for one alert, before size fitting.

    ``ctx`` is duck-typed exactly as the other reporters take it: a
    :class:`~cronstable.job.RunningJob`, an SLA breach context or a
    ``notify:`` event context.  All three expose ``template_vars`` with
    the standard key set; the event and SLA contexts are recognized by
    their ``event`` / ``sla_check`` attributes.
    """
    tv = ctx.template_vars
    event = getattr(ctx, "event", None)
    sla_check = getattr(ctx, "sla_check", None)
    if event is not None:
        kind = "event"
    elif sla_check is not None:
        kind = "sla"
    else:
        kind = "success" if success else "failure"
    payload: dict[str, Any] = {
        "v": PUSH_PROTOCOL_VERSION,
        "kind": kind,
        "name": tv.get("name"),
        "success": bool(success),
        "host": tv.get("host"),
        "ts": _utcnow_iso(),
    }
    for field in (
        "run_id",
        "schedule",
        "started_at",
        "exit_code",
        "fail_reason",
    ):
        value = tv.get(field)
        if value not in (None, ""):
            payload[field] = value
    if kind == "event":
        payload["event"] = event
        # The sealed-plaintext contract promises each field is either a
        # string or missing, so an empty one is dropped rather than sent
        # as null.
        for field in ("subject", "message"):
            value = tv.get(field)
            if value is not None:
                payload[field] = value
        for field in ("dag", "run_key", "taskkey", "role", "leader"):
            value = tv.get(field)
            if value not in (None, ""):
                payload[field] = value
    elif kind == "sla":
        payload["sla_check"] = sla_check
        for field in (
            "threshold_seconds",
            "observed_seconds",
            "last_success_at",
        ):
            value = tv.get(field)
            if value is not None:
                payload[field] = value
    elif include_log_tail:
        # stderr first: it is captured by default and is where a failing
        # job's reason usually lives; stdout only when that's all there
        # is.  Event/SLA alerts have no process, so no tail.
        text = tv.get("stderr") or tv.get("stdout")
        if text:
            payload["log_tail"] = text.splitlines()[-LOG_TAIL_MAX_LINES:]
    return payload


def _trim_log_tail(
    payload: dict[str, Any], tail: list[str], limit: int
) -> bytes:
    """Drop the FEWEST oldest log-tail lines that fit the cap; re-encode.

    The encoded size falls monotonically as lines are dropped, so the
    minimal drop count can be bisected instead of walked: with the shipped
    LOG_TAIL_MAX_LINES of 40 that is 6 full ``json.dumps`` + encode passes
    over the whole payload rather than one per dropped line, for a
    byte-identical result.  When even an empty tail does not fit, the tail
    is left dropped and the caller moves on to the free-text fields,
    exactly as the line-at-a-time loop did.
    """
    original = list(tail)
    total = len(original)

    def apply(count: int) -> None:
        # Same list object, so the key keeps its position in the encoded
        # object; the key itself goes only when nothing is left, which is
        # what frees the last few bytes.
        if count >= total:
            payload.pop("log_tail", None)
        else:
            tail[:] = original[count:]

    def drop(count: int) -> bytes:
        apply(count)
        return _encode(payload)

    lo, hi = 1, total  # 0 is the caller's already-measured non-fit
    fitted: bytes | None = None
    applied = 0
    while lo <= hi:
        mid = (lo + hi) // 2
        probe = drop(mid)
        applied = mid
        if len(probe) <= limit:
            fitted = probe
            hi = mid - 1
        else:
            lo = mid + 1
    if fitted is None:
        return drop(total)
    # Here lo is the minimal fitting drop count and `fitted` is its
    # encoding (the bisection's last success lands on lo); when the last
    # probe is the failing one just below it, re-apply lo's state to the
    # payload without another encode.
    if applied != lo:
        apply(lo)
    return fitted


def fit_payload(payload: dict[str, Any], limit: int | None = None) -> bytes:
    """Shrink ``payload`` in place until it seals under the APNs cap.

    Trim order: oldest log-tail lines first (the newest lines carry the
    failure), then the long free-text fields by halving, so the alert
    always keeps its identity (name, kind, host) intact.  Returns the
    encoded plaintext.

    ``limit`` defaults to the X25519 budget.  The fan-out passes the
    target device's own suite budget instead, so a device paired under a
    wider-ciphertext suite is trimmed harder without costing the devices
    beside it any log lines (see :meth:`PushService._send_payload`).
    """
    if limit is None:
        limit = MAX_PLAINTEXT_BYTES
    data = _encode(payload)
    while len(data) > limit:
        tail = payload.get("log_tail")
        if tail:
            data = _trim_log_tail(payload, tail, limit)
            continue
        for field in ("message", "fail_reason", "subject"):
            value = payload.get(field)
            if isinstance(value, str) and len(value) > 64:
                payload[field] = value[: max(64, len(value) // 2)]
                break
        else:
            # Nothing long is left; the residual overage can only come
            # from many short fields, so drop the optional context ones
            # until the identity core fits.
            for field in ("schedule", "started_at", "run_id"):
                if field in payload:
                    del payload[field]
                    break
            else:  # pragma: no cover - identity core is tiny
                break
        data = _encode(payload)
    return data


def _keyed_id(ident: dict[str, Any], salt: str, domain: bytes) -> str:
    """32 hex characters of a hash of ``ident``, keyed with the salt.

    Under the default cryptographic profile the hash is SHA-256 over
    ``domain``, the salt, NUL, ``ident``.  JSON escapes control
    characters, so ``ident`` adds no NUL byte.  Under one salt, two
    domains holding different numbers of NUL bytes never produce the same
    input: the empty domain of :func:`collapse_id` and the NUL-terminated
    one of :func:`flap_id` stay apart whatever the salt holds.

    Under a restricted profile the hash is HMAC-SHA-384 with the salt as
    the key, over ``domain`` followed by ``ident``.  ``ident`` is a JSON
    object and starts with ``{``, so the two domains stay apart there too.

    Either way the relay receives 32 hex characters, which is the grammar
    it accepts.  Nodes that share a registry need the same profile to
    derive the same ids.
    """
    blob = json.dumps(ident, sort_keys=True, separators=(",", ":"))
    if cryptoprofile.restricted():
        mac = hmac.new(
            salt.encode("utf-8"), domain + blob.encode("utf-8"), hashlib.sha384
        )
        return mac.hexdigest()[:32]
    keyed = domain + salt.encode("utf-8") + b"\x00" + blob.encode("utf-8")
    return hashlib.sha256(keyed).hexdigest()[:32]


#: Hex characters of a coalescing salt: 128 bits under the default
#: cryptographic profile, 256 bits under a restricted one.
_SALT_CHARS = 32
_SALT_CHARS_RESTRICTED = 64


def _new_salt() -> str:
    """A fresh coalescing salt of the active profile's size."""
    chars = (
        _SALT_CHARS_RESTRICTED if cryptoprofile.restricted() else _SALT_CHARS
    )
    return secrets.token_hex(chars // 2)


def _salt_fits(salt: Any) -> TypeGuard[str]:
    """Whether a stored ``salt`` serves the active profile.

    The default profile keeps any salt a store holds.  A restricted
    profile keys HMAC-SHA-384 with it and takes one of 256 bits or more,
    so a store that holds a shorter salt gets a fresh one.
    """
    if not isinstance(salt, str) or not salt:
        return False
    return (
        not cryptoprofile.restricted() or len(salt) >= _SALT_CHARS_RESTRICTED
    )


def collapse_id(payload: dict[str, Any], salt: str) -> str:
    """An opaque coalescing key for the relay: same alert, same id.

    A keyed hash of the alert's identity fields, so the relay can
    deduplicate the same (job, run) reported by several nodes without
    learning the job name or run id.  The id names one run wherever the
    alert has one: ``run_id`` (job runs, DAG events) and ``run_key``
    (DAG events) are identity fields, so each run of a job that fails in
    a loop arrives under a fresh id.  Flap suppression across runs keys
    on :func:`flap_id` instead.  ``salt`` is the per-installation
    secret kept beside the device registry (see ``ensure_salt`` on the
    stores): without it the identity fields are low-entropy (on a
    stateless install ``run_id`` is absent, leaving only kind + name),
    and a relay could recover job names from a precomputed wordlist.
    The salt is shared by every node using the registry, so cross-node
    coalescing still works; it is never sent to the relay.
    """
    ident = {
        key: payload[key]
        for key in (
            "kind",
            "name",
            "run_id",
            "event",
            "dag",
            "run_key",
            "taskkey",
            "sla_check",
        )
        if payload.get(key) not in (None, "")
    }
    return _keyed_id(ident, salt, b"")


def flap_id(
    payload: dict[str, Any], salt: str, node: str | None = None
) -> str | None:
    """An opaque flap key for the relay: same source, same id, every run.

    :func:`collapse_id` names one run, so a job that fails every minute
    reaches the relay under a fresh collapse id each time and never
    trips flap suppression.  This id names the source that keeps
    alerting instead: every per-run field is left out, so a job failing
    in a loop shares one key.  The relay keys flap suppression on it
    and keeps deduplication on the collapse id.  ``None`` means the
    alert has no flap identity, and the relay keys its flap state on
    the collapse id.

    ``node`` is the reporting node's cluster ``nodeName``.  Without one
    (a standalone daemon), the payload's ``host`` names the node.  The
    sealed payload keeps ``host`` for display either way.

    The identity fields, per alert family:

    - Job runs: ``kind``, ``name``, and the node.  ``run_id`` goes: the
      daemon mints one per launch whenever the job API is up, and a DAG
      task carries its DAG run's id.  A DAG task reports as
      ``<dag>.<task>``, the same name in every run.  ``kind`` keeps
      ``failure`` and ``success`` apart, so a job that pushes on every
      success spends its own flap budget and leaves the one its
      failure pages need untouched.  The node keeps the nodes of an
      ``EveryNode`` job apart, because each node runs its own instance
      and fails for its own reasons.  The node is the ``nodeName``
      rather than the hostname: nodes built from one image can share a
      hostname, and such a cluster gives each node a distinct
      ``nodeName``.  A ``Leader`` job that moves between nodes takes one
      budget per node, which the cluster size bounds.
    - SLA breaches: ``kind``, ``name``, ``sla_check``, and the node.  A
      breach describes a job that did not run, so it has no per-run
      field.  Each check of a job keeps a key of its own, and the node
      stays in for the same reason as for job runs.
    - ``approval_waiting``: no flap identity.  Each gate is a one-shot
      request for a decision, and the daemon notifies it only once, so a
      suppressed gate would wait unannounced.  The relay's rate bucket
      and digest still bound a flood of gates.
    - Other events: ``kind``, ``event``, ``name``, and ``dag``.
      ``run_key`` names one DAG run (the scheduled logical instant, or
      a random ``manual-`` key for a triggered run) and ``run_id`` is
      that run's id, so both go.  The node goes too: a DAG runs on
      whichever node leads, and the node events (``leader_change``,
      ``quorum_loss``) already name their node.  ``leader_change``
      covers both directions under one event name, and its ``role``
      and ``leader`` fields stay out of the key.

    The hash takes the same per-installation salt as
    :func:`collapse_id`, under its own domain, so the two ids differ
    even where the identities match (a quorum loss, a leadership
    change).
    """
    kind = payload.get("kind")
    if kind == "event" and payload.get("event") == "approval_waiting":
        return None
    ident = {
        key: payload[key]
        for key in ("kind", "name", "event", "dag", "sla_check")
        if payload.get(key) not in (None, "")
    }
    # The node name and the hostname share one slot, so a cluster node on
    # the default nodeName (its hostname) gets a standalone daemon's key.
    where = node or payload.get("host")
    if kind in ("failure", "success", "sla") and where not in (None, ""):
        ident["host"] = where
    return _keyed_id(ident, salt, b"flap\x00")


def key_fingerprint(
    public_key_b64: str | None, suite: str | None = None
) -> str | None:
    """A short, human-comparable fingerprint of a device public key.

    Pairing happens over whatever transport the operator exposed the
    web API on; nothing in the protocol proves the key the daemon
    stored is the key the phone generated.  This fingerprint is shown
    in the device listing and pairing response so the operator can
    compare it against the one the companion app displays, closing the
    key-substitution hole an on-path attacker (plaintext HTTP, hostile
    LAN) would otherwise have.

    The hash and the length belong to the key's ``suite``, so the daemon
    and the app agree on them whatever profile either runs under.  For
    ``mlkem1024`` it is SHA-384 over the raw decoded key bytes, first 24
    hex chars.  For the other suites it is SHA-256, first 12 hex chars.
    Both are grouped in fours for reading aloud.
    """
    if not public_key_b64:
        return None
    try:
        raw = base64.b64decode(public_key_b64, validate=True)
    except (binascii.Error, ValueError):
        return None
    if suite in PROFILE_SUITES:
        digest = hashlib.sha384(raw).hexdigest()[:24]
    else:
        digest = hashlib.sha256(raw).hexdigest()[:12]
    return "-".join(digest[i : i + 4] for i in range(0, len(digest), 4))


def public_device(device: dict[str, Any]) -> dict[str, Any]:
    """A device record as served by ``GET /push/devices``.

    The push token is redacted to its tail: it is not key material, but
    it is the one field that lets a third party address this device
    through the platform push service, so the listing never echoes it
    whole.  The public key is public by definition and returned intact
    (the app re-checks it against its own on screen), and its
    ``fingerprint`` is included for the human comparison step (see
    :func:`key_fingerprint`).

    ``sealableHere`` is the record's suite measured against THIS node's
    libraries.  The registry is shared across every node on one state
    store while the libraries are per node, so a record can name a suite
    the node reading it cannot seal, and every alert that node fires to
    that device fails.  The flag is what makes that visible instead of
    leaving the row looking healthy; ``Here`` because a false on one node
    says nothing about the others.
    """
    token = device.get("pushToken") or ""
    # A record naming no suite is X25519 (see DEFAULT_SUITE).
    suite = device.get("suite") or DEFAULT_SUITE
    return {
        "id": device.get("id"),
        "name": device.get("name"),
        "platform": device.get("platform"),
        "publicKey": device.get("publicKey"),
        "suite": suite,
        "sealableHere": suite in sealable_suites(),
        "fingerprint": key_fingerprint(device.get("publicKey"), suite),
        "pushToken": "…" + token[-6:] if token else "",
        "createdAt": device.get("createdAt"),
        "createdBy": device.get("createdBy"),
    }


async def _call_on_daemon_thread(fn: Callable[[], Any], name: str) -> Any:
    """Run blocking ``fn`` on a private daemon thread and await it.

    Deliberately not ``loop.run_in_executor(None, ...)``, mirroring
    :meth:`cronstable.state.FilesystemStateBackend._call` and for the
    same two reasons.  The default executor is shared with the rest of
    the daemon (the once-a-minute config reload runs there, untimed), and
    a registry op abandoned on timeout leaves its thread parked in
    whatever syscall wedged it: against a dead hard mount the shared pool
    loses a worker per attempt until the reload has no thread left to run
    on and the scheduler stops firing jobs.  Its threads are also
    non-daemonic and joined at interpreter exit, so one stuck op would
    hang shutdown until something sends SIGKILL.  A daemon thread per
    call keeps a hung store abandonable: the awaiter times out, the
    thread is reclaimed with the process.  Registry ops are rare (a
    pairing, a listing, one salt read per refresh window), so a thread
    per call costs nothing worth optimizing.
    """
    loop = asyncio.get_running_loop()
    future: asyncio.Future = loop.create_future()

    def _resolve(result: Any, exc: BaseException | None) -> None:
        if future.cancelled():
            return  # the awaiter timed out and moved on; nobody to tell
        if exc is not None:
            future.set_exception(exc)
        else:
            future.set_result(result)

    def _runner() -> None:
        result: Any = None
        exc: BaseException | None = None
        try:
            result = fn()
        except BaseException as ex:  # noqa: BLE001 - relayed to the awaiter
            exc = ex
        try:
            loop.call_soon_threadsafe(_resolve, result, exc)
        except RuntimeError:
            # the loop closed while we were blocked (late finish during
            # teardown): nothing is waiting, so drop the result.
            pass

    threading.Thread(target=_runner, daemon=True, name=name).start()
    return await future


#: One fence per devices-file PATH, shared by every store object pointed
#: at it.  ``Cron.start_stop_push`` builds a fresh :class:`FileDeviceStore`
#: on every push-config change, so a per-instance lock would leave a worker
#: abandoned by the old instance racing the new one's writers: a reload is
#: exactly when someone is most likely to be poking at a wedged install.
#: One entry per configured path, so the map cannot grow.
_FILE_LOCKS: dict[str, threading.Lock] = {}
_FILE_LOCKS_GUARD = threading.Lock()


def _file_lock_for(path: str) -> threading.Lock:
    """The process-wide fence for one devices-file path."""
    key = os.path.normcase(os.path.abspath(path))
    with _FILE_LOCKS_GUARD:
        lock = _FILE_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _FILE_LOCKS[key] = lock
        return lock


class FileDeviceStore:
    """Paired devices in one local JSON file (stateless installs).

    Writes are atomic (a uniquely named temp file + ``os.replace``) and
    serialized process-wide per file path, including against an operation
    that already timed out but whose worker is still inside the file; the
    file is created with owner-only permissions where the platform honors
    them.  A corrupt file refuses writes instead of clobbering what might
    still be recoverable pairings.
    """

    kind = "file"

    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = asyncio.Lock()
        # Held by the worker THREAD for the whole read-modify-write, which
        # the loop-side asyncio lock above cannot do: when an op times out
        # its thread is abandoned mid-sequence and the asyncio lock is
        # released, so without this the next op would interleave with a
        # worker still holding a stale device list, resurrecting a revoked
        # pairing or tearing the file.  Keyed by path, not owned by this
        # object, so the fence survives the rebuild a config reload does
        # (see :data:`_FILE_LOCKS`).
        self._file_lock = _file_lock_for(path)
        self._corrupt: str | None = None
        self._salt: str | None = None

    def describe(self) -> str:
        return "file:{}".format(self.path)

    async def _run(self, fn: Callable[[], Any], doing: str) -> Any:
        """One blocking file op, off-loop, fenced and bounded.

        The devices file may live on a network mount; the read/write
        itself runs off the event loop so a wedged mount can never freeze
        it, and the wait is capped at :data:`STORE_OP_TIMEOUT` like every
        other store op.  The op runs under :attr:`_file_lock` so an
        abandoned predecessor still finishes alone (see
        :meth:`__init__`), and on a private daemon thread rather than the
        shared executor (see :func:`_call_on_daemon_thread`).
        """

        def _guarded() -> Any:
            # A bound, not a wait forever: on a permanently wedged mount
            # the holder never returns, and a thread queued behind it must
            # be able to give up and die rather than park for good.
            if not self._file_lock.acquire(timeout=STORE_LOCK_WAIT):
                raise PushError(
                    "timed out waiting for an earlier push devices file "
                    "operation on {} to finish".format(self.path)
                )
            try:
                return fn()
            finally:
                self._file_lock.release()

        try:
            return await asyncio.wait_for(
                _call_on_daemon_thread(_guarded, "cronstable-push"),
                timeout=STORE_OP_TIMEOUT,
            )
        except TimeoutError:
            raise PushError(
                "timed out {} push devices file {}".format(doing, self.path)
            ) from None
        except PushError:
            raise
        except Exception as exc:  # noqa: BLE001 - normalized to PushError
            # Same normalization as StateDeviceStore._bounded: every
            # caller up to send_report and the pairing handlers expects
            # PushError and nothing else.
            raise PushError(
                "{} push devices file {} failed: {}: {}".format(
                    doing, self.path, type(exc).__name__, exc
                )
            ) from None

    def _read(self) -> list[dict[str, Any]]:
        try:
            with open(self.path, "rt", encoding="utf-8") as stream:
                doc = json.load(stream)
        except FileNotFoundError:
            # A missing file is a well-defined empty registry, not damage:
            # clear any stale corrupt flag, or an operator who removed a
            # bad file (exactly what the write-refusal message tells them
            # to do) would stay locked out of writes until a daemon
            # restart, since this store object lives as long as the push
            # config is unchanged.
            self._corrupt = None
            return []
        except (OSError, ValueError) as exc:
            self._corrupt = str(exc)
            raise PushError(
                "push devices file {} is unreadable: {}".format(self.path, exc)
            ) from None
        devices = doc.get("devices") if isinstance(doc, dict) else None
        if not isinstance(devices, list):
            self._corrupt = "not a {version, devices} object"
            raise PushError(
                "push devices file {} has an unexpected shape".format(
                    self.path
                )
            )
        self._corrupt = None
        salt = doc.get("collapseSalt")
        if isinstance(salt, str) and salt:
            self._salt = salt
        return [d for d in devices if isinstance(d, dict)]

    def _sweep_stale_temps(self) -> None:
        """Drop write-temps an earlier process died without renaming.

        The unique names that keep two writers out of one buffer also
        mean nothing ever reuses the one an abandoned write leaves: a
        SIGKILL, an OOM kill or a power loss mid-write, or a worker this
        module deliberately abandons on a wedged mount and then never
        joins at exit.  The old fixed ``.tmp`` name self-limited to one
        such file; unique names would accrete one per event forever,
        beside the operator's registry.  Best-effort and entirely
        advisory: a directory we cannot list is not a reason to fail a
        pairing, and the age bound keeps a live write out of range.
        """
        directory = os.path.dirname(self.path) or "."
        prefix = os.path.basename(self.path) + "."
        cutoff = time.time() - TMP_MAX_AGE
        with contextlib.suppress(OSError):
            for name in os.listdir(directory):
                if not (name.startswith(prefix) and name.endswith(".tmp")):
                    continue
                stale = os.path.join(directory, name)
                with contextlib.suppress(OSError):
                    if os.stat(stale).st_mtime < cutoff:
                        os.unlink(stale)

    def _write(self, devices: list[dict[str, Any]]) -> None:
        if self._corrupt is not None:
            # Never overwrite a file we could not parse: the operator
            # may still recover pairings from it by hand.
            raise PushError(
                "refusing to overwrite unreadable devices file {} "
                "({}); fix or remove it first".format(self.path, self._corrupt)
            )
        doc: dict[str, Any] = {"version": 1, "devices": devices}
        if self._salt:
            doc["collapseSalt"] = self._salt
        # A unique name plus O_EXCL, the way
        # cronstable.state.FilesystemStateBackend._atomic_write does it.  A
        # fixed ".tmp" opened O_TRUNC is a shared mutable file: two writers
        # (an abandoned op's thread and its successor, or a second daemon
        # pointed at the same path) would interleave into one buffer and
        # then rename each other's half-written bytes over the registry,
        # which _read refuses to parse and _write then refuses to repair.
        # O_EXCL turns a name collision into an error instead of a silent
        # join.
        tmp = "{}.{}-{}.tmp".format(
            self.path, os.getpid(), secrets.token_hex(4)
        )
        self._sweep_stale_temps()
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                with os.fdopen(fd, "wt", encoding="utf-8") as stream:
                    json.dump(doc, stream, indent=2, sort_keys=True)
                os.replace(tmp, self.path)
            except BaseException:
                # never leave the temp file behind, on a failed write OR a
                # failed rename (the old shape leaked one on the latter)
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise
        except OSError as exc:
            # Same bounded-PushError contract as _read: a missing or
            # read-only directory must become the 503 the pairing
            # handlers promise, not an aiohttp 500.
            raise PushError(
                "push devices file {} is not writable: {}".format(
                    self.path, exc
                )
            ) from None

    async def load(self) -> list[dict[str, Any]]:
        async with self._lock:
            devices: list[dict[str, Any]] = await self._run(
                self._read, "reading"
            )
            return devices

    async def upsert(self, device: dict[str, Any]) -> None:
        def _do() -> None:
            devices = self._read()
            devices = [d for d in devices if d.get("id") != device.get("id")]
            devices.append(device)
            self._write(devices)

        async with self._lock:
            await self._run(_do, "writing")

    async def remove(self, device_id: str) -> bool:
        def _do() -> bool:
            devices = self._read()
            kept = [d for d in devices if d.get("id") != device_id]
            if len(kept) == len(devices):
                return False
            self._write(kept)
            return True

        async with self._lock:
            removed: bool = await self._run(_do, "writing")
            return removed

    async def ensure_salt(self) -> str:
        """The per-installation collapse salt, created on first use.

        Persisted as ``collapseSalt`` beside the devices so every
        process using this file derives the same coalescing ids (see
        :func:`collapse_id`); preserved verbatim by every rewrite.  A
        restricted cryptographic profile replaces a salt shorter than
        256 bits once (see :func:`_salt_fits`).
        """

        def _do() -> str:
            devices = self._read()
            salt = self._salt
            if salt is None or not _salt_fits(salt):
                salt = self._salt = _new_salt()
                self._write(devices)
            return salt

        async with self._lock:
            salt: str = await self._run(_do, "initializing")
            return salt


class StateDeviceStore:
    """Paired devices as durable-state documents (one per device).

    One document per device in the :data:`PUSH_DOC_NAMESPACE` namespace,
    so register and revoke are per-key atomic operations (no read-
    modify-write races between nodes pairing at once) and every node
    sharing the store sees the same registry.  Documents are never
    swept by state GC, so a pairing lives until explicitly revoked.

    ``get_backend`` is a callable, not a backend reference: the state
    backend is torn down and rebuilt on config reloads, and the store
    must always talk to the current one (or fail loudly when there is
    none, e.g. mid-reload).
    """

    kind = "state"

    def __init__(self, get_backend: Callable[[], Any | None]) -> None:
        self._get_backend = get_backend

    def describe(self) -> str:
        return "state:{}/".format(PUSH_DOC_NAMESPACE)

    def _backend(self) -> Any:
        backend = self._get_backend()
        if backend is None:
            raise PushError(
                "the durable state store is not available; device "
                "pairing needs it (or configure push.devicesFile)"
            )
        return backend

    async def _bounded(self, operation: str, awaitable: Any) -> Any:
        """Await one store op under the bounded-PushError contract.

        The state backends surface trouble as their own exception types:
        raw OSError for I/O (an NFS ESTALE, a vanished mount), and
        private ones such as ``_DocumentUnreadable`` for a document they
        cannot trust (corrupt bytes, a torn write, an unknown schema).
        Every caller up to send_report, the pairing handlers and
        ``Cron.start_stop_push`` expects PushError and nothing else, so
        this is where a backend's exception vocabulary stops.

        Catching only OSError is too narrow: one unreadable
        ``pushmeta/collapse`` document makes ``ensure_salt`` raise a
        backend type that its callers do not expect, and it does so on
        every housekeeping pass (the push config never records as
        applied, so the same read is retried and raises again).  Note
        ``Exception``, not ``BaseException``: a cancelled housekeeping
        pass must still cancel.
        """
        try:
            return await asyncio.wait_for(awaitable, timeout=STORE_OP_TIMEOUT)
        except TimeoutError:
            raise PushError(
                "timed out {} in the state store".format(operation)
            ) from None
        except PushError:
            raise
        except Exception as exc:  # noqa: BLE001 - normalized to PushError
            # The type name is part of the message: a backend's internal
            # exception often stringifies to a bare token (an unreadable
            # document says only "unknown-schema-or-not-a-document"),
            # which is unactionable on its own in an operator's log.
            raise PushError(
                "{} in the state store failed: {}: {}".format(
                    operation, type(exc).__name__, exc
                )
            ) from None

    async def load(self) -> list[dict[str, Any]]:
        backend = self._backend()
        docs = await self._bounded(
            "listing paired devices",
            backend.list_documents(PUSH_DOC_NAMESPACE),
        )
        return [d for d in docs if isinstance(d, dict) and d.get("id")]

    async def upsert(self, device: dict[str, Any]) -> None:
        backend = self._backend()

        def _put(_current: dict[str, Any] | None) -> tuple[Any, None]:
            # Pure and idempotent: mutate_document may retry it on a
            # torn read, and it runs on the store's worker thread.
            return dict(device), None

        await self._bounded(
            "writing the device pairing",
            backend.mutate_document(PUSH_DOC_NAMESPACE, device["id"], _put),
        )

    async def remove(self, device_id: str) -> bool:
        backend = self._backend()
        return bool(
            await self._bounded(
                "revoking the device",
                backend.delete_document(PUSH_DOC_NAMESPACE, device_id),
            )
        )

    async def ensure_salt(self) -> str:
        """The per-installation collapse salt, created on first use.

        One reserved document in :data:`PUSH_META_NAMESPACE`;
        ``mutate_document``'s fleet-wide lock makes create-if-absent
        atomic, so every node sharing the store converges on the same
        salt (the property cross-node coalescing depends on).  A
        restricted cryptographic profile replaces a salt shorter than
        256 bits under the same lock (see :func:`_salt_fits`).
        """
        # Lazy import, matching config's treatment of this module: only
        # state-backed installs pay for cronstable.state here.
        from cronstable.state import DOC_KEEP

        backend = self._backend()
        candidate = _new_salt()

        def _ensure(current: dict[str, Any] | None) -> tuple[Any, str]:
            existing = (current or {}).get("salt")
            if _salt_fits(existing):
                return DOC_KEEP, existing
            return {"salt": candidate}, candidate

        mutated: tuple[Any, str] = await self._bounded(
            "reading the collapse salt",
            backend.mutate_document(PUSH_META_NAMESPACE, "collapse", _ensure),
        )
        return mutated[1]


class PushService:
    """The daemon-global push engine: registry mirror + relay client.

    Interactive paths (the ``/push/devices`` handlers) await the store
    directly so a pairing either durably happened or the caller gets an
    error.  The reporting path reads only the in-memory mirror,
    refreshed at most every :data:`REGISTRY_REFRESH_SECONDS`, so a slow
    or absent store can delay a *new* pairing taking effect but can
    never stall a report fan-out.
    """

    def __init__(
        self,
        *,
        relay_url: str,
        relay_timeout: float,
        store: Any,
        host: str,
        node: Callable[[], str | None] | None = None,
    ) -> None:
        self.relay_url = relay_url
        self.relay_timeout = relay_timeout
        self.store = store
        self.host = host
        # The cluster nodeName for flap ids (see flap_id), or None on a
        # standalone daemon.  A callable, read per alert: a config reload
        # rebuilds the cluster manager and keeps an unchanged service.
        self._node = node
        self._devices: dict[str, dict[str, Any]] = {}
        self._mirror_fresh_until = 0.0
        # Why the last read failed, or None while the mirror is trusted.
        # The freshness deadline alone cannot say that: inside the retry
        # window it reads exactly like a successful load (see refresh).
        self._registry_error: str | None = None
        self._refresh_lock = asyncio.Lock()
        # The persistent coalescing salt (see collapse_id), fetched with
        # the first successful refresh. Until the store yields one, the
        # process-local fallback keeps ids unpredictable to the relay at
        # the cost of cross-node/restart coalescing -- the safe side of
        # that trade.
        self._collapse_salt: str | None = None
        self._local_salt = _new_salt()
        # Set once the relay has answered 400 to a ciphertext over
        # CIPHERTEXT_B64_FLOOR, so the "relay is behind" warning is one
        # line per process rather than one per large alert.
        self._floor_cap_logged = False
        # Device ids last reported as unsealable by this node, so a
        # standing mismatch costs one warning per change of the set
        # rather than one per refresh.
        self._warned_unsealable: set[str] = set()

    async def start(self) -> None:
        """Warm the device mirror; never fatal (the store may be down)."""
        # The cold HPKE probes (an ML-KEM keygen plus a seal each) run off
        # the loop here, once, so the capability line, the mirror's
        # stranded-set check and the first GET /whoami all read the cache.
        await sealable_suites_async()
        self._log_sealing_capability()
        try:
            await self.refresh(force=True)
        except PushError as exc:
            logger.warning(
                "push: could not load the device registry yet (%s); "
                "will keep retrying on demand",
                exc,
            )
        else:
            logger.info(
                "push: %d paired device(s) loaded from %s",
                len(self._devices),
                self.store.describe(),
            )

    @staticmethod
    def _log_sealing_capability() -> None:
        """Report the suites this daemon can seal, once, at start-up.

        Under the ``default`` profile PyNaCl is a start-refusing gate, so
        its absence is impossible by the time this runs.  cryptography
        cannot be one: the ``push`` extra carries it only where a wheel
        exists, so a platform without one installs PyNaCl alone, and the
        daemon then seals ``x25519`` and refuses ``xwing`` and
        ``mlkem1024`` pairings.  That costs no page, so it is not a
        ConfigError, but an operator expecting post-quantum sealing and
        not getting it must hear it from the daemon rather than from a
        pairing 400 weeks later.

        Under a restricted profile the gate is ``mlkem1024``, the one
        suite the profile permits, and the line names the profile.
        """
        suites = sealable_suites()
        profile = cryptoprofile.active()
        if cryptoprofile.restricted(profile):
            logger.info(
                "push: sealing suites: %s (the %s cryptographic profile "
                "permits no other)",
                ", ".join(suites) or "none",
                profile,
            )
            return
        logger.info("push: sealing suites: %s", ", ".join(suites))
        off = [n for n in (SUITE_XWING, SUITE_MLKEM1024) if n not in suites]
        if off:
            if HAVE_XWING:
                reason = (
                    "cryptography is installed but cannot seal it, for "
                    "the reason logged above"
                )
            elif importlib.util.find_spec("cryptography") is not None:
                # Present but without the HPKE module: an older
                # cryptography, which the log must not call absent.
                reason = (
                    "the installed cryptography is too old to seal it "
                    "(post-quantum sealing needs cryptography 50.0.2 or "
                    'newer: pip install "cryptography>=50.0.2,<51")'
                )
            else:
                reason = (
                    "this install has no cryptography; the push extra "
                    "carries it wherever a wheel exists, and pip install "
                    '"cryptography>=50.0.2,<51" attempts a source build '
                    "elsewhere"
                )
            logger.info(
                "push: post-quantum %s sealing is off (%s); x25519 "
                "alerts are unaffected",
                " and ".join(off),
                reason,
            )

    async def refresh(self, force: bool = False) -> None:
        """Re-read the registry unless the mirror is still fresh.

        A failed read starts a short :data:`REGISTRY_RETRY_SECONDS`
        window during which the non-forced (reporting) path keeps the
        mirror it has instead of trying again.  Without that window the
        cost of a wedged store was paid per alert and serially: each
        caller waited out the one ahead of it on ``_refresh_lock``, then
        found the mirror still stale (only success moved the deadline)
        and started its own :data:`STORE_OP_TIMEOUT`, so a burst of
        alerts multiplied the outage instead of absorbing it.  The
        deadline now moves on failure too, so the burst costs one
        timeout between them, which is what this class's docstring
        promises the reporting path.

        ``force`` is the interactive contract (listing, pairing,
        revoking): an operator asking about pairings must see the store
        and may wait for it, so it ignores both windows.
        """
        now = asyncio.get_running_loop().time()
        if not force and now < self._mirror_fresh_until:
            return
        async with self._refresh_lock:
            now = asyncio.get_running_loop().time()
            if not force and now < self._mirror_fresh_until:
                return
            try:
                devices = await self.store.load()
            except PushError as exc:
                # Remember the reason as well as the deadline.  Inside the
                # window the reporting path skips the store entirely, so
                # an alert that then found the mirror empty would report
                # "no device is paired" and send someone to the pairing
                # endpoint while the real fault is the registry store.
                self._registry_error = str(exc)
                # max(), never a plain assignment: this also runs for a
                # FAILED forced refresh, and a still-valid positive window
                # must not be cut short by one.  An operator opening the
                # pairing page against a wedged store would otherwise
                # shorten a good 60-second mirror to 5 and push the next
                # alert back onto a store already known to be down.
                self._mirror_fresh_until = max(
                    self._mirror_fresh_until,
                    asyncio.get_running_loop().time() + REGISTRY_RETRY_SECONDS,
                )
                raise
            self._registry_error = None
            self._devices = {d["id"]: d for d in devices if d.get("id")}
            self._warn_about_unsealable_records()
            self._mirror_fresh_until = (
                asyncio.get_running_loop().time() + REGISTRY_REFRESH_SECONDS
            )
            if self._collapse_salt is None:
                try:
                    self._collapse_salt = await self.store.ensure_salt()
                except PushError as exc:
                    logger.warning(
                        "push: no persistent collapse salt yet (%s); "
                        "using a process-local one (alerts still send; "
                        "cross-node coalescing resumes when the "
                        "registry store recovers)",
                        exc,
                    )

    def _warn_about_unsealable_records(self) -> None:
        """Name the mirrored devices this node cannot seal to.

        The fail-closed gate in :func:`validate_public_key` refuses a
        pairing under a suite the daemon cannot seal, which makes an
        unsealable record impossible *on the node the phone paired
        against*.  It cannot make one impossible anywhere else: the
        registry is one shared document set (see :class:`StateDeviceStore`)
        while the libraries are per node, so a device that paired against
        a node that seals ``xwing`` is stranded on a node that cannot, and
        every alert that node fires to that device dies in
        :func:`seal_to_device`.  Nothing else surfaces it: the listing
        marks the row ``sealableHere`` false, but only for a reader who
        goes looking.

        A restricted cryptographic profile strands a device the same way:
        one paired under a suite the profile excludes gets no alert until
        it pairs again, and the warning says so.

        Warns on the set, not per alert, and only when the set changes,
        so a permanent mismatch costs one line per change rather than one
        per report.
        """
        sealable = set(sealable_suites())
        stranded = {
            device_id: record
            for device_id, record in self._devices.items()
            if (record.get("suite") or DEFAULT_SUITE) not in sealable
        }
        if set(stranded) == self._warned_unsealable:
            return
        self._warned_unsealable = set(stranded)
        if not stranded:
            logger.info(
                "push: every paired device uses a suite this node can seal"
            )
            return
        names = ", ".join(
            sorted(
                "{} ({}, {})".format(
                    record.get("name") or "unnamed",
                    device_id,
                    record.get("suite") or DEFAULT_SUITE,
                )
                for device_id, record in stranded.items()
            )
        )
        excluded = [
            device_id
            for device_id, record in stranded.items()
            if (record.get("suite") or DEFAULT_SUITE) not in permitted_suites()
        ]
        if excluded:
            logger.warning(
                "push: %d paired device(s) cannot receive alerts from this "
                "node: %s. The %s cryptographic profile permits suite %s "
                "only; pair those devices again under it.",
                len(stranded),
                names,
                cryptoprofile.active(),
                ", ".join(sorted(PROFILE_SUITES)),
            )
            return
        logger.warning(
            "push: %d paired device(s) use a suite this node cannot seal, "
            "so alerts raised HERE will not reach them: %s. Install the "
            "matching library on this node (post-quantum sealing needs "
            "cryptography 50.0.2 or newer: "
            'pip install "cryptography>=50.0.2,<51"), '
            "or re-pair those devices under a suite every node shares. "
            "Nodes sharing a device registry must carry the same sealing "
            "libraries.",
            len(stranded),
            names,
        )

    def devices_payload(self) -> list[dict[str, Any]]:
        devices = sorted(
            self._devices.values(), key=lambda d: d.get("createdAt") or ""
        )
        return [public_device(d) for d in devices]

    def get_device(self, device_id: str) -> dict[str, Any] | None:
        return self._devices.get(device_id)

    async def pair(
        self, fields: dict[str, str], created_by: str | None
    ) -> tuple[dict[str, Any], bool]:
        """Register (or re-register) a device; returns (record, created).

        Re-pairing is keyed on the public key: the same device pairing
        again (APNs tokens rotate; people rename phones) updates its
        record in place instead of accumulating duplicates, keeping its
        id and createdAt so revocation references stay stable.
        """
        await self.refresh(force=True)
        existing = next(
            (
                d
                for d in self._devices.values()
                if d.get("publicKey") == fields["publicKey"]
            ),
            None,
        )
        if existing is not None:
            record = dict(existing)
            record.update(fields)
            created = False
        else:
            record = dict(fields)
            record["id"] = secrets.token_hex(8)
            record["createdAt"] = _utcnow_iso()
            record["createdBy"] = created_by
            created = True
        await self.store.upsert(record)
        self._devices[record["id"]] = record
        # A re-pair can move a record onto a sealable suite, so the
        # stranded-set warning updates here as well as on mirror loads.
        self._warn_about_unsealable_records()
        return record, created

    async def revoke(self, device_id: str) -> bool:
        await self.refresh(force=True)
        removed = await self.store.remove(device_id)
        self._devices.pop(device_id, None)
        # Revoking the last stranded record closes the mismatch at the
        # revoke, not at the next mirror load.
        self._warn_about_unsealable_records()
        return bool(removed)

    async def send_report(
        self, ctx: Any, success: bool, push_config: dict[str, Any]
    ) -> None:
        """Fan one alert out to every paired device (the reporter path).

        Failures are logged per device and never raised: this runs
        inside the reporter gather, and a relay outage must not look
        like a reporting crash.
        """
        try:
            await self.refresh()
        except PushError as exc:
            logger.warning(
                "push: device registry unavailable (%s); sending to the "
                "%d last-known device(s)",
                exc,
                len(self._devices),
            )
        if not self._devices:
            name = getattr(getattr(ctx, "config", None), "name", "?")
            if self._registry_error is not None:
                # Not the same diagnosis at all: there may well be
                # pairings, we just cannot read them.
                logger.warning(
                    "push: the device registry is unavailable (%s) and no "
                    "pairing is known here yet; dropping alert for %s",
                    self._registry_error,
                    name,
                )
            else:
                logger.warning(
                    "push: report is enabled but no device is paired; "
                    "dropping alert for %s (pair one at POST /push/devices)",
                    name,
                )
            return
        payload = build_payload(
            ctx, success, bool(push_config.get("includeLogTail", True))
        )
        results = await self._send_payload(
            payload,
            priority=push_config.get("priority", "time-sensitive"),
        )
        for result in results:
            if result.get("error"):
                logger.error(
                    "push: delivery to device %s failed: %s",
                    result["device"],
                    result["error"],
                )

    async def send_test(self, device: dict[str, Any]) -> dict[str, Any]:
        """Send a test alert to one device; returns the relay outcome."""
        payload = {
            "v": PUSH_PROTOCOL_VERSION,
            "kind": "test",
            "name": "test",
            "success": True,
            "host": self.host,
            "message": "test alert from cronstable",
            "ts": _utcnow_iso(),
        }
        # A random collapse id per test: every daemon's test alerts would
        # otherwise share one id (constant kind/name) and a coalescing
        # relay would swallow all but the first -- the worst outcome for
        # the one alert whose entire job is "prove delivery works".
        results = await self._send_payload(
            payload,
            priority="time-sensitive",
            only=device,
            collapse=secrets.token_hex(16),
        )
        return results[0]

    async def _send_payload(
        self,
        payload: dict[str, Any],
        *,
        priority: str,
        only: dict[str, Any] | None = None,
        collapse: str | None = None,
    ) -> list[dict[str, Any]]:
        # Before any fitting, not after.  fit_payload's last resort drops
        # `run_id`, which collapse_id hashes as an identity field, so
        # deriving the id from the trimmed payload made a long alert
        # coalesce under a different id than the same alert reported by a
        # node whose copy happened to fit.  Per-device fitting would have
        # widened that into one id per suite; taking the id from the
        # untrimmed payload removes the coupling entirely.  The flap id
        # comes from the same untrimmed payload, so fitting touches
        # neither id.
        salt = self._collapse_salt or self._local_salt
        coalesce = collapse or collapse_id(payload, salt)
        # A caller that picks its own collapse id is sending a one-off
        # (the test alert), and a one-off has no flap identity.  Keyed on
        # the test alert's constant kind and name, a flap key would let
        # the relay start suppressing a run of test sends, the one alert
        # that has to arrive every time.
        node = self._node() if self._node is not None else None
        flap = None if collapse else flap_id(payload, salt, node)
        is_event = payload.get("kind") == "event"
        targets = [only] if only else list(self._devices.values())

        # Past the module-scope guard (see the TYPE_CHECKING block at the top):
        # this is the first of the two places that actually talk to the relay,
        # and reaching it means an alert is already being sent.
        import aiohttp

        timeout = aiohttp.ClientTimeout(total=self.relay_timeout)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            # All devices at once, not one after another.  The POSTs are
            # independent, and serially a relay that black-holes packets
            # charged the caller one relay_timeout PER PAIRED DEVICE
            # inside report_failure: on a family of phones that is minutes
            # spent before the run's retry is even armed, and minutes
            # added to the shutdown drain, which is unbounded precisely
            # because every reporter was assumed to be time-bounded.
            # Fanned out, a dead relay costs one timeout no matter how
            # many devices are paired.
            outcomes = await asyncio.gather(
                *(
                    self._send_to_device(
                        session,
                        device,
                        payload,
                        coalesce,
                        priority,
                        is_event,
                        flap=flap,
                    )
                    for device in targets
                ),
                return_exceptions=True,
            )
        results = []
        for device, outcome in zip(targets, outcomes, strict=True):
            if isinstance(outcome, BaseException):
                if isinstance(outcome, asyncio.CancelledError):
                    # One leg came back cancelled.  return_exceptions
                    # files that like any other result, and recording it
                    # as a delivery error would swallow a cancellation
                    # the caller still has to see.  (Cancelling the
                    # fan-out itself propagates straight out of the
                    # gather, so this is the odd single-leg case.)
                    raise outcome
                # Anything else is one device's problem and must not cost
                # the others their alert; sequentially this aborted the
                # whole remaining fan-out, concurrently it would cancel
                # the siblings still in flight.
                results.append(
                    {
                        "device": device.get("id"),
                        "status": None,
                        # Redacted like the ClientError arm in
                        # _send_to_device: this catch-all sees whatever
                        # that method's two except clauses did not, and
                        # an aiohttp/ssl error that quotes the relay URL
                        # can land here just as easily.
                        "error": _redact_userinfo_in(
                            "unexpected {}: {}".format(
                                type(outcome).__name__, outcome
                            ),
                            self.relay_url,
                        ),
                    }
                )
            else:
                results.append(outcome)
        return results

    @staticmethod
    def _fit_for(
        payload: dict[str, Any], suite: str, cap: int = CIPHERTEXT_B64_MAX
    ) -> bytes:
        """This device's copy of the alert, trimmed to its suite budget.

        A private copy per device, because :func:`fit_payload` trims in
        place and the suites present in one fan-out can have different
        budgets: sharing the dict would let the narrowest device's
        trimming decide what every other device sees.  ``log_tail`` is
        copied out explicitly -- a shallow ``dict()`` would hand every
        device the same list object, which is exactly what the trimmer
        mutates.
        """
        private = dict(payload)
        tail = private.get("log_tail")
        if isinstance(tail, list):
            private["log_tail"] = list(tail)
        return fit_payload(private, max_plaintext_bytes(suite, cap))

    async def _send_to_device(
        self,
        session: "aiohttp.ClientSession",
        device: dict[str, Any],
        payload: dict[str, Any],
        coalesce: str,
        priority: str,
        is_event: bool,
        *,
        flap: str | None = None,
    ) -> dict[str, Any]:
        """Seal and POST one alert; the outcome, never an exception."""
        outcome: dict[str, Any] = {
            "device": device.get("id"),
            "status": None,
            "error": None,
        }
        suite = device.get("suite") or DEFAULT_SUITE
        try:
            plaintext = self._fit_for(payload, suite)
            ciphertext = seal_to_device(device["publicKey"], plaintext, suite)
        except (PushError, KeyError) as exc:
            outcome["error"] = "sealing failed: {}".format(exc)
            return outcome
        body = {
            "v": PUSH_PROTOCOL_VERSION,
            "device": device.get("pushToken"),
            "ciphertext": ciphertext,
            "collapseId": coalesce,
            "priority": priority,
            "event": is_event,
            # So the relay can bound-check the ciphertext against the
            # right suite and the app knows which key to open it with,
            # without either having to infer the algorithm from a length.
            "suite": suite,
        }
        if flap is not None:
            # The relay's flap-suppression key: the alert's source across
            # runs, where collapseId names one run.  A relay that predates
            # the field ignores it and keys flap state on collapseId.
            body["flapId"] = flap
        await self._post_envelope(session, body, outcome)
        if not _relay_caps_below_ours(outcome, len(ciphertext)):
            return outcome
        # The relay enforces a smaller cap than this daemon fits to: one
        # that has yet to be updated, in front of a daemon that has been.
        # One more post, fitted to the floor every conforming relay
        # accepts.  The alert loses log lines; the phone is still paged.
        if not self._floor_cap_logged:
            self._floor_cap_logged = True
            logger.warning(
                "push: the relay caps ciphertexts at %d characters; "
                "re-fitting alerts to that (update the relay to lift it)",
                CIPHERTEXT_B64_FLOOR,
            )
        try:
            plaintext = self._fit_for(payload, suite, CIPHERTEXT_B64_FLOOR)
            body["ciphertext"] = seal_to_device(
                device["publicKey"], plaintext, suite
            )
        except PushError as exc:
            outcome["error"] = "{}; re-fitting to {} failed: {}".format(
                outcome["error"], CIPHERTEXT_B64_FLOOR, exc
            )
            return outcome
        await self._post_envelope(session, body, outcome)
        return outcome

    async def _post_envelope(
        self,
        session: "aiohttp.ClientSession",
        body: dict[str, Any],
        outcome: dict[str, Any],
    ) -> None:
        """POST one envelope, recording status and error on ``outcome``."""
        # Re-imported per call rather than shared from the caller: past the
        # first send this is a sys.modules hit, which is nothing next to the
        # HTTPS POST below, and it keeps the except clause's ClientError
        # resolvable without a module-scope aiohttp.
        import aiohttp

        outcome["error"] = None
        # Under a restricted cryptographic profile the POST negotiates the
        # profile's TLS parameters, and a relay without them fails the
        # handshake. A redirect stays unfollowed there (see
        # tlsutil.follows_redirects). The default profile passes nothing,
        # which leaves aiohttp on its own context.
        tls_context = tlsutil.default_client_ssl_context()
        follow = tlsutil.follows_redirects()
        tls: dict[str, Any] = (
            {} if tls_context is None else {"ssl": tls_context}
        )
        if not follow:
            tls["allow_redirects"] = False
        try:
            async with session.post(self.relay_url, json=body, **tls) as resp:
                outcome["status"] = resp.status
                if not follow and 300 <= resp.status < 400:
                    outcome["error"] = (
                        "relay HTTP {}: a redirect, which a restricted "
                        "cryptographic profile leaves unfollowed".format(
                            resp.status
                        )
                    )
                elif resp.status >= 400:
                    # Body text only; the URL stays out of logs (webhook
                    # reporter convention).
                    outcome["error"] = "relay HTTP {}: {}".format(
                        resp.status, (await resp.text())[:512]
                    )
        except (TimeoutError, aiohttp.ClientError) as exc:
            outcome["error"] = _redact_userinfo_in(
                "relay unreachable: {}".format(exc), self.relay_url
            )


def _relay_caps_below_ours(
    outcome: dict[str, Any], ciphertext_chars: int
) -> bool:
    """Whether a relay's 400 says the ciphertext is over ITS cap.

    Only a ciphertext over :data:`CIPHERTEXT_B64_FLOOR` qualifies: one
    already under the floor that a relay still refuses is that relay's
    bug, and a second post fitted to the floor would change nothing.
    """
    return (
        outcome.get("status") == 400
        and ciphertext_chars > CIPHERTEXT_B64_FLOOR
        and "ciphertext" in (outcome.get("error") or "")
    )


_service: PushService | None = None


def get_service() -> PushService | None:
    """The running daemon's push service, or None when unconfigured."""
    return _service


def set_service(service: PushService | None) -> None:
    global _service
    _service = service

"""The cryptographic profile: the setting, the certificate reader, and TLS.

Three tiers:

* the standard-library tier covers :mod:`cronstable.cryptoprofile`, the DER
  reader in :mod:`cronstable.tlsutil` against hand-built certificates, and
  the check of a completed handshake against a stand-in connection. It runs
  on every interpreter and where ``cryptography`` has no wheel;
* the certificate tier mints real certificates and checks which ones each
  profile loads;
* the handshake tier completes real TLS handshakes, which needs a runtime
  that can negotiate ML-KEM-1024 and ML-DSA-87 (Python 3.15 or later with
  OpenSSL 3.5 or later) and skips elsewhere.
"""

import random
import ssl
import subprocess
import sys

import pytest

from cronstable import cryptoprofile, tlsutil
from tests._tls_profiles import (
    PROFILE_RUNTIME,
    activate_profile,
    handshake,
    negotiated,
    requires_profile_runtime,
    write_profile_tls,
)

CNSA2 = tlsutil._TLS_PROFILES[cryptoprofile.CNSA2]
TRANSITION = tlsutil._TLS_PROFILES[cryptoprofile.CNSA2_TRANSITION]


# --- the profile setting ---------------------------------------------------


def test_parse_ignores_case_and_surrounding_space():
    assert cryptoprofile.parse(" CNSA2-Transition\n", "x") == (
        "cnsa2-transition"
    )


def test_parse_refuses_an_unknown_name_and_names_its_source():
    with pytest.raises(cryptoprofile.ProfileError) as caught:
        cryptoprofile.parse("cnsa3", "the flag")
    assert str(caught.value) == (
        "the flag names the unknown cryptographic profile 'cnsa3'; choose "
        "one of default, cnsa2, cnsa2-transition"
    )


@pytest.mark.parametrize("value", [None, "", "   "])
def test_an_unset_or_blank_environment_is_the_default_profile(
    monkeypatch, value
):
    activate_profile(monkeypatch, None)
    if value is None:
        monkeypatch.delenv(cryptoprofile.ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(cryptoprofile.ENV_VAR, value)
    assert cryptoprofile.active() == "default"
    assert not cryptoprofile.restricted()


def test_the_environment_names_the_profile(monkeypatch):
    activate_profile(monkeypatch, None)
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa2")
    assert cryptoprofile.active() == "cnsa2"
    assert cryptoprofile.restricted()


def test_a_misspelled_environment_profile_raises_instead_of_defaulting(
    monkeypatch,
):
    activate_profile(monkeypatch, None)
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa-2")
    with pytest.raises(cryptoprofile.ProfileError) as caught:
        cryptoprofile.active()
    assert "the CRONSTABLE_CRYPTO_PROFILE environment variable" in str(
        caught.value
    )


def test_an_activated_profile_outranks_the_environment(monkeypatch):
    activate_profile(monkeypatch, None)
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa2")
    cryptoprofile.activate("default")
    assert cryptoprofile.active() == "default"
    cryptoprofile.activate(None)
    assert cryptoprofile.active() == "cnsa2"


def test_activate_refuses_an_unknown_name(monkeypatch):
    activate_profile(monkeypatch, None)
    with pytest.raises(cryptoprofile.ProfileError):
        cryptoprofile.activate("strict")


def test_restricted_answers_for_a_named_profile():
    assert not cryptoprofile.restricted("default")
    assert cryptoprofile.restricted("cnsa2")
    assert cryptoprofile.restricted("cnsa2-transition")


def test_importing_cryptoprofile_loads_the_standard_library_only():
    code = (
        "import sys; before = set(sys.modules); "
        "import cronstable.cryptoprofile; "
        "print(sorted(m for m in set(sys.modules) - before "
        "if m.split('.')[0] not in sys.stdlib_module_names))"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == str(
        ["cronstable", "cronstable.cryptoprofile"]
    )


# --- hand-built certificates ------------------------------------------------
#
# Enough DER to build the skeleton of a certificate: the fields that name
# algorithms, with empty names and validity. The reader verifies nothing, so
# a skeleton reads the same as a signed certificate.

OID_EC_KEY = "1.2.840.10045.2.1"
OID_P256 = "1.2.840.10045.3.1.7"
OID_P384 = "1.3.132.0.34"
OID_RSA_KEY = "1.2.840.113549.1.1.1"
OID_RSA_PSS = "1.2.840.113549.1.1.10"
OID_RSA_SHA256 = "1.2.840.113549.1.1.11"
OID_RSA_SHA384 = "1.2.840.113549.1.1.12"
OID_ECDSA_SHA256 = "1.2.840.10045.4.3.2"
OID_ECDSA_SHA384 = "1.2.840.10045.4.3.3"
OID_SHA384 = "2.16.840.1.101.3.4.2.2"
OID_MLDSA87 = "2.16.840.1.101.3.4.3.19"
OID_ED25519 = "1.3.101.112"
NULL = b"\x05\x00"


def _tlv(tag, *parts):
    body = b"".join(parts)
    if len(body) < 0x80:
        head = bytes([len(body)])
    else:
        size = (len(body).bit_length() + 7) // 8
        head = bytes([0x80 | size]) + len(body).to_bytes(size, "big")
    return bytes([tag]) + head + body


def _base128(value):
    out = [value & 0x7F]
    value >>= 7
    while value:
        out.append(0x80 | (value & 0x7F))
        value >>= 7
    return bytes(reversed(out))


def _oid(dotted):
    arcs = [int(arc) for arc in dotted.split(".")]
    return _tlv(
        0x06,
        _base128(arcs[0] * 40 + arcs[1]),
        *(_base128(arc) for arc in arcs[2:]),
    )


def _alg(oid, params=b""):
    return _tlv(0x30, _oid(oid), params)


def _rsa_key(bits):
    modulus = b"\x00\x80" + bytes(bits // 8 - 1)
    return b"\x00" + _tlv(
        0x30, _tlv(0x02, modulus), _tlv(0x02, b"\x01\x00\x01")
    )


def _cert(key_alg, sig_alg, key_bits=b"\x00\x04", *, version=True):
    tbs = _tlv(
        0x30,
        _tlv(0xA0, _tlv(0x02, b"\x02")) if version else b"",
        _tlv(0x02, b"\x01"),  # serialNumber
        sig_alg,
        _tlv(0x30),  # issuer
        _tlv(0x30),  # validity
        _tlv(0x30),  # subject
        _tlv(0x30, key_alg, _tlv(0x03, key_bits)),
    )
    return _tlv(0x30, tbs, sig_alg, _tlv(0x03, b"\x00"))


P384_CERT = _cert(_alg(OID_EC_KEY, _oid(OID_P384)), _alg(OID_ECDSA_SHA384))
P256_CERT = _cert(_alg(OID_EC_KEY, _oid(OID_P256)), _alg(OID_ECDSA_SHA256))
MLDSA87_CERT = _cert(_alg(OID_MLDSA87), _alg(OID_MLDSA87))
RSA3072_CERT = _cert(
    _alg(OID_RSA_KEY, NULL), _alg(OID_RSA_SHA384, NULL), _rsa_key(3072)
)


def test_reads_an_ml_dsa_87_certificate():
    assert tlsutil.inspect_certificate(MLDSA87_CERT) == (
        "ML-DSA-87",
        "ML-DSA-87",
        0,
        "ML-DSA-87",
    )


def test_reads_an_ecdsa_certificate_and_its_curve():
    assert tlsutil.inspect_certificate(P384_CERT) == (
        "ECDSA P-384",
        "ECDSA P-384",
        0,
        "ECDSA with SHA-384",
    )
    assert tlsutil.inspect_certificate(P256_CERT).key == "ECDSA P-256"


@pytest.mark.parametrize("bits", [2048, 3072, 4096])
def test_reads_an_rsa_certificate_and_its_modulus_size(bits):
    info = tlsutil.inspect_certificate(
        _cert(
            _alg(OID_RSA_KEY, NULL), _alg(OID_RSA_SHA256, NULL), _rsa_key(bits)
        )
    )
    assert info == (
        "RSA-{}".format(bits),
        "RSA",
        bits,
        "RSA with SHA-256",
    )


def test_reads_the_hash_of_an_rsa_pss_signature():
    params = _tlv(0x30, _tlv(0xA0, _alg(OID_SHA384)))
    info = tlsutil.inspect_certificate(
        _cert(
            _alg(OID_RSA_KEY, NULL),
            _alg(OID_RSA_PSS, params),
            _rsa_key(3072),
        )
    )
    assert info.signature == "RSA-PSS with SHA-384"


def test_an_rsa_pss_signature_without_parameters_reads_as_sha_1():
    # RFC 4055: absent parameters mean the defaults, and the default hash
    # is SHA-1, which no profile permits.
    for params in (b"", _tlv(0x30)):
        info = tlsutil.inspect_certificate(
            _cert(
                _alg(OID_RSA_KEY, NULL),
                _alg(OID_RSA_PSS, params),
                _rsa_key(3072),
            )
        )
        assert info.signature == "RSA-PSS with SHA-1"


def test_reads_a_version_1_certificate():
    # A v1 certificate has no version field ahead of the serial number.
    cert = _cert(
        _alg(OID_EC_KEY, _oid(OID_P384)),
        _alg(OID_ECDSA_SHA384),
        version=False,
    )
    assert tlsutil.inspect_certificate(cert).key == "ECDSA P-384"


def test_an_unknown_algorithm_reads_as_its_oid():
    info = tlsutil.inspect_certificate(
        _cert(_alg("1.2.3.4"), _alg("1.2.3.5.999999"))
    )
    assert info.key == "key algorithm 1.2.3.4"
    assert info.signature == "signature algorithm 1.2.3.5.999999"


@pytest.mark.parametrize(
    "junk",
    [
        b"",
        b"\x30",
        b"not a certificate",
        _tlv(0x30),
        _tlv(0x04, b"octets"),
        _tlv(0x30, _tlv(0x30), _alg(OID_MLDSA87)),
    ],
)
def test_bytes_that_are_not_a_certificate_raise_value_error(junk):
    with pytest.raises(ValueError, match="not a DER X.509 certificate"):
        tlsutil.inspect_certificate(junk)


def test_damaged_certificates_raise_value_error_and_nothing_else():
    # A peer chooses these bytes, so the reader has one failure: ValueError.
    rng = random.Random(20261206)
    for cert in (P384_CERT, MLDSA87_CERT, RSA3072_CERT):
        damaged = [cert[:cut] for cut in range(len(cert))]
        for _ in range(2000):
            flipped = bytearray(cert)
            for _ in range(rng.randint(1, 3)):
                flipped[rng.randrange(len(flipped))] = rng.randrange(256)
            damaged.append(bytes(flipped))
        for der in damaged:
            try:
                info = tlsutil.inspect_certificate(der)
            except ValueError:
                continue
            assert isinstance(info, tlsutil.CertificateInfo)


# --- which certificates a profile permits ----------------------------------


@pytest.mark.parametrize(
    "profile, cert, problem",
    [
        (CNSA2, MLDSA87_CERT, None),
        (CNSA2, P384_CERT, "its key is ECDSA P-384"),
        (CNSA2, RSA3072_CERT, "its key is RSA-3072"),
        (
            CNSA2,
            _cert(_alg(OID_MLDSA87), _alg(OID_ECDSA_SHA384)),
            "its issuer signed it with ECDSA with SHA-384",
        ),
        (TRANSITION, MLDSA87_CERT, None),
        (TRANSITION, P384_CERT, None),
        (TRANSITION, RSA3072_CERT, None),
        (TRANSITION, P256_CERT, "its key is ECDSA P-256"),
        (
            TRANSITION,
            _cert(_alg(OID_ED25519), _alg(OID_ED25519)),
            "its key is Ed25519",
        ),
        (
            TRANSITION,
            _cert(
                _alg(OID_RSA_KEY, NULL),
                _alg(OID_RSA_SHA384, NULL),
                _rsa_key(2048),
            ),
            "its key is RSA-2048, under the 3072-bit minimum",
        ),
        (
            TRANSITION,
            _cert(_alg(OID_EC_KEY, _oid(OID_P384)), _alg(OID_ECDSA_SHA256)),
            "its issuer signed it with ECDSA with SHA-256",
        ),
        (
            TRANSITION,
            _cert(
                _alg(OID_RSA_KEY, NULL),
                _alg(OID_RSA_SHA256, NULL),
                _rsa_key(3072),
            ),
            "its issuer signed it with RSA with SHA-256",
        ),
    ],
)
def test_certificate_violation(profile, cert, problem):
    info = tlsutil.inspect_certificate(cert)
    assert tlsutil._certificate_violation(info, profile) == problem


# --- a completed handshake, checked against a stand-in ----------------------


class _Connection:
    """What ``_negotiation_violation`` reads from a connected ``SSLObject``."""

    def __init__(self, **over):
        self.negotiated = {
            "version": "TLSv1.3",
            "cipher": ("TLS_AES_256_GCM_SHA384", "TLSv1.3", 256),
            "group": "MLKEM1024",
            "server_sigalg": "mldsa87",
            "client_sigalg": None,
            "chain": [MLDSA87_CERT],
            "leaf": MLDSA87_CERT,
        }
        self.session_reused = over.pop("session_reused", False)
        self.negotiated.update(over)

    def version(self):
        return self.negotiated["version"]

    def cipher(self):
        return self.negotiated["cipher"]

    def group(self):
        return self.negotiated["group"]

    def server_sigalg(self):
        return self.negotiated["server_sigalg"]

    def client_sigalg(self):
        return self.negotiated["client_sigalg"]

    def get_unverified_chain(self):
        return self.negotiated["chain"]

    def get_verified_chain(self):
        # Without a "verified" entry this is the sent chain, which is what
        # the library reports for a peer that sent its trust anchor too.
        return self.negotiated.get("verified", self.negotiated["chain"])

    def getpeercert(self, binary_form=False):
        assert binary_form
        return self.negotiated["leaf"]


def test_a_handshake_inside_the_profile_passes():
    assert tlsutil._negotiation_violation(_Connection(), CNSA2) is None
    # OpenSSL reports names in its own case.
    assert (
        tlsutil._negotiation_violation(
            _Connection(group="mlkem1024", server_sigalg="MLDSA87"), CNSA2
        )
        is None
    )


@pytest.mark.parametrize(
    "over, problem",
    [
        (
            {"version": "TLSv1.2"},
            "it negotiated TLSv1.2, and the profile requires TLS 1.3",
        ),
        (
            {"cipher": ("TLS_CHACHA20_POLY1305_SHA256", "TLSv1.3", 256)},
            "it negotiated the cipher suite TLS_CHACHA20_POLY1305_SHA256",
        ),
        ({"cipher": None}, "it negotiated the cipher suite None"),
        (
            {"group": "X25519MLKEM768"},
            "it negotiated the key-establishment group X25519MLKEM768",
        ),
        (
            {"group": "SecP384r1MLKEM1024"},
            "it negotiated the key-establishment group SecP384r1MLKEM1024",
        ),
        ({"group": None}, "it negotiated the key-establishment group None"),
        (
            {"server_sigalg": "ecdsa_secp384r1_sha384"},
            "the server signed the handshake with ecdsa_secp384r1_sha384",
        ),
        (
            {"client_sigalg": "ed25519"},
            "the client signed the handshake with ed25519",
        ),
        (
            {"chain": [MLDSA87_CERT, P384_CERT]},
            "the peer sent a certificate outside the profile: its key is "
            "ECDSA P-384",
        ),
        (
            {"chain": [b"junk"], "leaf": b"junk"},
            "the peer sent a certificate that cannot be read",
        ),
    ],
)
def test_a_handshake_outside_cnsa2_is_refused(over, problem):
    assert (
        tlsutil._negotiation_violation(_Connection(**over), CNSA2) == problem
    )


def test_the_peer_leaf_is_checked_when_the_chain_leaves_it_out():
    # A server's chain from OpenSSL holds the client's issuers only.
    connection = _Connection(chain=[], leaf=P384_CERT)
    assert tlsutil._negotiation_violation(connection, CNSA2) == (
        "the peer sent a certificate outside the profile: its key is "
        "ECDSA P-384"
    )


def test_the_trust_anchor_is_checked_when_the_peer_leaves_it_out():
    # ECDSA with SHA-384 on the leaf names no issuer key, and a peer sends
    # no trust anchor, so the verified chain is where a P-256 anchor shows.
    connection = _Connection(
        server_sigalg="ecdsa_secp384r1_sha384",
        chain=[P384_CERT],
        leaf=P384_CERT,
        verified=[P384_CERT, P256_CERT],
    )
    assert tlsutil._negotiation_violation(connection, TRANSITION) == (
        "the peer's certificate chain rests on a certificate outside the "
        "profile: its key is ECDSA P-256"
    )
    connection = _Connection(verified=[MLDSA87_CERT, b"junk"])
    assert tlsutil._negotiation_violation(connection, CNSA2) == (
        "the peer's certificate chain rests on a certificate that cannot "
        "be read"
    )


def test_a_verified_chain_inside_the_profile_passes():
    connection = _Connection(
        server_sigalg="ecdsa_secp384r1_sha384",
        chain=[P384_CERT],
        leaf=P384_CERT,
        verified=[P384_CERT, RSA3072_CERT],
    )
    assert tlsutil._negotiation_violation(connection, TRANSITION) is None
    # a connection that verified no peer certificate has no such chain
    connection = _Connection(verified=None)
    assert tlsutil._negotiation_violation(connection, CNSA2) is None


def test_a_connection_without_a_peer_certificate_passes():
    # A listener without clientCa asks for no client certificate.
    connection = _Connection(chain=None, leaf=None)
    assert tlsutil._negotiation_violation(connection, CNSA2) is None


def test_a_resumed_session_is_checked_for_its_group_and_cipher_only():
    resumed = _Connection(
        session_reused=True, server_sigalg=None, chain=None, leaf=None
    )
    assert tlsutil._negotiation_violation(resumed, CNSA2) is None
    resumed = _Connection(session_reused=True, group="X25519")
    assert tlsutil._negotiation_violation(resumed, CNSA2) == (
        "it negotiated the key-establishment group X25519"
    )


def test_the_transition_profile_accepts_the_hybrid_group_and_cnsa_1_keys():
    for over in (
        {"group": "SecP384r1MLKEM1024"},
        {"server_sigalg": "ecdsa_secp384r1_sha384", "chain": [P384_CERT]},
        {"server_sigalg": "rsa_pss_rsae_sha384", "chain": [RSA3072_CERT]},
        {"client_sigalg": "rsa_pss_pss_sha512"},
    ):
        over.setdefault("leaf", over.get("chain", [MLDSA87_CERT])[0])
        connection = _Connection(**over)
        assert tlsutil._negotiation_violation(connection, TRANSITION) is None


@pytest.mark.parametrize(
    "over, problem",
    [
        (
            {"group": "X25519MLKEM768"},
            "it negotiated the key-establishment group X25519MLKEM768",
        ),
        (
            {"group": "secp384r1"},
            "it negotiated the key-establishment group secp384r1",
        ),
        (
            # PKCS #1 v1.5 signs certificates under this profile, and never
            # a TLS 1.3 handshake.
            {"server_sigalg": "rsa_pkcs1_sha384"},
            "the server signed the handshake with rsa_pkcs1_sha384",
        ),
        (
            {"server_sigalg": "ecdsa_secp256r1_sha256"},
            "the server signed the handshake with ecdsa_secp256r1_sha256",
        ),
        (
            {"chain": [P256_CERT], "leaf": P256_CERT},
            "the peer sent a certificate outside the profile: its key is "
            "ECDSA P-256",
        ),
    ],
)
def test_a_handshake_outside_the_transition_profile_is_refused(over, problem):
    connection = _Connection(**over)
    assert tlsutil._negotiation_violation(connection, TRANSITION) == problem


# --- what the runtime can enforce -------------------------------------------


class _ContextWithoutGroups:
    """An ``SSLContext`` from before Python 3.15: no ``set_groups``."""

    def set_ciphersuites(self, suites):
        pass


class _ContextWithoutMlKem(_ContextWithoutGroups):
    """A context on an OpenSSL that knows no ML-KEM group."""

    def set_groups(self, groups):
        raise ssl.SSLError("unknown group")


def test_a_python_without_the_group_api_cannot_enforce_a_profile():
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil._configure(_ContextWithoutGroups(), "cnsa2", CNSA2)
    assert str(caught.value).startswith(
        "the cnsa2 cryptographic profile needs Python 3.15 or later"
    )


def test_an_openssl_without_ml_kem_cannot_enforce_a_profile():
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil._configure(_ContextWithoutMlKem(), "cnsa2", CNSA2)
    message = str(caught.value)
    assert message.startswith(
        "the cnsa2 cryptographic profile needs an OpenSSL with ML-KEM-1024 "
        "and ML-DSA-87 (3.5 or later)"
    )
    assert message.endswith("unknown group")


def test_the_default_profile_is_enforceable_everywhere(monkeypatch):
    activate_profile(monkeypatch, "default")
    assert tlsutil.profile_unsupported_reason() is None
    assert tlsutil.profile_unsupported_reason("default") is None


def test_an_unenforceable_profile_fails_a_context_instead_of_loosening_it(
    monkeypatch,
):
    activate_profile(monkeypatch, "cnsa2")
    monkeypatch.setattr(
        tlsutil, "profile_unsupported_reason", lambda name=None: "too old"
    )
    with pytest.raises(tlsutil.TLSProfileError, match="^too old$"):
        tlsutil.apply_profile(ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
    with pytest.raises(tlsutil.TLSProfileError):
        tlsutil.build_verifying_client_ssl_context()
    with pytest.raises(tlsutil.TLSProfileError):
        tlsutil.default_client_ssl_context()


def test_tls_profile_error_reads_as_its_message_and_is_an_ssl_error():
    error = tlsutil.TLSProfileError("the profile refuses this")
    assert str(error) == "the profile refuses this"
    assert isinstance(error, ssl.SSLError)
    assert isinstance(error, OSError)
    # what a handler written for OpenSSL's errors reads
    assert error.strerror == "the profile refuses this"
    assert (error.library, error.reason) == ("cronstable", "CRYPTO_PROFILE")


def test_the_handshake_log_gives_the_reason_of_each_kind_of_failure():
    refused = tlsutil.TLSProfileError("the profile refuses this")
    assert tlsutil._refusal_reason(refused) == "the profile refuses this"
    # An SSLError raised in Python carries no ``reason`` attribute.
    plain = ssl.SSLError("no shared cipher")
    assert not hasattr(plain, "reason")
    assert tlsutil._refusal_reason(plain) == "no shared cipher"


def test_the_default_profile_leaves_a_context_as_the_library_built_it(
    monkeypatch,
):
    activate_profile(monkeypatch, "default")
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    before = (ctx.minimum_version, ctx.sslobject_class, ctx.sslsocket_class)
    assert tlsutil.apply_profile(ctx) is ctx
    assert before == (
        ctx.minimum_version,
        ctx.sslobject_class,
        ctx.sslsocket_class,
    )
    assert tlsutil.default_client_ssl_context() is None
    assert tlsutil.build_verifying_client_ssl_context() is None


# --- certificate files ------------------------------------------------------


def test_the_default_profile_reads_no_certificate_file(tmp_path, monkeypatch):
    activate_profile(monkeypatch, "default")
    tlsutil.check_certificate_file(str(tmp_path / "absent.pem"))


def test_a_restricted_profile_needs_a_readable_certificate_file(
    tmp_path, monkeypatch
):
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(FileNotFoundError):
        tlsutil.check_certificate_file(str(tmp_path / "absent.pem"))
    empty = tmp_path / "empty.pem"
    empty.write_text("# a key file by mistake\n")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil.check_certificate_file(str(empty), "the web certificate")
    assert str(caught.value) == (
        "the web certificate {} holds no PEM certificate".format(empty)
    )
    garbage = tmp_path / "garbage.pem"
    garbage.write_text(
        "-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydA==\n"
        "-----END CERTIFICATE-----\n"
    )
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil.check_certificate_file(str(garbage))
    assert "certificate 1 is unreadable" in str(caught.value)


@pytest.mark.parametrize("label", ["X509 CERTIFICATE", "TRUSTED CERTIFICATE"])
def test_a_certificate_under_another_pem_label_is_checked(
    tmp_path, monkeypatch, label
):
    # OpenSSL loads a chain certificate under these labels too.
    tls = write_profile_tls(tmp_path, "mldsa87")
    other = write_profile_tls(tmp_path, "p384")
    chain = tmp_path / "chain.pem"
    with open(tls["cert"]) as leaf, open(other["ca"]) as issuer:
        chain.write_text(
            leaf.read() + issuer.read().replace("CERTIFICATE", label)
        )
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil.check_certificate_file(str(chain))
    assert "its key is ECDSA P-384 (certificate 2 of 2)" in str(caught.value)


def test_a_pem_block_that_is_not_base64_is_unreadable(tmp_path, monkeypatch):
    broken = tmp_path / "broken.pem"
    broken.write_text(
        "-----BEGIN CERTIFICATE-----\nnot*base64\n-----END CERTIFICATE-----\n"
    )
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil.check_certificate_file(str(broken))
    assert "certificate 1 is unreadable" in str(caught.value)


def test_the_reader_agrees_with_real_certificates(tmp_path):
    expected = {
        "mldsa87": ("ML-DSA-87", "ML-DSA-87", 0, "ML-DSA-87"),
        "p384": ("ECDSA P-384", "ECDSA P-384", 0, "ECDSA with SHA-384"),
        "p256": ("ECDSA P-256", "ECDSA P-256", 0, "ECDSA with SHA-256"),
        "rsa3072": ("RSA-3072", "RSA", 3072, "RSA with SHA-384"),
        "rsa2048": ("RSA-2048", "RSA", 2048, "RSA with SHA-256"),
    }
    for kind, info in expected.items():
        tls = write_profile_tls(tmp_path, kind)
        with open(tls["cert"]) as handle:
            der = ssl.PEM_cert_to_DER_cert(handle.read())
        assert tlsutil.inspect_certificate(der) == info


def test_cnsa2_loads_an_ml_dsa_87_chain(tmp_path, monkeypatch):
    tls = write_profile_tls(tmp_path, "mldsa87", with_ca=True)
    activate_profile(monkeypatch, "cnsa2")
    tlsutil.check_certificate_file(tls["cert"])


def test_cnsa2_refuses_a_p384_certificate_and_says_what_it_permits(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "p384")
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil.check_certificate_file(tls["cert"], "the web certificate")
    assert str(caught.value) == (
        "the cnsa2 cryptographic profile refuses the web certificate {}: "
        "its key is ECDSA P-384 (certificate 1 of 1); it permits keys: "
        "ML-DSA-87; signatures: ML-DSA-87".format(tls["cert"])
    )


def test_cnsa2_refuses_an_ml_dsa_leaf_that_a_p384_ca_issued(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "mldsa87", ca_kind="p384")
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil.check_certificate_file(tls["cert"])
    assert "its issuer signed it with ECDSA with SHA-384" in str(caught.value)


def test_every_certificate_in_a_chain_file_is_checked(tmp_path, monkeypatch):
    tls = write_profile_tls(tmp_path, "mldsa87")
    other = write_profile_tls(tmp_path, "p384")
    chain = tmp_path / "chain.pem"
    with open(tls["cert"]) as leaf, open(other["ca"]) as intermediate:
        chain.write_text(leaf.read() + intermediate.read())
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil.check_certificate_file(str(chain))
    assert "its key is ECDSA P-384 (certificate 2 of 2)" in str(caught.value)


@pytest.mark.parametrize(
    "kind, digest",
    [
        ("mldsa87", None),
        ("p384", None),
        ("rsa3072", None),
        ("rsa3072", "sha512"),
    ],
)
def test_the_transition_profile_loads_cnsa_1_and_cnsa_2_certificates(
    tmp_path, monkeypatch, kind, digest
):
    tls = write_profile_tls(tmp_path, kind, digest=digest, with_ca=True)
    activate_profile(monkeypatch, "cnsa2-transition")
    tlsutil.check_certificate_file(tls["cert"])


@pytest.mark.parametrize(
    "kind, digest, problem",
    [
        ("p256", None, "its key is ECDSA P-256"),
        # CNSA 1.0 pairs P-384 with SHA-384 and nothing else.
        ("p384", "sha512", "its issuer signed it with ECDSA with SHA-512"),
        ("rsa2048", "sha384", "its key is RSA-2048, under the 3072-bit"),
        ("p384", "sha256", "its issuer signed it with ECDSA with SHA-256"),
        ("rsa3072", "sha256", "its issuer signed it with RSA with SHA-256"),
    ],
)
def test_the_transition_profile_refuses_weaker_certificates(
    tmp_path, monkeypatch, kind, digest, problem
):
    tls = write_profile_tls(tmp_path, kind, digest=digest)
    activate_profile(monkeypatch, "cnsa2-transition")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        tlsutil.check_certificate_file(tls["cert"])
    message = str(caught.value)
    assert problem in message
    assert message.endswith(
        "it permits keys: ECDSA P-384, ML-DSA-87, RSA of 3072 bits or more; "
        "signatures: ECDSA with SHA-384, ML-DSA-87, RSA with SHA-384, RSA "
        "with SHA-512, RSA-PSS with SHA-384, RSA-PSS with SHA-512"
    )


# --- real handshakes --------------------------------------------------------


def _listener(tls, *, client_ca=None, label=None):
    return tlsutil.build_listener_ssl_context(
        tls["cert"], tls["key"], client_ca=client_ca, label=label
    )


def _client(tls, identity=None):
    identity = identity or {}
    return tlsutil.build_verifying_client_ssl_context(
        ca=tls["ca"], cert=identity.get("cert"), key=identity.get("key")
    )


@requires_profile_runtime
def test_cnsa2_negotiates_ml_kem_1024_ml_dsa_87_and_aes_256_gcm(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "mldsa87")
    activate_profile(monkeypatch, "cnsa2")
    client, server = handshake(_listener(tls), _client(tls))
    expected = ("TLSv1.3", "TLS_AES_256_GCM_SHA384", "MLKEM1024", "mldsa87")
    assert negotiated(client) == expected
    assert negotiated(server) == expected


@requires_profile_runtime
def test_a_cnsa2_listener_refuses_a_client_on_library_defaults(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "mldsa87")
    activate_profile(monkeypatch, "cnsa2")
    listener = _listener(tls)
    activate_profile(monkeypatch, "default")
    with pytest.raises(ssl.SSLError):
        handshake(listener, _client(tls))


@requires_profile_runtime
def test_a_cnsa2_client_refuses_a_listener_on_library_defaults(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "mldsa87")
    activate_profile(monkeypatch, "default")
    listener = _listener(tls)
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(ssl.SSLError):
        handshake(listener, _client(tls))


@requires_profile_runtime
@pytest.mark.parametrize(
    "widen, problem",
    [
        (
            lambda ctx: ctx.set_groups("X25519MLKEM768"),
            "it negotiated the key-establishment group X25519MLKEM768",
        ),
        (
            lambda ctx: ctx.set_ciphersuites("TLS_CHACHA20_POLY1305_SHA256"),
            "it negotiated the cipher suite TLS_CHACHA20_POLY1305_SHA256",
        ),
    ],
)
def test_each_connection_is_checked_again_after_its_handshake(
    tmp_path, monkeypatch, widen, problem
):
    # The context settings keep a handshake inside the profile. This widens
    # them after the profile was applied, which leaves the per-connection
    # check as the only thing between the profile and the wire.
    tls = write_profile_tls(tmp_path, "mldsa87")
    activate_profile(monkeypatch, "default")
    listener = _listener(tls)
    listener.set_groups("MLKEM1024:X25519MLKEM768")
    activate_profile(monkeypatch, "cnsa2")
    client = _client(tls)
    widen(client)
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        handshake(listener, client)
    assert str(caught.value) == (
        "the cnsa2 cryptographic profile refuses this connection: " + problem
    )


@requires_profile_runtime
def test_the_check_refuses_a_peer_certificate_outside_the_profile(
    tmp_path, monkeypatch
):
    # The server signs the handshake with ML-DSA-87, so only its issuer's
    # P-384 signature on the certificate is outside the profile.
    tls = write_profile_tls(tmp_path, "mldsa87", ca_kind="p384")
    activate_profile(monkeypatch, "default")
    listener = _listener(tls)
    listener.set_groups("MLKEM1024")
    activate_profile(monkeypatch, "cnsa2")
    client = _client(tls)
    # Without this the TLS library refuses the P-384 signature first.
    client.set_server_sigalgs("mldsa87:ecdsa_secp384r1_sha384")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        handshake(listener, client)
    assert str(caught.value).endswith(
        "the peer sent a certificate outside the profile: its issuer signed "
        "it with ECDSA with SHA-384"
    )


@requires_profile_runtime
def test_a_cnsa2_listener_will_not_load_a_p384_certificate(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "p384")
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        _listener(tls, label="web")
    assert "refuses the web listener certificate" in str(caught.value)
    assert not tlsutil.listener_tls_loadable(
        {"cert": tls["cert"], "key": tls["key"]}
    )


@requires_profile_runtime
def test_cnsa2_mutual_tls_takes_an_ml_dsa_87_client_certificate(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "mldsa87")
    identity = write_profile_tls(tmp_path, "mldsa87", role="client")
    activate_profile(monkeypatch, "cnsa2")
    listener = _listener(tls, client_ca=identity["ca"])
    client, server = handshake(listener, _client(tls, identity))
    assert server.client_sigalg() == "mldsa87"
    assert server.getpeercert()["subject"] == ((("commonName", "localhost"),),)
    mutual = tlsutil.build_mutual_client_ssl_context(
        tls["ca"], identity["cert"], identity["key"]
    )
    client, server = handshake(listener, mutual)
    assert negotiated(client)[2:] == ("MLKEM1024", "mldsa87")


@requires_profile_runtime
def test_a_cnsa2_client_will_not_present_a_p384_certificate(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "mldsa87")
    identity = write_profile_tls(tmp_path, "p384", role="client")
    activate_profile(monkeypatch, "cnsa2")
    for build in (
        lambda: _client(tls, identity),
        lambda: tlsutil.build_mutual_client_ssl_context(
            tls["ca"], identity["cert"], identity["key"]
        ),
    ):
        with pytest.raises(tlsutil.TLSProfileError) as caught:
            build()
        assert "refuses the client certificate" in str(caught.value)


@requires_profile_runtime
def test_a_cnsa2_listener_refuses_a_p384_client_certificate(
    tmp_path, monkeypatch, caplog
):
    tls = write_profile_tls(tmp_path, "mldsa87")
    identity = write_profile_tls(tmp_path, "p384", role="client")
    activate_profile(monkeypatch, "cnsa2")
    listener = _listener(tls, client_ca=identity["ca"], label="web")
    activate_profile(monkeypatch, "default")
    client = _client(tls, identity)
    client.set_groups("MLKEM1024")
    with pytest.raises(ssl.SSLError), caplog.at_level("WARNING"):
        handshake(listener, client)
    assert "web: TLS handshake failed" in caplog.text


@requires_profile_runtime
@pytest.mark.parametrize(
    "kind, ca_kind, problem",
    [
        ("p384", "p256", "its key is ECDSA P-256"),
        (
            "rsa3072",
            "rsa2048",
            "its key is RSA-2048, under the 3072-bit minimum",
        ),
    ],
)
def test_the_transition_profile_refuses_a_trust_anchor_outside_it(
    tmp_path, monkeypatch, kind, ca_kind, problem
):
    # The leaf and its SHA-384 signature fit the profile, and the listener
    # sends the leaf alone. The CA's key shows in the chain the client
    # verified.
    tls = write_profile_tls(tmp_path, kind, ca_kind=ca_kind, digest="sha384")
    activate_profile(monkeypatch, "cnsa2-transition")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        handshake(_listener(tls), _client(tls))
    assert str(caught.value) == (
        "the cnsa2-transition cryptographic profile refuses this "
        "connection: the peer's certificate chain rests on a certificate "
        "outside the profile: " + problem
    )


@requires_profile_runtime
def test_a_transition_listener_refuses_a_client_ca_outside_the_profile(
    tmp_path, monkeypatch, caplog
):
    tls = write_profile_tls(tmp_path, "p384")
    identity = write_profile_tls(
        tmp_path, "p384", ca_kind="p256", digest="sha384", role="client"
    )
    activate_profile(monkeypatch, "cnsa2-transition")
    listener = _listener(tls, client_ca=identity["ca"], label="web")
    with (
        pytest.raises(tlsutil.TLSProfileError) as caught,
        caplog.at_level("WARNING"),
    ):
        handshake(listener, _client(tls, identity))
    assert str(caught.value).endswith(
        "the peer's certificate chain rests on a certificate outside the "
        "profile: its key is ECDSA P-256"
    )
    # the listener's log line carries the same reason
    assert (
        "web: TLS handshake failed: the cnsa2-transition cryptographic "
        "profile refuses this connection" in caplog.text
    )


@requires_profile_runtime
@pytest.mark.parametrize(
    "kind, sigalg",
    [
        ("mldsa87", "mldsa87"),
        ("p384", "ecdsa_secp384r1_sha384"),
        ("rsa3072", "rsa_pss_rsae_sha384"),
    ],
)
def test_the_transition_profile_takes_cnsa_1_and_cnsa_2_listeners(
    tmp_path, monkeypatch, kind, sigalg
):
    tls = write_profile_tls(tmp_path, kind)
    activate_profile(monkeypatch, "cnsa2-transition")
    client, _server = handshake(_listener(tls), _client(tls))
    assert negotiated(client) == (
        "TLSv1.3",
        "TLS_AES_256_GCM_SHA384",
        "MLKEM1024",
        sigalg,
    )


@requires_profile_runtime
def test_the_transition_profile_takes_the_p384_ml_kem_1024_hybrid(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "p384")
    activate_profile(monkeypatch, "cnsa2-transition")
    client = _client(tls)
    client.set_groups("SecP384r1MLKEM1024")
    client, _server = handshake(_listener(tls), client)
    assert client.group() == "SecP384r1MLKEM1024"


@requires_profile_runtime
@pytest.mark.parametrize("groups", ["secp384r1", "X25519MLKEM768:X25519"])
def test_the_transition_profile_refuses_other_key_establishment(
    tmp_path, monkeypatch, groups
):
    tls = write_profile_tls(tmp_path, "p384")
    activate_profile(monkeypatch, "cnsa2-transition")
    listener = _listener(tls)
    activate_profile(monkeypatch, "default")
    client = _client(tls)
    client.set_groups(groups)
    with pytest.raises(ssl.SSLError):
        handshake(listener, client)


@requires_profile_runtime
def test_a_transition_client_refuses_a_p256_listener(tmp_path, monkeypatch):
    tls = write_profile_tls(tmp_path, "p256")
    activate_profile(monkeypatch, "default")
    listener = _listener(tls)
    listener.set_groups("MLKEM1024")
    activate_profile(monkeypatch, "cnsa2-transition")
    with pytest.raises(ssl.SSLError):
        handshake(listener, _client(tls))


@requires_profile_runtime
def test_a_transition_client_refuses_an_rsa_2048_listener(
    tmp_path, monkeypatch
):
    # RSA-2048 signs with the RSA-PSS and SHA-384 that the profile offers,
    # so the TLS library completes the handshake. The key size is the
    # check that refuses it.
    tls = write_profile_tls(tmp_path, "rsa2048", digest="sha384")
    activate_profile(monkeypatch, "default")
    listener = _listener(tls)
    listener.set_groups("MLKEM1024")
    activate_profile(monkeypatch, "cnsa2-transition")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        handshake(listener, _client(tls))
    assert str(caught.value).endswith(
        "the peer sent a certificate outside the profile: its key is "
        "RSA-2048, under the 3072-bit minimum"
    )


@requires_profile_runtime
def test_a_restricted_profile_gives_every_client_a_context(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "mldsa87")
    monkeypatch.setenv("SSL_CERT_FILE", tls["ca"])
    activate_profile(monkeypatch, "cnsa2")
    listener = _listener(tls)
    shared = tlsutil.default_client_ssl_context()
    assert shared is tlsutil.default_client_ssl_context()
    assert negotiated(handshake(listener, shared)[0])[2] == "MLKEM1024"
    bare = tlsutil.build_verifying_client_ssl_context()
    assert negotiated(handshake(listener, bare)[0])[2] == "MLKEM1024"
    # --insecure turns off verification, and keeps the algorithms.
    monkeypatch.delenv("SSL_CERT_FILE")
    insecure = tlsutil.build_verifying_client_ssl_context(insecure=True)
    assert insecure.verify_mode == ssl.CERT_NONE
    assert negotiated(handshake(listener, insecure)[0])[2] == "MLKEM1024"


def test_this_runtime_reports_whether_it_can_enforce_the_profiles():
    reason = tlsutil.profile_unsupported_reason("cnsa2")
    if PROFILE_RUNTIME:
        assert reason is None
        assert tlsutil.profile_unsupported_reason("cnsa2-transition") is None
    else:
        assert reason.startswith("the cnsa2 cryptographic profile needs ")

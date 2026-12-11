"""Certificates and handshakes for the cryptographic-profile tests.

``write_profile_tls`` mints a CA and a localhost leaf with a named key
algorithm, so a test can present exactly what a profile permits or refuses.
``handshake`` completes a TLS handshake between two contexts in memory.
``activate_profile`` sets the process-wide profile for one test.

Key generation is cached for the process: an RSA-3072 key takes about a
second to generate, and the tests need the algorithm, not a fresh key.
"""

import datetime
import functools
import ipaddress
import ssl

import pytest

from cronstable import cryptoprofile, tlsutil
from tests._helpers import TLS_NOW

#: The key algorithms ``write_profile_tls`` mints.
KINDS = ("mldsa87", "p384", "p256", "rsa3072", "rsa2048")

#: Whether this interpreter and its OpenSSL can enforce the CNSA profiles.
PROFILE_RUNTIME = (
    tlsutil.profile_unsupported_reason(cryptoprofile.CNSA2) is None
)

#: Skips a test that needs a real ML-KEM-1024 or ML-DSA-87 handshake.
requires_profile_runtime = pytest.mark.skipif(
    not PROFILE_RUNTIME,
    reason="needs Python 3.15 or later with OpenSSL 3.5 or later",
)


def activate_profile(monkeypatch, name):
    """Run the rest of this test under the profile ``name``.

    ``monkeypatch`` restores the earlier process-wide state at teardown.
    ``None`` leaves the choice to the environment, as in a fresh process.
    """
    monkeypatch.setattr(cryptoprofile, "_active", name)
    monkeypatch.setattr(tlsutil, "_DEFAULT_CLIENT_CONTEXTS", {})


@functools.cache
def _key(kind, role):
    """One private key per ``(kind, role)`` for the whole test process."""
    from cryptography.hazmat.primitives.asymmetric import ec, mldsa, rsa

    if kind == "mldsa87":
        return mldsa.MLDSA87PrivateKey.generate()
    if kind == "p384":
        return ec.generate_private_key(ec.SECP384R1())
    if kind == "p256":
        return ec.generate_private_key(ec.SECP256R1())
    if kind in ("rsa3072", "rsa2048"):
        return rsa.generate_private_key(65537, int(kind[3:]))
    raise ValueError(kind)


def _digest(issuer_kind, digest):
    """The hash an issuer of ``issuer_kind`` signs with; ML-DSA takes none."""
    from cryptography.hazmat.primitives import hashes

    if issuer_kind == "mldsa87":
        return None
    if digest is None:
        digest = "sha256" if issuer_kind in ("p256", "rsa2048") else "sha384"
    return {
        "sha256": hashes.SHA256(),
        "sha384": hashes.SHA384(),
        "sha512": hashes.SHA512(),
    }[digest]


def _key_usage(ca):
    from cryptography import x509

    return x509.KeyUsage(
        digital_signature=not ca,
        content_commitment=False,
        key_encipherment=False,
        data_encipherment=False,
        key_agreement=False,
        key_cert_sign=ca,
        crl_sign=ca,
        encipher_only=False,
        decipher_only=False,
    )


def _builder(subject, issuer, public_key):
    from cryptography import x509

    return (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(public_key)
        .serial_number(x509.random_serial_number())
        .not_valid_before(TLS_NOW - datetime.timedelta(days=1))
        .not_valid_after(TLS_NOW + datetime.timedelta(days=3650))
    )


def write_profile_tls(
    dirpath,
    kind,
    *,
    ca_kind=None,
    digest=None,
    name=None,
    role="leaf",
    with_ca=False,
):
    """Mint a CA and a localhost leaf under ``dirpath``; return the paths.

    ``kind`` is the leaf's key algorithm and ``ca_kind`` the CA's, which
    defaults to ``kind``. ``digest`` overrides the hash the CA signs with.
    ``role`` picks the leaf's cached key, so a server and a client can hold
    different keys of one kind. ``with_ca`` appends the CA certificate to
    the leaf's file, as a chain file does.

    Skips the calling test where cryptography is absent.
    """
    pytest.importorskip(
        "cryptography",
        reason="cryptography unavailable on this platform (e.g. win-arm64)",
    )
    ca_kind = ca_kind or kind
    if "mldsa87" in (kind, ca_kind):
        pytest.importorskip(
            "cryptography.hazmat.primitives.asymmetric.mldsa",
            reason="this cryptography release has no ML-DSA",
        )
    from cryptography import x509
    from cryptography.hazmat.primitives import serialization
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    name = name or "{}-{}".format(kind, role)
    ca_key = _key(ca_kind, "ca")
    ca_name = x509.Name(
        [x509.NameAttribute(NameOID.COMMON_NAME, ca_kind + "-ca")]
    )
    signing_digest = _digest(ca_kind, digest)
    ca_cert = (
        _builder(ca_name, ca_name, ca_key.public_key())
        .add_extension(
            x509.BasicConstraints(ca=True, path_length=None), critical=True
        )
        .add_extension(_key_usage(ca=True), critical=True)
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, signing_digest)
    )
    leaf_key = _key(kind, role)
    leaf_cert = (
        _builder(
            x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]),
            ca_name,
            leaf_key.public_key(),
        )
        .add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.DNSName("localhost"),
                    x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                    x509.IPAddress(ipaddress.ip_address("::1")),
                ]
            ),
            critical=False,
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(
                ca_key.public_key()
            ),
            critical=False,
        )
        .add_extension(_key_usage(ca=False), critical=True)
        .add_extension(
            x509.ExtendedKeyUsage(
                [
                    ExtendedKeyUsageOID.SERVER_AUTH,
                    ExtendedKeyUsageOID.CLIENT_AUTH,
                ]
            ),
            critical=False,
        )
        .sign(ca_key, signing_digest)
    )
    pem = serialization.Encoding.PEM
    ca_path = dirpath / (name + "-ca.pem")
    cert_path = dirpath / (name + ".pem")
    key_path = dirpath / (name + ".key")
    ca_path.write_bytes(ca_cert.public_bytes(pem))
    cert_path.write_bytes(
        leaf_cert.public_bytes(pem)
        + (ca_cert.public_bytes(pem) if with_ca else b"")
    )
    key_path.write_bytes(
        leaf_key.private_bytes(
            pem,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return {"ca": str(ca_path), "cert": str(cert_path), "key": str(key_path)}


def handshake(server_ctx, client_ctx, hostname="localhost"):
    """Complete a handshake between two contexts in memory.

    Returns ``(client, server)``, the two connected ``SSLObject``s. An
    ``ssl.SSLError`` from either side propagates to the caller.
    """
    client_in, client_out = ssl.MemoryBIO(), ssl.MemoryBIO()
    server_in, server_out = ssl.MemoryBIO(), ssl.MemoryBIO()
    client = client_ctx.wrap_bio(
        client_in, client_out, server_hostname=hostname
    )
    server = server_ctx.wrap_bio(server_in, server_out, server_side=True)
    pending = {"client": client, "server": server}
    for _ in range(20):
        for side, sslobj in list(pending.items()):
            try:
                sslobj.do_handshake()
            except ssl.SSLWantReadError:
                pass
            else:
                del pending[side]
            # Deliver what each side wrote, alerts included, so the other
            # side sees a refusal as an alert instead of a stall.
            server_in.write(client_out.read())
            client_in.write(server_out.read())
        if not pending:
            return client, server
    raise AssertionError("the handshake did not complete")


def negotiated(sslobj):
    """``(version, cipher suite, group, server signature algorithm)``."""
    return (
        sslobj.version(),
        sslobj.cipher()[0],
        sslobj.group(),
        sslobj.server_sigalg(),
    )

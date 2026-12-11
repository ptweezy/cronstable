"""cronstable's hash and TLS calls on an OpenSSL FIPS provider.

The ``fips-mode`` job in ``.github/workflows/release.yml`` runs this file,
``tests/test_hash_inventory.py``, and ``tests/test_crypto_profile_hashes.py``
with RHEL 9's Python while its OpenSSL serves from the FIPS provider. The job
sets ``CRONSTABLE_FIPS_REQUIRED=1``, which makes an interpreter outside FIPS
mode a failure.

In FIPS mode OpenSSL gives a security caller the FIPS provider's algorithms
alone. Every hash call in the package is a security caller's call for
SHA-256 or SHA-384, which that provider has. The tests here make each hash
call the package makes, in the form the package makes it, and complete a
handshake between the package's own TLS contexts.

Outside FIPS mode the same calls run as ordinary tests, and the one test
that is about the provider skips.
"""

import hashlib
import os

import pytest

import cronstable.push as push
from cronstable import (
    badge,
    cluster,
    config,
    cronexpr,
    fingerprint,
    jobstate,
    recovery,
    state,
    tlsutil,
    tui,
)
from tests._tls_profiles import activate_profile, handshake, write_profile_tls
from tests.test_crypto_profile_hashes import _jobs
from tests.test_hash_inventory import _hash_references

#: Set by the ``fips-mode`` CI job: FIPS mode is a requirement there.
REQUIRED = os.environ.get("CRONSTABLE_FIPS_REQUIRED") == "1"


def _fips_mode():
    try:
        import _hashlib
    except ImportError:
        return False
    return bool(_hashlib.get_fips_mode())


FIPS = _fips_mode()


def test_openssl_is_in_fips_mode():
    if not FIPS and not REQUIRED:
        pytest.skip("OpenSSL is not in FIPS mode")
    import _hashlib

    assert _hashlib.get_fips_mode() == 1
    # The provider does the refusing: it has no MD5 for a security caller.
    # A call that passes its data alone, the form of every hash call in the
    # package, is a security caller's.
    with pytest.raises(ValueError):
        _hashlib.new("md5", b"")


def test_every_hash_the_package_takes_is_available_as_it_is_called():
    algorithms = set()
    for _file, _function, algorithm, _line in _hash_references():
        getattr(hashlib, algorithm)(b"cronstable").hexdigest()
        algorithms.add(algorithm)
    # A FIPS provider has both of the package's hashes.
    assert algorithms == {"sha256", "sha384"}


def test_the_non_security_hash_paths_run():
    # the seed that places a job's dot on the TUI's zen screensaver
    row, column = tui._zen_seed("fips-mode-probe")
    assert 0 <= row <= 255 and 0 <= column <= 255
    # change detection for configuration sources keeps the head of a digest
    assert config._NO_BYTES_DIGEST == "e3b0c44298fc1c149afbf4c8996fb924"
    assert len(config._source_digest(b"jobs: []")) == 32
    assert cronexpr._hash_value("nightly", "minute") >= 0
    assert cluster._hrw_owner("nightly", ["a", "b"]) in {"a", "b"}
    assert len(recovery.digest({"task": "extract"})) == 64
    long_name = "n" * (state._FS_SAFE_MAX + 1)
    assert state._FS_TRUNCATION_MARKER in state._fs_safe(long_name)
    assert "<svg" in badge.render_badge("build", "passing", "#4c1")
    assert len(fingerprint.job_digest(_jobs()[0])) == 64


@pytest.mark.parametrize("profile", ["default", "cnsa2"])
def test_the_security_hash_paths_run_under_each_profile(monkeypatch, profile):
    activate_profile(monkeypatch, profile)
    ident = fingerprint.job_set_id(_jobs())
    assert ident.startswith(fingerprint.scheme_version() + ":")
    # under cnsa2 the relay ids are HMAC-SHA-384 keyed with a 256-bit salt
    salt = push._new_salt()
    assert len(push._keyed_id({"job": "nightly"}, salt, b"")) == 32
    key = "AAAA"
    assert len(push.key_fingerprint(key, "mlkem1024")) == 29
    assert len(push.key_fingerprint(key, "xwing")) == 14
    assert len(jobstate._sha384_hex(b"payload")) == 96


def test_the_tls_contexts_complete_a_mutual_handshake(tmp_path, monkeypatch):
    activate_profile(monkeypatch, "default")
    server_tls = write_profile_tls(tmp_path, "p384", role="server")
    client_tls = write_profile_tls(tmp_path, "p384", role="client")
    listener = tlsutil.build_listener_ssl_context(
        server_tls["cert"], server_tls["key"], client_ca=client_tls["ca"]
    )
    caller = tlsutil.build_mutual_client_ssl_context(
        server_tls["ca"], client_tls["cert"], client_tls["key"]
    )
    client, server = handshake(listener, caller)
    for side in (client, server):
        assert side.version() == "TLSv1.3"
        assert side.cipher()[0] in {
            "TLS_AES_256_GCM_SHA384",
            "TLS_AES_128_GCM_SHA256",
        }
    # the listener verified the caller's certificate
    assert server.getpeercert()

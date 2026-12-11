"""The ``mlkem1024`` push suite, and push under a cryptographic profile.

tests/test_push.py covers the reporter and its two older suites, and
tests/test_push_vectors_mlkem1024.py pins this suite's wire form. This file
covers the suite's place in pairing, sizing and the fan-out, and what a
restricted profile changes: one advertised suite, pairings and seals under
any other refused, and the configuration gate on the library that seals it.

The tests that touch key material carry ``requires_xwing``: both HPKE
suites need the same module of cryptography.
"""

import base64
import json
import logging

import pytest

import cronstable.push as push
from cronstable import cryptoprofile, tlsutil
from cronstable.config import (
    ConfigError,
    _validate_cross_sections,
    parse_config_string,
)
from tests._helpers import requires_xwing
from tests._tls_profiles import activate_profile

_PUSH = """
push:
  relay:
    url: https://relay.example.net/v1/notify
  devicesFile: /tmp/devices.json
"""


def _keypair():
    """A generated ML-KEM-1024 device keypair: (private key, wire base64)."""
    from cryptography.hazmat.primitives.asymmetric import mlkem

    private = mlkem.MLKEM1024PrivateKey.generate()
    wire = private.public_key().public_bytes_raw()
    return private, base64.b64encode(wire).decode()


def _open(sealed_b64, private):
    """Open one sealed alert the way a device does.

    The ciphersuite and info bytes are spelled out here, so the test pins
    the wire contract instead of the module's agreement with itself.
    """
    from cryptography.hazmat.primitives.hpke import AEAD, KDF, KEM, Suite

    suite = Suite(KEM.MLKEM1024, KDF.HKDF_SHA384, AEAD.AES_256_GCM)
    plaintext = suite.decrypt(
        base64.b64decode(sealed_b64),
        private,
        info=b"cronstable-push-mlkem1024",
    )
    return json.loads(plaintext.decode("utf-8"))


def _pairing(public_b64, suite):
    return {
        "name": "phone",
        "platform": "ios",
        "publicKey": public_b64,
        "pushToken": "tok-abcdef",
        "suite": suite,
    }


def _service(tmp_path):
    return push.PushService(
        relay_url="http://127.0.0.1:1/unused",
        relay_timeout=5.0,
        store=push.FileDeviceStore(str(tmp_path / "devices.json")),
        host="node-a",
    )


def _checked(yaml):
    config = parse_config_string(yaml, "")
    _validate_cross_sections(config)
    return config


def _hpke_library(monkeypatch, present):
    """Set whether this install can seal the HPKE suites."""
    monkeypatch.setattr(push, "HAVE_XWING", present)
    monkeypatch.setattr(push, "_XWING_PROBE", present)
    monkeypatch.setattr(push, "_MLKEM1024_PROBE", present)
    for name in (push.SUITE_XWING, push.SUITE_MLKEM1024):
        spec = push.SUITES[name]
        monkeypatch.setitem(
            push.SUITES,
            name,
            push._Suite(name, spec.public_key_bytes, spec.overhead, present),
        )


# --- the suite --------------------------------------------------------------


def test_the_suite_table_sizes_ml_kem_1024():
    spec = push.SUITES[push.SUITE_MLKEM1024]
    assert spec.public_key_bytes == 1568
    # the 1568-byte encapsulation and the 16-byte AES-GCM tag
    assert spec.overhead == 1568 + 16
    assert push.max_plaintext_bytes(push.SUITE_MLKEM1024) == 1266
    # an alert refitted for a relay at the minimum cap still has room
    assert (
        push.max_plaintext_bytes(
            push.SUITE_MLKEM1024, push.CIPHERTEXT_B64_FLOOR
        )
        == 666
    )


def test_the_suite_name_fits_the_relay_grammar():
    # docs/relay-protocol.md: 1 to 16 characters from [a-z0-9-].
    assert push.SUITE_MLKEM1024 == "mlkem1024"
    assert push.PROFILE_SUITES == {"mlkem1024"}


@requires_xwing
def test_a_seal_opens_on_the_device():
    private, public_b64 = _keypair()
    sealed = push.seal_to_device(
        public_b64, b'{"hello": "world"}', push.SUITE_MLKEM1024
    )
    assert _open(sealed, private) == {"hello": "world"}
    # A fresh encapsulation for every message: no two seals match.
    again = push.seal_to_device(
        public_b64, b'{"hello": "world"}', push.SUITE_MLKEM1024
    )
    assert again != sealed


@requires_xwing
async def test_pairing_takes_an_ml_kem_1024_device(tmp_path):
    _, public_b64 = _keypair()
    fields = push.validate_pairing(_pairing(public_b64, push.SUITE_MLKEM1024))
    assert fields["suite"] == push.SUITE_MLKEM1024
    service = _service(tmp_path)
    record, created = await service.pair(fields, "authToken")
    assert created
    assert record["suite"] == push.SUITE_MLKEM1024
    (listed,) = service.devices_payload()
    assert listed["suite"] == push.SUITE_MLKEM1024
    assert listed["sealableHere"] is True


def test_pairing_checks_the_key_length_of_the_suite():
    short = base64.b64encode(b"\x01" * 1216).decode()
    with pytest.raises(push.PushError) as caught:
        push.validate_public_key(short, push.SUITE_MLKEM1024)
    assert "exactly 1568 bytes for suite mlkem1024, got 1216" in str(
        caught.value
    )


@requires_xwing
def test_pairing_refuses_bytes_that_are_no_encapsulation_key(caplog):
    # FIPS 203 has the sender check that every coefficient of the key is
    # below the modulus, and 0xFFF is above it.
    bad = base64.b64encode(b"\xff" * 1568).decode()
    with pytest.raises(push.PushError) as caught:
        push.validate_public_key(bad, push.SUITE_MLKEM1024)
    assert str(caught.value) == (
        "publicKey is not a usable ML-KEM-1024 public key"
    )
    with pytest.raises(push.PushError) as caught:
        push.seal_to_device(bad, b"{}", push.SUITE_MLKEM1024)
    assert "device public key is unusable" in str(caught.value)


def test_pairing_refuses_the_suite_without_the_library(monkeypatch):
    _hpke_library(monkeypatch, False)
    key = base64.b64encode(b"\x01" * 1568).decode()
    with pytest.raises(push.PushError) as caught:
        push.validate_public_key(key, push.SUITE_MLKEM1024)
    message = str(caught.value)
    assert "suite mlkem1024 is not sealable by this daemon" in message
    assert "pair with suite x25519 instead" in message
    assert "cryptography>=50.0.2,<51" in message


@requires_xwing
def test_a_library_that_cannot_seal_is_blamed_instead_of_the_key(
    monkeypatch, caplog
):
    from cryptography.exceptions import UnsupportedAlgorithm
    from cryptography.hazmat.primitives.asymmetric import mlkem

    _, public_b64 = _keypair()

    class _NoMlKem:
        @staticmethod
        def from_public_bytes(_data):
            raise UnsupportedAlgorithm("ML-KEM-1024 is not supported")

    monkeypatch.setattr(mlkem, "MLKEM1024PublicKey", _NoMlKem)
    caplog.set_level(logging.WARNING, logger="cronstable")
    for call in (
        lambda: push.validate_public_key(public_b64, push.SUITE_MLKEM1024),
        lambda: push.seal_to_device(public_b64, b"{}", push.SUITE_MLKEM1024),
    ):
        with pytest.raises(push.PushError) as caught:
            call()
        assert str(caught.value) == push._MLKEM1024_BROKEN
    assert "cannot seal ML-KEM-1024" in push._MLKEM1024_BROKEN
    assert "ML-KEM-1024 is not supported" in caplog.text


@requires_xwing
async def test_the_fan_out_fits_each_device_to_its_own_suite(
    tmp_path, monkeypatch
):
    # One long log tail, two devices: the ML-KEM-1024 copy is trimmed to
    # its 1266-byte budget and the X-Wing copy keeps more lines.
    from tests.test_push import (
        _open_xwing,
        _RelayServer,
        _tail_ctx,
        _xwing_keypair,
    )

    narrow_private, narrow_key = _keypair()
    wide_private, wide_key = _xwing_keypair()
    ctx, lines = _tail_ctx(count=200, width=80)
    async with _RelayServer() as relay:
        service = push.PushService(
            relay_url=relay.url,
            relay_timeout=5.0,
            store=push.FileDeviceStore(str(tmp_path / "devices.json")),
            host="node-a",
        )
        for key, suite, token in (
            (narrow_key, push.SUITE_MLKEM1024, "tok-1024"),
            (wide_key, push.SUITE_XWING, "tok-xwing"),
        ):
            fields = push.validate_pairing(_pairing(key, suite))
            fields["pushToken"] = token
            await service.pair(fields, "authToken")
        await service.send_report(ctx, False, {"enabled": True})
        by_suite = {req["suite"]: req for req in relay.requests}
    narrow = by_suite[push.SUITE_MLKEM1024]
    sealed = base64.b64decode(narrow["ciphertext"])
    assert len(narrow["ciphertext"]) <= push.CIPHERTEXT_B64_MAX
    assert len(sealed) - 1584 <= 1266
    opened = _open(narrow["ciphertext"], narrow_private)
    wide = _open_xwing(by_suite[push.SUITE_XWING]["ciphertext"], wide_private)
    assert opened["log_tail"][-1] == lines[-1]
    assert 0 < len(opened["log_tail"]) < len(wide["log_tail"])


# --- under a restricted profile ---------------------------------------------


@pytest.mark.parametrize("profile", ["cnsa2", "cnsa2-transition"])
def test_a_restricted_profile_advertises_ml_kem_1024_alone(
    monkeypatch, profile
):
    _hpke_library(monkeypatch, True)
    activate_profile(monkeypatch, "default")
    assert push.sealable_suites() == ["mlkem1024", "x25519", "xwing"]
    activate_profile(monkeypatch, profile)
    assert push.sealable_suites() == ["mlkem1024"]
    assert push.permitted_suites() == {"mlkem1024"}
    # A named profile answers for itself, whatever the process runs under.
    assert push.sealable_suites("default") == ["mlkem1024", "x25519", "xwing"]
    activate_profile(monkeypatch, "default")
    assert push.sealable_suites(profile) == ["mlkem1024"]


async def test_a_suite_the_profile_leaves_out_keeps_whoami_on_the_loop(
    monkeypatch,
):
    # Nothing probes X-Wing under a restricted profile, so its empty cache
    # is no reason to send every /whoami to a thread.
    _hpke_library(monkeypatch, True)
    monkeypatch.setattr(push, "_XWING_PROBE", None)
    monkeypatch.setattr(push, "_xwing_probe", lambda: True)
    hops = []

    async def watched(func, *args, **kwargs):
        hops.append(func)
        return func(*args, **kwargs)

    monkeypatch.setattr(push.asyncio, "to_thread", watched)
    activate_profile(monkeypatch, "cnsa2")
    assert await push.sealable_suites_async() == ["mlkem1024"]
    assert hops == []
    # The default profile seals to X-Wing, so there the probe is cold.
    activate_profile(monkeypatch, "default")
    assert "xwing" in await push.sealable_suites_async()
    assert hops == [push.sealable_suites]


async def test_a_restricted_profile_leaves_a_relay_redirect_unfollowed(
    tmp_path, monkeypatch
):
    import aiohttp
    from aiohttp import web

    arrived = []

    async def moved(request):
        raise web.HTTPPermanentRedirect("/elsewhere")

    async def elsewhere(request):
        arrived.append(await request.json())
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_post("/v1/notify", moved)
    app.router.add_post("/elsewhere", elsewhere)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    service = push.PushService(
        relay_url="http://127.0.0.1:{}/v1/notify".format(
            runner.addresses[0][1]
        ),
        relay_timeout=5.0,
        store=push.FileDeviceStore(str(tmp_path / "devices.json")),
        host="node-a",
    )
    try:
        async with aiohttp.ClientSession() as session:
            activate_profile(monkeypatch, "default")
            outcome = {}
            await service._post_envelope(session, {"n": 1}, outcome)
            assert outcome == {"error": None, "status": 200}
            assert arrived == [{"n": 1}]
            _enforceable(monkeypatch)
            monkeypatch.setattr(
                tlsutil, "apply_profile", lambda ctx, **kw: ctx
            )
            activate_profile(monkeypatch, "cnsa2")
            outcome = {}
            await service._post_envelope(session, {"n": 2}, outcome)
            assert outcome == {
                "status": 308,
                "error": "relay HTTP 308: a redirect, which a restricted "
                "cryptographic profile leaves unfollowed",
            }
            assert arrived == [{"n": 1}]
    finally:
        await runner.cleanup()


def test_a_restricted_profile_without_the_library_advertises_nothing(
    monkeypatch,
):
    _hpke_library(monkeypatch, False)
    activate_profile(monkeypatch, "cnsa2")
    assert push.sealable_suites() == []


@pytest.mark.parametrize(
    "suite, key_bytes", [("x25519", 32), ("xwing", 1216), (None, 32)]
)
def test_a_restricted_profile_refuses_a_pairing_under_another_suite(
    monkeypatch, suite, key_bytes
):
    activate_profile(monkeypatch, "cnsa2")
    body = _pairing(base64.b64encode(b"\x01" * key_bytes).decode(), suite)
    if suite is None:
        del body["suite"]  # an app that names no suite registers x25519
    with pytest.raises(push.PairingError) as caught:
        push.validate_pairing(body)
    assert caught.value.message == (
        "the cnsa2 cryptographic profile does not permit suite {}; pair the "
        "device under suite mlkem1024".format(suite or "x25519")
    )


@requires_xwing
def test_a_restricted_profile_pairs_and_seals_ml_kem_1024(monkeypatch):
    activate_profile(monkeypatch, "cnsa2")
    # No PyNaCl in the path: the profile's suite seals without it.
    monkeypatch.setattr(push, "HAVE_PYNACL", False)
    private, public_b64 = _keypair()
    fields = push.validate_pairing(_pairing(public_b64, "mlkem1024"))
    sealed = push.seal_to_device(fields["publicKey"], b'{"v": 1}', "mlkem1024")
    assert _open(sealed, private) == {"v": 1}


@pytest.mark.parametrize("suite, key_bytes", [("x25519", 32), ("xwing", 1216)])
def test_a_restricted_profile_seals_nothing_to_another_suite(
    monkeypatch, suite, key_bytes
):
    # A device paired before the profile was turned on: the record is
    # still in the registry, and no alert is sealed to it.
    activate_profile(monkeypatch, "cnsa2-transition")
    key = base64.b64encode(b"\x01" * key_bytes).decode()
    with pytest.raises(push.PushError) as caught:
        push.seal_to_device(key, b"{}", suite)
    assert str(caught.value) == (
        "cannot seal to suite {0}: the cnsa2-transition cryptographic "
        "profile does not permit suite {0}; pair the device under suite "
        "mlkem1024".format(suite)
    )


def test_the_missing_library_message_offers_no_excluded_fallback(
    monkeypatch,
):
    _hpke_library(monkeypatch, False)
    activate_profile(monkeypatch, "cnsa2")
    key = base64.b64encode(b"\x01" * 1568).decode()
    with pytest.raises(push.PushError) as caught:
        push.validate_public_key(key, push.SUITE_MLKEM1024)
    message = str(caught.value)
    assert "suite mlkem1024 is not sealable by this daemon" in message
    assert "x25519" not in message


async def test_a_device_the_profile_excludes_is_named_once(
    tmp_path, monkeypatch, caplog
):
    _hpke_library(monkeypatch, True)
    activate_profile(monkeypatch, "cnsa2")
    service = _service(tmp_path)
    await service.store.upsert(
        {
            "id": "dev-1",
            "name": "phone",
            "platform": "ios",
            "publicKey": base64.b64encode(b"\x01" * 32).decode(),
            "pushToken": "tok",
            "suite": "x25519",
        }
    )
    caplog.set_level(logging.WARNING, logger="cronstable")
    await service.refresh(force=True)
    warnings = [
        r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING
    ]
    assert warnings == [
        "push: 1 paired device(s) cannot receive alerts from this node: "
        "phone (dev-1, x25519). The cnsa2 cryptographic profile permits "
        "suite mlkem1024 only; pair those devices again under it."
    ]
    (listed,) = service.devices_payload()
    assert listed["sealableHere"] is False
    # a standing mismatch does not warn again on every refresh
    caplog.clear()
    await service.refresh(force=True)
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_the_capability_line_names_the_profile(monkeypatch, caplog):
    _hpke_library(monkeypatch, True)
    activate_profile(monkeypatch, "cnsa2")
    caplog.set_level(logging.INFO, logger="cronstable")
    push.PushService._log_sealing_capability()
    assert [r.getMessage() for r in caplog.records] == [
        "push: sealing suites: mlkem1024 (the cnsa2 cryptographic profile "
        "permits no other)"
    ]


# --- the configuration gate -------------------------------------------------


def _enforceable(monkeypatch):
    monkeypatch.setattr(
        tlsutil, "profile_unsupported_reason", lambda name=None: None
    )


def test_push_under_a_profile_needs_the_library_that_seals_its_suite(
    monkeypatch,
):
    _enforceable(monkeypatch)
    _hpke_library(monkeypatch, False)
    monkeypatch.setattr(push, "HAVE_PYNACL", True)
    with pytest.raises(ConfigError) as caught:
        _checked("crypto:\n  profile: cnsa2\n" + _PUSH)
    message = str(caught.value)
    assert message.startswith(
        "a `push:` section is configured under crypto.profile cnsa2, which "
        "permits the mlkem1024 suite only, and this install cannot seal it"
    )
    assert "cryptography>=50.0.2,<51" in message


def test_push_under_a_profile_does_not_need_pynacl(monkeypatch):
    _enforceable(monkeypatch)
    _hpke_library(monkeypatch, True)
    monkeypatch.setattr(push, "HAVE_PYNACL", False)
    config = _checked("crypto:\n  profile: cnsa2-transition\n" + _PUSH)
    assert config.push_config is not None
    # The default profile keeps its own gate.
    monkeypatch.delenv(cryptoprofile.ENV_VAR, raising=False)
    with pytest.raises(ConfigError, match="PyNaCl is not installed"):
        _checked(_PUSH)


def test_the_gate_reads_the_configurations_profile(monkeypatch):
    # Validation runs before the daemon activates anything, so the gate
    # follows the profile the configuration names.
    _enforceable(monkeypatch)
    _hpke_library(monkeypatch, False)
    monkeypatch.setattr(push, "HAVE_PYNACL", True)
    activate_profile(monkeypatch, "cnsa2")
    _checked("crypto:\n  profile: default\n" + _PUSH)
    activate_profile(monkeypatch, "default")
    with pytest.raises(ConfigError, match="crypto.profile cnsa2"):
        _checked("crypto:\n  profile: cnsa2\n" + _PUSH)

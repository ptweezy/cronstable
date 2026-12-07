"""Hashes under a cryptographic profile.

A restricted profile moves the hashes that do a security job to SHA-384:
the push relay ids, the published job-set ID, and the integrity digest of
an artifact. The fingerprint of an ``mlkem1024`` device key is SHA-384
under every profile, because the suite owns it. The last test here pins
the inventory: every other ``hashlib`` call in the package is marked
``usedforsecurity=False``.
"""

import ast
import base64
import datetime
import hashlib
import hmac
import json
import pathlib

import pytest

import cronstable.push as push
from cronstable import cluster, jobcli, jobstate, tlsutil
from cronstable.cluster import STATUS_AGREED, STATUS_DRIFTED, ClusterView
from cronstable.config import parse_config_string
from cronstable.fingerprint import (
    SCHEME_VERSION,
    SCHEME_VERSION_SHA384,
    _canonical_bytes,
    canonical_job,
    job_digest,
    job_set_id,
    scheme_version,
)
from cronstable.jobstate import JobStateError
from cronstable.platform import IS_WINDOWS
from tests._tls_profiles import activate_profile
from tests.test_fingerprint import (
    GOLDEN_ALPHA_DIGEST,
    GOLDEN_CONFIG,
    GOLDEN_JOB_SET_ID,
)

RESTRICTED = ["cnsa2", "cnsa2-transition"]

# --- push relay ids ---------------------------------------------------------

_ALERT = {"kind": "failure", "name": "backup", "run_id": "run-1"}


def _hmac_id(ident, salt, domain):
    """The restricted id, written out from its definition."""
    blob = json.dumps(ident, sort_keys=True, separators=(",", ":"))
    mac = hmac.new(
        salt.encode("utf-8"), domain + blob.encode("utf-8"), hashlib.sha384
    )
    return mac.hexdigest()[:32]


@pytest.mark.parametrize("profile", RESTRICTED)
def test_relay_ids_are_hmac_sha384_under_a_restricted_profile(
    monkeypatch, profile
):
    activate_profile(monkeypatch, "default")
    default_collapse = push.collapse_id(_ALERT, "salt")
    default_flap = push.flap_id(_ALERT, "salt")
    activate_profile(monkeypatch, profile)
    collapse = push.collapse_id(_ALERT, "salt")
    flap = push.flap_id(_ALERT, "salt")
    assert collapse == _hmac_id(_ALERT, "salt", b"")
    # the relay's grammar: 32 lowercase hex characters, whatever the hash
    for value in (collapse, flap):
        assert len(value) == 32
        assert set(value) <= set("0123456789abcdef")
    assert collapse != flap
    assert collapse != default_collapse
    assert flap != default_flap
    # still keyed: another salt, another id
    assert collapse != push.collapse_id(_ALERT, "other-salt")


def test_the_flap_domain_stays_apart_under_hmac(monkeypatch):
    activate_profile(monkeypatch, "cnsa2")
    payload = {"kind": "failure", "name": "backup"}
    flap = push.flap_id(payload, "salt")
    # No run fields: the two ids hash near-identical identities, and the
    # domain prefix is what separates them.
    assert flap is not None
    assert flap != push.collapse_id(payload, "salt")


def test_the_default_profile_keeps_the_sha256_ids(monkeypatch):
    activate_profile(monkeypatch, "default")
    blob = json.dumps(_ALERT, sort_keys=True, separators=(",", ":"))
    expected = hashlib.sha256(b"salt\x00" + blob.encode("utf-8")).hexdigest()
    assert push.collapse_id(_ALERT, "salt") == expected[:32]


# --- the coalescing salt ----------------------------------------------------


def test_a_restricted_profile_takes_a_256_bit_salt(monkeypatch):
    activate_profile(monkeypatch, "default")
    assert len(push._new_salt()) == 32
    assert push._salt_fits("a" * 32)
    assert push._salt_fits("short")
    assert not push._salt_fits("")
    assert not push._salt_fits(None)
    activate_profile(monkeypatch, "cnsa2")
    assert len(push._new_salt()) == 64
    assert push._salt_fits("a" * 64)
    assert not push._salt_fits("a" * 32)
    assert not push._salt_fits(None)


async def test_the_file_store_replaces_a_short_salt_once(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "devices.json")
    activate_profile(monkeypatch, "default")
    short = await push.FileDeviceStore(path).ensure_salt()
    assert len(short) == 32
    # the default profile keeps whatever the file holds
    assert await push.FileDeviceStore(path).ensure_salt() == short
    activate_profile(monkeypatch, "cnsa2")
    store = push.FileDeviceStore(path)
    await store.upsert({"id": "d1", "name": "phone"})
    wide = await store.ensure_salt()
    assert len(wide) == 64
    # the replacement is persisted, and the registry rides along
    again = push.FileDeviceStore(path)
    assert await again.ensure_salt() == wide
    assert [d["id"] for d in await again.load()] == ["d1"]
    # a later default-profile process converges on the same salt
    activate_profile(monkeypatch, "default")
    assert await push.FileDeviceStore(path).ensure_salt() == wide


async def test_the_state_store_replaces_a_short_salt_once(monkeypatch):
    from tests.test_push import _FakeStateBackend

    backend = _FakeStateBackend()
    activate_profile(monkeypatch, "default")
    short = await push.StateDeviceStore(lambda: backend).ensure_salt()
    assert len(short) == 32
    activate_profile(monkeypatch, "cnsa2-transition")
    a = push.StateDeviceStore(lambda: backend)
    b = push.StateDeviceStore(lambda: backend)
    wide = await a.ensure_salt()
    assert len(wide) == 64
    # every node under the profile converges on the replacement
    assert await b.ensure_salt() == wide
    activate_profile(monkeypatch, "default")
    assert await push.StateDeviceStore(lambda: backend).ensure_salt() == wide


def test_the_process_local_salt_follows_the_profile(tmp_path, monkeypatch):
    def local_salt():
        service = push.PushService(
            relay_url="http://127.0.0.1:1/unused",
            relay_timeout=5.0,
            store=push.FileDeviceStore(str(tmp_path / "devices.json")),
            host="node-a",
        )
        return service._local_salt

    activate_profile(monkeypatch, "default")
    assert len(local_salt()) == 32
    activate_profile(monkeypatch, "cnsa2")
    assert len(local_salt()) == 64


# --- the device key fingerprint ---------------------------------------------


def test_an_mlkem1024_key_has_a_sha384_fingerprint(monkeypatch):
    raw = bytes(range(256)) * 6 + bytes(32)
    assert len(raw) == 1568
    key = base64.b64encode(raw).decode()
    digest = hashlib.sha384(raw).hexdigest()[:24]
    expected = "-".join(digest[i : i + 4] for i in range(0, 24, 4))
    # the suite owns the fingerprint: the profile does not change it
    for profile in ("default", "cnsa2"):
        activate_profile(monkeypatch, profile)
        assert push.key_fingerprint(key, push.SUITE_MLKEM1024) == expected
    assert len(expected.split("-")) == 6


def test_the_other_suites_keep_the_sha256_fingerprint(monkeypatch):
    raw = b"\x01" * 32
    key = base64.b64encode(raw).decode()
    digest = hashlib.sha256(raw).hexdigest()[:12]
    expected = "-".join(digest[i : i + 4] for i in range(0, 12, 4))
    activate_profile(monkeypatch, "cnsa2")
    assert push.key_fingerprint(key) == expected
    assert push.key_fingerprint(key, push.SUITE_X25519) == expected
    assert push.key_fingerprint(key, push.SUITE_XWING) == expected
    assert push.key_fingerprint(None, push.SUITE_MLKEM1024) is None
    assert push.key_fingerprint("not base64!!", push.SUITE_MLKEM1024) is None


def test_a_listed_device_carries_its_suites_fingerprint(monkeypatch):
    monkeypatch.setattr(push, "sealable_suites", lambda: ["mlkem1024"])
    key = base64.b64encode(b"\x07" * 1568).decode()
    listed = push.public_device(
        {"id": "d1", "publicKey": key, "suite": "mlkem1024"}
    )
    assert listed["fingerprint"] == push.key_fingerprint(key, "mlkem1024")
    assert listed["fingerprint"] != push.key_fingerprint(key)


# --- the job-set ID ---------------------------------------------------------

GOLDEN_JOB_SET_ID_SHA384 = (
    "v2:3d553d4e28b91bc37ffa9a0b91c0f4347404eb3479afd718ec22dc835d7c81f9"
    "14fe3dc1a761f60fac8571b684f85547"
)


def _jobs(yaml=GOLDEN_CONFIG):
    return parse_config_string(yaml, "").jobs


def test_the_scheme_follows_the_profile(monkeypatch):
    activate_profile(monkeypatch, "default")
    assert scheme_version() == SCHEME_VERSION == "v1"
    assert scheme_version("cnsa2") == SCHEME_VERSION_SHA384 == "v2"
    activate_profile(monkeypatch, "cnsa2-transition")
    assert scheme_version() == "v2"
    assert scheme_version("default") == "v1"


@pytest.mark.parametrize("profile", RESTRICTED)
def test_a_restricted_profile_publishes_a_sha384_job_set_id(
    monkeypatch, profile
):
    jobs = _jobs()
    activate_profile(monkeypatch, profile)
    ident = job_set_id(jobs)
    scheme, _, digest = ident.partition(":")
    assert scheme == "v2"
    assert len(digest) == 96
    # written out from the definition: SHA-384 at both levels
    per_job = sorted(
        hashlib.sha384(_canonical_bytes(canonical_job(job))).hexdigest()
        for job in jobs
    )
    combined = "v2\n" + "\n".join(per_job)
    assert digest == hashlib.sha384(combined.encode("ascii")).hexdigest()
    # order-independent, as under the default profile
    assert job_set_id(list(reversed(jobs))) == ident
    assert job_set_id([]).startswith("v2:")
    assert job_set_id([]) != ident


@pytest.mark.skipif(
    IS_WINDOWS, reason="golden digest is the POSIX reference (platform-scoped)"
)
def test_the_sha384_job_set_id_golden_value(monkeypatch):
    jobs = _jobs()
    activate_profile(monkeypatch, "default")
    # a named profile answers for itself, whatever the process runs under
    assert job_set_id(jobs, "cnsa2") == GOLDEN_JOB_SET_ID_SHA384
    assert job_set_id(jobs, "cnsa2-transition") == GOLDEN_JOB_SET_ID_SHA384
    assert job_set_id(jobs) == GOLDEN_JOB_SET_ID
    activate_profile(monkeypatch, "cnsa2")
    assert job_set_id(jobs) == GOLDEN_JOB_SET_ID_SHA384
    assert job_set_id(jobs, "default") == GOLDEN_JOB_SET_ID


@pytest.mark.skipif(
    IS_WINDOWS, reason="golden digest is the POSIX reference (platform-scoped)"
)
def test_the_per_job_digest_ignores_the_profile(monkeypatch):
    # Queued pool entries and catch-up keys hold this digest, so it must
    # read the same before and after a profile is turned on.
    jobs = _jobs()
    activate_profile(monkeypatch, "cnsa2")
    assert job_digest(jobs[0]) == GOLDEN_ALPHA_DIGEST


def test_job_set_id_flag_names_the_configured_profile(
    tmp_path, monkeypatch, cli_runner, capsys
):
    # The flag answers without starting a daemon, so nothing activates the
    # profile: the answer has to come from the configuration itself.
    monkeypatch.setattr(
        tlsutil, "profile_unsupported_reason", lambda name=None: None
    )
    activate_profile(monkeypatch, None)
    monkeypatch.delenv("CRONSTABLE_CRYPTO_PROFILE", raising=False)
    config = tmp_path / "config.yaml"
    config.write_text("crypto:\n  profile: cnsa2\n" + GOLDEN_CONFIG)
    cli_runner(["-c", str(config), "--job-set-id"])
    out = capsys.readouterr().out.strip()
    assert out.startswith("v2:")
    assert out == job_set_id(_jobs(), "cnsa2")


def test_a_peer_under_another_profile_reads_as_a_scheme_mismatch(
    monkeypatch,
):
    now = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
    activate_profile(monkeypatch, "cnsa2")
    view = ClusterView(["peer:8443"], 3)
    view.record_success("peer:8443", "b", "v2:same", "v2", "v2:same", now, "a")
    assert view.peers["peer:8443"].status == STATUS_AGREED
    # a peer still on the default profile gossips the v1 scheme
    view.record_success(
        "peer:8443", "b", "v1:other", "v1", "v2:same", now, "a"
    )
    peer = view.peers["peer:8443"]
    assert peer.status == STATUS_DRIFTED
    assert peer.last_error == "fingerprint scheme mismatch: 'v1' != 'v2'"


@pytest.mark.parametrize(
    "profile, scheme", [("default", "v1"), ("cnsa2", "v2")]
)
async def test_gossip_advertises_the_profiles_scheme(
    monkeypatch, profile, scheme
):
    from tests.test_cluster import _mgr, _Req

    monkeypatch.setattr(cluster, "build_client_ssl_context", lambda tls: None)
    monkeypatch.setattr(cluster, "build_server_ssl_context", lambda tls: None)
    # One manager per profile: a daemon pins its profile for its lifetime.
    activate_profile(monkeypatch, profile)
    mgr = _mgr([], job_set=scheme + ":mine")
    payload = json.loads((await mgr._handle_peer(_Req())).text)
    assert payload["scheme_version"] == scheme


# --- the artifact integrity digest ------------------------------------------


def _blob_file(backend, record):
    return pathlib.Path(backend._blob_path(record["sha256"]))


async def test_the_default_profile_records_no_integrity_digest(
    fs_backend, monkeypatch
):
    activate_profile(monkeypatch, "default")
    record = await jobstate.artifact_put(fs_backend, "s", "a", b"payload")
    assert "sha384" not in record
    assert record["sha256"] == hashlib.sha256(b"payload").hexdigest()


@pytest.mark.parametrize("profile", RESTRICTED)
async def test_a_restricted_profile_records_and_checks_sha384(
    fs_backend, monkeypatch, profile
):
    activate_profile(monkeypatch, profile)
    record = await jobstate.artifact_put(fs_backend, "s", "a", b"payload")
    assert record["sha384"] == hashlib.sha384(b"payload").hexdigest()
    # the blob store still finds the payload by its SHA-256 address
    assert record["sha256"] == hashlib.sha256(b"payload").hexdigest()
    stored, data = await jobstate.artifact_get(fs_backend, "s", "a")
    assert data == b"payload"
    assert stored["sha384"] == record["sha384"]
    (listed,) = await jobstate.artifact_list(fs_backend, "s")
    assert listed["sha384"] == record["sha384"]


async def test_a_damaged_payload_fails_its_integrity_check(
    fs_backend, monkeypatch
):
    activate_profile(monkeypatch, "cnsa2")
    record = await jobstate.artifact_put(fs_backend, "s", "a", b"payload")
    _blob_file(fs_backend, record).write_bytes(b"pAyload")
    with pytest.raises(JobStateError) as caught:
        await jobstate.artifact_get(fs_backend, "s", "a")
    assert caught.value.status == 500
    assert caught.value.message == (
        "artifact 'a' failed its SHA-384 integrity check: the stored "
        "payload does not match its record"
    )
    # The check belongs to the record, so a reader under the default
    # profile makes it too.
    activate_profile(monkeypatch, "default")
    with pytest.raises(JobStateError, match="SHA-384 integrity check"):
        await jobstate.artifact_get(fs_backend, "s", "a")


async def test_a_record_from_before_the_profile_is_served_unchecked(
    fs_backend, monkeypatch
):
    activate_profile(monkeypatch, "default")
    await jobstate.artifact_put(fs_backend, "s", "a", b"payload")
    activate_profile(monkeypatch, "cnsa2")
    record, data = await jobstate.artifact_get(fs_backend, "s", "a")
    assert data == b"payload"
    assert "sha384" not in record
    # publishing again under the profile gives the name a digest
    await jobstate.artifact_put(fs_backend, "s", "a", b"payload")
    record, _ = await jobstate.artifact_get(fs_backend, "s", "a")
    assert record["sha384"] == hashlib.sha384(b"payload").hexdigest()


async def test_a_large_payload_is_hashed_off_the_event_loop(
    fs_backend, monkeypatch
):
    activate_profile(monkeypatch, "cnsa2")
    hops = []
    real = jobstate.asyncio.to_thread

    async def recording(func, *args):
        hops.append(func)
        return await real(func, *args)

    monkeypatch.setattr(jobstate.asyncio, "to_thread", recording)
    small = b"x" * jobstate._INLINE_HASH_BYTES
    await jobstate.artifact_put(fs_backend, "s", "small", small)
    assert jobstate._sha384_hex not in hops
    large = small + b"y"
    record = await jobstate.artifact_put(fs_backend, "s", "large", large)
    assert hops.count(jobstate._sha384_hex) == 1
    assert record["sha384"] == hashlib.sha384(large).hexdigest()
    _, data = await jobstate.artifact_get(fs_backend, "s", "large")
    assert data == large
    assert hops.count(jobstate._sha384_hex) == 2


async def test_the_job_api_serves_the_integrity_digest(job_api, monkeypatch):
    api, session = job_api.api, job_api.session
    expected = hashlib.sha384(b"a,b,c\n").hexdigest()
    activate_profile(monkeypatch, "cnsa2")
    reply = await session.post(
        api.base_url + "/v1/artifact/put?name=report.csv", data=b"a,b,c\n"
    )
    assert reply.status == 200
    body = await reply.json()
    assert body["sha384"] == expected
    assert body["sha256"] == hashlib.sha256(b"a,b,c\n").hexdigest()
    reply = await session.get(
        api.base_url + "/v1/artifact/get?name=report.csv"
    )
    assert await reply.read() == b"a,b,c\n"
    assert reply.headers["X-Cronstable-Sha384"] == expected
    reply = await session.get(api.base_url + "/v1/artifact/list")
    (listed,) = (await reply.json())["artifacts"]
    assert listed["sha384"] == expected


async def test_the_job_api_omits_the_digest_under_the_default_profile(
    job_api, monkeypatch
):
    api, session = job_api.api, job_api.session
    activate_profile(monkeypatch, "default")
    reply = await session.post(
        api.base_url + "/v1/artifact/put?name=report.csv", data=b"a,b,c\n"
    )
    assert set(await reply.json()) == {"sha256", "size"}
    reply = await session.get(
        api.base_url + "/v1/artifact/get?name=report.csv"
    )
    assert "X-Cronstable-Sha384" not in reply.headers
    reply = await session.get(api.base_url + "/v1/artifact/list")
    (listed,) = (await reply.json())["artifacts"]
    assert set(listed) == {"name", "sha256", "size", "at"}


async def test_the_job_api_answers_500_for_a_damaged_payload(
    job_api, monkeypatch, caplog
):
    api, session = job_api.api, job_api.session
    activate_profile(monkeypatch, "cnsa2")
    reply = await session.post(
        api.base_url + "/v1/artifact/put?name=a", data=b"payload"
    )
    record = await reply.json()
    _blob_file(api._backend(), record).write_bytes(b"pAyload")
    with caplog.at_level("ERROR"):
        reply = await session.get(api.base_url + "/v1/artifact/get?name=a")
    assert reply.status == 500
    assert "SHA-384 integrity check" in (await reply.json())["error"]
    # the daemon's log says so too: a damaged store is the operator's news
    assert "job API: artifact 'a' failed its SHA-384 integrity" in caplog.text


def test_the_job_client_checks_what_it_downloads():
    body = b"payload"
    good = hashlib.sha384(body).hexdigest()
    jobcli._verify_payload({"X-Cronstable-Sha384": good}, body, "artifact 'a'")
    # header names arrive in whatever case the transport kept
    jobcli._verify_payload({"x-cronstable-sha384": good.upper()}, body, "it")
    # no header: an artifact from the default profile passes unchecked
    jobcli._verify_payload({"X-Cronstable-Sha256": "0" * 64}, body, "it")
    with pytest.raises(jobcli._CliError) as caught:
        jobcli._verify_payload(
            {"X-Cronstable-Sha384": good}, b"pAyload", "artifact 'a'"
        )
    assert str(caught.value) == (
        "artifact 'a' failed its SHA-384 integrity check: the bytes "
        "received do not match the digest the daemon sent"
    )


def test_artifact_put_prints_the_sha384_digest_when_there_is_one(
    monkeypatch, capsys, tmp_path
):
    import argparse

    replies = [
        {"sha256": "2" * 64, "size": 1},
        {"sha256": "2" * 64, "sha384": "3" * 96, "size": 1},
    ]
    monkeypatch.setattr(
        jobcli,
        "_http",
        lambda *a, **k: (200, {}, json.dumps(replies.pop(0)).encode()),
    )
    payload = tmp_path / "payload"
    payload.write_bytes(b"x")
    args = argparse.Namespace(
        artifact_command="put", file=str(payload), name="a", scope=None
    )
    assert jobcli._cmd_artifact(args) == 0
    assert jobcli._cmd_artifact(args) == 0
    assert capsys.readouterr().out.split() == ["2" * 64, "3" * 96]


# --- the inventory ----------------------------------------------------------

# Every place that takes a hash for a security job, as (file, function),
# with the algorithms it names. Each one either follows the profile or
# belongs to a push suite, and is listed in
# wiki/Cryptographic-Inventory.md. A hashlib call outside this table must
# pass usedforsecurity=False, which is also what lets it run on a FIPS
# provider.
_SECURITY_HASHES = {
    ("push.py", "_keyed_id"): {"sha256", "sha384"},
    ("push.py", "key_fingerprint"): {"sha256", "sha384"},
    ("fingerprint.py", "<module>"): {"sha256", "sha384"},
    ("jobstate.py", "_sha384_hex"): {"sha384"},
    ("jobcli.py", "_verify_payload"): {"sha384"},
    ("state.py", "_put_blob_sync"): {"sha256"},
}

_PACKAGE = pathlib.Path(cluster.__file__).parent


def _hash_references():
    """``(file, function, algorithm, marked)`` per hashlib use in the package.

    A use is any ``hashlib.<name>`` expression: a call, or a constructor
    handed on to be called later. ``marked`` says whether it is a call that
    passes ``usedforsecurity=False``.
    """
    for path in sorted(_PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        owner = {}
        for node in ast.walk(tree):
            for child in ast.iter_child_nodes(node):
                owner[child] = node
        for node in ast.walk(tree):
            if not (
                isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.value.id == "hashlib"
            ):
                continue
            call = owner.get(node)
            marked = (
                isinstance(call, ast.Call)
                and call.func is node
                and any(
                    keyword.arg == "usedforsecurity"
                    and isinstance(keyword.value, ast.Constant)
                    and keyword.value.value is False
                    for keyword in call.keywords
                )
            )
            scope = node
            while scope in owner and not isinstance(
                scope, (ast.FunctionDef, ast.AsyncFunctionDef)
            ):
                scope = owner[scope]
            name = getattr(scope, "name", "<module>")
            file = path.relative_to(_PACKAGE).as_posix()
            yield file, name, node.attr, marked, node.lineno


def test_every_hash_outside_the_inventory_is_marked_non_security():
    unmarked = []
    seen = set()
    for file, function, _algorithm, marked, line in _hash_references():
        if (file, function) in _SECURITY_HASHES:
            seen.add((file, function))
        elif not marked:
            unmarked.append("{}:{} in {}".format(file, line, function))
    assert unmarked == [], (
        "a hashlib use outside the security inventory must pass "
        "usedforsecurity=False, or join _SECURITY_HASHES and the inventory "
        "page: {}".format(unmarked)
    )
    # an entry whose use is gone would let the list rot
    assert seen == set(_SECURITY_HASHES)


def test_each_security_hash_names_the_algorithms_the_inventory_lists():
    found = {}
    for file, function, algorithm, marked, _line in _hash_references():
        if (file, function) in _SECURITY_HASHES and not marked:
            found.setdefault((file, function), set()).add(algorithm)
    assert found == _SECURITY_HASHES


def _extra_hash_arguments(source):
    """What the ``hashlib.<name>(...)`` calls in ``source`` pass beyond the
    data and ``usedforsecurity``, as ``(line, argument)`` pairs.

    A Python that serves ``hashlib`` from OpenSSL alone, such as RHEL's in
    FIPS mode, takes those two arguments and refuses any other, the
    ``digest_size`` of BLAKE2 included.
    """
    for node in ast.walk(ast.parse(source)):
        if not (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "hashlib"
        ):
            continue
        if len(node.args) > 1:
            yield node.lineno, "a second positional argument"
        for keyword in node.keywords:
            if keyword.arg != "usedforsecurity":
                yield node.lineno, keyword.arg or "**"


def test_every_hash_call_passes_the_data_and_the_security_flag_alone():
    problems = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        file = path.relative_to(_PACKAGE).as_posix()
        for line, argument in _extra_hash_arguments(
            path.read_text(encoding="utf-8")
        ):
            problems.append("{}:{} passes {}".format(file, line, argument))
    assert problems == []


@pytest.mark.parametrize(
    "source, found",
    [
        ("hashlib.blake2b(b'', digest_size=16)", ["digest_size"]),
        ("hashlib.blake2b(b'', usedforsecurity=False)", []),
        ("hashlib.sha256(b'')", []),
        ("hashlib.sha256()", []),
        ("hashlib.new('sha256', b'')", ["a second positional argument"]),
        ("hashlib.blake2b(b'', **options)", ["**"]),
    ],
)
def test_the_argument_check_sees_what_an_openssl_constructor_refuses(
    source, found
):
    assert [what for _line, what in _extra_hash_arguments(source)] == found


def _other_routes_to_a_hash(source):
    """What in ``source`` reaches a hash some other way than
    ``hashlib.<name>``, as ``(line, problem)`` pairs.

    The inventory reads ``hashlib.<name>`` expressions, so a hash reached
    under an alias, through the module object, or by an algorithm name
    in a string would pass it unseen.
    """
    tree = ast.parse(source)
    modules = ("hashlib", "hmac", "_hashlib")
    attribute_values = {
        id(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "_hashlib" or (
                    alias.name in modules and alias.asname
                ):
                    yield (
                        node.lineno,
                        "imports {} as {}".format(
                            alias.name, alias.asname or alias.name
                        ),
                    )
        elif isinstance(node, ast.ImportFrom) and node.module in modules:
            yield node.lineno, "imports names from {}".format(node.module)
        elif (
            isinstance(node, ast.Name)
            and node.id in modules
            and id(node) not in attribute_values
        ):
            yield node.lineno, "hands the {} module on".format(node.id)
        elif isinstance(node, ast.Constant) and node.value in modules:
            yield node.lineno, "names {} in a string".format(node.value)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "hmac"
            and node.func.attr in ("new", "digest")
        ):
            digest = node.args[2] if len(node.args) > 2 else None
            for keyword in node.keywords:
                if keyword.arg in ("digestmod", "digest"):
                    digest = keyword.value
            if not (
                isinstance(digest, ast.Attribute)
                and isinstance(digest.value, ast.Name)
                and digest.value.id == "hashlib"
            ):
                yield node.lineno, "names an HMAC digest outside hashlib"


def test_every_hash_is_reached_as_a_hashlib_attribute():
    problems = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        file = path.relative_to(_PACKAGE).as_posix()
        for line, problem in _other_routes_to_a_hash(
            path.read_text(encoding="utf-8")
        ):
            problems.append("{}:{} {}".format(file, line, problem))
    assert problems == []


@pytest.mark.parametrize(
    "source, problem",
    [
        ("from hashlib import md5", "imports names from hashlib"),
        ("import hashlib as hl", "imports hashlib as hl"),
        ("import _hashlib", "imports _hashlib as _hashlib"),
        ("import hashlib\nh = hashlib", "hands the hashlib module on"),
        (
            "import hashlib\ngetattr(hashlib, 'md5')",
            "hands the hashlib module on",
        ),
        (
            "import importlib\nimportlib.import_module('hashlib')",
            "names hashlib in a string",
        ),
        (
            "import hmac\nhmac.new(b'k', b'm', 'sha1')",
            "names an HMAC digest outside hashlib",
        ),
        (
            "import hmac\nhmac.digest(b'k', b'm', digest='md5')",
            "names an HMAC digest outside hashlib",
        ),
        ("import hmac\nhmac.new(b'k', b'm')", "names an HMAC digest"),
    ],
)
def test_the_route_check_sees_each_other_route(source, problem):
    found = [text for _line, text in _other_routes_to_a_hash(source)]
    assert len(found) == 1 and found[0].startswith(problem), found


def test_the_route_check_passes_the_plain_forms():
    source = (
        "import hashlib\nimport hmac\n"
        "hashlib.sha384(b'x').hexdigest()\n"
        "hmac.new(b'k', b'm', hashlib.sha384)\n"
        "hmac.new(b'k', b'm', digestmod=hashlib.sha384)\n"
        "hmac.compare_digest('a', 'b')\n"
    )
    assert list(_other_routes_to_a_hash(source)) == []

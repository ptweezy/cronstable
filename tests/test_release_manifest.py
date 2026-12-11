"""The release manifests and the ML-DSA-87 signature over SHA512SUMS.

``release-prepare`` writes SHA256SUMS and SHA512SUMS and runs
``.github/scripts/sign_release_manifest.sh``. ``release`` runs
``.github/scripts/verify_release_checksums.py`` before it publishes. The
committed public key is the switch between an unsigned release and a signed
one, and these tests cover both sides of it with a throwaway key.
"""

import hashlib
import importlib.util
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from strictyaml.ruamel import YAML

ROOT = Path(__file__).resolve().parents[1]
SIGN = ROOT / ".github/scripts/sign_release_manifest.sh"
WORKFLOW = ROOT / ".github/workflows/release.yml"
PUBLIC_KEY = "packaging/release-signing/cronstable-release-mldsa87.pub.pem"

_spec = importlib.util.spec_from_file_location(
    "verify_release_checksums",
    ROOT / ".github/scripts/verify_release_checksums.py",
)
verifier = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(verifier)


def _openssl_signs_mldsa87():
    # The signing script runs on the Linux release runner alone.
    if os.name == "nt":
        return False
    if shutil.which("openssl") is None or shutil.which("bash") is None:
        return False
    listed = subprocess.run(
        ["openssl", "list", "-signature-algorithms"],
        capture_output=True,
        text=True,
        check=False,
    )
    return "ML-DSA-87" in listed.stdout


requires_mldsa87 = pytest.mark.skipif(
    not _openssl_signs_mldsa87(),
    reason="needs POSIX bash and an openssl with ML-DSA-87 (OpenSSL 3.5)",
)


def _prepared(root):
    """A prepared release in ``root``: two files and both manifests."""
    files = {
        "dist/cronstable-1.2.3.tar.gz": b"sdist bytes",
        "binaries/cronstable-linux-amd64": b"binary bytes",
    }
    for algorithm in ("sha256", "sha512"):
        lines = []
        for path, content in sorted(files.items()):
            target = root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            digest = hashlib.new(algorithm, content).hexdigest()
            lines.append("{}  {}\n".format(digest, Path(path).name))
        manifest = algorithm.upper() + "SUMS"
        (root / manifest).write_text("".join(lines), encoding="utf-8")
    return root


def _keypair(directory):
    """A throwaway ML-DSA-87 key pair: (private PEM text, public key path)."""
    key = directory / "key.pem"
    public = directory / "pub.pem"
    subprocess.run(
        ["openssl", "genpkey", "-algorithm", "ML-DSA-87", "-out", str(key)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["openssl", "pkey", "-in", str(key), "-pubout", "-out", str(public)],
        check=True,
        capture_output=True,
    )
    return key.read_text(encoding="utf-8"), public


def _sign(root, public, key=None):
    env = {k: v for k, v in os.environ.items() if k != "RELEASE_MLDSA87_KEY"}
    if key is not None:
        env["RELEASE_MLDSA87_KEY"] = key
    return subprocess.run(
        ["bash", str(SIGN), "SHA512SUMS", str(public)],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


# --- the checksum manifests -------------------------------------------------


def test_both_manifests_are_checked(tmp_path):
    root = _prepared(tmp_path)
    absent = tmp_path / "no-key.pem"
    assert verifier.verify(root, absent) is False
    # a file that matches SHA-256 alone is refused
    sums = (root / "SHA512SUMS").read_text(encoding="utf-8")
    first = sums.split()[0]
    (root / "SHA512SUMS").write_text(
        sums.replace(first, "0" * 128), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="checksum mismatch"):
        verifier.verify(root, absent)


def test_the_manifests_must_list_the_same_files(tmp_path):
    root = _prepared(tmp_path)
    lines = (root / "SHA512SUMS").read_text(encoding="utf-8").splitlines()
    (root / "SHA512SUMS").write_text(lines[0] + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="list different files"):
        verifier.verify(root, tmp_path / "no-key.pem")


def test_a_missing_sha512_manifest_fails(tmp_path):
    root = _prepared(tmp_path)
    (root / "SHA512SUMS").unlink()
    with pytest.raises(FileNotFoundError):
        verifier.verify(root, tmp_path / "no-key.pem")


def test_a_signature_without_a_committed_key_is_refused(tmp_path):
    root = _prepared(tmp_path)
    (root / "SHA512SUMS.sig").write_bytes(b"stray")
    with pytest.raises(ValueError, match="is not committed"):
        verifier.verify(root, tmp_path / "no-key.pem")


# --- the signature ----------------------------------------------------------


@requires_mldsa87
def test_no_committed_key_signs_nothing(tmp_path):
    root = _prepared(tmp_path)
    result = _sign(root, tmp_path / "no-key.pem")
    assert result.returncode == 0, result.stderr
    assert "ships unsigned" in result.stdout
    assert not (root / "SHA512SUMS.sig").exists()


@requires_mldsa87
def test_a_committed_key_signs_and_the_release_verifies(tmp_path):
    root = _prepared(tmp_path / "release")
    keys = tmp_path / "keys"
    keys.mkdir()
    key, public = _keypair(keys)
    result = _sign(root, public, key)
    assert result.returncode == 0, result.stderr
    # an ML-DSA-87 signature is 4627 bytes (FIPS 204)
    assert (root / "SHA512SUMS.sig").stat().st_size == 4627
    assert verifier.verify(root, public) is True
    # the private key never lands in the release directory
    leaked = [p for p in root.rglob("*") if p.is_file() and "key" in p.name]
    assert leaked == []


@requires_mldsa87
def test_a_changed_manifest_fails_verification(tmp_path):
    root = _prepared(tmp_path / "release")
    keys = tmp_path / "keys"
    keys.mkdir()
    key, public = _keypair(keys)
    assert _sign(root, public, key).returncode == 0
    # Swap a file and both of its checksums: the manifests agree with the
    # files again, and only the signature can tell.
    target = root / "binaries/cronstable-linux-amd64"
    target.write_bytes(b"other bytes")
    for algorithm in ("sha256", "sha512"):
        manifest = root / (algorithm.upper() + "SUMS")
        old = hashlib.new(algorithm, b"binary bytes").hexdigest()
        new = hashlib.new(algorithm, b"other bytes").hexdigest()
        manifest.write_text(
            manifest.read_text(encoding="utf-8").replace(old, new),
            encoding="utf-8",
        )
    with pytest.raises(ValueError, match="does not verify"):
        verifier.verify(root, public)


@requires_mldsa87
def test_a_committed_key_makes_the_signature_mandatory(tmp_path):
    root = _prepared(tmp_path / "release")
    keys = tmp_path / "keys"
    keys.mkdir()
    _key, public = _keypair(keys)
    # the signing step: no secret, so the release stops
    result = _sign(root, public)
    assert result.returncode == 1
    assert "RELEASE_MLDSA87_KEY secret is empty" in result.stderr
    assert not (root / "SHA512SUMS.sig").exists()
    # the publish-side check: no signature, so the release stops
    with pytest.raises(ValueError, match="SHA512SUMS.sig is missing"):
        verifier.verify(root, public)


@requires_mldsa87
def test_a_secret_for_another_key_is_refused(tmp_path):
    root = _prepared(tmp_path / "release")
    for name in ("keys", "other"):
        (tmp_path / name).mkdir()
    _key, public = _keypair(tmp_path / "keys")
    other_key, _other_public = _keypair(tmp_path / "other")
    result = _sign(root, public, other_key)
    assert result.returncode == 1
    assert "is not the private half" in result.stderr
    assert not (root / "SHA512SUMS.sig").exists()


@requires_mldsa87
def test_a_secret_that_is_not_a_key_is_refused(tmp_path):
    root = _prepared(tmp_path / "release")
    keys = tmp_path / "keys"
    keys.mkdir()
    key, public = _keypair(keys)
    # a secret pasted without its line breaks
    result = _sign(root, public, key.replace("\n", " "))
    assert result.returncode == 1
    assert "is not a readable PEM private key" in result.stderr
    assert not (root / "SHA512SUMS.sig").exists()
    # the key text stays out of the output
    body = key.splitlines()[1]
    assert body not in result.stdout + result.stderr


@requires_mldsa87
def test_a_private_key_at_the_public_key_path_is_refused(tmp_path):
    # OpenSSL reads the public half out of a private key, so the script
    # and the verifier both look at what the file holds.
    root = _prepared(tmp_path / "release")
    keys = tmp_path / "keys"
    keys.mkdir()
    key, public = _keypair(keys)
    exposed = keys / "key.pem"
    result = _sign(root, exposed, key)
    assert result.returncode == 1
    assert "is not a PEM public key" in result.stderr
    assert not (root / "SHA512SUMS.sig").exists()
    # a signature from the real pair does not excuse the exposed key
    assert _sign(root, public, key).returncode == 0
    with pytest.raises(ValueError, match="is not a PEM public key"):
        verifier.verify(root, exposed)


def test_the_verifier_takes_a_pem_public_key_and_nothing_else(tmp_path):
    public = tmp_path / "pub.pem"
    good = "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n"
    public.write_text(good, encoding="utf-8")
    verifier.require_public_key(public)
    for text in (
        "",
        "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        good + "-----BEGIN PRIVATE KEY-----\nAAAA\n",
        "# a comment first\n" + good,
    ):
        public.write_text(text, encoding="utf-8")
        with pytest.raises(ValueError, match="is not a PEM public key"):
            verifier.require_public_key(public)


def test_a_committed_release_key_is_a_public_key():
    # This runs on every change, so a private key at the path fails CI
    # before a release reads it.
    committed = ROOT / PUBLIC_KEY
    if committed.is_file():
        verifier.require_public_key(committed)


@requires_mldsa87
def test_a_secret_without_a_committed_key_is_refused(tmp_path):
    root = _prepared(tmp_path / "release")
    keys = tmp_path / "keys"
    keys.mkdir()
    key, _public = _keypair(keys)
    result = _sign(root, tmp_path / "no-key.pem", key)
    assert result.returncode == 1
    assert "is not committed" in result.stderr


@requires_mldsa87
def test_a_public_key_of_another_algorithm_is_refused(tmp_path):
    root = _prepared(tmp_path / "release")
    keys = tmp_path / "keys"
    keys.mkdir()
    key, _public = _keypair(keys)
    ec_key = keys / "ec.pem"
    ec_public = keys / "ec-pub.pem"
    subprocess.run(
        [
            "openssl",
            "genpkey",
            "-algorithm",
            "EC",
            "-pkeyopt",
            "ec_paramgen_curve:P-384",
            "-out",
            str(ec_key),
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "openssl",
            "pkey",
            "-in",
            str(ec_key),
            "-pubout",
            "-out",
            str(ec_public),
        ],
        check=True,
        capture_output=True,
    )
    result = _sign(root, ec_public, key)
    assert result.returncode == 1
    assert "is not an ML-DSA-87 public key" in result.stderr


# --- the workflow wiring ----------------------------------------------------


def _jobs():
    with open(WORKFLOW, encoding="utf-8") as fobj:
        return YAML(typ="safe").load(fobj.read())["jobs"]


def _named(job):
    return {step["name"]: step for step in job["steps"] if "name" in step}


def test_sha512sums_covers_the_files_sha256sums_covers():
    run = _named(_jobs()["release-prepare"])["Generate SHA256SUMS"]["run"]
    # one staging directory, hashed twice: the two manifests cannot drift
    assert '( cd "$work" && sha256sum -- * ) > SHA256SUMS' in run
    assert '( cd "$work" && sha512sum -- * ) > SHA512SUMS' in run


def test_the_manifest_is_signed_after_hashing_and_before_the_handoff():
    job = _jobs()["release-prepare"]
    names = [step.get("name") for step in job["steps"]]
    assert (
        names.index("Generate SHA256SUMS")
        < names.index("Sign the release manifest")
        < names.index("Preserve prepared release")
    )
    sign = _named(job)["Sign the release manifest"]
    assert sign["run"] == (
        "bash .github/scripts/sign_release_manifest.sh SHA512SUMS"
    )
    # No condition: the script decides from the committed public key, and
    # a skipped step could only let a signed project ship unsigned.
    assert "if" not in sign
    handed = _named(job)["Preserve prepared release"]["with"]["path"].split()
    assert {"SHA512SUMS", "SHA512SUMS.sig"} <= set(handed)


def test_the_signing_secret_reaches_one_step():
    holders = []
    for job_name, job in _jobs().items():
        for step in job.get("steps", []):
            if "RELEASE_MLDSA87_KEY" in str(step):
                holders.append((job_name, step.get("name")))
        assert "RELEASE_MLDSA87_KEY" not in str(job.get("env", {}))
    assert holders == [("release-prepare", "Sign the release manifest")]


def test_the_release_verifies_before_it_publishes_and_attaches_both():
    job = _jobs()["release"]
    names = [step.get("name") for step in job["steps"]]
    assert names.index("Verify prepared artifact checksums") < names.index(
        "Publish to PyPI (Trusted Publishing)"
    )
    verify = _named(job)["Verify prepared artifact checksums"]
    assert verify["run"] == (
        "python3 .github/scripts/verify_release_checksums.py"
    )
    attached = _named(job)["Create GitHub Release"]["with"]["files"].split()
    assert {"SHA256SUMS", "SHA512SUMS", "SHA512SUMS.sig"} <= set(attached)


def test_the_scripts_agree_on_the_public_key_path():
    assert verifier.PUBLIC_KEY.as_posix() == PUBLIC_KEY
    assert PUBLIC_KEY in SIGN.read_text(encoding="utf-8")
    readme = ROOT / "packaging/release-signing/README.md"
    assert PUBLIC_KEY in readme.read_text(encoding="utf-8")

"""Verify the prepared binary/distribution handoff before publication.

Checks every prepared file against ``SHA256SUMS`` and ``SHA512SUMS``, and
checks the ML-DSA-87 signature of ``SHA512SUMS`` when the release public
key is committed (see packaging/release-signing/README.md).
"""

import hashlib
import subprocess
import sys
from pathlib import Path

#: The committed release public key. Its presence makes a signature mandatory.
PUBLIC_KEY = Path(
    "packaging/release-signing/cronstable-release-mldsa87.pub.pem"
)
MANIFESTS = (("SHA256SUMS", "sha256"), ("SHA512SUMS", "sha512"))
SIGNED_MANIFEST = "SHA512SUMS"
SIGNATURE = SIGNED_MANIFEST + ".sig"


def verify_manifest(root, manifest, algorithm):
    """Check each file ``manifest`` lists; return the listed names."""
    seen = set()
    for line in (root / manifest).read_text().splitlines():
        digest, name = line.split(maxsplit=1)
        name = name.lstrip("*")
        if name in seen or Path(name).name != name:
            raise ValueError("Duplicate or unsafe checksum filename")
        seen.add(name)
        candidates = [
            root / directory / name for directory in ("dist", "binaries")
        ]
        candidates = [p for p in candidates if p.is_file()]
        if len(candidates) != 1:
            raise ValueError(f"Missing or ambiguous prepared artifact: {name}")
        with candidates[0].open("rb") as source:
            actual = hashlib.file_digest(source, algorithm).hexdigest()
        if actual != digest:
            raise ValueError(f"Prepared artifact checksum mismatch: {name}")
    if not seen:
        raise ValueError(f"Empty {manifest}")
    return seen


def require_public_key(public_key):
    """Refuse a key file that holds anything but a PEM public key.

    OpenSSL reads the public half out of a private key without complaint,
    so a private key committed at this path would sign and verify like the
    real thing while it sat in the repository for anyone to read.
    """
    text = public_key.read_text()
    if not text.startswith("-----BEGIN PUBLIC KEY-----") or (
        "PRIVATE KEY" in text
    ):
        raise ValueError(f"{public_key} is not a PEM public key")


def verify_signature(root, public_key):
    """Check the signature of ``SHA512SUMS`` against ``public_key``.

    The committed public key decides what is required. With no key in the
    tree, a release carries no signature. With one, the signature must be
    present and valid.
    """
    signature = root / SIGNATURE
    if not public_key.is_file():
        if signature.exists():
            raise ValueError(
                f"{SIGNATURE} is present but {public_key} is not committed"
            )
        return False
    require_public_key(public_key)
    if not signature.is_file():
        raise ValueError(
            f"{public_key} is committed but {SIGNATURE} is missing"
        )
    result = subprocess.run(
        [
            "openssl",
            "pkeyutl",
            "-verify",
            "-rawin",
            "-pubin",
            "-inkey",
            str(public_key),
            "-in",
            str(root / SIGNED_MANIFEST),
            "-sigfile",
            str(signature),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip().splitlines()
        raise ValueError(
            "{} does not verify against {}: {}".format(
                SIGNATURE, public_key, detail[-1] if detail else "no output"
            )
        )
    return True


def verify(root, public_key=PUBLIC_KEY):
    listed = [
        verify_manifest(root, manifest, algorithm)
        for manifest, algorithm in MANIFESTS
    ]
    if listed[0] != listed[1]:
        raise ValueError(
            "SHA256SUMS and SHA512SUMS list different files: {}".format(
                sorted(listed[0] ^ listed[1])
            )
        )
    return verify_signature(root, public_key)


if __name__ == "__main__":
    signed = verify(Path(sys.argv[1] if len(sys.argv) > 1 else "."))
    print(
        "checksums verified; SHA512SUMS signature "
        + ("verified" if signed else "not provisioned")
    )

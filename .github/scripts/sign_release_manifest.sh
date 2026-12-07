#!/usr/bin/env bash
# Sign the release manifest with the release ML-DSA-87 key.
#
#   RELEASE_MLDSA87_KEY=<PEM private key> \
#     sign_release_manifest.sh [manifest] [public-key]
#
# Writes <manifest>.sig, a detached ML-DSA-87 signature (FIPS 204) over the
# manifest's exact bytes. ML-DSA signs the message directly, so no digest is
# involved.
#
# The committed public key is the switch. With no public key in the tree,
# nothing is signed and the script succeeds. Once the public key is
# committed, a missing or mismatched private key fails the release, so a
# lost secret never ships an unsigned release without notice.
# packaging/release-signing/README.md covers how to provision the key pair.
set -euo pipefail

manifest="${1:-SHA512SUMS}"
public="${2:-packaging/release-signing/cronstable-release-mldsa87.pub.pem}"
signature="$manifest.sig"

if [ ! -f "$manifest" ]; then
    echo "::error::$manifest is missing; nothing to sign" >&2
    exit 1
fi

if [ ! -f "$public" ]; then
    if [ -n "${RELEASE_MLDSA87_KEY:-}" ]; then
        echo "::error::RELEASE_MLDSA87_KEY is set but $public is not committed. Commit the public key so that a release can be verified." >&2
        exit 1
    fi
    echo "::notice::No release signing key is provisioned ($public is absent), so $manifest ships unsigned."
    exit 0
fi

if [ -z "${RELEASE_MLDSA87_KEY:-}" ]; then
    echo "::error::$public is committed, so every release is signed, but the RELEASE_MLDSA87_KEY secret is empty." >&2
    exit 1
fi

# Each openssl answer is captured whole before it is searched. A pipeline
# into a reader that exits at its first match can end openssl with SIGPIPE,
# which pipefail reports as a failure.
algorithms="$(openssl list -signature-algorithms 2>/dev/null || true)"
if ! grep -qi 'ML-DSA-87' <<<"$algorithms"; then
    echo "::error::$(openssl version) has no ML-DSA-87; signing needs OpenSSL 3.5 or later." >&2
    exit 1
fi

# OpenSSL reads the public half out of a private key without complaint, so
# the committed file must be a PEM public key and hold nothing else.
IFS= read -r first_line < "$public" || true
if [ "${first_line%$'\r'}" != "-----BEGIN PUBLIC KEY-----" ] \
    || grep -q 'PRIVATE KEY' "$public"; then
    echo "::error::$public is not a PEM public key. If it holds a private key, that key is exposed: remove it and provision a new key pair." >&2
    exit 1
fi

description="$(openssl pkey -pubin -in "$public" -noout -text 2>/dev/null || true)"
case "${description%%$'\n'*}" in
    *ML-DSA-87*) ;;
    *)
        echo "::error::$public is not an ML-DSA-87 public key." >&2
        exit 1
        ;;
esac

umask 077
key="$(mktemp)"
trap 'rm -f "$key"' EXIT
printf '%s\n' "$RELEASE_MLDSA87_KEY" > "$key"

# The secret must be the private half of the committed public key.
fingerprint() {
    openssl dgst -sha512 -r | cut -d ' ' -f 1
}
if ! derived="$(openssl pkey -in "$key" -pubout -outform DER 2>/dev/null | fingerprint)"; then
    echo "::error::RELEASE_MLDSA87_KEY is not a readable PEM private key." >&2
    exit 1
fi
committed="$(openssl pkey -pubin -in "$public" -outform DER | fingerprint)"
if [ "$derived" != "$committed" ]; then
    echo "::error::RELEASE_MLDSA87_KEY is not the private half of $public." >&2
    exit 1
fi

openssl pkeyutl -sign -rawin -inkey "$key" -in "$manifest" -out "$signature"
openssl pkeyutl -verify -rawin -pubin -inkey "$public" \
    -in "$manifest" -sigfile "$signature"
echo "signed $manifest with the ML-DSA-87 key $committed"

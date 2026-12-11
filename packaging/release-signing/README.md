# Release manifest signing

Each release carries two checksum manifests: `SHA256SUMS` and `SHA512SUMS`.
They list the wheel, the source distribution, every binary, and every package.
The release workflow signs `SHA512SUMS` with ML-DSA-87
([FIPS 204](https://csrc.nist.gov/pubs/fips/204/final)) and attaches the
detached signature as `SHA512SUMS.sig`. SHA-512 and ML-DSA-87 are both CNSA 2.0
algorithms.

The public key lives in this directory as `cronstable-release-mldsa87.pub.pem`.
That file is the switch:

- With no public key in the tree, the workflow signs nothing and the release
  ships both manifests unsigned.
- With the public key committed, every release must be signed. A missing
  `RELEASE_MLDSA87_KEY` secret, or one that is not the private half of the
  committed key, fails the release before anything is published.

The file holds a PEM public key and nothing else. OpenSSL reads the public
half out of a private key, so the workflow and the test suite both refuse a
private key at that path.

## Provision the key pair

You need OpenSSL 3.5 or later. Generate the key pair on a machine you trust,
and keep the private key off shared disks:

```shell
openssl genpkey -algorithm ML-DSA-87 -out cronstable-release-mldsa87.key.pem
openssl pkey -in cronstable-release-mldsa87.key.pem -pubout \
    -out packaging/release-signing/cronstable-release-mldsa87.pub.pem
```

Then do these three things:

1. Store the contents of `cronstable-release-mldsa87.key.pem`, line breaks
   included, as the repository secret `RELEASE_MLDSA87_KEY`. The GitHub CLI
   reads the file as it is:
   `gh secret set RELEASE_MLDSA87_KEY < cronstable-release-mldsa87.key.pem`.
2. Commit `packaging/release-signing/cronstable-release-mldsa87.pub.pem`.
3. Move the private key file to offline storage, and delete the working copy.

Publish the public key's fingerprint somewhere other than the repository, such
as the project website, so that a user can check the key they downloaded:

```shell
openssl pkey -pubin -in packaging/release-signing/cronstable-release-mldsa87.pub.pem \
    -outform DER | openssl dgst -sha512
```

## How the workflow uses the key

`release-prepare` writes `SHA512SUMS` and runs
`.github/scripts/sign_release_manifest.sh`. The script checks that the secret
matches the committed public key, signs the manifest, and verifies the
signature it wrote. The secret is in the environment of that one step.

`release` runs `.github/scripts/verify_release_checksums.py` before it
publishes anything. The script checks every prepared file against both
manifests and checks the signature against the committed public key.

## Verify a release

Download `SHA512SUMS`, `SHA512SUMS.sig`, and the files you want to check from
the release. Take the public key from this directory at the release's tag.

```shell
openssl pkeyutl -verify -rawin -pubin \
    -inkey cronstable-release-mldsa87.pub.pem \
    -in SHA512SUMS -sigfile SHA512SUMS.sig
sha512sum --check --ignore-missing SHA512SUMS
```

The first command prints `Signature Verified Successfully`. The second prints
`OK` for each file you downloaded.

## Rotate the key

Generate a new key pair, replace the secret, and commit the new public key in
the same change. Releases made before the change verify against the public key
at their own tag.

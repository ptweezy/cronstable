# Cryptographic inventory

This page lists every place where cronstable uses a cryptographic algorithm:
the algorithm, the library that runs it, and what it protects. Use it to
assess a deployment against a policy such as the NSA's Commercial National
Security Algorithm Suite 2.0 (CNSA 2.0), or to plan a migration.

cronstable holds no validation, certification, or NSA approval. The modules
that run the algorithms come from your platform (see
[libraries and modules](#libraries-and-modules)).

**On this page:**
[Libraries and modules](#libraries-and-modules) ·
[TLS](#tls) ·
[Push notifications](#push-notifications) ·
[Identifiers and integrity digests](#identifiers-and-integrity-digests) ·
[Tokens and random values](#tokens-and-random-values) ·
[Hashes outside a security role](#hashes-outside-a-security-role) ·
[Release artifacts](#release-artifacts) ·
[How the inventory is checked](#how-the-inventory-is-checked)

## Libraries and modules

cronstable implements no cryptographic primitive. Every operation runs in one
of these libraries:

| Library | Used for | Where the code comes from |
| --- | --- | --- |
| OpenSSL, through Python's `ssl`, `hashlib`, and `hmac` | TLS, SHA-256, and MD5 | The OpenSSL that the Python interpreter links: the system's OpenSSL on a distribution Python and in the container images, or the copy inside a standalone binary |
| The operating system's random generator, through `os.urandom` and `secrets` | Tokens, salts, and run IDs | The kernel |
| `cryptography` (optional) | The `xwing` push suite | The wheel from PyPI, which bundles its own OpenSSL, or a source build |
| PyNaCl (optional) | The `x25519` push suite | The wheel from PyPI, which bundles libsodium |
| BLAKE2b, through Python's `hashlib` | Change detection for configuration files | The Python interpreter's own BLAKE2, or OpenSSL's on a Python that serves `hashlib` from OpenSSL alone, such as RHEL's in FIPS mode |

A deployment that needs a FIPS 140-3 validated module chooses a Python that
links one. The `fips-mode` job of the [release pipeline](Release-Pipeline)
runs cronstable's hash calls and a TLS handshake on RHEL 9's Python with
OpenSSL in FIPS mode. The `cryptography` wheels from PyPI bundle an OpenSSL
that is separate from the system's module, so the `xwing` push suite runs
outside a system FIPS module. A `cryptography` built from source against the
system OpenSSL uses that module.

## TLS

cronstable builds every TLS context with Python's `ssl` module and takes the
library's defaults for the protocol version, the cipher suites, the
key-establishment groups, and the signature algorithms. This applies to the
web listener and the job API, the cluster peer channel, the etcd and
Kubernetes backends, the webhook and mail reporters, the push relay
connection, and the command-line clients.

| Parameter | What cronstable uses |
| --- | --- |
| Protocol | TLS 1.2 or later |
| Cipher suite | The library's default list |
| Key establishment | The library's default groups. With OpenSSL 3.5 or later on both sides, a handshake negotiates the hybrid group X25519MLKEM768, which combines X25519 with ML-KEM-768. |
| Handshake signature | The library's default list |
| Certificates | Any key and signature that the library verifies. You choose them when you issue the certificates. |

Two cronstable processes on OpenSSL 3.5 negotiate TLS 1.3 with
`TLS_AES_256_GCM_SHA384` and X25519MLKEM768.

The cluster peer channel requires a certificate from both sides. See
[listener TLS](Listener-TLS) for how each listener and client verifies
certificates.

cronstable generates no keys or certificates for TLS. The example script
`example/_shared/gen-certs.sh` makes RSA 2048-bit certificates for the
example clusters.

Two integrations make TLS connections through their own libraries: the Sentry
reporter and the official Kubernetes client. Both follow their library's
defaults.

## Push notifications

The daemon encrypts each alert to the public key of a paired device. The
suite belongs to the device's pairing. The
[relay protocol](https://github.com/ptweezy/cronstable/blob/main/docs/relay-protocol.md)
defines each construction.

| Suite | Algorithms | Library |
| --- | --- | --- |
| `x25519` | libsodium sealed box: X25519 and XSalsa20-Poly1305 | PyNaCl |
| `xwing` | X-Wing: ML-KEM-768 and X25519, sealed with HPKE | `cryptography` |

The relay sees up to two identifiers for each alert, `collapseId` and
`flapId`. Each is the first 32 hex characters of a SHA-256 digest over a salt
and the alert's identity. The salt is 128 bits from the operating system.

A device key's fingerprint, which an operator compares against the one the
app shows, is the first 12 hex characters of the SHA-256 digest of the key.

See [push notifications](Push-Notifications).

## Identifiers and integrity digests

| Item | Hash | Details |
| --- | --- | --- |
| Job-set ID, the agreement key for cluster peers | SHA-256 | [Job-set ID](Job-Set-ID) |
| Artifact and XCom payloads | SHA-256, which is also the address of the payload's blob in the store | [Durable state](Durable-State) |

## Tokens and random values

Every token and random identifier that cronstable generates comes from the
operating system's random generator:

| Value | Size |
| --- | --- |
| The bearer token of each run, for the job API | 256 bits |
| Run IDs and request IDs | 128 bits |
| The push salt | 128 bits |

cronstable compares a presented bearer token against the expected one in
constant time (`hmac.compare_digest`). The tokens in `web.authToken` and
`web.authTokens` are yours to generate. Use 256 bits from a random generator,
for example `openssl rand -hex 32`.

cronstable stores no passwords and derives no keys from passwords.

## Hashes outside a security role

These hashes place work, name things, and detect changes. None of them
protects a secret or authenticates a peer. Each call passes its data and
`usedforsecurity=False`, and no other argument. RHEL's Python in FIPS mode
runs a call of that form, and it refuses a BLAKE2 call that names a digest
size.

| Use | Hash |
| --- | --- |
| The slot of an `H` schedule field ([hashed schedules](Hashed-Schedules)) | SHA-256 |
| Rendezvous hashing, which assigns a job to a cluster node | SHA-256 |
| HTTP `ETag` values for the API, the dashboard, and peer gossip | SHA-256 |
| Element IDs in a status badge, and event UIDs in a calendar feed | SHA-256 |
| File names in the state store for names too long for a file system | SHA-256 |
| The per-job digest, which detects a changed job definition | SHA-256 |
| Keys for pool queue entries and for a DAG run that a request ID names | SHA-256 |
| The digest of a recovery plan | SHA-256 |
| Change detection for configuration files | BLAKE2b, the first 128 bits of the digest |
| The color seed of a job in the terminal dashboard | MD5 |

## Release artifacts

| Item | Algorithm | Notes |
| --- | --- | --- |
| `SHA256SUMS` | SHA-256 | Published with every release. The package managers read it. |
| `SHA512SUMS` | SHA-512 | Published with every release, over the same files. |
| `SHA512SUMS.sig` | ML-DSA-87 (FIPS 204), a detached signature over `SHA512SUMS` | Published with every release. The public key is `packaging/release-signing/cronstable-release-mldsa87.pub.pem`. |
| Windows binaries and installers | Authenticode | The signing service chooses the algorithms. |
| macOS binaries | Apple code signing and notarization | Apple chooses the algorithms. |
| PyPI uploads | PyPI Trusted Publishing | PyPI and GitHub choose the algorithms. |
| Container images | SHA-256 digests | The OCI image format fixes the hash. |
| Homebrew, Scoop, and winget manifests | SHA-256 | Each manifest format fixes the hash. |

The last five rows use algorithms that the project can't change. SHA-512 and
ML-DSA-87 are both CNSA 2.0 algorithms. To verify a download with those two
alone, check the ML-DSA-87 signature of `SHA512SUMS`, and then check the file
against `SHA512SUMS`. See
[verify a release](Release-Pipeline#verify-a-release).

## How the inventory is checked

- `tests/test_hash_inventory.py` reads the package's source. It fails when a
  hash call outside its table of security hashes, which mirrors this page,
  lacks `usedforsecurity=False`. It also fails when a security hash names an
  algorithm other than the ones the table lists for it, when the package
  reaches a hash by any route other than `hashlib.<name>`, and when a hash
  call passes an argument other than its data and `usedforsecurity`.
- The `fips-mode` job runs the hash and TLS call paths on an OpenSSL FIPS
  provider.
- `tests/test_release_manifest.py` signs and verifies a release manifest with
  a throwaway ML-DSA-87 key.

# Cryptographic inventory

This page lists every place where cronstable uses a cryptographic algorithm:
the algorithm, the library that runs it, and how the choice changes under a
[cryptographic profile](Cryptographic-Profiles). Use it to assess a
deployment against a policy such as the NSA's Commercial National Security
Algorithm Suite 2.0 (CNSA 2.0), or to plan a migration.

Under the `cnsa2` profile, the algorithms that cronstable selects are CNSA 2.0
algorithms: ML-KEM-1024, ML-DSA-87, AES-256, and SHA-384. That is a statement
about algorithm selection. cronstable holds no validation, certification, or
NSA approval, and the modules that run the algorithms come from your platform
(see [libraries and modules](#libraries-and-modules)).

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
| OpenSSL, through Python's `ssl`, `hashlib`, and `hmac` | TLS, SHA-256, SHA-384, and HMAC | The OpenSSL that the Python interpreter links: the system's OpenSSL on a distribution Python and in the container images, or the copy inside a standalone binary |
| The operating system's random generator, through `os.urandom` and `secrets` | Tokens, salts, and run IDs | The kernel |
| `cryptography` (optional) | The `xwing` and `mlkem1024` push suites | The wheel from PyPI, which bundles its own OpenSSL, or a source build |
| PyNaCl (optional) | The `x25519` push suite | The wheel from PyPI, which bundles libsodium |

A deployment that needs a FIPS 140-3 validated module chooses a Python that
links one. The `fips-mode` job of the [release pipeline](Release-Pipeline)
runs cronstable's hash calls and a TLS handshake on RHEL 9's Python with
OpenSSL in FIPS mode. Two limits apply:

- The `cryptography` wheels from PyPI bundle an OpenSSL that is separate from
  the system's module, so the push suites run outside a system FIPS module.
  A `cryptography` built from source against the system OpenSSL uses that
  module.
- A restricted profile needs Python 3.15 or later with OpenSSL 3.5 or later
  (see [runtime requirements](Cryptographic-Profiles#runtime-requirements)).
  Whether a validated module with ML-KEM-1024 and ML-DSA-87 exists for your
  platform is a question for the platform's vendor.

## TLS

`cronstable/tlsutil.py` applies the active profile to every TLS context that
cronstable uses: the web listener and the job API, the cluster peer channel,
the etcd and Kubernetes backends, the webhook and mail reporters, the push
relay connection, and the command-line clients.

| | `default` | `cnsa2` | `cnsa2-transition` |
| --- | --- | --- | --- |
| Protocol | The library's default, TLS 1.2 or later | TLS 1.3 | TLS 1.3 |
| Cipher suite | The library's default list | `TLS_AES_256_GCM_SHA384` | `TLS_AES_256_GCM_SHA384` |
| Key establishment | The library's default groups. With OpenSSL 3.5 or later on both sides, a handshake negotiates the hybrid group X25519MLKEM768, which combines X25519 with ML-KEM-768. | ML-KEM-1024 | ML-KEM-1024 or SecP384r1MLKEM1024 |
| Handshake signature | The library's default list | ML-DSA-87 | ML-DSA-87, ECDSA P-384 with SHA-384, or RSA-PSS with SHA-384 or SHA-512 |
| Certificate keys | Any that the library verifies | ML-DSA-87 | ML-DSA-87, ECDSA P-384, or RSA of 3072 bits or more |
| Certificate signatures | Any that the library verifies | ML-DSA-87 | ML-DSA-87, ECDSA with SHA-384, or RSA (PKCS #1 or PSS) with SHA-384 or SHA-512 |

The two certificate rows apply to every certificate in a peer's chain, the
trust anchor included. You choose the keys and signatures when you issue
the certificates.

Under the `default` profile, two cronstable processes on OpenSSL 3.5
negotiate TLS 1.3 with `TLS_AES_256_GCM_SHA384` and X25519MLKEM768.

Under every profile, the cluster peer channel requires a certificate from
both sides. See [listener TLS](Listener-TLS) for how each listener and client
verifies certificates.

cronstable generates no keys or certificates for TLS. The example script
`example/_shared/gen-certs.sh` makes ECDSA P-384 certificates signed with
SHA-384, or ML-DSA-87 certificates with `CERT_ALG=mldsa87`.

Two integrations make TLS connections outside these contexts: the Sentry
reporter and the official Kubernetes client. Both follow their own library's
defaults, and a restricted profile
[refuses them](Cryptographic-Profiles#refused-integrations).

## Push notifications

The daemon encrypts each alert to the public key of a paired device. The
suite belongs to the device's pairing. The
[relay protocol](https://github.com/ptweezy/cronstable/blob/main/docs/relay-protocol.md#suites)
defines each construction.

| Suite | Algorithms | Library | Profiles |
| --- | --- | --- | --- |
| `x25519` | libsodium sealed box: X25519 and XSalsa20-Poly1305 | PyNaCl | `default` |
| `xwing` | X-Wing: ML-KEM-768 and X25519, sealed with HPKE | `cryptography` | `default` |
| `mlkem1024` | HPKE (RFC 9180) with ML-KEM-1024, HKDF-SHA384, and AES-256-GCM | `cryptography` | Every profile, and the only suite under a restricted one |

The relay sees up to two identifiers for each alert, `collapseId` and
`flapId`, each 32 hex characters:

| | `default` | `cnsa2` and `cnsa2-transition` |
| --- | --- | --- |
| Construction | SHA-256 over the salt and the identity | HMAC-SHA-384 over the identity, keyed with the salt |
| Salt | 128 bits from the operating system | 256 bits from the operating system |

A device key's fingerprint, which an operator compares against the one the app
shows, follows the key's suite: the first 24 hex characters of SHA-384 for an
`mlkem1024` key, and the first 12 hex characters of SHA-256 for the other
suites.

See [push notifications](Push-Notifications).

## Identifiers and integrity digests

| Item | `default` | `cnsa2` and `cnsa2-transition` | Details |
| --- | --- | --- | --- |
| Job-set ID, the agreement key for cluster peers | SHA-256 (`v1:`) | SHA-384 (`v2:`) | [Job-set ID](Job-Set-ID) |
| Artifact and XCom payload integrity | The SHA-256 address of the blob | The SHA-256 address, and a SHA-384 digest in the record | [Durable state](Durable-State) |

The SHA-256 blob address locates a payload in the store under every profile.
Under a restricted profile, the SHA-384 digest is the integrity control. The
daemon checks it on every read of the record, and `cronstable artifact get`
and `cronstable xcom pull` check the bytes they receive against the digest
that the daemon sends.

## Tokens and random values

Every token and random identifier that cronstable generates comes from the
operating system's random generator:

| Value | Size |
| --- | --- |
| The bearer token of each run, for the job API | 256 bits |
| Run IDs and request IDs | 128 bits |
| The push salt | 128 bits, or 256 bits under a restricted profile |

cronstable compares a presented bearer token against the expected one in
constant time (`hmac.compare_digest`). The tokens in `web.authToken` and
`web.authTokens` are yours to generate. Use 256 bits from a random generator,
for example `openssl rand -hex 32`.

cronstable stores no passwords and derives no keys from passwords.

## Hashes outside a security role

These hashes place work, name things, and detect changes. None of them
protects a secret or authenticates a peer, so they stay the same under every
profile, and stored state stays readable when a profile changes. Every one
is SHA-256, so SHA-256 and SHA-384 are cronstable's only hash algorithms,
and a FIPS provider has both. Each call passes its data and no other
argument, the same form as the hashes in a security role. On a Python whose
OpenSSL is in FIPS mode, the FIPS provider computes each of cronstable's
hash calls.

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
| Change detection for configuration files | SHA-256, the first 128 bits of the digest |
| The position of a job's dot on the terminal dashboard's zen screensaver | SHA-256 |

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
  hash outside its table of security hashes, which mirrors this page, names
  an algorithm other than SHA-256. It also fails when a place in that table
  takes no hash or names algorithms other than the ones the table lists for
  it, when the package reaches a hash by any route other than
  `hashlib.<name>`, and when a hash call passes an argument other than its
  data.
- `tests/test_crypto_profile.py` completes real handshakes under each profile
  and checks the negotiated version, cipher suite, group, and signature
  algorithm.
- `tests/test_push_vectors_mlkem1024.py` checks the `mlkem1024` construction
  against a frozen test vector. It checks the key schedule that opens the
  vector against the test vector that
  [draft-ietf-hpke-pq](https://datatracker.ietf.org/doc/draft-ietf-hpke-pq/)
  publishes for the same ciphersuite.
- The `fips-mode` job runs the hash and TLS call paths on an OpenSSL FIPS
  provider.
- `tests/test_release_manifest.py` signs and verifies a release manifest with
  a throwaway ML-DSA-87 key.

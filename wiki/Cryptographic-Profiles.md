# Cryptographic profiles

A cryptographic profile names the set of algorithms that a cronstable process
uses. The `default` profile takes each library's defaults. The `cnsa2` and
`cnsa2-transition` profiles hold the daemon and its command-line clients to
the algorithms of the NSA's Commercial National Security Algorithm Suite 2.0
(CNSA 2.0): ML-KEM-1024, ML-DSA-87, AES-256, and SHA-384.

A profile restricts the algorithms of the encryption you configure. A listener
or connection that you configure as plaintext stays plaintext under every
profile. A profile also selects algorithms and says nothing about the
cryptographic module that runs them (see
[what a profile leaves to you](#what-a-profile-leaves-to-you)).

The [cryptographic inventory](Cryptographic-Inventory) lists every algorithm
that cronstable uses, and where.

**On this page:**
[The profiles](#the-profiles) ·
[Set the profile](#set-the-profile) ·
[Runtime requirements](#runtime-requirements) ·
[TLS](#tls) ·
[Refused integrations](#refused-integrations) ·
[Push notifications](#push-notifications) ·
[Hashes and identifiers](#hashes-and-identifiers) ·
[Clusters](#clusters) ·
[Turn a profile on](#turn-a-profile-on) ·
[What a profile leaves to you](#what-a-profile-leaves-to-you) ·
[Troubleshooting](#troubleshooting)

## The profiles

| Profile | Use it when |
| --- | --- |
| `default` | You want each library's defaults, which interoperate with any current TLS peer. This is the profile of a configuration with no `crypto` section. |
| `cnsa2` | Every peer supports ML-KEM-1024 and every certificate is ML-DSA-87. This profile follows the CNSA 2.0 profile for TLS 1.3 ([draft-becker-cnsa2-tls-profile](https://datatracker.ietf.org/doc/draft-becker-cnsa2-tls-profile/)). |
| `cnsa2-transition` | Every peer supports ML-KEM-1024, and your certificate authority issues ECDSA P-384 or RSA certificates. |

The two restricted profiles differ in TLS only:

| | `cnsa2` | `cnsa2-transition` |
| --- | --- | --- |
| Protocol | TLS 1.3 | TLS 1.3 |
| Cipher suite | `TLS_AES_256_GCM_SHA384` | `TLS_AES_256_GCM_SHA384` |
| Key establishment | ML-KEM-1024 | ML-KEM-1024, or the hybrid SecP384r1MLKEM1024 ([RFC 10024](https://www.rfc-editor.org/rfc/rfc10024)) |
| Handshake signatures | ML-DSA-87 | ML-DSA-87, ECDSA on P-384 with SHA-384, or RSA-PSS with SHA-384 or SHA-512 |
| Certificate keys | ML-DSA-87 | ML-DSA-87, ECDSA P-384, or RSA of 3072 bits or more |
| Certificate signatures | ML-DSA-87 | ML-DSA-87, ECDSA with SHA-384, or RSA (PKCS #1 or PSS) with SHA-384 or SHA-512 |

Under `cnsa2-transition`, two peers that both hold ML-DSA-87 certificates
negotiate the same parameters as under `cnsa2`, because the CNSA 2.0
algorithms come first in each list.

Outside TLS, the two restricted profiles behave the same:

| Area | `default` | `cnsa2` and `cnsa2-transition` |
| --- | --- | --- |
| Push encryption | `x25519`, `xwing`, or `mlkem1024`, as each device paired | `mlkem1024` only |
| Push relay identifiers | SHA-256 with a 128-bit salt | HMAC-SHA-384 keyed with a 256-bit salt |
| Job-set ID | SHA-256 (`v1:`) | SHA-384 (`v2:`) |
| Artifact integrity | SHA-256 blob address | SHA-256 blob address, and a SHA-384 digest checked on every read |

## Set the profile

Name the profile in the `crypto` section of the configuration:

```yaml
crypto:
  profile: cnsa2
```

A configuration holds at most one `crypto` section across the main file and
its includes.

A process with no `crypto` section takes the profile from the
`CRONSTABLE_CRYPTO_PROFILE` environment variable, and runs under `default`
when the variable is unset or blank. This is how the command-line clients
(`cronstable pair`, `cronstable tui`, `cronstable mcp`, and the
[job-facing commands](CLI-Reference#job-facing-state-commands) such as
`cronstable artifact`) learn the profile. The daemon sets the variable in the
environment of every run it starts, so a job-facing command inside a run
reaches the job API under the daemon's profile with no setup. In the daemon,
the `crypto` section outranks the variable, and each run receives the profile
that the daemon runs under.

An unknown profile name stops the process with an error that lists the three
names. A misspelled name never reads as `default`.

The daemon keeps the profile it started with. A reload whose configuration
names a different profile is refused as a configuration error, and the daemon
keeps running on its earlier configuration. Restart cronstable to change the
profile.

## Runtime requirements

A restricted profile needs Python 3.15 or later with OpenSSL 3.5 or later.
Python 3.15 is the first release that selects TLS groups and signature
algorithms and reports the ones a handshake negotiated. OpenSSL 3.5 is the
first release with ML-KEM-1024 and ML-DSA-87.

The container images carry such a runtime. A standalone binary carries the
Python and OpenSSL of its build, and the binaries for legacy platforms that
build on Python 3.11 run under the `default` profile only. A pip install uses
the Python it is installed into.

To check an install, validate a configuration with the profile named in the
environment:

```shell
CRONSTABLE_CRYPTO_PROFILE=cnsa2 cronstable --validate-config -c /etc/cronstable/config.yaml
```

On a runtime that can't enforce the profile, validation fails and the message
names the Python and OpenSSL versions it found. The daemon refuses to start in
the same way, so a daemon under a restricted profile never negotiates TLS
parameters outside it.

Push under a restricted profile also needs `cryptography` 50.0.2 or later
(see [push notifications](#push-notifications)).

## TLS

Under a restricted profile, every TLS context that cronstable builds takes the
profile's parameters from [the table of profiles](#the-profiles):

- The web listener (`web.tls`) and the per-run job API
- The cluster peer channel, on both the listening and the calling side
- The etcd and Kubernetes lease backends
- The webhook and mail reporters, and the push relay connection
- The command-line clients

After each handshake, cronstable reads what the connection negotiated and
every certificate in the peer's chain: the certificates that the peer sent,
and the ones that the TLS library took from your trust store to verify them,
which include the trust anchor. A connection outside the profile is closed
before any application data moves, and the error names the parameter that was
outside the profile.

A certificate authority's own certificate counts, for its key and for its
signature. Under `cnsa2-transition`, for example, a P-384 certificate that a
P-256 authority issued is refused, and so is a chain to a P-384 root that
signed itself with SHA-256.

cronstable also reads the key and signature algorithms of each certificate
file that it loads. A certificate outside the profile keeps that listener or
client from starting. This applies to the certificate you present and to every
certificate in its chain file. See
[certificates under a cryptographic profile](Listener-TLS#certificates-under-a-cryptographic-profile)
for the `openssl` commands that make ML-DSA-87 certificates. The example
clusters make them with `CERT_ALG=mldsa87` (see `example/_shared/README`).

A server that offers neither ML-KEM-1024 nor, under `cnsa2-transition`, the
hybrid group fails the handshake. Check each endpoint before you turn a
profile on: the webhook receivers, the SMTP server, the push relay, the etcd
endpoints, and the Kubernetes API server.

Under a restricted profile, the webhook reporter and the push relay
connection leave an HTTP redirect unfollowed and report the delivery as
failed. A redirect can name an `http://` address, and a request that follows
it there leaves TLS. Set each URL to the address that answers. The other
clients follow no redirect under any profile.

## Refused integrations

Two integrations open TLS connections through libraries that take no context
from cronstable, so no profile can cover them. A configuration that combines
either with a restricted profile fails to load:

| Integration | Use instead |
| --- | --- |
| The Sentry reporter (`report.sentry`) | A webhook reporter, which runs under the profile |
| The official Kubernetes client (`cluster.kubernetes.clientLibrary: library`) | `clientLibrary: http` or `auto`, which use the built-in transport |

## Push notifications

A restricted profile permits one push suite, `mlkem1024`: HPKE with
ML-KEM-1024, HKDF-SHA384, and AES-256-GCM. The daemon advertises and seals no
other suite, and a device paired under `x25519` or `xwing` receives no alerts
until it pairs again. The identifiers that the relay sees are HMAC-SHA-384
values keyed with a 256-bit salt, and the daemon replaces a shorter stored
salt the first time it runs under the profile.

See
[the `mlkem1024` suite and cryptographic profiles](Push-Notifications#the-mlkem1024-suite-and-cryptographic-profiles)
for the pairing order that moves a fleet without a gap in alerting.

## Hashes and identifiers

Under a restricted profile, the hashes that do a security job are SHA-384:

- The [job-set ID](Job-Set-ID#scheme-versioning-and-platform-caveats) takes
  the `v2:` scheme. Turning a profile on changes the ID once, which has the
  same effect as any other change to the job set. On a lease cluster, for
  example, a Leader `@reboot` job runs again under the new ID.
- Each [artifact](Durable-State) record carries a SHA-384 digest of its
  payload, and every read checks it. A record published under the `default`
  profile has no such digest and is served as stored.
- Push relay identifiers and the fingerprint of an `mlkem1024` device key
  (see [push notifications](#push-notifications)).

The other hashes in cronstable place work, name files, and detect changes.
They stay as they are under every profile. The
[cryptographic inventory](Cryptographic-Inventory#hashes-outside-a-security-role)
lists them.

## Clusters

Run every node of a cluster under the same profile. Nodes under different
profiles disagree in three ways:

- The peer channel fails its handshake, so the nodes read each other as
  unreachable.
- A peer on another job-set ID scheme reads as `drifted`.
- Nodes that share a push device registry derive different relay identifiers
  for the same alert, so the relay can't deduplicate an alert that two nodes
  report.

Because the daemon keeps its profile until it restarts, change the profile on
every node in one maintenance window.

## Turn a profile on

1. Check the runtime on every host with
   [the validation command](#runtime-requirements).
2. Issue certificates that the profile accepts, from a certificate authority
   whose own certificate the profile accepts. Install them for the web
   listener, the cluster, and each client.
3. Confirm that every TLS endpoint the daemon calls offers TLS 1.3 with
   ML-KEM-1024.
4. Replace the [refused integrations](#refused-integrations).
5. Pair every push device under `mlkem1024` while the daemon still runs the
   `default` profile.
6. Set `crypto.profile` on every node, then restart the nodes together.
7. Read the log of each daemon. It reports the profile at startup, and it
   names each paired device that the profile leaves without alerts.

## What a profile leaves to you

- A web listener with no `web.tls`, an `http://` webhook, and an SMTP session
  with TLS turned off carry no encryption under any profile. Configure TLS
  for each one.
- A profile selects CNSA 2.0 algorithms. Whether the module that runs them
  holds a FIPS 140-3 validation depends on the OpenSSL that your Python links
  and on your platform. cronstable holds no validation or NSA approval of its
  own. The `cryptography` wheels from PyPI bundle their own OpenSSL, apart
  from the system's. See
  [libraries and modules](Cryptographic-Inventory#libraries-and-modules).
- cronstable writes the state store and the device registry as plain files.
  Encrypt the volume that holds them.
- A profile covers cronstable's own connections. The commands that your jobs
  run make their own choices.
- A reverse proxy, the push relay, and the companion app each need their own
  CNSA 2.0 configuration.

## Troubleshooting

| Message | Meaning |
| --- | --- |
| `crypto.profile: the cnsa2 cryptographic profile needs Python 3.15 or later` | The interpreter can't select or report TLS groups and signature algorithms. Run cronstable on Python 3.15 or later. |
| `needs an OpenSSL with ML-KEM-1024 and ML-DSA-87 (3.5 or later)` | Python links an older OpenSSL. The message ends with the versions it found. |
| `crypto.profile changed from default to cnsa2. A running daemon keeps the cryptographic profile it started with` | A reload named another profile. Restart cronstable. |
| `the cnsa2 cryptographic profile refuses the web listener certificate ...: its key is ECDSA P-384` | A certificate file holds an algorithm outside the profile. The message ends with the keys and signatures that the profile permits. |
| `the cnsa2 cryptographic profile refuses this connection: it negotiated the key-establishment group ...` | A completed handshake fell outside the profile, and cronstable closed the connection. Other forms of the message name the TLS version, the cipher suite, the handshake signature, or a certificate that the peer sent. |
| `... refuses this connection: the peer's certificate chain rests on a certificate outside the profile: its key is ECDSA P-256` | A certificate authority in the peer's chain holds a key or a signature outside the profile. The authority is often the trust anchor in your own CA file. Issue the chain again from an authority that the profile accepts. |
| `cannot use the cronstable server at ...: the cnsa2 cryptographic profile refuses this connection` | A command-line client completed a handshake outside the profile. `--cacert` and `--insecure` set what the client trusts, and neither changes what the profile permits. |
| `server returned HTTP 307, a redirect, which a restricted cryptographic profile leaves unfollowed` | A webhook receiver or the push relay answered with a redirect. Set the URL to the address that the redirect names. |
| `crypto.profile cnsa2 cannot cover the Sentry reporter` | See [refused integrations](#refused-integrations). |
| `crypto.profile cnsa2 cannot cover the official Kubernetes client` | See [refused integrations](#refused-integrations). |
| ``a `push:` section is configured under crypto.profile cnsa2 ... and this install cannot seal it`` | Install `cryptography` 50.0.2 or later. `cronstable --sealable-suites` prints the suites that an install can seal. |
| `names the unknown cryptographic profile` | `crypto.profile` or `CRONSTABLE_CRYPTO_PROFILE` holds a name other than `default`, `cnsa2`, or `cnsa2-transition`. |
| A webhook, mail, or relay delivery fails with a TLS handshake error | The server offers no key-establishment group that the profile permits. |

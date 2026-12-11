# Listener TLS

cronstable's HTTP listeners support TLS without a reverse proxy. Configure
`web.tls` to serve the dashboard, REST API, metrics, and MCP endpoint through
the `https://` entries in `web.listen`. Configure `state.jobApi.tls` to
encrypt connections to the job state API. The daemon then gives each job
the CA certificate it needs to verify that API's certificate.

Both configurations require a certificate and its private key. `web.tls`
also accepts a client CA for mutual TLS, which requires clients to present
certificates signed by that CA. Both use the shared helpers in
`cronstable/tlsutil.py`. The cluster has a separate configuration:
[`cluster.tls`](Clustering-and-Leader-Election#cluster-peer-attestation) is its
own mutual TLS configuration for peer connections.

**On this page:**
[When you want it](#when-you-want-it-and-when-you-do-not) ·
[Quickstart](#quickstart-an-https-dashboard) ·
[The `web.tls` block](#the-webtls-block) ·
[Mutual TLS](#mutual-tls-clientca) ·
[Certificate requirements](#certificate-requirements) ·
[Mixed listeners](#mixed-listeners-one-daemon-two-transports) ·
[The job state API over TLS](#the-job-state-api-over-tls) ·
[Client configuration](#client-configuration) ·
[Certificate rotation](#certificate-rotation) ·
[Troubleshooting](#troubleshooting)

## When you want it, and when you do not

Use `web.tls` when the dashboard or the API is reachable from anywhere that is
not this host: another machine on the network, a colleague's laptop, a CI
runner, a desktop MCP client. The API carries the bearer token
(`web.authToken`) in an `Authorization` header. On a routable interface, a
plaintext listener therefore puts that token, and every job name, command, and
captured output the API returns, on the wire in the clear.

You might not need listener TLS in these deployments:

* **A loopback-only dashboard on a single-user host.** Traffic to
  `http://127.0.0.1:8080` stays on the host. On a host with other local
  accounts, one of them can bind the port while the daemon is stopped, and a
  plaintext client then sends it the token. See
  [authentication](HTTP-API#authentication).
* **A `unix://` listener.** The socket lives in the host filesystem and
  [`web.socketMode`](HTTP-API#unix-socket-permissions) is its access control.
  `unix://` entries stay plaintext even when `web.tls` is set.
* **TLS already terminated in front.** If an ingress, a service mesh sidecar,
  or an nginx block already terminates TLS and forwards to a loopback `http://`
  listener, you can keep that setup. Use `web.tls` to terminate TLS in
  cronstable instead.

HTTPS with a server certificate authenticates the server to the client.
To authenticate callers, use
[`web.authToken`](HTTP-API#authentication) or
[mutual TLS](#mutual-tls-clientca).

## Quickstart: an HTTPS dashboard

### 1. Create a certificate with the required SANs

The certificate's subject alternative names (SANs) must include the names
or IP addresses that clients use. A DNS SAN for `localhost` doesn't match
`https://127.0.0.1:8443`; that URL requires an IP SAN. Include both forms
and any network hostname that clients use:

```shell
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-384 -sha384 \
  -days 365 -nodes \
  -keyout /etc/cronstable/tls/web.key \
  -out    /etc/cronstable/tls/web.pem \
  -subj   "/CN=cronstable" \
  -addext "subjectAltName=DNS:localhost,DNS:cronstable.internal,IP:127.0.0.1,IP:::1" \
  -addext "extendedKeyUsage=serverAuth"
chmod 600 /etc/cronstable/tls/web.key
```

`IP:::1` is the IPv6 loopback (the `IP:` prefix followed by `::1`). If you only
ever dial the host by address, drop the `DNS:cronstable.internal` entry. Add
more `DNS:`/`IP:` entries for every other name that will appear in a client's
URL. In production, issue the same shape of certificate from your own internal
CA or cert-manager instead of self-signing; cronstable only consumes the files.

### 2. Point `web.tls` at it

```yaml
web:
  listen:
    - https://0.0.0.0:8443
  tls:
    cert: /etc/cronstable/tls/web.pem
    key:  /etc/cronstable/tls/web.key
  authToken:
    fromEnvVar: CRONSTABLE_WEB_TOKEN
```

Before deploying, run `cronstable --validate-config`. It reports a missing
`key` for a configured `cert`, or an `https://` listener without a
certificate, before the daemon starts.

### 3. Point a client at it

For a self-signed certificate, pass the certificate file to clients as the
trust anchor. For a certificate issued by an internal CA, pass the issuing
CA's PEM file:

```shell
cronstable tui --url https://cronstable.internal:8443 \
               --cacert /etc/cronstable/tls/web.pem

# same four flags on the MCP bridge
cronstable mcp --url https://cronstable.internal:8443 \
               --cacert /etc/cronstable/tls/web.pem \
               --token-env CRONSTABLE_WEB_TOKEN --check
```

`curl` needs the same anchor: `curl --cacert /etc/cronstable/tls/web.pem
https://cronstable.internal:8443/status`. A browser shows a trust warning until
the CA is added to the operating system or browser trust store.

## The `web.tls` block

`web.listen` accepts three schemes. `https://` entries are served by the
`web.tls` material:

| Scheme | Transport | Notes |
| --- | --- | --- |
| `http://host:port` | plaintext | Host and port both required. |
| `https://host:port` | TLS from `web.tls` | Host and port both required. An omitted port is not defaulted; it is skipped with a warning. |
| `unix:///path` | plaintext | Filesystem socket; [`socketMode`](HTTP-API#unix-socket-permissions) is the access control. POSIX only. |

The block itself has three keys:

| Key | Default | Meaning |
| --- | --- | --- |
| `cert` | *(none)* | PEM certificate (with any intermediates) served on every `https://` listen address. Required together with `key`. |
| `key` | *(none)* | PEM private key for `cert`. Required together with `cert`. |
| `clientCa` | *(none)* | Trust anchor for **client** certificates. When set, the listener requires one, signed by this CA, on every `https://` connection. See [mutual TLS](#mutual-tls-clientca). |

The daemon builds one context per app start and shares it across every
`https://` site, so all of them serve the same certificate.

### What is validated, and when

These combinations are `ConfigError`s at parse time, which means
`cronstable --validate-config` catches them:

| Configuration | Why it is refused |
| --- | --- |
| `cert` without `key`, or `key` without `cert` | A server certificate cannot be served without its private key. |
| `clientCa` without `cert`/`key` | A listener cannot demand client certificates without serving one of its own. |
| `web.tls` set, but no `https://` in `listen` | The material would be silently ignored and the API served in cleartext. |
| `https://` in `listen`, but no `cert`/`key` | Those listeners have no certificate to serve and would be skipped at startup. |

**Whether the files exist is deliberately not checked at parse time.**
Configuration parsing touches no filesystem, `--validate-config` is often run
somewhere that is not the deployment target, and a Kubernetes-mounted secret
need not exist yet at first boot. The files are read when the listener starts.
If they do not load, the web API does **not** start; it is never downgraded to
plaintext. The daemon logs the error and retries on the next config reload,
which is at most a minute away.

## Mutual TLS: `clientCa`

Setting `clientCa` promotes the listener from "encrypted" to "encrypted and
caller-authenticated":

```yaml
web:
  listen:
    - https://0.0.0.0:8443
  tls:
    cert:     /etc/cronstable/tls/web.pem
    key:      /etc/cronstable/tls/web.key
    clientCa: /etc/cronstable/tls/client-ca.pem
```

On every `https://` connection, the client must now present a certificate that
chains to `client-ca.pem`. A client that presents nothing is refused during the
handshake, and so is a certificate from any other CA. There is no middle
setting: "optional client CA" means the *key* is optional, never that a
presented certificate is. A mode that completed the handshake for a client
presenting nothing would turn `clientCa` into a no-op for the operator who set
it precisely to authenticate callers.

**The CA file is the caller allowlist.** A server cannot do hostname
verification against a client, so the listener accepts *any* certificate that CA
has ever signed, with no further check on which one it is. Point `clientCa` at a
**dedicated CA that issues to cronstable clients only**, never at a shared
service-mesh or organization-wide CA. With an organizational CA, every workload
that CA admits can call the control API and start, pause, or reconfigure jobs.

Clients answer the requirement with `--client-cert` and `--client-key`:

```shell
cronstable tui --url https://cronstable.internal:8443 \
               --cacert      /etc/cronstable/tls/web.pem \
               --client-cert /etc/cronstable/tls/ops.pem \
               --client-key  /etc/cronstable/tls/ops.key
```

A client certificate must meet the
[certificate requirements](#certificate-requirements).

### mTLS satisfies the MCP token gate

`mcp.enabled` with no `web.authToken` on a routable listener is normally a
`ConfigError`. With no token, the web app installs no auth middleware at all, so
`/mcp` would be served unauthenticated. Plain `https://` does not change that
verdict, because encryption is not caller authentication.

`web.tls.clientCa` does change it. An mTLS listener authenticates its callers at
the transport, which is the same guarantee the gate already accepts from an
mTLS-terminating proxy. Therefore `mcp.enabled` on an `https://` listener with
`clientCa` set is allowed with no token. See [MCP](MCP) for the endpoint itself.

## Certificate requirements

cronstable verifies certificates in OpenSSL's strict X.509 mode on every
Python version, the mode that Python 3.13 and later use by default. That
covers client certificates on an mTLS listener, the job CLI's check of the
`state.jobApi` certificate, the `--cacert` checks of the terminal dashboard
and the other CLI clients, and the cluster's peer certificates. With OpenSSL
3.0 or later, strict mode requires the following:

- A CA certificate is marked as a CA (`basicConstraints=critical,CA:TRUE`),
  has a key usage that includes `keyCertSign`, and carries a Subject Key
  Identifier.
- A certificate that a CA issued carries an Authority Key Identifier that
  names the CA's key.

A Python linked to OpenSSL 1.1.1, such as the python3.11 package on RHEL 8 or
the python.org builds of Python 3.11.4 and earlier for Windows and macOS,
makes fewer of these checks. It accepts a certificate without an Authority
Key Identifier, and a CA certificate without a key usage extension, a
Subject Key Identifier, or a critical `basicConstraints`. To see which OpenSSL a Python links, run
`python -c "import ssl; print(ssl.OPENSSL_VERSION)"` with the Python that
runs cronstable.

As in Python 3.13, a chain may also end at an intermediate CA that the trust
file holds.

A self-signed certificate that a client trusts directly, such as the one from
the [quickstart](#quickstart-an-https-dashboard), needs neither. OpenSSL 3
adds both identifiers when it issues a certificate, but `openssl req -x509`
adds no key usage, so a CA made with that command alone fails. This recipe
makes a client CA and one client certificate for `clientCa` that pass:

```shell
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-384 -sha384 \
  -days 365 -nodes \
  -keyout client-ca.key -out client-ca.pem -subj "/CN=cronstable client CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-384 -nodes \
  -keyout ops.key -out ops.csr -subj "/CN=ops"
printf "extendedKeyUsage=clientAuth\nauthorityKeyIdentifier=keyid\n" > client.ext
openssl x509 -req -in ops.csr -CA client-ca.pem -CAkey client-ca.key \
  -CAcreateserial -out ops.pem -days 365 -sha384 -extfile client.ext
```

Pass `-sha384` to `openssl x509 -req` as well as to `openssl req`. Each
command picks its own digest, and `openssl x509 -req` signs with SHA-256
unless told otherwise.

To check a certificate the way cronstable does, pass `-x509_strict` to
`openssl verify`. Without it, `openssl verify` accepts certificates that
cronstable refuses:

```shell
openssl verify -x509_strict -CAfile client-ca.pem ops.pem
```

### Certificates under a cryptographic profile

The recipes on this page make ECDSA P-384 certificates signed with SHA-384.
The `default` and `cnsa2-transition` [cryptographic profiles](Cryptographic-Profiles)
accept them. The `cnsa2` profile accepts ML-DSA-87 certificates only, for the
certificate that a listener or client presents and for every certificate in
its chain. With OpenSSL 3.5 or later, replace the key options with
`-newkey mldsa87` and leave out the digest option, because ML-DSA takes none:

```shell
openssl req -x509 -newkey mldsa87 -days 365 -nodes \
  -keyout /etc/cronstable/tls/web.key \
  -out    /etc/cronstable/tls/web.pem \
  -subj   "/CN=cronstable" \
  -addext "subjectAltName=DNS:localhost,DNS:cronstable.internal,IP:127.0.0.1,IP:::1" \
  -addext "extendedKeyUsage=serverAuth"
```

Under a restricted profile, cronstable reads the key and signature
algorithms of each certificate file when it loads the file. A certificate
outside the profile keeps that listener or client from starting, and the
message names the file, the algorithm, and what the profile permits. After
each handshake, cronstable checks the peer's whole chain the same way, up to
and including the trust anchor in your CA file. See
[cryptographic profiles](Cryptographic-Profiles) for the full list.

## Mixed listeners: one daemon, two transports

`listen` is a list, and each entry becomes its own site on one runner, with its
own transport. So a single daemon can serve the same app plaintext on loopback
and over TLS on the routable interface:

```yaml
web:
  listen:
    - http://127.0.0.1:8080          # local curl, local tui, node-local scrapes
    - https://10.0.0.5:8443          # everything off-host
    - unix:///run/cronstable/web.sock   # plaintext, guarded by socketMode
  tls:
    cert: /etc/cronstable/tls/web.pem
    key:  /etc/cronstable/tls/web.key
  socketMode: "0660"
```

The `https://` entry is TLS, the `http://` and `unix://` entries are not, and
all three serve the same routes, dashboard, and metrics. A plaintext request to
the TLS port fails, as it should.

With `mcp.enabled` set, the MCP token gate reads the *routable* addresses. A
mixed list like this needs `web.authToken` (or `clientCa`) because of the
`10.0.0.5` entry, even though the loopback entry alone would not. Without
`mcp.enabled`, no listener requires a token.

## The job state API over TLS

`state.jobApi` is the endpoint jobs reach for [durable
state](Durable-State#job-facing-state): KV, cursors, artifacts, mutexes, and
run-scoped secrets. It defaults to an ephemeral loopback port, which needs no
TLS at all. When jobs run **off this host** and dial it across the network, it
needs TLS, because it serves per-run bearer tokens and staged job secrets.

```yaml
state:
  path: /var/lib/cronstable
  jobApi:
    listen: https://10.0.0.5:9000
    allowNonLoopbackBind: true
    tls:
      cert: /etc/cronstable/tls/state.pem
      key:  /etc/cronstable/tls/state.key
      ca:   /etc/cronstable/tls/internal-ca.pem
```

| Key | Default | Meaning |
| --- | --- | --- |
| `cert` | *(none)* | PEM certificate served on an `https://` listen address. Required together with `key`. |
| `key` | *(none)* | PEM private key for `cert`. Required together with `cert`. |
| `ca` | *(none)* | The **client-side trust anchor** handed to every job as `CRONSTABLE_STATE_CACERT`, so the job CLI can verify a certificate no public root signed. Counts as TLS material. Setting it without an `https://` listen is refused, because it would be injected into every job and used for nothing. |

`listen` accepts `https://host:port`, `http://host:port`, or a bare `host:port`
(a `unix://` path is refused; the job CLI speaks TCP only). The same
pairing rules as `web.tls` apply: `cert` and `key` together, TLS material with
no `https://` listen refused, an `https://` listen with no certificate refused.

Two rules are specific to this endpoint:

* **No wildcard host over `https://`.** `https://0.0.0.0:9000`,
  `https://[::]:9000`, and every other form that the host's socket layer
  reads as the unspecified address are `ConfigError`s. Jobs dial the
  address they are handed, and no certificate carries a SAN for "every
  interface", so every job would fail hostname verification. Name the
  interface explicitly (`https://10.0.0.5:9000`).
* **The advertised URL is the configured host**, not the bound one. A job
  receives `CRONSTABLE_STATE_URL=https://10.0.0.5:9000`, the address it can
  actually dial and the one the certificate covers. (The daemon uses the
  bound address for the ephemeral loopback default, where it is the right
  answer.)

`allowNonLoopbackBind` is required for any non-loopback `listen`. If you
pair it with a plaintext address, the daemon logs a warning at every load,
naming what crosses the network in cleartext. It is a warning and not an error.
Terminating TLS in front of the endpoint is still a valid answer.

### `ca` here is not `clientCa` there

The third key acts in the **opposite direction** in the two blocks:

| Key | Direction | What it does |
| --- | --- | --- |
| `web.tls.clientCa` | server verifies **clients** | Requires a client certificate signed by this CA. It is the caller allowlist. |
| `state.jobApi.tls.ca` | **jobs** verify the server | Path handed to jobs as `CRONSTABLE_STATE_CACERT` so they can verify the daemon's certificate. It authenticates nobody. |

The job state API deliberately **does not** support mutual TLS. The
per-run bearer token already authenticates the caller (it identifies which run
is calling, which a certificate would not), and requiring client certificates
would mean injecting client key material into every job's environment.

### `CRONSTABLE_STATE_CACERT`

When `state.jobApi.tls.ca` is set, the daemon adds one variable to every job's
environment alongside the existing `CRONSTABLE_STATE_*` set:

| Variable | Meaning |
| --- | --- |
| `CRONSTABLE_STATE_CACERT` | Path to the CA the job should verify the state endpoint against. Absent when `ca` is unset. |

**The job CLI picks it up with no configuration.** `cronstable state`,
`cronstable lock`, `cronstable secret`, and the rest read it the same way they
read `CRONSTABLE_STATE_URL` and `CRONSTABLE_STATE_TOKEN`:

```shell
#!/bin/sh
cronstable state set last-cursor 12345     # verifies against CRONSTABLE_STATE_CACERT
```

The in-job CLI has **no TLS flags at all**, and there is deliberately no way to
switch verification off from inside a job. Nothing running in a job's
environment should be able to downgrade the channel carrying that job's own
secrets.

## Client configuration

The TUI, the MCP bridge, and `cronstable pair` take the same four options,
flag first and environment variable second, so one exported set of variables
serves every client in a shell:

| Flag | Environment variable | Meaning |
| --- | --- | --- |
| `--cacert PATH` | `CRONSTABLE_WEB_CACERT` | Verify the listener against this CA file instead of the system trust store. Needed for an internally-issued or self-signed certificate. |
| `--client-cert PATH` | `CRONSTABLE_WEB_CLIENT_CERT` | Certificate to present to a listener configured with [`web.tls.clientCa`](#mutual-tls-clientca). |
| `--client-key PATH` | `CRONSTABLE_WEB_CLIENT_KEY` | Private key for `--client-cert`. Passing it without `--client-cert` is an error. A key alone cannot present an identity, so accepting it would leave you believing you had authenticated when the listener had refused you. |
| `--insecure` | `CRONSTABLE_WEB_INSECURE` (`1`/`true`/`yes`) | Skip verification entirely. The client warns on stderr, because it still sends the bearer token to whoever answers the connection. |

Who takes what:

* **`cronstable tui`**, **`cronstable mcp`**, and **`cronstable pair`**: all
  four, identically named.
* **A publicly trusted certificate** needs none of them. With no option set, a
  client verifies against the system trust store and presents no certificate.
* **The in-job CLI takes none of them.** It reads `CRONSTABLE_STATE_CACERT` from
  the environment the daemon injects; see
  [`CRONSTABLE_STATE_CACERT`](#cronstable_state_cacert) earlier.

`--insecure` is for a broken-certificate emergency, not a deployment mode.
Verification off means an interceptor that answers the connection receives the
bearer token, which is exactly what the warning says.

## Certificate rotation

An **in-place rotation** (same paths, new bytes, which is how cert-manager,
Vault, and a Kubernetes secret refresh renew) leaves the configuration bytes
identical, so the ordinary "did the config change?" check never fires for it.
Meanwhile the SSL context, built once at listener start, holds the old
certificate in memory. Without a dedicated check, the daemon keeps serving the
expired certificate.

The daemon notices it by fingerprint. On each housekeeping pass (at most once
per wall-clock minute) it compares an `(mtime_ns, size)` signature of `cert`,
`key`, and `clientCa` against what the running listener loaded. If any of them
changed, it **restarts** the web app so the context is rebuilt from the new
material. `os.stat` follows symlinks, so the daemon picks up the atomic symlink
swap behind a Kubernetes mounted secret.

Two properties are worth planning around:

* **The restart is gated on the new material loading.** A rotation is not atomic
  across the files and can be observed half-written. The new `cert`/`key` are
  dry-run loaded into a throwaway context first. If that fails, the running
  listener stays up, the daemon logs a warning, and the check runs again on the
  next reload. A half-written rotation therefore costs a log line, not an
  outage.
* **The restart briefly drops open connections.** An `https://` listener
  closes before its replacement binds the same port. Requests in progress are
  dropped, and so are the long-lived **SSE log streams** the dashboard and the
  TUI hold open. Those streams reconnect on their own, and the visible effect
  is a tailing log view that blips and resumes. Time noisy rotations
  accordingly. `http://` listeners in the same `listen` list keep their
  sockets through the restart.

**The `state.jobApi` listener has its own in-place rotation check** for `cert`
and `key`. It skips `ca`, because jobs read that file fresh on each run. On the
next reload pass after a change, once the new files load, the daemon restarts
that listener alone. If the rebind fails, the endpoint stays down until the
state config next changes.

## Troubleshooting

**A client fails with `certificate verify failed: Hostname mismatch` (or
`IP address mismatch`).** The certificate does not cover the name in the URL.
Hostname verification is on by default in every client, so
`https://127.0.0.1:8443` needs an `IP:127.0.0.1` SAN and
`https://localhost:8443` needs a `DNS:localhost` SAN. One does not imply the
other. Check what the certificate actually carries:

```shell
openssl x509 -in /etc/cronstable/tls/web.pem -noout -text | grep -A1 "Subject Alternative Name"
```

Reissue with the missing SAN, or dial the name the certificate does cover.

**`certificate verify failed: unable to get local issuer certificate`.** The
client does not trust the issuing CA. Pass `--cacert` with the CA PEM (for a
self-signed certificate, the certificate file itself), or install the CA in the
system trust store. This is also what a browser's trust warning means.

**The log says `web: TLS material is not loadable, so the web API is not
starting`.** The daemon could not load the certificate or key, so the whole web
API stays down rather than any port being served in cleartext. The rest of the
line carries the underlying error: a wrong path, a key that does not match the
certificate, or a file the daemon's user cannot read. Fix it and the next config
reload retries. No restart is needed.

**The log says `Ignoring web listen url ...: no usable web.tls material for an
https listener`.** The daemon skipped a single `https://` address because no
context was available for it. Parse-time validation normally makes this
unreachable (an `https://` listen with no `web.tls` is a `ConfigError`), so in
practice it means `web.tls` is present but empty. Give it a `cert` and `key`, or
make the address `http://`.

**The log says `web: new TLS material is not yet loadable`.** The daemon
detected a rotation, but the new files do not load yet, typically a renewal
caught half-written. The old listener is still up and still serving, and the
check repeats on the next reload. If the message persists past a couple of
minutes, the new material is genuinely broken rather than half-written. Check
the renewal job and that the certificate and key are a matching pair.

**An mTLS listener refuses a client during the handshake.** With `clientCa` set,
the listener rejects a client that sends no certificate, or one that fails
verification, before any HTTP request happens, so the client sees no status
code, only a handshake error. The daemon logs a warning with the reason, for
example:

```text
web: TLS handshake failed: client certificate rejected: Missing Authority Key Identifier
```

It logs at most one such line a minute for each listener, and the next line
counts the failures in between. Confirm the client is passing both
`--client-cert` and `--client-key`, and that the certificate chains to the
exact CA in `clientCa` and meets the
[certificate requirements](#certificate-requirements):

```shell
openssl verify -x509_strict -CAfile /etc/cronstable/tls/client-ca.pem /etc/cronstable/tls/ops.pem
```

**A job reports a TLS handshake failure against the state endpoint.** The
message names `CRONSTABLE_STATE_CACERT`. Either `state.jobApi.tls.ca` points at
the wrong anchor for the certificate `state.jobApi.tls.cert` serves, or the
endpoint's certificate lacks a SAN for the host in `state.jobApi.listen`. That
URL is the configured host verbatim, so it is the name the certificate must
cover. A job that reports the endpoint as unreachable instead indicates a
bind, port, or network problem rather than a TLS failure.

## See also

- [HTTP Control API](HTTP-API): the endpoints, `web.authToken`, `socketMode`, and the rest of the `web` section these listeners serve.
- [Durable State](Durable-State): the store behind `state.jobApi`, the injected `CRONSTABLE_STATE_*` environment, and the job-facing commands.
- [Clustering and Leader Election](Clustering-and-Leader-Election): `cluster.tls`, a separate always-mutual block for the peer mesh, unaffected by anything on this page.
- [MCP](MCP): the `/mcp` endpoint and the `cronstable mcp` bridge, including the token gate mTLS relaxes.
- [Terminal Dashboard](Terminal-Dashboard): `cronstable tui`, which takes the same four client flags.
- [Configuration Reference](Configuration-Reference): the `web.tls` and `state.jobApi.tls` option schema.
- [Production and Container Deployment](Production-Deployment): mounting certificates into a container and the certificate operations runbooks.

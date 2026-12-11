"""The cryptographic profile that the daemon and its clients run under.

A profile names the set of algorithms a process may use. The ``default``
profile takes each library's defaults. The two CNSA profiles hold the
process to the algorithms of the NSA's Commercial National Security
Algorithm Suite 2.0:

* ``cnsa2`` follows the CNSA 2.0 profile for TLS 1.3
  (draft-becker-cnsa2-tls-profile): ML-KEM-1024 key establishment,
  ML-DSA-87 signatures and certificates, and AES-256-GCM with SHA-384.
* ``cnsa2-transition`` keeps the same key establishment and cipher suite,
  and also accepts the hybrid SecP384r1MLKEM1024 group (RFC 10024) and
  CNSA 1.0 certificates: ECDSA on P-384, or RSA of 3072 bits or more.

Outside TLS the two CNSA profiles behave the same. Push alerts are sealed
to the ``mlkem1024`` suite alone (:mod:`cronstable.push`), the job-set ID
is SHA-384 (:mod:`cronstable.fingerprint`), and each artifact record
carries a SHA-384 digest (:mod:`cronstable.jobstate`).

The daemon takes the profile from ``crypto.profile`` in its configuration.
A process with no configuration, such as ``cronstable artifact get`` inside
a run, takes it from the :data:`ENV_VAR` environment variable.
:mod:`cronstable.tlsutil` applies the active profile to every TLS context.

This module imports only the standard library.
"""

import os

DEFAULT = "default"
CNSA2 = "cnsa2"
CNSA2_TRANSITION = "cnsa2-transition"

#: Every profile name, in the order the documentation lists them.
PROFILES = (DEFAULT, CNSA2, CNSA2_TRANSITION)

#: The environment variable that names the profile for a process with no
#: ``crypto:`` section to read. The daemon sets it in each run's environment.
ENV_VAR = "CRONSTABLE_CRYPTO_PROFILE"

# The profile that activate() set, or None while the environment decides.
_active: str | None = None


class ProfileError(ValueError):
    """A profile name that is outside :data:`PROFILES`."""


def parse(value: str, source: str) -> str:
    """Return ``value`` as a profile name, or raise :exc:`ProfileError`.

    ``source`` names where the value came from, for the error message.
    """
    name = value.strip().lower()
    if name not in PROFILES:
        raise ProfileError(
            "{} names the unknown cryptographic profile {!r}; choose one "
            "of {}".format(source, value, ", ".join(PROFILES))
        )
    return name


def from_environment() -> str:
    """The profile that :data:`ENV_VAR` names, or ``default`` when unset.

    Raises :exc:`ProfileError` for an unknown name, so that a misspelled
    profile stops the process and never reads as ``default``.
    """
    raw = os.environ.get(ENV_VAR, "")
    if not raw.strip():
        return DEFAULT
    return parse(raw, "the {} environment variable".format(ENV_VAR))


def active() -> str:
    """The profile this process runs under."""
    if _active is not None:
        return _active
    return from_environment()


def activate(name: str | None) -> None:
    """Set the process-wide profile; ``None`` returns to the environment."""
    global _active
    _active = None if name is None else parse(name, "crypto.profile")


def restricted(name: str | None = None) -> bool:
    """Whether ``name`` (default: the active profile) restricts algorithms."""
    return (active() if name is None else name) != DEFAULT

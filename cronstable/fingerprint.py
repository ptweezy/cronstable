"""Compute a deterministic, order-independent fingerprint of a job set.

The *job-set ID* is a hash over the effective configuration of every job a
cronstable instance is running.  Two instances produce the **same** ID if and
only if they are running the same set of jobs, regardless of:

* the order the jobs appear in the configuration;
* whether a setting was written inline on each job or hoisted into a
  ``defaults`` block (the fingerprint is taken over the *merged*, effective
  :class:`~cronstable.config.JobConfig`, not the raw YAML text);
* equivalent spellings of the same schedule (the ``minute:``/``hour:`` object
  form normalizes to the same five-field crontab line as the string form, and
  the ``@midnight`` nickname to its synonym ``@daily``).

This is intended for coordinating replicas: several cronstable instances
deployed
from the same configuration can confirm they hold an identical job set (e.g.
for leader election, to avoid double-running jobs) by comparing IDs.

Design notes that matter for that "byte-identical across hosts" guarantee:

* **user/group are fingerprinted as configured, not as resolved.**  A job's
  ``user: www-data`` resolves to a numeric uid from the *local* passwd
  database, and that uid can differ host to host.  We hash the configured
  value so the intent matches across hosts (see ``JobConfig.user``/``group``).
* **secret/value material is never embedded.**  The ID is logged at startup
  and served on a (possibly unauthenticated) HTTP endpoint, so it must never
  embed secret material.  Inline reporting secrets (Sentry DSN, mail password,
  webhook URL and header values) are redacted, and only the *names* of
  ``environment`` variables are hashed,
  never their values (env is a common place to carry secrets, and a per-host
  value, e.g. from ``env_file``, would otherwise make identical configs
  fingerprint differently across hosts).  We hash *whether* and *how* a secret
  is configured, never its literal value.
* **the scheme is versioned** (the ``v1:`` prefix).  IDs are only comparable
  within the same scheme version; bumping :data:`SCHEME_VERSION` lets the
  canonicalization evolve without silently making old and new IDs "disagree".
* **the hash follows the cryptographic profile.**  Scheme ``v1`` hashes with
  SHA-256 and is the default profile's scheme.  Scheme ``v2`` hashes the
  same canonical form with SHA-384 and is the scheme of a restricted profile
  (see :func:`scheme_version`).  Replicas compare IDs, so they run under one
  profile; a peer on the other scheme reads as a scheme mismatch.

Because the fingerprint is over *effective* config, it also reflects
platform-dependent defaults (e.g. the default ``shell`` is ``/bin/sh`` on POSIX
and ``cmd.exe`` on Windows).  Compare instances running on the same platform,
which HA replicas are.
"""

import hashlib
import json
from collections.abc import Iterable
from dataclasses import asdict
from operator import attrgetter
from typing import (
    Any,
    NamedTuple,
)

from cronstable import cryptoprofile
from cronstable.config import (
    DEFAULT_EVENTLOG_REPORT,
    DEFAULT_PUSH_REPORT,
    DEFAULT_REPORT_SHELL_TIMEOUT,
    DEFAULT_SUCCESS_EXIT_CODES,
    JOB_SCALAR_FIELDS,
    JobConfig,
    schedule_object_to_crontab,
)

# Canonicalization scheme version.  Prefixes the emitted ID and is folded into
# the hash input, so a future change to what/how we canonicalize can bump this
# and old/new IDs will compare unequal instead of silently colliding.
SCHEME_VERSION = "v1"

# The scheme of a restricted cryptographic profile: the canonical form of
# SCHEME_VERSION under SHA-384.  The two schemes share that form, so a change
# to the form moves both.
SCHEME_VERSION_SHA384 = "v2"

_SCHEME_HASHES = {
    SCHEME_VERSION: hashlib.sha256,
    SCHEME_VERSION_SHA384: hashlib.sha384,
}


def scheme_version(profile: str | None = None) -> str:
    """The job-set ID scheme of ``profile`` (default: the active profile)."""
    if cryptoprofile.restricted(profile):
        return SCHEME_VERSION_SHA384
    return SCHEME_VERSION


# Resolve the scalar projection once; hashing a large job set need not walk
# validators or excluded fields for every job.
_SCALAR_IDENTITY = tuple(
    name
    for name, spec in JOB_SCALAR_FIELDS.items()
    if spec.identity == "always"
)
_scalar_identity_values = attrgetter(*_SCALAR_IDENTITY)
_NONDEFAULT_IDENTITY = tuple(
    (name, spec.default)
    for name, spec in JOB_SCALAR_FIELDS.items()
    if spec.identity == "nondefault"
)

# Placeholder substituted for any inline secret *value* so the fingerprint
# never embeds secret material.  The surrounding structure (whether a secret
# is set, and via value/fromFile/fromEnvVar) is still part of the identity.
_SECRET_PLACEHOLDER = "<redacted>"

# The node types :func:`_normalize_numbers` can rewrite: a float becomes an
# int, and a dict or list may contain one.  Hoisted out of the walk so the
# tuple is built once at import rather than once per child.
_NORMALIZABLE = (float, dict, list)

# The one serializer every digest goes through: sort_keys for
# order-independence, ensure_ascii so the byte output is pure-ASCII and
# identical regardless of locale/encoding, and compact separators so there is
# exactly one serialization.
#
# It is held as a bound method because json.dumps() builds a fresh JSONEncoder
# whenever it is passed non-default arguments, and every call here passes the
# same ones.  Sharing the one instance is safe: encode() builds its
# circular-reference markers per call, so it is re-entrant.
_canonical_json = json.JSONEncoder(
    sort_keys=True, ensure_ascii=True, separators=(",", ":")
).encode

# The canonical-dict keys holding the hook blocks jobs share by identity (see
# :class:`SharedNodeMemo`).  They are also ~90% of the payload's bytes, which
# is why :func:`_spliced_bytes` caches their serialized text.
_HOOK_KEYS = frozenset(("onFailure", "onPermanentFailure", "onSuccess"))

# ``"<key>":`` as the canonical encoder writes it, so a spliced payload is
# assembled only out of bytes json itself produced.
_HOOK_PREFIXES = {
    key: (_canonical_json(key) + ":").encode("ascii") for key in _HOOK_KEYS
}

# A memo entry keeps its source node alive alongside the derived value: the
# key is id(source), and a freed source would let CPython hand the same id to
# an unrelated object.
_Hook = dict[str, Any]
_RedactTable = dict[int, tuple[_Hook, _Hook]]
_NormalizeTable = dict[int, tuple[Any, Any]]
_FragmentTable = dict[int, tuple[Any, bytes | None]]


class SharedNodeMemo(NamedTuple):
    """Per-call memo over config subtrees many jobs share by identity.

    ``config.mergedicts`` merges copy-on-write, so a job that does not
    override a hook block ends up pointing at the very same dict every other
    non-overriding job (and ``DEFAULT_CONFIG``) points at.  Those three hook
    blocks are ~90% of a job's canonical payload, and without a memo
    :func:`_redact_action` hands :func:`_normalize_numbers` a fresh copy per
    job, so the shared subtree is re-walked once per job.

    The first two tables are needed together: a fresh redaction defeats the
    normalize memo, and memoizing only the redaction still re-walks its
    result, so either one alone measures as a regression.  ``fragments``
    carries the same sharing one stage further, to the JSON text a block
    serializes to (:func:`_hook_fragment`), which is the ~90% of every payload
    that comes out byte-identical from job to job.

    Only :func:`_redact_action` ever *writes* ``normalized``, and only for a
    block it just shared.  :func:`_normalize_numbers` reads it and stores
    nothing, so a job's own one-off containers (its identity dict, its
    command, its environment list) are walked and dropped exactly as before
    rather than being pinned for the length of the call.  That keeps both
    tables bounded by the number of *distinct* hook blocks in the fleet,
    which is normally three, instead of by the number of jobs.  ``fragments``
    holds one entry per distinct block as well, but it only stores the ~5 KB
    of serialized text for a block it has seen twice, so a fleet whose jobs
    each override their own hooks costs a pointer per job.
    """

    redacted: _RedactTable
    normalized: _NormalizeTable
    fragments: _FragmentTable


def _new_memo() -> SharedNodeMemo:
    return SharedNodeMemo({}, {}, {})


def _schedule_repr(job: JobConfig) -> str:
    """Normalize a job's schedule to a canonical string.

    The object form (``minute:``/``hour:``/...) collapses to the same crontab
    line as the equivalent string form, so the two spellings fingerprint
    identically -- a plain 5-field line when neither ``second`` nor ``year`` is
    used (unchanged from before), and the matching 7-/6-field line when they
    are.  Bare strings (a crontab line, or ``@reboot``) are used verbatim,
    except ``@midnight``, which reads as ``@daily``.
    """
    unparsed = job.schedule_unparsed
    if isinstance(unparsed, str):
        # Collapse runs of whitespace (and trim) so a trivially reformatted
        # crontab line, or an '@'-macro with stray spacing, fingerprints the
        # same. Cron syntax (and the '@reboot'/'@daily'/... sentinels) is
        # whitespace-delimited single tokens, so this is lossless.
        text = " ".join(unparsed.split())
        # ``@midnight`` is the ``man 5 crontab`` synonym of ``@daily``, and
        # the classic-crontab loader hands it to the job as ``@daily``. A
        # YAML job takes the same identity, so the two spellings of one
        # schedule share a job-set ID in either format.
        return "@daily" if text == "@midnight" else text
    # Shared object->crontab builder, so the fingerprint, the parsed schedule
    # and the web UI label can never disagree on how the object form maps to a
    # crontab line (including the second/year columns).
    return schedule_object_to_crontab(unparsed)


def _command_repr(command: str | list[str]) -> dict[str, Any]:
    """Structural representation of a job's command.

    Keeps the shell-string vs argv-list distinction (they behave differently),
    rather than joining a list into a string, which would be lossy:
    ``["echo", "a b"]`` and ``["echo", "a", "b"]`` must not collide.
    ``argv`` aliases the live config list, so consumers must not mutate it.
    """
    if isinstance(command, list):
        return {"argv": command}
    return {"shell_command": command}


def _redact_report(report: dict[str, Any]) -> dict[str, Any]:
    """Copy a report block, replacing inline secret values with a marker.

    Only the literal ``value`` of a sentry DSN / mail password / webhook URL
    (plus webhook header values) is redacted; the ``fromFile`` /
    ``fromEnvVar`` references are paths and env-var names (not secrets) and
    are kept, since they are part of the job's identity.

    Copy-on-write, not ``deepcopy``: the report carries long immutable template
    strings (sentry body, the ~300-char webhook body) that we only ever read,
    so we shallow-copy just the dicts on the path to each redacted leaf and
    share every untouched subtree by reference. The input ``report`` (a live
    JobConfig dict) is never mutated -- see test_canonical_job_is_json_safe_
    and_pure -- and downstream (``_normalize_numbers``, ``json.dumps``) only
    reads, so reference-sharing is safe and the output stays byte-identical.
    """
    out = dict(report)
    sentry = out.get("sentry")
    if isinstance(sentry, dict):
        dsn = sentry.get("dsn")
        if isinstance(dsn, dict) and dsn.get("value") is not None:
            out["sentry"] = {
                **sentry,
                "dsn": {**dsn, "value": _SECRET_PLACEHOLDER},
            }
    mail = out.get("mail")
    if isinstance(mail, dict):
        password = mail.get("password")
        if isinstance(password, dict) and password.get("value") is not None:
            out["mail"] = {
                **mail,
                "password": {**password, "value": _SECRET_PLACEHOLDER},
            }
    webhook = out.get("webhook")
    if isinstance(webhook, dict):
        new_webhook = None
        url = webhook.get("url")
        if isinstance(url, dict) and url.get("value") is not None:
            new_webhook = dict(webhook)
            new_webhook["url"] = {**url, "value": _SECRET_PLACEHOLDER}
        headers = webhook.get("headers")
        if isinstance(headers, dict):
            # header *values* commonly carry credentials (e.g. an
            # Authorization token); keep the names, which are identity.
            if new_webhook is None:
                new_webhook = dict(webhook)
            new_webhook["headers"] = dict.fromkeys(
                headers, _SECRET_PLACEHOLDER
            )
        if new_webhook is not None:
            out["webhook"] = new_webhook
    return out


def _omit_default_report_fields(report: dict[str, Any]) -> dict[str, Any]:
    """Drop report fields that post-date the v1 scheme while still at default.

    The omit-when-default rule (see :func:`canonical_job`) applies to nested
    report keys too, and is easier to get wrong here: a new entry in
    ``config._REPORT_DEFAULTS`` merges into every job's report block and lands
    in identity without anything in this module changing, silently repointing
    every job's digest.

    ``report`` must be a dict the caller owns -- it is: ``_redact_report``
    always returns a fresh top-level copy. Untouched subtrees are still shared
    by reference with the live JobConfig, so ``shell`` is replaced, never
    mutated in place (see test_canonical_job_is_json_safe_and_pure).

    An inline ``timeout: 60`` parses to ``60.0`` via ``Float()`` while the
    default inherited from ``_REPORT_DEFAULTS`` stays the int ``60``; ``==``
    spans both, so the two spell the same identity -- consistent with what
    ``_normalize_numbers`` guarantees for every other numeric field.
    """
    shell = report.get("shell")
    if (
        isinstance(shell, dict)
        and shell.get("timeout") == DEFAULT_REPORT_SHELL_TIMEOUT
    ):
        report["shell"] = {k: v for k, v in shell.items() if k != "timeout"}
    # The whole push block post-dates v1: at its defaults it vanishes from
    # identity; a job that actually enables (or tunes) push gets a new
    # digest, correctly, since what fires on failure changed. pop() is
    # safe: `report` is the fresh top-level copy _redact_report returned.
    if report.get("push") == DEFAULT_PUSH_REPORT:
        report.pop("push")
    # The eventlog block post-dates v1 exactly as push does, and takes the
    # same rule: at its defaults it leaves identity entirely, so no existing
    # job's digest moves on upgrade, while a job that enables it gets a new
    # one, correctly, because what happens on failure changed. Nothing here
    # is redacted on the way past: `source` is a machine-local name and the
    # block holds no secret, which is why it has no entry in
    # _redact_report.
    if report.get("eventlog") == DEFAULT_EVENTLOG_REPORT:
        report.pop("eventlog")
    return report


def _redact_action(
    action: dict[str, Any], memo: SharedNodeMemo | None = None
) -> dict[str, Any]:
    """Copy an on{Failure,PermanentFailure,Success} block, redacting secrets.

    Preserves everything else (e.g. the ``retry`` policy under ``onFailure``).

    With a ``memo`` (see :class:`SharedNodeMemo`) the copy is made once per
    distinct source block rather than once per job, and its normalization is
    recorded at the same time so every job that inherits the block shares
    both.  Returning a shared result is safe for the same reason the
    copy-on-write redaction is: everything downstream only reads.
    """
    if memo is not None:
        hit = memo.redacted.get(id(action))
        if hit is not None:
            return hit[1]
    out = dict(action)
    report = out.get("report")
    if isinstance(report, dict):
        out["report"] = _omit_default_report_fields(_redact_report(report))
    if memo is not None:
        memo.redacted[id(action)] = (action, out)
        memo.normalized[id(out)] = (out, _normalize_numbers(out))
    return out


def canonical_job(
    job: JobConfig, memo: SharedNodeMemo | None = None
) -> dict[str, Any]:
    """Build the canonical, host-independent identity dict for one job.

    Includes every behavior-affecting field of the effective config.  The
    resolved uid/gid (host-specific) are deliberately excluded in favor of the
    configured ``user``/``group``; inline secret values are redacted.

    Fields added AFTER the v1 scheme shipped are included only when they
    differ from their default (see ``out`` below): serialization is
    ``sort_keys`` over the whole dict, so an unconditional new key would
    change every existing job's digest on upgrade -- mass-invalidating the
    persisted retry ladders and ``@reboot`` markers keyed by
    :func:`job_digest`.  Omit-when-default keeps every pre-existing config's
    digest byte-identical without a scheme bump; a job that actually sets
    the new field gets (correctly) a new identity.

    ``memo`` is an optional per-call :class:`SharedNodeMemo`.  Passing one
    changes nothing about the identity that comes out, only how much of the
    work is repeated across the jobs of one set.
    """
    timezone = job.timezone
    out = {
        "name": job.name,
        "command": _command_repr(job.command),
        "schedule": _schedule_repr(job),
        # The resolved scheduling frame fully captures firing behavior, so the
        # raw ``utc`` flag is NOT hashed separately: it would be redundant and
        # would split behaviorally-identical configs. job.timezone is "UTC"
        # when utc=true (or unset), the IANA name when a timezone is set (the
        # raw utc flag is then inert), and None for local time (utc=false, no
        # timezone).
        "timezone": (str(timezone) if timezone is not None else None),
        "failsWhen": job.failsWhen,
        "onFailure": _redact_action(job.onFailure, memo),
        "onPermanentFailure": _redact_action(job.onPermanentFailure, memo),
        "onSuccess": _redact_action(job.onSuccess, memo),
        # Only the SET of variable NAMES is identity, never the values: env
        # values are a common place to carry secrets (and the id is logged and
        # served), and a per-host value (e.g. from env_file, read at parse
        # time) would otherwise make byte-identical configs fingerprint
        # differently across hosts, defeating HA coordination. The name set
        # DOES include names contributed by env_file, so replicas must ship an
        # env_file with the same variable names (only the values may differ per
        # host). Sorted so it is independent of declaration order, over a list
        # rather than a generator: sorted() drains it either way, and the
        # generator only adds a frame to resume per name.
        "environment": sorted([e["key"] for e in job.environment]),
        # workingDirectory is host-local like environment values, so it
        # stays outside identity even when different replicas set it.
        "statsd": job.statsd,
        # configured values, NOT the resolved uid/gid (which are host-specific)
        "user": job.user,
        "group": job.group,
    }
    # Scalar identity policies share the configuration's field definitions.
    # Transformed and secret-bearing fields above stay explicit.
    out.update(
        zip(_SCALAR_IDENTITY, _scalar_identity_values(job), strict=True)
    )
    for name, default in _NONDEFAULT_IDENTITY:
        value = getattr(job, name)
        if value != default:
            out[name] = value
    if job.successExitCodes != DEFAULT_SUCCESS_EXIT_CODES:
        # ordered and without duplicates (see JobConfig), so two spellings
        # of one set of codes hash alike
        out["successExitCodes"] = list(job.successExitCodes)
    if job.verify is not None:
        out["verify"] = job.verify
    if job.pool is not None:
        out["pool"] = {
            "name": job.pool,
            "slots": job.poolSlots,
            "priority": job.queuePriority,
            "timeout": job.queueTimeout,
        }
    caps = job.resourceLimits
    if caps is not None:
        # normalized values, so `512M` and 536870912 hash alike
        out["resourceLimits"] = {
            "cpu": caps.cpu,
            "memory": caps.memory,
            "processes": caps.processes,
            "required": caps.required,
        }
    if job.params:
        # The declaration decides which values a run can take, so replicas
        # that disagree on it must show as drift, and a pool entry queued
        # under another declaration is cancelled. A description and the
        # order of the parameters are display only and stay out, as they
        # do in a workflow's recovery revision.
        out["params"] = sorted(
            (
                {k: v for k, v in asdict(spec).items() if k != "description"}
                for spec in job.params
            ),
            key=lambda entry: entry["name"],
        )
    return out


def _normalize_numbers(obj: Any, memo: _NormalizeTable | None = None) -> Any:
    """Collapse the int/float distinction by value, recursively.

    A whole-number float (``30.0``) canonicalizes to the same int (``30``) it
    would be if inherited from a ``DEFAULT_CONFIG`` int literal.  Without this,
    a ``Float()``-typed field (``killTimeout``, the retry delays, ...) written
    *inline*, where strictyaml coerces it to a float, would hash differently
    from the *same value inherited from defaults* (which stays a Python int),
    breaking the inline-vs-defaults guarantee.  ``bool`` is left untouched (it
    is an ``int`` subclass but must stay ``true``/``false`` in JSON), and a
    fractional float (``0.5``) is preserved.

    A ``memo`` (the ``normalized`` table of a :class:`SharedNodeMemo`)
    short-circuits a subtree that has already been normalized under a
    different job.  The result is a pure function of the node, so serving a
    remembered one is byte-identical; the table is keyed by identity, never
    equality, so nothing that merely *looks* alike is ever collapsed.

    Children are recursed into only when they *can* come back different: a
    float (the whole-number collapse) or a container that may hold one.
    ``str``/``int``/``bool``/``None`` are already canonical and a call on one
    returns it unchanged, so :data:`_NORMALIZABLE` is the same predicate the
    call would have applied to itself (an ``isinstance`` tuple rather than a
    ``type()`` test, so subclasses stay covered).  A job's canonical dict is
    ~30 scalars around 3 shared hook blocks, so the filter settles almost
    every node the walk meets without a call.  Containers are tested first for
    the same reason, and a float is rare enough to test for last.
    """
    if isinstance(obj, dict):
        if memo is not None:
            hit = memo.get(id(obj))
            if hit is not None:
                return hit[1]
        return {
            k: (
                _normalize_numbers(v, memo)
                if isinstance(v, _NORMALIZABLE)
                else v
            )
            for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [
            _normalize_numbers(v, memo) if isinstance(v, _NORMALIZABLE) else v
            for v in obj
        ]
    # A bool cannot reach int() here: it subclasses int, NOT float, so the
    # test below rejects True/False and they stay true/false in JSON.
    if isinstance(obj, float) and obj.is_integer():
        return int(obj)
    return obj


def _hook_fragment(block: Any, table: _FragmentTable) -> bytes:
    """Serialize one already-normalized hook block, cached across jobs.

    Caching starts at a block's *second* sighting.  A block seen only once
    (the fleet where every job overrides its own hooks) is serialized once
    either way, so storing its ~5 KB of text would cost that much per job for
    nothing; remembering it as ``None`` keeps the entry down to a pointer.
    The block itself is stored in both cases, which is what makes the ``id()``
    key sound: a freed block would let CPython hand its id to an unrelated
    object.
    """
    entry = table.get(id(block))
    if entry is None:
        table[id(block)] = (block, None)
        return _canonical_json(block).encode("ascii")
    fragment = entry[1]
    if fragment is None:
        fragment = _canonical_json(block).encode("ascii")
        table[id(block)] = (block, fragment)
    return fragment


def _spliced_bytes(doc: dict[str, Any], memo: SharedNodeMemo) -> bytes:
    """:data:`_canonical_json` over ``doc``, reusing cached hook fragments.

    Byte-identical to serializing ``doc`` whole, by construction.  With
    ``sort_keys`` and ``separators=(",", ":")``, a JSON object is

        ``{`` + ``,``.join(``<key>`` ``:`` ``<value>``) + ``}``

    over its items in sorted key order, and JSON encodes each value with no
    reference to the keys around it.  So a contiguous *run* of sorted keys,
    handed to the same encoder as an object of its own, comes back as exactly
    that run's pairs wrapped in its own braces (sorting a subset preserves the
    relative order of the whole).  Stripping those braces and re-joining the
    runs and the hook pairs with commas therefore rebuilds the whole object
    byte for byte, and the ``ensure_ascii`` output is pure ASCII so slicing
    bytes off the ends can never cut a character in half.

    The three hook blocks are ~90% of the payload and are usually the *same*
    three objects across a job set, so the encoder ends up running over a few
    hundred bytes of per-job identity rather than ~5 KB that is mostly text it
    produced for the previous job.

    ``doc`` must already be normalized: this splices serialization only, and
    :func:`_hook_fragment` caches what it is given.
    """
    parts: list[bytes] = []
    run: dict[str, Any] = {}
    for key in sorted(doc):
        if key not in _HOOK_KEYS:
            run[key] = doc[key]
            continue
        if run:
            # [1:-1] drops this run's own braces; it is non-empty, so there
            # are always braces to drop.
            parts.append(_canonical_json(run).encode("ascii")[1:-1])
            run = {}
        parts.append(
            _HOOK_PREFIXES[key] + _hook_fragment(doc[key], memo.fragments)
        )
    if run:
        parts.append(_canonical_json(run).encode("ascii")[1:-1])
    return b"{" + b",".join(parts) + b"}"


def _canonical_bytes(obj: Any, memo: SharedNodeMemo | None = None) -> bytes:
    # _normalize_numbers so int and float spellings of the same value cannot
    # diverge; _canonical_json (see above) for the settings that make the
    # serialization the single canonical one.
    #
    # Without a memo the serialization stops there, and that plain path is
    # what job_digest() answers with and what the splice is tested against.
    # With a memo it goes through _spliced_bytes instead, which reuses the
    # hook fragments the other jobs of the set already serialized.
    if memo is None:
        return _canonical_json(_normalize_numbers(obj)).encode("ascii")
    return _spliced_bytes(_normalize_numbers(obj, memo.normalized), memo)


def job_digest(job: JobConfig, memo: SharedNodeMemo | None = None) -> str:
    """Hex SHA-256 of a single job's canonical identity.

    ``memo``, when given, is a per-call :class:`SharedNodeMemo` shared with
    the other jobs of the same set; it never changes the digest.

    The daemon uses this digest to tell whether a job's configuration
    changed since it queued or recorded something for the job.  It stays
    SHA-256 under every cryptographic profile, so turning a profile on
    leaves that stored state valid.  The ID the daemon publishes and
    replicas compare is :func:`job_set_id`, which follows the profile.
    """
    return hashlib.sha256(
        _canonical_bytes(canonical_job(job, memo), memo),
        usedforsecurity=False,
    ).hexdigest()


def job_digest_cached(job: JobConfig) -> str:
    """:func:`job_digest` memoized on the JobConfig itself.

    The daemon asks for the same job's digest several times per run (the run
    record, the retry ladder, the @reboot marker) and the answer is a pure
    function of a config the parser already froze: nothing outside
    :mod:`cronstable.config` assigns JobConfig attributes, and a reload
    rebuilds every JobConfig rather than editing the live ones, so the first
    answer stays the right one for as long as the instance exists.

    Use this only for parser-built jobs.  :func:`job_digest` stays the live
    function of a job's current attributes and is what a caller that edits a
    JobConfig in place (tests do) must keep using, since the memo here would
    hand such a caller the pre-edit digest.
    """
    digest = job._digest
    if digest is None:
        digest = job_digest(job)
        job._digest = digest
    return digest


def job_set_id(jobs: Iterable[JobConfig], profile: str | None = None) -> str:
    """Compute the order-independent fingerprint of a set of jobs.

    Returns a string of the form ``"v1:<64 hex chars>"`` under the default
    cryptographic profile and ``"v2:<96 hex chars>"`` under a restricted one
    (see :func:`scheme_version`).  ``profile`` names the profile to answer
    for and defaults to the active one.  Per-job digests are sorted
    (neutralizing order) and hashed together; an empty job set yields a
    stable, well-defined ID.
    """
    # One memo for the whole set: the hook blocks are ~90% of a job's payload
    # and most jobs inherit them from the same DEFAULT_CONFIG objects, so this
    # is where the sharing pays.  It also pins every source node it keys on
    # for its own lifetime, which is what makes the id() keys sound even if a
    # caller feeds a generator that owns the only reference to each job.
    memo = _new_memo()
    scheme = scheme_version(profile)
    hasher = _SCHEME_HASHES[scheme]
    digests = sorted(
        [
            hasher(
                _canonical_bytes(canonical_job(job, memo), memo)
            ).hexdigest()
            for job in jobs
        ]
    )
    combined = scheme + "\n" + "\n".join(digests)
    final = hasher(combined.encode("ascii")).hexdigest()
    return "{}:{}".format(scheme, final)

import re

import pytest

from cronstable.config import parse_config_string, parse_crontab_string
from cronstable.fingerprint import (
    _SECRET_PLACEHOLDER,
    SCHEME_VERSION,
    _canonical_json,
    _new_memo,
    _normalize_numbers,
    _redact_action,
    _redact_report,
    _spliced_bytes,
    canonical_job,
    job_digest,
    job_set_id,
)
from cronstable.platform import IS_WINDOWS
from tests._configs import job_yaml


def _jobs(yaml: str):
    return parse_config_string(yaml, "").jobs


def _id(yaml: str) -> str:
    return job_set_id(_jobs(yaml))


def _crontab_jobs(text: str):
    return parse_crontab_string(text, "legacy.crontab").jobs


ALPHA = """
jobs:
  - name: alpha
    command: echo alpha
    schedule: "*/5 * * * *"
  - name: beta
    command: echo beta
    schedule: "0 0 * * *"
"""

# same two jobs, declared in the opposite order
ALPHA_REVERSED = """
jobs:
  - name: beta
    command: echo beta
    schedule: "0 0 * * *"
  - name: alpha
    command: echo alpha
    schedule: "*/5 * * * *"
"""


def test_id_format():
    job_set = _id(ALPHA)
    assert job_set.startswith(SCHEME_VERSION + ":")
    body = job_set.split(":", 1)[1]
    assert re.fullmatch(r"[0-9a-f]{64}", body)


def test_order_independent():
    assert _id(ALPHA) == _id(ALPHA_REVERSED)


def test_empty_job_set_is_stable():
    assert job_set_id([]) == job_set_id([])
    assert job_set_id([]).startswith(SCHEME_VERSION + ":")
    # an empty set must not collide with a non-empty one
    assert job_set_id([]) != _id(ALPHA)


def test_inline_vs_defaults_block_match():
    inline = job_yaml(
        "a", extra="    shell: /bin/bash\n    captureStdout: true\n"
    )
    via_defaults = """
defaults:
  shell: /bin/bash
  captureStdout: true
jobs:
  - name: a
    command: echo a
    schedule: "* * * * *"
"""
    # fingerprint is over the *effective* config, so where a setting is
    # written must not change the id
    assert _id(inline) == _id(via_defaults)


def test_inline_default_numeric_matches_inherited_default():
    # killTimeout's default (int 30) is inherited when omitted; written inline
    # strictyaml coerces it to float 30.0. The two must still fingerprint the
    # same, or HA replicas (one omitting the field, one spelling out the
    # default) would wrongly disagree.
    bare = job_yaml("a")
    inline = job_yaml("a", extra="    killTimeout: 30\n")
    assert _id(bare) == _id(inline)


def test_inline_default_retry_block_matches_inherited():
    # the same int-vs-float hazard for the retry delays (defaults 1/300/2 are
    # ints; written inline they parse to floats)
    bare = job_yaml("a")
    full_retry = job_yaml(
        "a",
        extra=(
            "    onFailure:\n"
            "      retry:\n"
            "        maximumRetries: 0\n"
            "        initialDelay: 1\n"
            "        maximumDelay: 300\n"
            "        backoffMultiplier: 2\n"
        ),
    )
    assert _id(bare) == _id(full_retry)


# every failsWhen and retry key at the value the partial blocks in the two
# tests below leave a job with
_SPELLED_OUT_BLOCKS = (
    "    failsWhen:\n"
    "      producesStdout: false\n"
    "      producesStderr: false\n"
    "      nonzeroReturn: true\n"
    "      always: true\n"
    "    onFailure:\n"
    "      retry:\n"
    "        maximumRetries: 3\n"
    "        initialDelay: 5\n"
    "        maximumDelay: 300\n"
    "        backoffMultiplier: 2\n"
)


def test_partial_blocks_match_the_same_blocks_spelled_out():
    # a partial failsWhen or retry block takes its other keys from
    # DEFAULT_CONFIG, where the retry delays are ints; written inline they
    # parse to floats
    partial = job_yaml(
        "a",
        extra=(
            "    failsWhen:\n"
            "      producesStderr: false\n"
            "      always: true\n"
            "    onFailure:\n"
            "      retry:\n"
            "        maximumRetries: 3\n"
            "        initialDelay: 5\n"
        ),
    )
    spelled_out = job_yaml("a", extra=_SPELLED_OUT_BLOCKS)
    assert _id(partial) == _id(spelled_out)
    (partial_job,) = _jobs(partial)
    (spelled_out_job,) = _jobs(spelled_out)
    assert job_digest(partial_job) == job_digest(spelled_out_job)
    # the blocks are part of the id
    assert _id(partial) != _id(job_yaml("a"))


def test_partial_blocks_split_between_defaults_and_job_match_spelled_out():
    split = """
defaults:
  failsWhen:
    producesStderr: false
  onFailure:
    retry:
      maximumRetries: 3
jobs:
  - name: a
    command: echo a
    schedule: "* * * * *"
    failsWhen:
      always: true
    onFailure:
      retry:
        initialDelay: 5
"""
    assert _id(split) == _id(job_yaml("a", extra=_SPELLED_OUT_BLOCKS))


@pytest.mark.parametrize(
    "block",
    [
        "    failsWhen:\n      producesStderr: true\n",
        "    onFailure:\n      retry:\n        maximumRetries: 0\n",
        "    onFailure:\n      retry:\n        maximumDelay: 300\n",
    ],
    ids=["failsWhen", "retry-int", "retry-float"],
)
def test_partial_block_restating_a_default_keeps_the_id(block):
    assert _id(job_yaml("a", extra=block)) == _id(job_yaml("a"))


def test_fractional_float_is_preserved():
    # normalization must only collapse whole-number floats, not lose precision
    half = job_yaml("a", extra="    killTimeout: 0.5\n")
    one = job_yaml("a", extra="    killTimeout: 1\n")
    assert _id(half) != _id(one)


def test_utc_flag_redundant_when_timezone_set():
    # with an explicit timezone, the raw utc flag has no effect on firing, so
    # two configs differing only in utc must fingerprint the same
    a = job_yaml(
        "a",
        schedule="0 0 * * *",
        extra="    timezone: America/New_York\n    utc: false\n",
    )
    b = a.replace("utc: false", "utc: true")
    assert _id(a) == _id(b)


def test_utc_flag_matters_without_timezone():
    # with no explicit timezone, utc:false (local) vs utc:true (UTC) is a real
    # firing-frame difference and must change the id
    local = job_yaml("a", schedule="0 0 * * *", extra="    utc: false\n")
    utc = local.replace("utc: false", "utc: true")
    assert _id(local) != _id(utc)


def test_schedule_string_whitespace_normalized():
    single = job_yaml("a", schedule="*/5 * * * *")
    doubled = job_yaml("a", schedule="*/5  *   * * *")
    assert _id(single) == _id(doubled)


def test_schedule_string_and_object_forms_match():
    as_string = job_yaml("a", schedule="*/5 * * * *")
    as_object = """
jobs:
  - name: a
    command: echo a
    schedule:
      minute: "*/5"
"""
    assert _id(as_string) == _id(as_object)


def test_schedule_seconds_string_and_object_forms_match():
    # the object second: form fingerprints identically to the equivalent
    # 7-field crontab string (same equivalence property, extended to seconds)
    as_string = job_yaml("a", schedule="*/15 * * * * * *")
    as_object = """
jobs:
  - name: a
    command: echo a
    schedule:
      second: "*/15"
      minute: "*"
"""
    assert _id(as_string) == _id(as_object)


def test_schedule_seconds_change_id():
    # a schedule that pins seconds is a different job set from the minute-only
    # one (the second column is part of the identity)
    minute_only = job_yaml("a", schedule="*/15 * * * *")
    with_seconds = job_yaml("a", schedule="*/15 * * * * * *")
    assert _id(minute_only) != _id(with_seconds)


def test_schedule_year_string_and_object_forms_match():
    # the object year: form (now honored, 6-field) matches the crontab string
    as_string = job_yaml("a", schedule="0 12 * * * 2030")
    as_object = """
jobs:
  - name: a
    command: echo a
    schedule:
      minute: "0"
      hour: "12"
      year: "2030"
"""
    assert _id(as_string) == _id(as_object)


def test_midnight_nickname_shares_the_daily_identity():
    # @midnight and @daily spell one schedule, and a crontab's @midnight
    # entry reaches the job as @daily.  A YAML job written either way is
    # the same job: one job-set ID for the cluster's drift check, one
    # digest for the retry ladders and @reboot markers keyed by it.
    midnight = _jobs(job_yaml("a", schedule="@midnight"))
    daily = _jobs(job_yaml("a", schedule="@daily"))
    assert midnight[0].schedule_unparsed == "@midnight"
    assert canonical_job(midnight[0])["schedule"] == "@daily"
    assert canonical_job(midnight[0]) == canonical_job(daily[0])
    assert job_digest(midnight[0]) == job_digest(daily[0])
    assert job_set_id(midnight) == job_set_id(daily)
    # stray spacing collapses first, as for every schedule string
    assert _id(job_yaml("a", schedule="  @midnight ")) == job_set_id(daily)


def test_midnight_identity_covers_the_exact_nickname_only():
    # The identity hashes a schedule string as written, and @midnight is
    # the one synonym it folds.  Every other spelling of the daily schedule
    # keeps its own identity, @MIDNIGHT exactly like @DAILY.
    daily = _id(job_yaml("a", schedule="@daily"))
    seen = {daily}
    for spelling in ("@MIDNIGHT", "@Midnight", "@DAILY", "0 0 * * *"):
        jobs = _jobs(job_yaml("a", schedule=spelling))
        assert canonical_job(jobs[0])["schedule"] == spelling
        assert job_set_id(jobs) not in seen, spelling
        seen.add(job_set_id(jobs))


def test_crontab_midnight_entry_shares_the_daily_identity():
    # the same holds for a classic crontab on every platform: the @midnight
    # entry and the entry written @daily are one job
    midnight = _crontab_jobs("@midnight /usr/local/bin/rotate-logs\n")
    daily = _crontab_jobs("@daily /usr/local/bin/rotate-logs\n")
    assert canonical_job(midnight[0])["schedule"] == "@daily"
    assert canonical_job(midnight[0]) == canonical_job(daily[0])
    assert job_digest(midnight[0]) == job_digest(daily[0])
    assert job_set_id(midnight) == job_set_id(daily)


# The identity a deployed crontab's @midnight entry has.  Cluster peers
# compare the job-set ID, and pending retries and @reboot markers are keyed
# by the job digest, so a change to either literal repoints live state:
# treat one as a bug, like the goldens below.  POSIX reference values (the
# fingerprint is platform-scoped, and a crontab's SHELL=/bin/sh line is a
# load error on Windows).
CRONTAB_MIDNIGHT = "SHELL=/bin/sh\n@midnight /usr/local/bin/rotate-logs\n"
CRONTAB_MIDNIGHT_JOB_SET_ID = (
    "v1:ef819609e349ba564dd658163f27007b078b17f6ea55f7e62db35845bd647412"
)
CRONTAB_MIDNIGHT_DIGEST = (
    "a899fe89adf5bcffd6129d5c2b1fef598656bf9157e552aefbe664f1ecdd33b5"
)


@pytest.mark.skipif(
    IS_WINDOWS, reason="golden digest is the POSIX reference (platform-scoped)"
)
def test_crontab_midnight_entry_golden_value():
    jobs = _crontab_jobs(CRONTAB_MIDNIGHT)
    assert job_set_id(jobs) == CRONTAB_MIDNIGHT_JOB_SET_ID
    assert job_digest(jobs[0]) == CRONTAB_MIDNIGHT_DIGEST


def test_reboot_nickname_identity_ignores_spacing_and_keeps_letter_case():
    # The identity hashes a schedule string as written, with its whitespace
    # collapsed, and the reboot nickname follows that rule like every other
    # schedule: spacing around it leaves the identity alone, and another
    # letter case is another identity, the way @DAILY differs from @daily.
    reboot = _jobs(job_yaml("a", schedule="@reboot"))
    for spaced in (" @reboot", "@reboot ", "  @reboot  ", "\t@reboot\t"):
        jobs = _jobs(job_yaml("a", schedule=spaced))
        assert jobs[0].schedule == "@reboot", spaced
        assert canonical_job(jobs[0])["schedule"] == "@reboot"
        assert job_digest(jobs[0]) == job_digest(reboot[0]), spaced
        assert job_set_id(jobs) == job_set_id(reboot), spaced
    seen = {job_set_id(reboot)}
    for spelling in ("@REBOOT", "@Reboot", "@rEbOoT"):
        jobs = _jobs(job_yaml("a", schedule=spelling))
        # one schedule for the scheduler, one identity per spelling
        assert jobs[0].schedule == "@reboot", spelling
        assert canonical_job(jobs[0])["schedule"] == spelling
        assert job_digest(jobs[0]) != job_digest(reboot[0]), spelling
        assert job_set_id(jobs) not in seen, spelling
        seen.add(job_set_id(jobs))
        # spacing collapses for these spellings too
        spaced = job_yaml("a", schedule=" " + spelling + " ")
        assert _id(spaced) == job_set_id(jobs), spelling


def test_crontab_nickname_identity_ignores_letter_case():
    # the crontab loader hands a nickname to the job in lowercase, so an
    # entry written @REBOOT is the job that the @reboot entry makes
    reboot = _crontab_jobs("@reboot /usr/local/bin/warm-cache\n")
    for spelling in ("@REBOOT", "@Reboot"):
        jobs = _crontab_jobs(spelling + " /usr/local/bin/warm-cache\n")
        assert canonical_job(jobs[0])["schedule"] == "@reboot"
        assert canonical_job(jobs[0]) == canonical_job(reboot[0])
        assert job_digest(jobs[0]) == job_digest(reboot[0]), spelling
        assert job_set_id(jobs) == job_set_id(reboot), spelling
    # the same holds for the nicknames that have a timetable
    daily = _crontab_jobs("@daily /usr/local/bin/rotate-logs\n")
    for spelling in ("@DAILY", "@Daily", "@MIDNIGHT"):
        jobs = _crontab_jobs(spelling + " /usr/local/bin/rotate-logs\n")
        assert canonical_job(jobs[0])["schedule"] == "@daily"
        assert job_digest(jobs[0]) == job_digest(daily[0]), spelling
        assert job_set_id(jobs) == job_set_id(daily), spelling


def test_environment_order_independent():
    one = job_yaml(
        "a",
        extra=(
            "    environment:\n"
            "      - key: FOO\n"
            '        value: "1"\n'
            "      - key: BAR\n"
            '        value: "2"\n'
        ),
    )
    two = job_yaml(
        "a",
        extra=(
            "    environment:\n"
            "      - key: BAR\n"
            '        value: "2"\n'
            "      - key: FOO\n"
            '        value: "1"\n'
        ),
    )
    assert _id(one) == _id(two)


def test_environment_value_not_part_of_identity():
    # only env var NAMES are fingerprinted, not values (values may be secret /
    # per-host); two configs differing only in a value must match
    a = job_yaml(
        "a",
        extra=(
            "    environment:\n"
            "      - key: TOKEN\n"
            "        value: secret-A\n"
        ),
    )
    b = a.replace("secret-A", "secret-B")
    assert _id(a) == _id(b)


def test_environment_key_set_is_part_of_identity():
    # adding/renaming a variable does change the id
    one = job_yaml(
        "a",
        extra=(
            "    environment:\n"
            "      - key: FOO\n"
            '        value: "1"\n'
        ),
    )
    two = one.replace("FOO", "BAR")
    assert _id(one) != _id(two)


def test_command_change_changes_id():
    other = ALPHA.replace("echo alpha", "echo ALPHA")
    assert _id(ALPHA) != _id(other)


def test_schedule_change_changes_id():
    other = ALPHA.replace("*/5 * * * *", "*/10 * * * *")
    assert _id(ALPHA) != _id(other)


def test_enabled_toggle_changes_id():
    disabled = job_yaml("a", extra="    enabled: false\n")
    enabled = disabled.replace("enabled: false", "enabled: true")
    assert _id(disabled) != _id(enabled)


def test_cluster_policy_changes_id():
    # clusterPolicy is behaviour-affecting and host-independent, so two
    # configs differing only in it must fingerprint differently (replicas
    # disagreeing on it should surface as drift, not coordinate differently).
    leader = job_yaml("a", extra="    clusterPolicy: Leader\n")
    every = leader.replace("Leader", "EveryNode")
    assert _id(leader) != _id(every)
    # the default is Leader, so omitting it matches an explicit Leader
    omitted = leader.replace('    clusterPolicy: Leader\n', "")
    assert _id(omitted) == _id(leader)


def test_shell_command_vs_argv_do_not_collide():
    as_shell = job_yaml("a", command="echo a b")
    as_argv = """
jobs:
  - name: a
    command:
      - echo
      - a
      - b
    schedule: "* * * * *"
"""
    assert _id(as_shell) != _id(as_argv)


def test_inline_secret_value_is_redacted():
    # two jobs differing only in the literal sentry DSN value must produce the
    # same id: the fingerprint must not embed secret material.
    tmpl = job_yaml(
        "a",
        extra=(
            "    onFailure:\n"
            "      report:\n"
            "        sentry:\n"
            "          dsn:\n"
            "            value: {secret}\n"
        ),
    )
    a = tmpl.format(secret="https://aaa@example.com/1")
    b = tmpl.format(secret="https://bbb@example.com/2")
    assert _id(a) == _id(b)


def test_having_a_secret_still_differs_from_not_having_one():
    with_dsn = job_yaml(
        "a",
        extra=(
            "    onFailure:\n"
            "      report:\n"
            "        sentry:\n"
            "          dsn:\n"
            "            value: https://aaa@example.com/1\n"
        ),
    )
    without = job_yaml("a")
    # redaction hides the *value*, not the fact that sentry is configured
    assert _id(with_dsn) != _id(without)


def test_canonical_job_uses_configured_user_not_resolved_uid():
    # construct a job without user (so no root/passwd resolution is needed),
    # then check the fingerprint reflects the configured user/group attributes
    # rather than any resolved uid/gid.
    (job,) = _jobs(job_yaml("a"))
    canon = canonical_job(job)
    assert canon["user"] is None and canon["group"] is None
    assert "uid" not in canon and "gid" not in canon

    before = job_digest(job)
    job.user = "www-data"
    job.group = "staff"
    after = canonical_job(job)
    assert after["user"] == "www-data"
    assert after["group"] == "staff"
    assert job_digest(job) != before


def test_canonical_job_is_json_safe_and_pure():
    # canonical_job must not mutate the job's own (shared) config dicts when it
    # redacts secrets, and must be stable across repeated calls.
    (job,) = _jobs(
        job_yaml(
            "a",
            extra=(
                "    onFailure:\n"
                "      report:\n"
                "        sentry:\n"
                "          dsn:\n"
                "            value: https://aaa@example.com/1\n"
            ),
        )
    )
    first = job_digest(job)
    # the real config still holds the original secret (not redacted in place)
    assert job.onFailure["report"]["sentry"]["dsn"]["value"] == (
        "https://aaa@example.com/1"
    )
    assert job_digest(job) == first


# ---------------------------------------------------------------------------
# Stability + completeness of the fingerprint.
#
# The job-set id is a cross-instance coordination contract: operators compare
# stored ids across versions, so the scheme must be STABLE (a canonicalization
# refactor must not silently change every id) and COMPLETE (every
# behavior-affecting field must be in identity). The existing tests are all
# relational (_id(A) vs _id(B)); these add a golden value, a field-set
# lock, and redaction coverage for the mail password and the onSuccess /
# onPermanentFailure action blocks.
# ---------------------------------------------------------------------------

# The golden values are the POSIX reference. The fingerprint is platform-scoped
# by design: besides the job's own `shell` (pinned below), the default report
# block's shell also defaults to platform.DEFAULT_SHELL (/bin/sh on POSIX, ""
# on Windows), so the digest legitimately differs across platforms. HA replicas
# are compared per-platform, so the POSIX value is the right tripwire and the
# test is POSIX-only. If this literal changes on POSIX, the canonicalization
# scheme changed, which REQUIRES bumping SCHEME_VERSION, not just editing the
# constant. Treat an unexpected change here as a bug, not a test to "fix".
GOLDEN_CONFIG = """
jobs:
  - name: alpha
    command: echo alpha
    schedule: "*/5 * * * *"
    shell: /bin/sh
  - name: beta
    command:
      - echo
      - beta
    schedule: "0 0 * * *"
    shell: /bin/sh
    captureStdout: true
"""

# Regenerated when onlyIfLastSucceeded entered the identity (it gates every
# scheduled fire, like `enabled`, so replicas disagreeing on it must show as
# drift). The v1 scheme had not shipped in any release at that point, so no
# operator-stored ids existed to invalidate and SCHEME_VERSION stays v1; a
# post-release change of this kind WOULD require the bump the comment above
# demands.
GOLDEN_JOB_SET_ID = (
    "v1:9e1086b120f4685e4ddd53c579b59c476b1e418ec4cdce6199c56953d13c2958"
)
GOLDEN_ALPHA_DIGEST = (
    "988333f6ca07051fb8546d20c34da1e1539f3bfb284ea3919a8e5ebf30836d21"
)


@pytest.mark.skipif(
    IS_WINDOWS, reason="golden digest is the POSIX reference (platform-scoped)"
)
def test_job_set_id_golden_value():
    jobs = _jobs(GOLDEN_CONFIG)
    assert job_set_id(jobs) == GOLDEN_JOB_SET_ID
    # the per-job digest is pinned too, so a drift can be localized to the
    # per-job canonicalization vs the set-combining step.
    assert job_digest(jobs[0]) == GOLDEN_ALPHA_DIGEST


# The Windows sibling of the golden above; the two literals differ only
# because the report block's default shell is platform-scoped ("" vs
# /bin/sh). Until this existed, an identity change that was Windows-specific
# repointed the persisted retry ladders and @reboot markers keyed by
# job_digest with every CI row green (the POSIX golden is skipped there).
# Same regen recipe as the POSIX one, run on a Windows box.
GOLDEN_JOB_SET_ID_WINDOWS = (
    "v1:f36bac1e7475f81db604725ccb1c142ec26154698889c8f55da4c0bb38f66219"
)
GOLDEN_ALPHA_DIGEST_WINDOWS = (
    "1f2f088b39c6eaab3358167b302042beead3c386673e47b5910ef1bf333f11f9"
)


@pytest.mark.skipif(
    not IS_WINDOWS,
    reason="golden digest for the Windows report-shell default",
)
def test_job_set_id_golden_value_windows():
    jobs = _jobs(GOLDEN_CONFIG)
    assert job_set_id(jobs) == GOLDEN_JOB_SET_ID_WINDOWS
    assert job_digest(jobs[0]) == GOLDEN_ALPHA_DIGEST_WINDOWS


# The goldens above are the strongest tripwire for an accidental identity
# change, one per platform-scoped report-shell default. These additionally lock
# the omit-when-default rule for the *nested* report keys on every platform:
# they assert on the presence/absence of the key and on relative digests, never
# on a platform-scoped literal. A new entry in config._REPORT_DEFAULTS merges
# into every job's report block and reaches identity without fingerprint.py
# changing at all -- which is exactly how the reporter `timeout` first shipped
# into every job's digest, repointing the persisted retry ladders and @reboot
# markers keyed by job_digest.
_REPORT_TIMEOUT_JOB = job_yaml(
    "a",
    extra=(
        "    onFailure:\n"
        "      report:\n"
        "        shell:\n"
        '          command: "true"\n'
        "{timeout}\n"
    ),
)


def _report_timeout_job(timeout=None):
    line = "" if timeout is None else "          timeout: {}".format(timeout)
    (job,) = _jobs(_REPORT_TIMEOUT_JOB.format(timeout=line))
    return job


def test_default_report_timeout_stays_out_of_identity():
    # inherited-from-defaults: the key must not appear anywhere in identity, or
    # every pre-existing job's digest changes on upgrade.
    canon = canonical_job(_report_timeout_job())
    for action in ("onFailure", "onPermanentFailure", "onSuccess"):
        shell = canon[action]["report"]["shell"]
        assert "timeout" not in shell, action


def test_explicit_default_report_timeout_matches_inherited():
    # the inline-vs-defaults guarantee, at the default value: writing the
    # default out longhand must not fork the identity. `Float()` parses it to
    # 60.0 where the inherited default is the int 60, so this also pins that
    # the two spellings agree (cf. _normalize_numbers).
    assert job_digest(_report_timeout_job(60)) == job_digest(
        _report_timeout_job()
    )


def test_non_default_report_timeout_enters_identity():
    # the other half of omit-when-default: a job that actually sets the field
    # gets a new identity, so replicas disagreeing on it show as drift.
    default = _report_timeout_job()
    tightened = _report_timeout_job(5)
    canon = canonical_job(tightened)
    assert canon["onFailure"]["report"]["shell"]["timeout"] == 5
    assert job_digest(tightened) != job_digest(default)


EXPECTED_CANONICAL_FIELDS = frozenset(
    {
        "name",
        "command",
        "schedule",
        "shell",
        "concurrencyPolicy",
        "clusterPolicy",
        "captureStderr",
        "captureStdout",
        "streamPrefix",
        "saveLimit",
        "maxLineLength",
        "timezone",
        "enabled",
        # gates every scheduled fire (like `enabled`): replicas disagreeing
        # on it must show as drift, so it is part of the identity.
        "onlyIfLastSucceeded",
        "failsWhen",
        "onFailure",
        "onPermanentFailure",
        "onSuccess",
        "environment",
        "executionTimeout",
        "killTimeout",
        "statsd",
        "user",
        "group",
    }
)


def test_canonical_job_field_set_is_locked():
    # adding or removing a field from the identity changes every id, so it must
    # be a deliberate decision. This fails loudly and names the drift, instead
    # of a field silently entering/leaving identity in an unrelated edit.
    (job,) = _jobs(job_yaml("a"))
    assert set(canonical_job(job).keys()) == EXPECTED_CANONICAL_FIELDS


def test_working_directory_stays_out_of_identity(tmp_path):
    # A deliberate exclusion, for the reason environment VALUES are excluded:
    # a working directory is a per-host path, and a fleet legitimately runs
    # the same logical job from a Windows path on one replica and a POSIX
    # path on another.  Folding it in would make byte-identical job sets
    # fingerprint differently across those hosts, which reads as permanent
    # drift and splits the job-set id the state and cluster backends
    # namespace on.  Set is the interesting direction: unset would pass
    # against any implementation that respected omit-when-default.
    plain = job_yaml("a")
    relocated = job_yaml(
        "a", extra="    workingDirectory: '{}'\n".format(tmp_path)
    )
    (job,) = _jobs(relocated)
    assert job.workingDirectory == str(tmp_path)
    assert "workingDirectory" not in canonical_job(job)
    assert _id(plain) == _id(relocated)


def test_priority_enters_identity_only_when_set():
    # The other half of the pair above.  A priority is host-independent (the
    # LEVEL is stored, never the nice number or priority class one platform
    # resolves it to) and it changes how the job runs, so replicas that
    # disagree on it must show as drift rather than quietly running the same
    # work at different priorities.
    plain = job_yaml("a")
    lowered = job_yaml("a", extra="    priority: idle\n")
    (job,) = _jobs(lowered)
    assert canonical_job(job)["priority"] == "idle"
    (plain_job,) = _jobs(plain)
    assert "priority" not in canonical_job(plain_job)
    assert _id(lowered) != _id(plain)

    # But only when set.  Writing the default level longhand has to hash the
    # same as saying nothing, which is both the inline-versus-defaults
    # guarantee and what keeps every persisted retry ladder and @reboot
    # marker keyed by job_digest pointing where it already pointed.
    assert _id(job_yaml("a", extra="    priority: normal\n")) == _id(plain)


def _limits_yaml(body):
    return job_yaml("a", extra="    resourceLimits:\n" + body)


def test_resource_limits_enter_identity_only_when_set():
    # Caps are host-independent and change how the job runs, so replicas
    # that disagree on them show as drift, like priority.
    plain = job_yaml("a")
    capped = _limits_yaml("      cpu: 1.5\n      memory: 512M\n")
    (job,) = _jobs(capped)
    assert canonical_job(job)["resourceLimits"] == {
        "cpu": 1.5,
        "memory": 512 * 1024 * 1024,
        "processes": None,
        "required": False,
    }
    (plain_job,) = _jobs(plain)
    assert "resourceLimits" not in canonical_job(plain_job)
    assert _id(capped) != _id(plain)
    # every cap and the required flag is identity
    for variant in (
        "      cpu: 2\n      memory: 512M\n",
        "      cpu: 1.5\n      memory: 1G\n",
        "      cpu: 1.5\n      memory: 512M\n      processes: 8\n",
        "      cpu: 1.5\n      memory: 512M\n      required: true\n",
    ):
        assert _id(_limits_yaml(variant)) != _id(capped)

    # A map with no cap normalizes to no limits, so it hashes as unset.
    assert _id(_limits_yaml("      cpu: max\n      required: true\n")) == (
        _id(plain)
    )


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("      cpu: 1.0\n      memory: 512MiB\n", id="float-mib"),
        pytest.param('      cpu: "1"\n      memory: 536870912\n', id="bytes"),
        pytest.param(
            "      cpu: 1\n      memory: 0.5g\n      processes: max\n",
            id="decimal-unit-and-max",
        ),
    ],
)
def test_equivalent_resource_limit_spellings_share_an_identity(body):
    assert _id(_limits_yaml(body)) == _id(
        _limits_yaml("      cpu: 1\n      memory: 512M\n")
    )


def _exit_codes_yaml(*codes):
    return job_yaml(
        "a",
        extra="    successExitCodes:\n"
        + "".join("      - {}\n".format(code) for code in codes),
    )


def test_success_exit_codes_enter_identity_only_when_set():
    # The codes decide which runs fail, so replicas that disagree on them
    # show as drift, like failsWhen.
    plain = job_yaml("a")
    accepting = _exit_codes_yaml(0, 1)
    (job,) = _jobs(accepting)
    assert canonical_job(job)["successExitCodes"] == [0, 1]
    (plain_job,) = _jobs(plain)
    assert "successExitCodes" not in canonical_job(plain_job)
    assert _id(accepting) != _id(plain)
    # every code is identity, and so is a list that leaves 0 out
    ids = [
        _id(plain),
        _id(accepting),
        _id(_exit_codes_yaml(0, 2)),
        _id(_exit_codes_yaml(1)),
    ]
    assert len(set(ids)) == 4

    # But only when set. Writing the default list longhand hashes the same
    # as saying nothing, so a job that sets no list keeps its digest.
    assert _id(_exit_codes_yaml(0)) == _id(plain)
    assert job_digest(_jobs(_exit_codes_yaml(0))[0]) == job_digest(plain_job)


def test_equivalent_success_exit_code_spellings_share_an_identity():
    accepting = _exit_codes_yaml(0, 1)
    # the order of the codes and a repeated code are spelling
    assert _id(_exit_codes_yaml(1, 0, 1)) == _id(accepting)
    # and so is where the list is written
    via_defaults = (
        "\ndefaults:\n  successExitCodes:\n    - 0\n    - 1" + job_yaml("a")
    )
    assert _id(via_defaults) == _id(accepting)


_IDENTITY_BASE = job_yaml(
    "a",
    extra=(
        "    concurrencyPolicy: Allow\n"
        "    captureStderr: false\n"
        "    captureStdout: false\n"
        '    streamPrefix: "p"\n'
        "    saveLimit: 4096\n"
        "    maxLineLength: 4096\n"
        "    executionTimeout: 10\n"
        "    killTimeout: 30\n"
    ),
)


@pytest.mark.parametrize(
    "old, new",
    [
        ("concurrencyPolicy: Allow", "concurrencyPolicy: Forbid"),
        ("captureStderr: false", "captureStderr: true"),
        ("captureStdout: false", "captureStdout: true"),
        ('streamPrefix: "p"', 'streamPrefix: "q"'),
        ("saveLimit: 4096", "saveLimit: 8192"),
        ("maxLineLength: 4096", "maxLineLength: 8192"),
        ("executionTimeout: 10", "executionTimeout: 20"),
        ("killTimeout: 30", "killTimeout: 60"),
        ("name: a", "name: b"),
    ],
)
def test_identity_field_change_changes_id(old, new):
    # each of these fields affects firing/behavior, so a change must change the
    # id (else HA replicas with different behavior would wrongly match).
    variant = _IDENTITY_BASE.replace(old, new)
    assert variant != _IDENTITY_BASE  # the replacement actually fired
    assert _id(_IDENTITY_BASE) != _id(variant)


def test_statsd_presence_changes_id():
    without = job_yaml("a")
    with_statsd = job_yaml(
        "a",
        extra=(
            "    statsd:\n"
            "      host: localhost\n"
            "      port: 8125\n"
            "      prefix: yacron\n"
        ),
    )
    assert _id(without) != _id(with_statsd)


def test_fails_when_change_changes_id():
    base = job_yaml(
        "a", extra="    failsWhen:\n      producesStdout: false\n"
    )
    variant = base.replace("producesStdout: false", "producesStdout: true")
    assert _id(base) != _id(variant)


def _mail_pw_config(secret):
    return job_yaml(
        "a",
        extra=(
            "    onFailure:\n"
            "      report:\n"
            "        mail:\n"
            "          from: a@b.com\n"
            "          to: c@d.com\n"
            "          smtpHost: smtp\n"
            "          password:\n"
            "            value: {secret}\n"
        ).format(secret=secret),
    )


def test_inline_mail_password_is_redacted():
    # two configs differing only in the mail password value must produce the
    # same: the id is logged and HTTP-served, so it must embed no secret.
    assert _id(_mail_pw_config("hunter2")) == _id(_mail_pw_config("swordfish"))


def test_mail_password_presence_still_changes_id():
    with_pw = _mail_pw_config("hunter2")
    without_pw = job_yaml(
        "a",
        extra=(
            "    onFailure:\n"
            "      report:\n"
            "        mail:\n"
            "          from: a@b.com\n"
            "          to: c@d.com\n"
            "          smtpHost: smtp\n"
        ),
    )
    # redaction hides the value, not the fact that a password is configured
    assert _id(with_pw) != _id(without_pw)


def _sentry_action_config(action, secret):
    return job_yaml(
        "a",
        extra=(
            "    {action}:\n"
            "      report:\n"
            "        sentry:\n"
            "          dsn:\n"
            "            value: {secret}\n"
        ).format(action=action, secret=secret),
    )


@pytest.mark.parametrize("action", ["onSuccess", "onPermanentFailure"])
def test_sentry_secret_redacted_in_action_block(action):
    # redaction must be wired through ALL action blocks, not just onFailure
    # (which the existing test covers).
    a = _sentry_action_config(action, "https://aaa@example.com/1")
    b = _sentry_action_config(action, "https://bbb@example.com/2")
    assert _id(a) == _id(b)


def _webhook_config(url, auth="s3cret"):
    return job_yaml(
        "a",
        extra=(
            "    onFailure:\n"
            "      report:\n"
            "        webhook:\n"
            "          url:\n"
            "            value: {url}\n"
            "          headers:\n"
            "            Authorization: {auth}\n"
        ).format(url=url, auth=auth),
    )


def test_inline_webhook_url_is_redacted():
    # a Slack/Discord-style webhook URL embeds its token, so two configs
    # differing only in the inline URL value must produce the same id.
    a = _webhook_config("https://hooks.slack.com/services/AAA")
    b = _webhook_config("https://hooks.slack.com/services/BBB")
    assert _id(a) == _id(b)


def test_webhook_header_values_are_redacted():
    # header values commonly carry credentials (e.g. Authorization); only the
    # header *names* are part of the identity.
    a = _webhook_config("https://example.com/hook", auth="tokenA")
    b = _webhook_config("https://example.com/hook", auth="tokenB")
    assert _id(a) == _id(b)


def test_webhook_presence_still_changes_id():
    with_hook = _webhook_config("https://example.com/hook")
    without = job_yaml("a")
    # redaction hides the value, not the fact that a webhook is configured
    assert _id(with_hook) != _id(without)


# ---------------------------------------------------------------------------
# Unit tests for the report/action redactors directly, including the arcs
# where the secret-bearing blocks are absent.
# ---------------------------------------------------------------------------


def test_redact_report_passes_through_when_no_secret_bearing_blocks():
    # no sentry / mail / webhook: every isinstance gate is skipped and the
    # non-secret content survives unchanged (a fresh copy, input untouched).
    report = {"shell": {"command": "true"}}
    out = _redact_report(report)
    assert out == {"shell": {"command": "true"}}
    assert out is not report


def test_redact_report_redacts_every_secret_leaf():
    report = {
        "sentry": {"dsn": {"value": "https://k@example.com/1"}},
        "mail": {"password": {"value": "hunter2"}},
        "webhook": {
            "url": {"value": "https://hooks.example.com/AAA"},
            "headers": {"Authorization": "token-abc"},
        },
    }
    out = _redact_report(report)
    assert out["sentry"]["dsn"]["value"] == _SECRET_PLACEHOLDER
    assert out["mail"]["password"]["value"] == _SECRET_PLACEHOLDER
    assert out["webhook"]["url"]["value"] == _SECRET_PLACEHOLDER
    assert out["webhook"]["headers"]["Authorization"] == _SECRET_PLACEHOLDER
    # copy-on-write: the caller's dict still holds the real secrets
    assert report["mail"]["password"]["value"] == "hunter2"
    assert report["webhook"]["headers"]["Authorization"] == "token-abc"


def test_redact_report_webhook_url_only_without_headers():
    # webhook present with a url but no headers dict: exercises the
    # headers-absent arc while still redacting the url value.
    out = _redact_report({"webhook": {"url": {"value": "https://x/AAA"}}})
    assert out["webhook"]["url"]["value"] == _SECRET_PLACEHOLDER
    assert "headers" not in out["webhook"]


def test_redact_report_webhook_with_no_url_and_no_headers_untouched():
    # webhook is a dict but carries neither a url value nor headers, so no new
    # webhook copy is made and the block passes through unchanged.
    out = _redact_report({"webhook": {"body": "static template"}})
    assert out["webhook"] == {"body": "static template"}


def test_redact_action_without_report_preserves_other_keys():
    # no report key: the redactor copies the action and returns it as-is.
    out = _redact_action({"retry": {"maximumRetries": 3}})
    assert out == {"retry": {"maximumRetries": 3}}


def test_redact_action_with_report_redacts_nested_secret():
    action = {"report": {"sentry": {"dsn": {"value": "https://k@e/1"}}}}
    out = _redact_action(action)
    assert out["report"]["sentry"]["dsn"]["value"] == _SECRET_PLACEHOLDER
    # original untouched
    assert action["report"]["sentry"]["dsn"]["value"] == "https://k@e/1"


# ---------------------------------------------------------------------------
# sla / onLate exclusion: alerting-only config must never shift identity, or
# every persisted digest (retry ladders, @reboot markers) is mass-invalidated
# the moment an operator adds a threshold.
# ---------------------------------------------------------------------------

_SLA_BARE = job_yaml("a")

_SLA_CONFIGURED = job_yaml(
    "a",
    extra=(
        "    sla:\n"
        "      maxTimeSinceSuccessSeconds: 3600\n"
        "      lateAfterSeconds: 300\n"
        "      maxRuntimeSeconds: 1200\n"
        "    onLate:\n"
        "      report:\n"
        "        shell:\n"
        "          command: notify\n"
    ),
)


def test_sla_and_onlate_stay_out_of_canonical_job():
    # even a job that fully configures both blocks emits neither key
    (job,) = _jobs(_SLA_CONFIGURED)
    canon = canonical_job(job)
    assert "sla" not in canon
    assert "onLate" not in canon


def test_sla_and_onlate_do_not_change_id():
    assert _id(_SLA_BARE) == _id(_SLA_CONFIGURED)


def test_job_digest_unchanged_by_sla_attributes():
    # regression lock: a config without sla/onLate keeps its digest
    # byte-identical whatever those attributes hold, proving the digest
    # never reads them.
    (job,) = _jobs(_SLA_BARE)
    before = job_digest(job)
    before_set = job_set_id([job])
    job.sla = {
        "maxTimeSinceSuccessSeconds": 60,
        "lateAfterSeconds": 60,
        "maxRuntimeSeconds": 60,
    }
    job.onLate = {"report": {"shell": {"command": "notify"}}}
    assert job_digest(job) == before
    assert job_set_id([job]) == before_set


# ---------------------------------------------------------------------------
# report.eventlog and job identity
# ---------------------------------------------------------------------------


def test_default_eventlog_block_stays_out_of_identity():
    # the block post-dates the v1 scheme, so at its defaults it must leave
    # the canonical form entirely; otherwise adding it would have repointed
    # every existing job's digest on upgrade.
    job = _jobs(
        "jobs:\n  - name: a\n    command: x\n    schedule: '* * * * *'\n"
    )[0]
    canonical = canonical_job(job)
    for hook in ("onFailure", "onPermanentFailure", "onSuccess", "onLate"):
        block = canonical.get(hook) or {}
        assert "eventlog" not in (block.get("report") or {})


def test_enabled_eventlog_changes_the_digest():
    # opting in IS drift: what happens on failure changed.
    plain = _jobs(
        "jobs:\n  - name: a\n    command: x\n    schedule: '* * * * *'\n"
    )
    enabled = _jobs(
        "jobs:\n"
        "  - name: a\n"
        "    command: x\n"
        "    schedule: '* * * * *'\n"
        "    onFailure:\n"
        "      report:\n"
        "        eventlog:\n"
        "          enabled: true\n"
    )
    assert job_set_id(plain) != job_set_id(enabled)


def test_eventlog_source_is_identity_when_the_block_is_set():
    def _with(source):
        return _jobs(
            "jobs:\n"
            "  - name: a\n"
            "    command: x\n"
            "    schedule: '* * * * *'\n"
            "    onFailure:\n"
            "      report:\n"
            "        eventlog:\n"
            "          enabled: true\n"
            "          source: {}\n".format(source)
        )

    assert job_set_id(_with("alpha")) != job_set_id(_with("beta"))


# ---------------------------------------------------------------------------
# The serialization splice.
#
# job_set_id() assembles each payload from cached fragments for the hook
# blocks its jobs share (fingerprint._spliced_bytes), while job_digest()
# without a memo serializes the whole dict in one encoder call.  The two MUST
# agree on every byte: the id namespaces the state and cluster backends, so a
# divergence would surface as a fleet that had quietly stopped sharing state
# with itself rather than as a visibly wrong answer.
# ---------------------------------------------------------------------------

# Keys that sort immediately around the three hook keys, plus keys and values
# holding the JSON metacharacters a naive splice would trip over.
SPLICE_DOCS = [
    {},
    {"a": 1},
    {"onFailure": {}},
    {"onFailure": {}, "onPermanentFailure": {}, "onSuccess": {}},
    # a run before the hooks, after them, and both
    {"AAA": 1, "onFailure": {"x": 1}},
    {"zzz": 1, "onSuccess": {"x": 1}},
    {"AAA": 1, "onFailure": {"x": 1}, "zzz": 2},
    # neighbours that sort just outside and just between the hook keys
    {
        "onFailur": 1,
        "onFailure": {"a": 1},
        "onFailure0": 2,
        "onPermanentFailurd": 3,
        "onPermanentFailure": {"b": 2},
        "onSucces": 4,
        "onSuccess": {"c": 3},
        "onSuccess0": 5,
        "onlyIfLastSucceeded": True,
    },
    # a hook that is not a dict at all, and two that are the same object
    {"onFailure": 0, "onSuccess": 0},
    {"onFailure": "", "onPermanentFailure": None, "onSuccess": [1, 2]},
    # keys and values that look like the splice's own output
    {'"onFailure":0': 1, "onFailure": {"y": 2}},
    {"onFailure": {"v": '","onSuccess":0,"'}, "k": '{"a":1}'},
    {"onFailure": {"v": 'a\\b"c\nd\te\x00'}, "\x00": "\x7f"},
    # non-ASCII, which ensure_ascii escapes and the byte slicing must survive
    {"é中": "\U0001f600", "onSuccess": {"中": "é"}},
    # nested hook-named keys, which are NOT top level and must not be spliced
    {"a": {"onFailure": {"x": 1}}, "onFailure": {"a": {"onSuccess": 2}}},
    # every value type the walker can hand it
    {"f": 0.5, "i": 3, "b": True, "n": None, "l": [], "d": {}},
]


@pytest.mark.parametrize("doc", SPLICE_DOCS, ids=range(len(SPLICE_DOCS)))
def test_spliced_payload_matches_the_plain_encoder(doc):
    doc = _normalize_numbers(doc)
    memo = _new_memo()
    expected = _canonical_json(doc).encode("ascii")
    # twice: the second call reads the fragments the first one cached, which
    # is the path every job after the first in a set takes.
    assert _spliced_bytes(doc, memo) == expected
    assert _spliced_bytes(doc, memo) == expected


SPLICE_CONFIG = """
defaults:
  environment:
    - key: ZED
      value: z
    - key: ALPHA
      value: a
  onFailure:
    retry:
      maximumRetries: 3
      initialDelay: 1.0
      maximumDelay: 30
      backoffMultiplier: 2.0
    report:
      sentry:
        dsn:
          value: https://aaa@example.com/1
jobs:
  - name: shares the defaults
    command: echo one
    schedule: "*/5 * * * *"
  - name: also shares them
    command:
      - echo
      - two
    schedule: "0 0 * * *"
  - name: overrides its own hook
    command: echo three
    schedule: "@daily"
    executionTimeout: 0.5
    killTimeout: 30
    onSuccess:
      report:
        shell:
          command: echo done
"""


def test_memoized_digest_matches_the_unmemoized_one():
    # the invariant the splice rests on, over two jobs that share their hook
    # blocks and one that overrides a hook.
    jobs = _jobs(SPLICE_CONFIG)
    memo = _new_memo()
    for job in jobs:
        assert job_digest(job, memo) == job_digest(job)


def test_job_set_id_matches_digests_taken_one_at_a_time():
    jobs = _jobs(SPLICE_CONFIG)
    memo = _new_memo()
    assert job_set_id(jobs) == job_set_id(jobs)
    # a set built from per-job (memo-free) digests must land on the same id
    assert sorted(job_digest(job, memo) for job in jobs) == sorted(
        job_digest(job) for job in jobs
    )


def test_shared_hook_fragments_are_cached_but_one_off_blocks_are_not():
    # guards the optimization itself: if the sharing ever stops (a merge that
    # copies instead of pointing, say), the splice still answers correctly and
    # only the speed quietly regresses, so assert on the cache directly.
    jobs = _jobs(SPLICE_CONFIG)
    memo = _new_memo()
    for job in jobs:
        job_digest(job, memo)
    stored = [payload for _, payload in memo.fragments.values()]
    # the three blocks the first two jobs share are held as bytes
    assert sum(1 for payload in stored if payload is not None) == 3
    # the third job's own onSuccess is remembered without its text, so a
    # fleet of one-off hooks costs a pointer per job
    assert sum(1 for payload in stored if payload is None) == 1


def test_one_job_never_stores_a_fragment_payload():
    (job,) = _jobs(job_yaml("a"))
    memo = _new_memo()
    job_digest(job, memo)
    assert [payload for _, payload in memo.fragments.values()] == [
        None,
        None,
        None,
    ]

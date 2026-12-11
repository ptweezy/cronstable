"""Tests for the native Prometheus metrics endpoint (cronstable.prometheus).

Three tiers, mirroring the web-API tests in test_cron_web.py: pure unit
tests for the exposition renderer and the accumulator registry, direct
handler calls with a fake request, and real-HTTP tests that stand the
server up via start_stop_web_app and scrape it like Prometheus would.
"""

import asyncio
import datetime
import math
import subprocess
import sys
import threading
from functools import partial

import pytest

import cronstable.cron
from cronstable.cron import Cron, JobRunInfo
from cronstable.job import JobOutputStream
from cronstable.prometheus import (
    CONTENT_TYPE_OPENMETRICS,
    CONTENT_TYPE_TEXT,
    DEFAULT_DURATION_BUCKETS,
    MetricFamily,
    PrometheusMetrics,
    escape_label_value,
    format_value,
    render_families,
    resolve_metrics_config,
)
from tests._commands import (
    cmd_print,
    cmd_print_sleep_print,
    cmd_sleep,
    yaml_command,
)
from tests._helpers import _wait_until
from tests.conftest import Req, _cron


def sample_value(text, name, **labels):
    """Return the value of the sample ``name{labels...}`` in ``text``.

    Label order in the exposition is an implementation detail, so match on
    the parsed label set, not the literal line.
    """
    for line in text.splitlines():
        if line.startswith("#") or not line.startswith(name):
            continue
        rest = line[len(name):]
        if rest.startswith("{"):
            label_str, _, value_str = rest[1:].partition("} ")
            found = {}
            for part in label_str.split(","):
                key, _, val = part.partition("=")
                found[key] = val.strip('"')
            if found != {k: str(v) for k, v in labels.items()}:
                continue
            return float(value_str)
        elif rest.startswith(" ") and not labels:
            return float(rest.strip())
    return None


# ---------------------------------------------------------------------------
# metric readers: ``sample_value`` with the family name pre-bound (B5).
# Call as ``_job_runs(text, job_name="j", status="success")``; the exposition
# text stays a per-call argument because most tests re-render between
# asserts.
# ---------------------------------------------------------------------------

_job_runs = partial(sample_value, name="cronstable_job_runs_total")
_last_success_ts = partial(
    sample_value, name="cronstable_job_last_success_timestamp_seconds"
)
_last_failure_ts = partial(
    sample_value, name="cronstable_job_last_failure_timestamp_seconds"
)
_duration_bucket = partial(
    sample_value, name="cronstable_job_duration_seconds_bucket"
)
_duration_sum = partial(
    sample_value, name="cronstable_job_duration_seconds_sum"
)
_duration_count = partial(
    sample_value, name="cronstable_job_duration_seconds_count"
)
_cpu_seconds = partial(sample_value, name="cronstable_job_cpu_seconds_total")
_peak_rss = partial(sample_value, name="cronstable_job_peak_rss_bytes")
_sla_breaches = partial(
    sample_value, name="cronstable_job_sla_breaches_total"
)
_paused = partial(sample_value, name="cronstable_job_paused")
_late = partial(sample_value, name="cronstable_job_late")
_start_failures = partial(
    sample_value, name="cronstable_job_start_failures_total"
)
_retries = partial(sample_value, name="cronstable_job_retries_total")
_permanent_failures = partial(
    sample_value, name="cronstable_job_permanent_failures_total"
)
_reload_ok = partial(
    sample_value, name="cronstable_config_last_reload_successful"
)
_reload_ok_ts = partial(
    sample_value,
    name="cronstable_config_last_reload_success_timestamp_seconds",
)
_jobs_by_state = partial(sample_value, name="cronstable_jobs")
_job_enabled = partial(sample_value, name="cronstable_job_enabled")
_job_running = partial(sample_value, name="cronstable_job_running")
_next_run_ts = partial(
    sample_value, name="cronstable_job_next_run_timestamp_seconds"
)
_last_run_success = partial(
    sample_value, name="cronstable_job_last_run_success"
)
_last_run_exit_code = partial(
    sample_value, name="cronstable_job_last_run_exit_code"
)
_last_run_duration = partial(
    sample_value, name="cronstable_job_last_run_duration_seconds"
)
_last_run_cpu = partial(
    sample_value, name="cronstable_job_last_run_cpu_seconds"
)
_last_run_rss = partial(
    sample_value, name="cronstable_job_last_run_max_rss_bytes"
)
_job_info = partial(sample_value, name="cronstable_job_info")
_cluster_enabled = partial(sample_value, name="cronstable_cluster_enabled")
_cluster_info = partial(sample_value, name="cronstable_cluster_info")
_cluster_size = partial(sample_value, name="cronstable_cluster_size")
_cluster_quorum = partial(sample_value, name="cronstable_cluster_quorum")
_cluster_quorate = partial(sample_value, name="cronstable_cluster_quorate")
_cluster_is_leader = partial(
    sample_value, name="cronstable_cluster_is_leader"
)
_cluster_leader_info = partial(
    sample_value, name="cronstable_cluster_leader_info"
)
_cluster_conflict = partial(sample_value, name="cronstable_cluster_conflict")
_cluster_peers = partial(sample_value, name="cronstable_cluster_peers")
_leader_transitions = partial(
    sample_value, name="cronstable_cluster_leader_transitions_total"
)
_quorum_transitions = partial(
    sample_value, name="cronstable_cluster_quorum_transitions_total"
)
_lock_acquisitions = partial(
    sample_value, name="cronstable_state_lock_acquisitions_total"
)
_lock_wait = partial(
    sample_value, name="cronstable_state_lock_wait_seconds_total"
)
_throttled_ops = partial(
    sample_value, name="cronstable_state_throttled_ops_total"
)
_throttle_wait = partial(
    sample_value, name="cronstable_state_throttle_wait_seconds_total"
)
_state_ops = partial(sample_value, name="cronstable_state_ops_total")


# ---------------------------------------------------------------------------
# exposition renderer
# ---------------------------------------------------------------------------


def test_escape_label_value():
    assert escape_label_value('a"b\\c\nd') == 'a\\"b\\\\c\\nd'
    # a carriage return is escaped too: a raw CR is not valid inside a quoted
    # label value in the OpenMetrics exposition grammar.
    assert escape_label_value("a\rb") == "a\\rb"


def test_format_value():
    assert format_value(0) == "0"
    assert format_value(3.0) == "3"
    assert format_value(-2.5) == "-2.5"
    assert format_value(math.inf) == "+Inf"
    assert format_value(-math.inf) == "-Inf"
    assert format_value(math.nan) == "NaN"
    # timestamps must keep full precision, not scientific notation
    assert format_value(1783009182.2757554) == "1783009182.2757554"


def test_render_counter_text_format():
    fam = MetricFamily("app_runs", "counter", "Runs.")
    fam.add({"job_name": "a"}, 3)
    text = render_families([fam])
    assert "# HELP app_runs_total Runs." in text
    assert "# TYPE app_runs_total counter" in text
    assert 'app_runs_total{job_name="a"} 3' in text
    assert "# EOF" not in text


def test_render_counter_openmetrics():
    fam = MetricFamily("app_runs", "counter", "Runs.")
    fam.add({}, 1)
    text = render_families([fam], openmetrics=True)
    # OpenMetrics names the family without the _total suffix, but the
    # sample itself still carries it; the output ends with # EOF.
    assert "# TYPE app_runs counter" in text
    assert "app_runs_total 1" in text
    assert text.endswith("# EOF\n")


def test_render_info_metric():
    fam = MetricFamily("app", "info", "Build info.")
    fam.add({"version": "1.0"}, 1)
    text = render_families([fam])
    assert "# TYPE app_info gauge" in text
    assert 'app_info{version="1.0"} 1' in text
    om = render_families([fam], openmetrics=True)
    assert "# TYPE app info" in om
    assert 'app_info{version="1.0"} 1' in om


def test_render_skips_empty_families():
    fam = MetricFamily("app_empty", "gauge", "Nothing.")
    assert "app_empty" not in render_families([fam])


def test_render_escapes_help_and_labels():
    fam = MetricFamily("app_g", "gauge", "line1\nline2")
    fam.add({"name": 'quo"te'}, 1)
    text = render_families([fam])
    assert "# HELP app_g line1\\nline2" in text
    assert 'app_g{name="quo\\"te"} 1' in text


def test_render_escapes_help_quotes_openmetrics_only():
    # the OpenMetrics ABNF forbids a raw double quote in HELP text, while
    # the classic text format treats \" as two literal characters -- so
    # the quote is escaped only on the OpenMetrics rendering.
    fam = MetricFamily("app_g", "gauge", 'say "hi"')
    fam.add({}, 1)
    assert '# HELP app_g say "hi"' in render_families([fam])
    assert '# HELP app_g say \\"hi\\"' in render_families(
        [fam], openmetrics=True
    )


# ---------------------------------------------------------------------------
# web.metrics config resolution
# ---------------------------------------------------------------------------


def test_resolve_metrics_config_default_on():
    resolved = resolve_metrics_config({"listen": ["http://127.0.0.1:0"]})
    assert resolved == {
        "public": False,
        "durationBuckets": DEFAULT_DURATION_BUCKETS,
    }


def test_resolve_metrics_config_bool_shorthand():
    assert resolve_metrics_config({"metrics": False}) is None
    resolved = resolve_metrics_config({"metrics": True})
    assert resolved is not None and resolved["public"] is False


def test_resolve_metrics_config_map_form():
    assert resolve_metrics_config({"metrics": {"enabled": False}}) is None
    resolved = resolve_metrics_config(
        {"metrics": {"public": True, "durationBuckets": [1.0, 10.0]}}
    )
    assert resolved == {"public": True, "durationBuckets": (1.0, 10.0)}


def test_peer_statuses_mirror_the_cluster_vocabulary():
    """PEER_STATUSES is a hand-kept mirror of cluster's STATUS_* constants
    (kept as literals so the leaf module never imports the cluster
    machinery). This is the drift guard the mirror comment promises: a new
    STATUS_* constant that never reaches the mirror would zero-fill the
    per-peer gauge for every status except the one it silently misses."""
    from cronstable import cluster, prometheus

    cluster_statuses = {
        value
        for name, value in vars(cluster).items()
        if name.startswith("STATUS_") and isinstance(value, str)
    }
    assert set(prometheus.PEER_STATUSES) == cluster_statuses
    # the tuple is a label vocabulary: a duplicate would render the same
    # series twice
    assert len(prometheus.PEER_STATUSES) == len(set(prometheus.PEER_STATUSES))


# ---------------------------------------------------------------------------
# accumulator registry
# ---------------------------------------------------------------------------


def _registry_text(metrics):
    """Render ``metrics`` against a job-less Cron (accumulators only)."""
    cron = Cron(None)
    cron.metrics = metrics
    return metrics.render(cron)


def test_registry_counts_runs_and_outcome_timestamps():
    metrics = PrometheusMetrics()
    metrics.job_run_recorded("j", "success", 2.0)
    metrics.job_run_recorded("j", "failure", 400.0)
    metrics.job_run_recorded("j", "cancelled", None)
    text = _registry_text(metrics)
    assert _job_runs(text, job_name="j", status="success") == 1
    assert _job_runs(text, job_name="j", status="failure") == 1
    assert _job_runs(text, job_name="j", status="cancelled") == 1
    # both last-outcome timestamps were stamped
    assert _last_success_ts(text, job_name="j") is not None
    assert _last_failure_ts(text, job_name="j") is not None
    # histogram: 2.0 lands in le=5.0 and later, 400.0 only from le=900;
    # the cancelled run carried no duration.
    assert _duration_bucket(text, job_name="j", le="1.0") == 0
    assert _duration_bucket(text, job_name="j", le="5.0") == 1
    assert _duration_bucket(text, job_name="j", le="900.0") == 2
    assert _duration_bucket(text, job_name="j", le="+Inf") == 2
    assert _duration_sum(text, job_name="j") == 402.0
    assert _duration_count(text, job_name="j") == 2


def test_registry_counts_skipped_runs_neutrally():
    # the synthetic ledger row a paused job writes: counted under its own
    # zero-filled status label, stamping neither last-outcome timestamp.
    metrics = PrometheusMetrics()
    metrics.job_run_recorded("j", "skipped", None)
    metrics.job_run_recorded("other", "success", 1.0)
    text = _registry_text(metrics)
    assert _job_runs(text, job_name="j", status="skipped") == 1
    assert _last_success_ts(text, job_name="j") is None
    assert _last_failure_ts(text, job_name="j") is None
    # jobs that never skipped still export the series, zero-filled
    assert _job_runs(text, job_name="other", status="skipped") == 0


def test_registry_accumulates_cpu_and_peak_rss():
    from cronstable.resources import ResourceUsage

    metrics = PrometheusMetrics()
    metrics.job_run_recorded(
        "j", "success", 2.0, ResourceUsage(1.0, 0.5, 1000, 3)
    )
    metrics.job_run_recorded(
        "j", "success", 3.0, ResourceUsage(2.0, 1.0, 4000, 5)
    )
    text = _registry_text(metrics)
    # user/system CPU accumulate as a per-mode counter
    assert _cpu_seconds(text, job_name="j", mode="user") == 3.0
    assert _cpu_seconds(text, job_name="j", mode="system") == 1.5
    # peak RSS is a high-water mark across runs, not a sum
    assert _peak_rss(text, job_name="j") == 4000


def test_registry_cpu_absent_for_unmonitored_job():
    metrics = PrometheusMetrics()
    metrics.job_run_recorded("j", "success", 2.0)  # no resources
    text = _registry_text(metrics)
    # an unmonitored job exports no CPU counter / peak-RSS gauge at all
    assert _cpu_seconds(text, job_name="j", mode="user") is None
    assert _peak_rss(text, job_name="j") is None


def test_counter_snapshot_round_trip_seeds_cpu():
    from cronstable.resources import ResourceUsage

    metrics = PrometheusMetrics()
    metrics.job_run_recorded(
        "j", "success", 2.0, ResourceUsage(1.0, 0.5, 8000, 3)
    )
    snap = metrics.counters_snapshot()

    restored = PrometheusMetrics()
    seeded = restored.seed_counters(snap, keep=["j"])
    assert seeded == 1
    text = _registry_text(restored)
    assert _cpu_seconds(text, job_name="j", mode="user") == 1.0
    assert _peak_rss(text, job_name="j") == 8000


def test_seed_counters_skips_corrupt_cpu_sums():
    from cronstable.resources import ResourceUsage

    def snapshot_with(value):
        return {
            "buckets": list(DEFAULT_DURATION_BUCKETS),
            "jobs": {"j": {"cpu_user_sum": value, "cpu_system_sum": value}},
        }

    # a corrupted or hand-edited snapshot (negative, NaN, or bool) must be
    # skipped field-by-field, never fatal, and never poison the counter
    for bad in (-1000, float("nan"), True):
        metrics = PrometheusMetrics()
        metrics.job_run_recorded(
            "j", "success", 2.0, ResourceUsage(1.0, 0.5, 8000, 3)
        )
        metrics.seed_counters(snapshot_with(bad), keep=["j"])
        text = _registry_text(metrics)
        assert _cpu_seconds(text, job_name="j", mode="user") == 1.0
        assert _cpu_seconds(text, job_name="j", mode="system") == 0.5

    # a normal positive value still seeds (added to the live accumulator)
    metrics = PrometheusMetrics()
    metrics.job_run_recorded(
        "j", "success", 2.0, ResourceUsage(1.0, 0.5, 8000, 3)
    )
    metrics.seed_counters(snapshot_with(2.5), keep=["j"])
    text = _registry_text(metrics)
    assert _cpu_seconds(text, job_name="j", mode="user") == 3.5
    assert _cpu_seconds(text, job_name="j", mode="system") == 3.0


def test_counter_snapshot_round_trip_seeds_sla_breaches():
    metrics = PrometheusMetrics()
    metrics.job_sla_breach("j", "lateAfter")
    metrics.job_sla_breach("j", "lateAfter")
    metrics.job_sla_breach("j", "maxRuntime")
    snap = metrics.counters_snapshot()

    restored = PrometheusMetrics()
    # an event recorded before the seed ran must be added, not overwritten
    restored.job_sla_breach("j", "lateAfter")
    assert restored.seed_counters(snap, keep=["j"]) == 1
    text = _registry_text(restored)
    assert _sla_breaches(text, job_name="j", check="lateAfter") == 3
    assert _sla_breaches(text, job_name="j", check="maxRuntime") == 1


def test_seed_counters_skips_corrupt_sla_breaches():
    def snapshot_with(breaches):
        return {
            "buckets": list(DEFAULT_DURATION_BUCKETS),
            "jobs": {"j": {"sla_breaches": breaches}},
        }

    # corrupt values (negative, bool, non-int) and a non-dict shape are
    # skipped field-by-field, never fatal, never poisoning the counter
    for bad in (
        {"lateAfter": -3},
        {"lateAfter": True},
        {"lateAfter": "x"},
        ["lateAfter"],
    ):
        metrics = PrometheusMetrics()
        metrics.job_sla_breach("j", "lateAfter")
        metrics.seed_counters(snapshot_with(bad), keep=["j"])
        text = _registry_text(metrics)
        assert _sla_breaches(text, job_name="j", check="lateAfter") == 1


def test_registry_prune_drops_removed_jobs():
    metrics = PrometheusMetrics()
    metrics.job_run_recorded("keep", "success", 1.0)
    metrics.job_run_recorded("gone", "success", 1.0)
    metrics.prune(["keep"])
    text = _registry_text(metrics)
    assert 'job_name="keep"' in text
    assert 'job_name="gone"' not in text


def test_registry_prune_drops_pause_and_sla_series():
    metrics = PrometheusMetrics()
    metrics.job_pause_state("keep", True)
    metrics.job_sla_late("keep", "lateAfter", True)
    metrics.job_pause_state("gone", True)
    metrics.job_sla_late("gone", "lateAfter", True)
    metrics.job_sla_breach("gone", "lateAfter")
    metrics.prune(["keep"])
    text = _registry_text(metrics)
    assert _paused(text, job_name="keep") == 1
    assert _late(text, job_name="keep", check="lateAfter") == 1
    assert _paused(text, job_name="gone") is None
    assert _late(text, job_name="gone", check="lateAfter") is None
    assert _sla_breaches(text, job_name="gone", check="lateAfter") is None


def test_registry_bucket_change_resets_histograms_not_counters():
    metrics = PrometheusMetrics()
    metrics.job_run_recorded("j", "success", 2.0)
    metrics.set_duration_buckets((1.0, 10.0))
    text = _registry_text(metrics)
    # the histogram restarted under the new bounds...
    assert _duration_count(text, job_name="j") == 0
    assert _duration_bucket(text, job_name="j", le="10.0") == 0
    # ...but the outcome counter kept its value
    assert _job_runs(text, job_name="j", status="success") == 1
    # setting the same buckets again is a no-op (no reset)
    metrics.job_run_recorded("j", "success", 0.5)
    metrics.set_duration_buckets((1.0, 10.0))
    text = _registry_text(metrics)
    assert _duration_count(text, job_name="j") == 1


def test_registry_failure_counters():
    metrics = PrometheusMetrics()
    metrics.job_start_failed("j")
    metrics.job_retry_launched("j")
    metrics.job_retry_launched("j")
    metrics.job_permanent_failure("j")
    text = _registry_text(metrics)
    assert _start_failures(text, job_name="j") == 1
    assert _retries(text, job_name="j") == 2
    assert _permanent_failures(text, job_name="j") == 1


def test_registry_pause_gauge_set_clear_and_default():
    metrics = PrometheusMetrics()
    metrics.job_pause_state("p", True)
    metrics.job_run_recorded("q", "success", 1.0)
    text = _registry_text(metrics)
    assert _paused(text, job_name="p") == 1
    # a job never paused still exports the gauge, at 0 (fleet-visible state)
    assert _paused(text, job_name="q") == 0
    metrics.job_pause_state("p", False)
    text = _registry_text(metrics)
    assert _paused(text, job_name="p") == 0


def test_registry_sla_late_gauge_and_breach_counter():
    metrics = PrometheusMetrics()
    metrics.job_sla_late("j", "lateAfter", False)
    text = _registry_text(metrics)
    # tracking a check emits both series from the first scrape, zero-valued,
    # so increase() on the counter works before the first breach
    assert _late(text, job_name="j", check="lateAfter") == 0
    assert _sla_breaches(text, job_name="j", check="lateAfter") == 0
    # no series for a check the monitor never tracked
    assert _late(text, job_name="j", check="maxRuntime") is None
    metrics.job_sla_late("j", "lateAfter", True)
    metrics.job_sla_breach("j", "lateAfter")
    text = _registry_text(metrics)
    assert _late(text, job_name="j", check="lateAfter") == 1
    assert _sla_breaches(text, job_name="j", check="lateAfter") == 1
    # recovery clears the latch gauge but never the breach counter
    metrics.job_sla_late("j", "lateAfter", False)
    text = _registry_text(metrics)
    assert _late(text, job_name="j", check="lateAfter") == 0
    assert _sla_breaches(text, job_name="j", check="lateAfter") == 1


def test_registry_sla_series_absent_without_sla():
    # a job with plain run activity exports neither SLA family series
    metrics = PrometheusMetrics()
    metrics.job_run_recorded("j", "success", 1.0)
    text = _registry_text(metrics)
    assert "cronstable_job_late" not in text
    assert "cronstable_job_sla_breaches" not in text


def test_registry_config_parse_tracking():
    metrics = PrometheusMetrics()
    # before any parse, neither config family is emitted
    text = _registry_text(metrics)
    assert "cronstable_config_last_reload_successful" not in text
    metrics.config_parse(True)
    text = _registry_text(metrics)
    assert _reload_ok(text) == 1
    ok_time = _reload_ok_ts(text)
    assert ok_time is not None
    metrics.config_parse(False)
    text = _registry_text(metrics)
    assert _reload_ok(text) == 0
    # the success timestamp still reports the last GOOD parse
    assert _reload_ok_ts(text) == ok_time


# ---------------------------------------------------------------------------
# scrape-time gauges from Cron state (direct handler tier)
# ---------------------------------------------------------------------------

_TWO_JOBS = """
jobs:
  - name: alpha
    command: echo hi
    schedule: "*/5 * * * *"
  - name: beta
    command: echo no
    schedule: "@reboot"
    enabled: false
"""


def _closed_output():
    output = JobOutputStream()
    output.close()
    return output


async def test_web_metrics_handler_reports_job_state():
    cron = _cron(_TWO_JOBS)
    now = datetime.datetime.now(datetime.UTC)
    cron._record_run(
        "alpha",
        JobRunInfo(
            outcome="failure",
            exit_code=3,
            started_at=now - datetime.timedelta(seconds=7),
            finished_at=now,
            fail_reason="boom",
            output=_closed_output(),
        ),
    )
    resp = await cron._web_metrics(Req())
    assert resp.headers["Content-Type"] == CONTENT_TYPE_TEXT
    text = resp.body.decode("utf-8")
    assert _jobs_by_state(text, state="enabled") == 1
    assert _jobs_by_state(text, state="disabled") == 1
    assert _job_enabled(text, job_name="alpha") == 1
    assert _job_enabled(text, job_name="beta") == 0
    assert _job_running(text, job_name="alpha") == 0
    # a cron schedule gets a next-run timestamp; @reboot/disabled does not
    assert _next_run_ts(text, job_name="alpha") is not None
    assert _next_run_ts(text, job_name="beta") is None
    # the recorded run feeds both the counters and the last-run gauges
    assert _job_runs(text, job_name="alpha", status="failure") == 1
    assert _last_run_success(text, job_name="alpha") == 0
    assert _last_run_exit_code(text, job_name="alpha") == 3
    assert _last_run_duration(text, job_name="alpha") == 7
    assert _job_info(
        text,
        job_name="alpha",
        schedule="*/5 * * * *",
        cluster_policy="Leader",
    ) == 1
    # build info and job-set fingerprint are present
    assert "cronstable_info{version=" in text
    assert 'cronstable_job_set_info{job_set_id="v1:' in text
    # no cluster configured
    assert _cluster_enabled(text) == 0


async def test_job_info_schedule_label_keeps_the_configured_spelling():
    # the label is the schedule string as the configuration spells it; a
    # nickname in another letter case, the reboot one included, stays as
    # written
    cron = _cron(
        "jobs:\n"
        "  - name: boot\n"
        "    command: echo hi\n"
        '    schedule: "@REBOOT"\n'
        "  - name: nightly\n"
        "    command: echo hi\n"
        '    schedule: "@DAILY"\n'
    )
    resp = await cron._web_metrics(Req())
    text = resp.body.decode("utf-8")
    assert _job_info(
        text, job_name="boot", schedule="@REBOOT", cluster_policy="Leader"
    ) == 1
    assert _job_info(
        text, job_name="nightly", schedule="@DAILY", cluster_policy="Leader"
    ) == 1
    # a reboot job has no next run, however its nickname is spelled
    assert _next_run_ts(text, job_name="boot") is None
    assert _next_run_ts(text, job_name="nightly") is not None


_NEXT_RUN_GATE = """
jobs:
  - name: cron-on
    command: echo hi
    schedule: "*/5 * * * *"
  - name: cron-off
    command: echo hi
    schedule: "*/5 * * * *"
    enabled: false
  - name: boot-on
    command: echo hi
    schedule: "@reboot"
"""


async def test_next_run_gate_checks_enabled_and_schedule_independently():
    # both halves of the suppression gate, pinned separately: a DISABLED
    # job with a perfectly good cron schedule gets no next-run sample, and
    # neither does an ENABLED @reboot job (a fixture job that is both at
    # once would leave the enabled check unpinned).
    cron = Cron(None, config_yaml=_NEXT_RUN_GATE)
    text = cron.metrics.render(cron)
    assert _next_run_ts(text, job_name="cron-on") is not None
    assert _next_run_ts(text, job_name="cron-off") is None
    assert _next_run_ts(text, job_name="boot-on") is None


async def test_next_run_reads_seeded_next_fire_index():
    # Steady-state path: once the loop has seeded the next-fire index, a scrape
    # must read the job's next fire straight from cron._next_fire instead of
    # re-walking the crontab (the fallback the gate test above exercises on a
    # loop that never ran). Seed a DISTINCTIVE instant that "*/5 * * * *" could
    # never itself produce (not on a 5-minute boundary, and years out), so a
    # regression that recomputed via the fallback would render a different
    # value and fail here rather than silently matching.
    cron = Cron(None, config_yaml=_NEXT_RUN_GATE)
    when = datetime.datetime(2099, 1, 1, 0, 2, 3, tzinfo=datetime.UTC)
    cron._next_fire["cron-on"] = when
    text = cron.metrics.render(cron)
    assert _next_run_ts(text, job_name="cron-on") == when.timestamp()
    # a disabled job never enters the index, so it still gets no sample even
    # when an enabled sibling is served from it.
    assert _next_run_ts(text, job_name="cron-off") is None


@pytest.mark.parametrize("schedule", ["0 0 31W 2 *", "0 0 0 1 1 * 2025"])
async def test_next_run_skips_known_dead_schedules(monkeypatch, schedule):
    cron = Cron(
        None,
        config_yaml=_NEXT_RUN_GATE
        + f"""
  - name: dead
    command: echo hi
    schedule: "{schedule}"
""",
    )
    now = datetime.datetime(2026, 9, 9, tzinfo=datetime.UTC)
    cron._ensure_seeded(now)
    assert "dead" in cron._dead_schedules
    assert "dead" not in cron._next_fire
    when = cron._next_fire["cron-on"]

    def unexpected_next_delay(*args, **kwargs):
        pytest.fail("metrics recomputed a seeded schedule")

    monkeypatch.setattr(
        "cronstable.config.JobConfig.next_delay", unexpected_next_delay
    )
    for openmetrics in (False, True):
        text = cron.metrics.render(cron, openmetrics=openmetrics)
        assert _next_run_ts(text, job_name="dead") is None
        assert _next_run_ts(text, job_name="cron-on") == when.timestamp()
        assert _job_enabled(text, job_name="dead") == 1


async def test_web_metrics_handler_reports_pause_state():
    # the configured-job warm-up gives every job a paused sample from the
    # first scrape (0 until the scheduler pushes a pause), and no SLA
    # series exist for jobs without an sla block
    cron = _cron(_TWO_JOBS)
    resp = await cron._web_metrics(Req())
    text = resp.body.decode("utf-8")
    assert _paused(text, job_name="alpha") == 0
    assert _paused(text, job_name="beta") == 0
    assert "cronstable_job_late" not in text
    assert "cronstable_job_sla_breaches" not in text
    cron.metrics.job_pause_state("alpha", True)
    # the scrape response is memoized for _METRICS_RESPONSE_TTL; the real
    # pause paths push the state AND bust the memo in the same breath (see
    # _bust_response_memos), which is what makes a pause render on the very
    # next scrape rather than up to a second later.
    cron._bust_response_memos()
    resp = await cron._web_metrics(Req())
    text = resp.body.decode("utf-8")
    assert _paused(text, job_name="alpha") == 1
    assert _paused(text, job_name="beta") == 0


async def test_web_metrics_handler_openmetrics_negotiation():
    cron = _cron(_TWO_JOBS)
    resp = await cron._web_metrics(
        Req(headers={"Accept": "application/openmetrics-text; version=1.0.0"})
    )
    assert resp.headers["Content-Type"] == CONTENT_TYPE_OPENMETRICS
    text = resp.body.decode("utf-8")
    assert "# TYPE cronstable_job_runs counter" in text
    assert text.endswith("# EOF\n")


async def test_web_metrics_handler_merges_operator_headers():
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.web_config = {
        "headers": {"X-Custom": "yes", "Content-Type": "text/bogus"}
    }
    resp = await cron._web_metrics(Req())
    assert resp.headers["X-Custom"] == "yes"
    # the exposition content type is the endpoint's contract: it wins over
    # an operator-configured Content-Type (unlike the other handlers).
    assert resp.headers["Content-Type"] == CONTENT_TYPE_TEXT


async def test_web_metrics_gzips_for_a_capable_scraper():
    # exposition text is the same metric names and label blocks repeated once
    # per job, so it compresses roughly 17x; Prometheus advertises gzip on
    # every scrape and this was the only large endpoint shipping uncompressed.
    import gzip

    cron = _cron(_TWO_JOBS)
    plain = await cron._web_metrics(Req())
    assert "Content-Encoding" not in plain.headers
    # on both representations
    assert plain.headers["Vary"] == "Accept, Accept-Encoding"
    zipped = await cron._web_metrics(
        Req(headers={"Accept-Encoding": "gzip, deflate"})
    )
    assert zipped.headers["Content-Encoding"] == "gzip"
    assert zipped.headers["Vary"] == "Accept, Accept-Encoding"
    assert zipped.headers["Content-Type"] == CONTENT_TYPE_TEXT
    assert len(zipped.body) < len(plain.body)
    assert gzip.decompress(zipped.body) == plain.body


async def test_web_metrics_gzip_declined_when_client_says_q0():
    # "gzip;q=0" is the wire spelling for "explicitly NOT gzip"; a substring
    # test would compress for a client that cannot read it.
    cron = _cron(_TWO_JOBS)
    resp = await cron._web_metrics(
        Req(headers={"Accept-Encoding": "gzip;q=0"})
    )
    assert "Content-Encoding" not in resp.headers


async def test_web_metrics_vary_lists_both_negotiated_axes():
    # the endpoint negotiates the exposition format on Accept and the
    # coding on Accept-Encoding; a shared cache keyed only on the
    # encoding would hand an openmetrics body to a text scraper.
    cron = _cron(_TWO_JOBS)
    plain = await cron._web_metrics(Req())
    assert plain.headers["Vary"] == "Accept, Accept-Encoding"
    openmetrics = await cron._web_metrics(
        Req(headers={"Accept": "application/openmetrics-text"})
    )
    assert openmetrics.headers["Vary"] == "Accept, Accept-Encoding"


async def test_web_metrics_shares_one_build_across_simultaneous_scrapers(
    monkeypatch,
):
    # N scrapers landing together used to each rebuild the whole metric
    # universe on the event loop. One build is shared for the memo window;
    # a local change busts it (see _bust_response_memos).
    import cronstable.cron

    # widened so the exact build counts below cannot be broken by a stall
    # between awaits (CPU steal on a loaded runner under --cov inserts an
    # extra build past the real 1.0s TTL).
    monkeypatch.setattr(cronstable.cron, "_METRICS_RESPONSE_TTL", 3600.0)
    cron = _cron(_TWO_JOBS)
    builds = []
    real = cron.metrics.families

    def counting(target):
        builds.append(1)
        return real(target)

    cron.metrics.families = counting
    first = await cron._web_metrics(Req())
    second = await cron._web_metrics(Req())
    assert len(builds) == 1
    assert first.body == second.body
    # the two exposition formats are memoized independently rather than
    # thrashing one slot.
    await cron._web_metrics(
        Req(headers={"Accept": "application/openmetrics-text"})
    )
    assert len(builds) == 2
    await cron._web_metrics(
        Req(headers={"Accept": "application/openmetrics-text"})
    )
    assert len(builds) == 2
    cron._bust_response_memos()
    await cron._web_metrics(Req())
    assert len(builds) == 3


async def test_web_metrics_content_type_override_is_case_insensitive():
    # header names are case-insensitive on the wire: a case-variant
    # operator spelling must be replaced, not emitted as a second,
    # conflicting Content-Type header (scrapers read the first one).
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.web_config = {"headers": {"content-type": "text/bogus"}}
    resp = await cron._web_metrics(Req())
    assert resp.headers.getall("Content-Type") == [CONTENT_TYPE_TEXT]


# ---------------------------------------------------------------------------
# job lifecycle end-to-end: real subprocesses feeding the counters
# ---------------------------------------------------------------------------


async def _run_to_completion(cron, name):
    running_job = cron.running_jobs[name][-1]
    await running_job.wait()
    await cron._handle_finished_job(running_job)
    # the report+retry-arm sequence (which emits the failure counters) runs
    # as a spawned per-job task; wait for it like the reaper's old inline
    # await did.
    await cron._drain_completions()
    return running_job


async def test_metrics_after_successful_and_failed_runs():
    config = (
        "jobs:\n"
        "  - name: ok\n" + yaml_command(cmd_print(out="hi")) + "\n"
        '    schedule: "* * * * *"\n'
        "  - name: bad\n" + yaml_command(cmd_print(out="no", code=3)) + "\n"
        '    schedule: "* * * * *"\n'
    )
    cron = Cron(None, config_yaml=config)
    await cron.maybe_launch_job(cron.cron_jobs["ok"])
    await _run_to_completion(cron, "ok")
    await cron.maybe_launch_job(cron.cron_jobs["bad"])
    await _run_to_completion(cron, "bad")
    text = cron.metrics.render(cron)
    assert _job_runs(text, job_name="ok", status="success") == 1
    assert _job_runs(text, job_name="bad", status="failure") == 1
    assert _last_run_success(text, job_name="ok") == 1
    assert _last_run_exit_code(text, job_name="bad") == 3
    assert _duration_count(text, job_name="ok") == 1
    # no retries were configured, so the failure is immediately permanent
    assert _permanent_failures(text, job_name="bad") == 1
    assert _permanent_failures(text, job_name="ok") == 0


async def test_metrics_count_retries_and_permanent_failure():
    config = (
        "jobs:\n"
        "  - name: flaky\n" + yaml_command(cmd_print(out="x", code=1)) + "\n"
        '    schedule: "* * * * *"\n'
        "    onFailure:\n"
        "      retry:\n"
        "        maximumRetries: 1\n"
        "        initialDelay: 0.01\n"
        "        maximumDelay: 0.01\n"
        "        backoffMultiplier: 1\n"
    )
    cron = Cron(None, config_yaml=config)
    await cron.launch_scheduled_job(cron.cron_jobs["flaky"])
    await _run_to_completion(cron, "flaky")
    # the failure armed a retry task; let it fire and launch the retry
    state = cron.retry_state["flaky"]
    assert state.task is not None
    await state.task
    await _run_to_completion(cron, "flaky")
    text = cron.metrics.render(cron)
    assert _job_runs(text, job_name="flaky", status="failure") == 2
    assert _retries(text, job_name="flaky") == 1
    # retries exhausted -> exactly one permanent failure
    assert _permanent_failures(text, job_name="flaky") == 1


async def test_metrics_count_start_failures():
    config = (
        "jobs:\n"
        "  - name: ghost\n"
        "    command:\n"
        '      - "definitely-not-a-real-command-xyz"\n'
        '    schedule: "* * * * *"\n'
    )
    cron = Cron(None, config_yaml=config)
    await cron.maybe_launch_job(cron.cron_jobs["ghost"])
    await _run_to_completion(cron, "ghost")
    text = cron.metrics.render(cron)
    assert _start_failures(text, job_name="ghost") == 1
    assert _job_runs(text, job_name="ghost", status="failure") == 1
    assert _last_run_exit_code(text, job_name="ghost") == 127


async def test_metrics_count_cancelled_runs():
    config = (
        "jobs:\n"
        "  - name: slow\n"
        + yaml_command(cmd_print_sleep_print("ready", 60, "done"))
        + "\n    captureStdout: true\n"
        '    schedule: "* * * * *"\n'
        "    killTimeout: 5\n"
    )
    cron = Cron(None, config_yaml=config)
    await cron.maybe_launch_job(cron.cron_jobs["slow"])
    running_job = cron.running_jobs["slow"][0]
    await _wait_until(lambda: bool(running_job.output.lines))
    running_job.cancelled = True  # what _web_cancel_job sets
    await running_job.cancel()
    await running_job.wait()
    await cron._handle_finished_job(running_job)
    text = cron.metrics.render(cron)
    assert _job_runs(text, job_name="slow", status="cancelled") == 1
    assert _last_run_success(text, job_name="slow") == 0


async def test_retry_swallowed_by_forbid_is_not_counted():
    config = (
        "jobs:\n"
        "  - name: busy\n"
        + yaml_command(cmd_print_sleep_print("ready", 60, "done"))
        + "\n    captureStdout: true\n"
        '    schedule: "* * * * *"\n'
        "    concurrencyPolicy: Forbid\n"
        "    killTimeout: 5\n"
        "    onFailure:\n"
        "      retry:\n"
        "        maximumRetries: 2\n"
        "        initialDelay: 0.01\n"
        "        maximumDelay: 0.01\n"
        "        backoffMultiplier: 1\n"
    )
    cron = Cron(None, config_yaml=config)
    # an instance is still running when the retry fires: Forbid swallows
    # the launch, so the retries counter must not move (it reports retries
    # actually launched).
    await cron.maybe_launch_job(cron.cron_jobs["busy"])
    running_job = cron.running_jobs["busy"][0]
    try:
        await _wait_until(lambda: bool(running_job.output.lines))
        await cron.schedule_retry_job("busy", 0, 1)
        text = cron.metrics.render(cron)
        assert _retries(text, job_name="busy") == 0
    finally:
        running_job.cancelled = True
        await running_job.cancel()
        await running_job.wait()
        await cron._handle_finished_job(running_job)


# ---------------------------------------------------------------------------
# cluster metrics
# ---------------------------------------------------------------------------


class FakeManager:
    distribution = "single-leader"

    def __init__(self, is_leader=True, quorate=True):
        self._is_leader = is_leader
        self._quorate = quorate

    def view_dict(self):
        return {
            "backend": "gossip",
            "node_name": "n1",
            "job_set_id": "v1:abc",
            "cluster_size": 3,
            "quorum": 2,
            "elect_leader": True,
            "distribution": self.distribution,
            "conflict": False,
            "conflict_names": [],
            "size_conflict": False,
            "conflicting_sizes": [],
            "policy_conflict": True,
            "conflicting_policies": ["n2: distribution=spread"],
            "quorate": self._quorate,
            "leader": "n1" if self._is_leader else None,
            "is_leader": self._is_leader,
            "peers": [
                {"host": "n2:8443", "status": "agreed"},
                {"host": "n3:8443", "status": "agreed"},
                {"host": "n4:8443", "status": "unreachable"},
            ],
        }

    def is_leader(self):
        return self._is_leader

    def is_quorate(self):
        return self._quorate

    def conflict_names(self):
        return []

    def conflicting_sizes(self):
        return []

    def conflicting_policies(self):
        return []

    def cluster_size(self):
        return 3


async def test_cluster_metrics_from_manager_view():
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.cluster_manager = FakeManager()
    text = cron.metrics.render(cron)
    assert _cluster_enabled(text) == 1
    assert _cluster_info(
        text,
        backend="gossip",
        node_name="n1",
        distribution="single-leader",
    ) == 1
    assert _cluster_size(text) == 3
    assert _cluster_quorum(text) == 2
    assert _cluster_quorate(text) == 1
    assert _cluster_is_leader(text) == 1
    assert _cluster_leader_info(text, leader="n1") == 1
    assert _cluster_conflict(text, kind="nodename") == 0
    assert _cluster_conflict(text, kind="policy") == 1
    assert _cluster_peers(text, status="agreed") == 2
    assert _cluster_peers(text, status="unreachable") == 1
    # zero-filled for statuses with no peer, so alert series never vanish
    assert _cluster_peers(text, status="drifted") == 0
    # observe-only cluster (electLeader off): the transition counters are
    # omitted rather than exposed permanently frozen at zero while the
    # quorate gauge visibly changes
    assert "cronstable_cluster_leader_transitions_total" not in text
    assert "cronstable_cluster_quorum_transitions_total" not in text


async def test_cluster_metrics_survive_backend_error():
    class BrokenManager:
        def view_dict(self):
            raise RuntimeError("backend bug")

    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.cluster_manager = BrokenManager()
    text = cron.metrics.render(cron)
    # job metrics still render; the cluster block degrades to the enabled
    # gauge instead of failing the whole scrape
    assert _cluster_enabled(text) == 1
    assert "cronstable_cluster_info" not in text
    assert 'cronstable_job_enabled{job_name="alpha"}' in text


async def test_cluster_transition_counters():
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron._elect_leader_configured = True
    cron.cluster_manager = FakeManager(is_leader=False, quorate=False)
    cron._log_cluster_role()  # no transition yet: both latches were False
    cron.cluster_manager = FakeManager(is_leader=True, quorate=True)
    cron._log_cluster_role()  # both flip on
    cron.cluster_manager = FakeManager(is_leader=False, quorate=True)
    cron._log_cluster_role()  # leadership flips off, quorum unchanged
    text = cron.metrics.render(cron)
    assert _leader_transitions(text) == 2
    assert _quorum_transitions(text) == 1


# ---------------------------------------------------------------------------
# real HTTP: route registration, auth, and the public exemption
# ---------------------------------------------------------------------------


# The six near-identical single-scaffold tests, folded into one matrix
# (finding B5).  A row stands the web app up with one config and walks its
# checks in order; a check asserts only the keys it carries (status,
# content_type, contains, excludes, endswith), so each row keeps exactly
# the assertions its source test made.
_REAL_HTTP_CASES = [
    pytest.param(
        {"listen": ["http://127.0.0.1:0"]},
        (
            {
                "path": "/metrics",
                "status": 200,
                "content_type": CONTENT_TYPE_TEXT,
                "contains": ("cronstable_info{version=",),
            },
            # a Prometheus scraper advertising OpenMetrics gets it
            {
                "path": "/metrics",
                "headers": {
                    "Accept": (
                        "application/openmetrics-text;"
                        "version=1.0.0,text/plain;q=0.5"
                    )
                },
                "status": 200,
                "content_type": CONTENT_TYPE_OPENMETRICS,
                "endswith": "# EOF\n",
            },
        ),
        id="served-by-default",
    ),
    pytest.param(
        {"listen": ["http://127.0.0.1:0"], "metrics": False},
        (
            {"path": "/metrics", "status": 404},
            # the rest of the API is untouched
            {"path": "/jobs", "status": 200},
        ),
        id="disabled",
    ),
    pytest.param(
        {
            "listen": ["http://127.0.0.1:0"],
            "authToken": {"value": "secret"},
            "ui": False,
        },
        (
            {"path": "/metrics", "status": 401},
            # scrape_configs `authorization: credentials: secret` works
            {
                "path": "/metrics",
                "headers": {"Authorization": "Bearer secret"},
                "status": 200,
            },
        ),
        id="requires-token-by-default",
    ),
    # the production default is ui: true, where the auth-exempt set is
    # composed from WEB_PUBLIC_PATHS -- pin that /metrics is NOT part of
    # it (a widened WEB_PUBLIC_PATHS would otherwise silently serve
    # metrics unauthenticated).
    pytest.param(
        {"listen": ["http://127.0.0.1:0"], "authToken": {"value": "secret"}},
        (
            {"path": "/", "status": 200},  # the UI page stays public
            {"path": "/metrics", "status": 401},
            {
                "path": "/metrics",
                "headers": {"Authorization": "Bearer secret"},
                "status": 200,
            },
        ),
        id="requires-token-with-ui-enabled",
    ),
    pytest.param(
        {
            "listen": ["http://127.0.0.1:0"],
            "authToken": {"value": "secret"},
            "ui": False,
            "metrics": {"public": True},
        },
        (
            # /metrics was deliberately opened up...
            {"path": "/metrics", "status": 200},
            # ...but the data endpoints stay behind the token
            {"path": "/jobs", "status": 401},
        ),
        id="public-exemption",
    ),
    pytest.param(
        {
            "listen": ["http://127.0.0.1:0"],
            "metrics": {"durationBuckets": [1.0, 30.0]},
        },
        (
            {
                "path": "/metrics",
                "contains": ('le="30.0"',),
                "excludes": ('le="300.0"',),
            },
        ),
        id="custom-buckets-applied",
    ),
]


@pytest.mark.parametrize(("web_config", "checks"), _REAL_HTTP_CASES)
async def test_web_metrics_real_http_matrix(web_config, checks):
    import aiohttp

    cron = Cron(None, config_yaml=_TWO_JOBS)
    await cron.start_stop_web_app(web_config)
    try:
        port = cron.web_runner.addresses[0][1]
        base = "http://127.0.0.1:{}".format(port)
        async with aiohttp.ClientSession() as session:
            for check in checks:
                async with session.get(
                    base + check["path"], headers=check.get("headers")
                ) as resp:
                    if "status" in check:
                        assert resp.status == check["status"]
                    if "content_type" in check:
                        content_type = resp.headers["Content-Type"]
                        assert content_type == check["content_type"]
                    text = await resp.text()
                    for needle in check.get("contains", ()):
                        assert needle in text
                    for needle in check.get("excludes", ()):
                        assert needle not in text
                    if "endswith" in check:
                        assert text.endswith(check["endswith"])
    finally:
        await cron.start_stop_web_app(None)


async def test_web_metrics_bucket_change_applies_on_web_restart():
    import aiohttp

    # an operator edits web.metrics.durationBuckets and reloads: the web
    # app is restarted for the config change, the new bounds must be
    # applied (histograms restart), and the outcome counters must survive.
    cron = Cron(None, config_yaml=_TWO_JOBS)
    await cron.start_stop_web_app({"listen": ["http://127.0.0.1:0"]})
    cron.metrics.job_run_recorded("alpha", "success", 2.0)
    await cron.start_stop_web_app(
        {
            "listen": ["http://127.0.0.1:0"],
            "metrics": {"durationBuckets": [1.0, 30.0]},
        }
    )
    try:
        port = cron.web_runner.addresses[0][1]
        base = "http://127.0.0.1:{}".format(port)
        async with aiohttp.ClientSession() as session:
            async with session.get(base + "/metrics") as resp:
                text = await resp.text()
        assert 'le="30.0"' in text
        assert 'le="300.0"' not in text
        assert _duration_count(text, job_name="alpha") == 0
        assert _job_runs(text, job_name="alpha", status="success") == 1
    finally:
        await cron.start_stop_web_app(None)


# ---------------------------------------------------------------------------
# config reload integration
# ---------------------------------------------------------------------------

_GOOD_FILE = """
jobs:
  - name: reloaded
    command: echo hi
    schedule: "* * * * *"
"""


def test_update_config_records_reload_outcome(tmp_path):
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_GOOD_FILE, encoding="utf-8")
    cron = Cron(str(cfg))
    text = cron.metrics.render(cron)
    assert _reload_ok(text) == 1
    # break the file: the reload fails and the gauge flips to 0
    cfg.write_text("jobs: [", encoding="utf-8")
    with pytest.raises(cronstable.cron.ConfigError):
        cron.update_config()
    text = cron.metrics.render(cron)
    assert _reload_ok(text) == 0


def test_update_config_prunes_removed_jobs(tmp_path):
    cfg = tmp_path / "c.yaml"
    cfg.write_text(_GOOD_FILE, encoding="utf-8")
    cron = Cron(str(cfg))
    cron.metrics.job_run_recorded("reloaded", "success", 1.0)
    # replace the job set: the old job's accumulator series disappears
    cfg.write_text(
        _GOOD_FILE.replace("name: reloaded", "name: other"),
        encoding="utf-8",
    )
    cron.update_config()
    text = cron.metrics.render(cron)
    assert 'job_name="other"' in text
    assert 'job_name="reloaded"' not in text


async def test_prune_spares_still_running_removed_job(tmp_path):
    cfg = tmp_path / "c.yaml"
    cfg.write_text(
        _GOOD_FILE + "  - name: doomed\n" + yaml_command(cmd_sleep(60)) + "\n"
        '    schedule: "* * * * *"\n'
        "    killTimeout: 5\n",
        encoding="utf-8",
    )
    cron = Cron(str(cfg))
    cron.metrics.job_run_recorded("doomed", "success", 1.0)
    await cron.maybe_launch_job(cron.cron_jobs["doomed"])
    running_job = cron.running_jobs["doomed"][0]
    # remove the job while its instance is still running: the reload must
    # NOT prune its accumulator, or the finishing run would recreate the
    # series from zero (a phantom counter reset for Prometheus).
    cfg.write_text(_GOOD_FILE, encoding="utf-8")
    cron.update_config()
    text = cron.metrics.render(cron)
    assert _job_runs(text, job_name="doomed", status="success") == 1
    # the run finishes onto the surviving accumulator, not a fresh one
    running_job.cancelled = True
    await running_job.cancel()
    await running_job.wait()
    await cron._handle_finished_job(running_job)
    text = cron.metrics.render(cron)
    assert _job_runs(text, job_name="doomed", status="success") == 1
    assert _job_runs(text, job_name="doomed", status="cancelled") == 1
    # the next reload -- nothing running any more -- prunes it for good
    cron.update_config()
    text = cron.metrics.render(cron)
    assert 'job_name="doomed"' not in text


# ---------------------------------------------------------------------------
# seed_counters: non-numeric bucket bounds
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_bucket", ["not-a-float", None])
def test_seed_counters_non_numeric_buckets_skip_histogram(bad_bucket):
    # A hand-edited / corrupt snapshot whose "buckets" cannot be coerced to
    # floats (ValueError for a string, TypeError for None) must not be fatal:
    # buckets_match falls back to False, so the histogram is NOT seeded, but
    # the outcome counters still seed (they are bucket-independent).
    snapshot = {
        "buckets": [bad_bucket],
        "jobs": {
            "j": {
                "runs": {"success": 2},
                "duration_sum": 4.0,
                "duration_count": 2,
                "bucket_counts": [1] * len(DEFAULT_DURATION_BUCKETS),
            }
        },
    }
    metrics = PrometheusMetrics()
    seeded = metrics.seed_counters(snapshot, keep=["j"])
    assert seeded == 1
    text = _registry_text(metrics)
    # outcome counter seeded despite the unusable buckets
    assert _job_runs(text, job_name="j", status="success") == 2
    # histogram left at zero: the corrupt buckets blocked _seed_histogram
    assert _duration_count(text, job_name="j") == 0


def test_seed_counters_matching_buckets_seeds_histogram_baseline():
    # Control for the test above: with valid, matching buckets the very same
    # payload DOES seed the histogram, proving the zero above is caused by the
    # bad bounds and not by some other omission.
    snapshot = {
        "buckets": list(DEFAULT_DURATION_BUCKETS),
        "jobs": {
            "j": {
                "runs": {"success": 2},
                "duration_sum": 4.0,
                "duration_count": 2,
                "bucket_counts": [1] * len(DEFAULT_DURATION_BUCKETS),
            }
        },
    }
    metrics = PrometheusMetrics()
    metrics.seed_counters(snapshot, keep=["j"])
    text = _registry_text(metrics)
    assert _duration_count(text, job_name="j") == 2


def _custom_bucket_snapshot():
    """A persisted snapshot from a deployment on durationBuckets 1/10/60."""
    return {
        "buckets": [1.0, 10.0, 60.0],
        "jobs": {
            "j": {
                "runs": {"success": 3},
                "duration_sum": 12.0,
                "duration_count": 3,
                "bucket_counts": [1, 2, 3],
            }
        },
    }


def test_seed_counters_parks_histogram_until_buckets_apply():
    # The daemon rehydrates counters during state startup, BEFORE the web app
    # applies a configured web.metrics.durationBuckets, so a custom-bucket
    # deployment always seeds against the defaults and sees a bounds
    # mismatch.  The histogram baseline must be parked and adopted when the
    # configured bounds arrive, not silently dropped on every restart.
    metrics = PrometheusMetrics()
    metrics.seed_counters(_custom_bucket_snapshot(), keep=["j"])
    text = _registry_text(metrics)
    # outcome counters seed immediately; the histogram waits for its bounds
    assert _job_runs(text, job_name="j", status="success") == 3
    assert _duration_count(text, job_name="j") == 0
    # a run recorded between seed and set is binned under the still-default
    # bounds, so the bucket change resets it (past observations cannot be
    # re-binned), exactly as any bucket change does today.
    metrics.job_run_recorded("j", "success", 2.0)
    # the web app applies the configured bounds: the parked baseline lands
    metrics.set_duration_buckets((1.0, 10.0, 60.0))
    text = _registry_text(metrics)
    assert _duration_count(text, job_name="j") == 3
    assert _duration_sum(text, job_name="j") == 12.0
    for le, expected in (("1.0", 1), ("10.0", 2), ("60.0", 3), ("+Inf", 3)):
        assert _duration_bucket(text, job_name="j", le=le) == expected
    # ...and the boot-window run still counted toward the outcome counter
    assert _job_runs(text, job_name="j", status="success") == 4
    # runs observed after adoption pile on top of the restored baseline
    metrics.job_run_recorded("j", "success", 0.5)
    text = _registry_text(metrics)
    assert _duration_count(text, job_name="j") == 4
    assert _duration_bucket(text, job_name="j", le="1.0") == 2


def test_set_duration_buckets_drops_stale_parked_histogram():
    # Control: bounds that do NOT match the parked snapshot mean the operator
    # changed durationBuckets while the daemon was down; the parked baseline
    # is then genuinely stale and must be dropped, and it must not linger to
    # be adopted by some later reload back to the old bounds.
    metrics = PrometheusMetrics()
    metrics.seed_counters(_custom_bucket_snapshot(), keep=["j"])
    metrics.set_duration_buckets((0.5, 5.0))
    text = _registry_text(metrics)
    assert _duration_count(text, job_name="j") == 0
    # a later reload to the snapshot's old bounds finds the slot empty
    metrics.set_duration_buckets((1.0, 10.0, 60.0))
    text = _registry_text(metrics)
    assert _duration_count(text, job_name="j") == 0


def test_set_duration_buckets_noop_also_resolves_parked_histogram():
    # Setting bounds equal to the current ones (a default-bucket config) is a
    # no-op for the live histograms, but it still resolves the parked slot:
    # the config has spoken, and bounds equal to the current ones can never
    # equal the parked ones (parking requires a mismatch).
    metrics = PrometheusMetrics()
    metrics.seed_counters(_custom_bucket_snapshot(), keep=["j"])
    metrics.set_duration_buckets(DEFAULT_DURATION_BUCKETS)
    metrics.set_duration_buckets((1.0, 10.0, 60.0))
    text = _registry_text(metrics)
    assert _duration_count(text, job_name="j") == 0


# ---------------------------------------------------------------------------
# _state_families: lock-acquisition and throttle families
# ---------------------------------------------------------------------------


class FakeStateBackend:
    """Minimal stand-in exposing the surface _state_families reads."""

    def __init__(self, stats):
        self._stats = stats

    def view_dict(self):
        return {"backend": "sqlite", "topology": "single"}

    def stats(self):
        return self._stats


async def test_state_families_emit_lock_and_throttle_counters():
    stats = {
        "ops": {"put": {"count": 5, "errors": 1, "seconds": 0.25}},
        "lock": {"acquisitions": 4, "wait_seconds": 1.5},
        "throttle": {"count": 3, "wait_seconds": 0.75},
    }
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.state_backend = FakeStateBackend(stats)
    text = cron.metrics.render(cron)

    # lock family (acquisitions > 0 gate is open)
    assert _lock_acquisitions(text) == 4
    assert _lock_wait(text) == 1.5
    # throttle family (count > 0 gate is open)
    assert _throttled_ops(text) == 3
    assert _throttle_wait(text) == 0.75
    # the info + op families rendered too
    assert 'cronstable_state_info{backend="sqlite"' in text
    assert _state_ops(text, op="put") == 5


async def test_state_families_omit_lock_and_throttle_when_idle():
    # zero acquisitions / zero throttled ops keep those families off the
    # scrape (no frozen zeros), the negative side of the gates above.
    stats = {
        "lock": {"acquisitions": 0, "wait_seconds": 0.0},
        "throttle": {"count": 0, "wait_seconds": 0.0},
    }
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.state_backend = FakeStateBackend(stats)
    text = cron.metrics.render(cron)
    assert "cronstable_state_lock_acquisitions_total" not in text
    assert "cronstable_state_throttled_ops_total" not in text


# ---------------------------------------------------------------------------
# _job_families: last-run CPU / RSS gauges
# ---------------------------------------------------------------------------


async def test_job_families_emit_last_run_cpu_and_rss():
    from cronstable.resources import ResourceUsage

    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.web_config = {}
    now = datetime.datetime.now(datetime.UTC)
    cron._record_run(
        "alpha",
        JobRunInfo(
            outcome="success",
            exit_code=0,
            started_at=now - datetime.timedelta(seconds=3),
            finished_at=now,
            fail_reason=None,
            output=_closed_output(),
            resource_usage=ResourceUsage(1.25, 0.75, 9000, 4),
        ),
    )
    text = cron.metrics.render(cron)
    # cpu_total_seconds = user + system = 2.0
    assert _last_run_cpu(text, job_name="alpha") == 2.0
    assert _last_run_rss(text, job_name="alpha") == 9000


async def test_job_families_omit_last_run_cpu_when_unmonitored():
    # the negative side: a run without resource_usage exports neither gauge.
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.web_config = {}
    now = datetime.datetime.now(datetime.UTC)
    cron._record_run(
        "alpha",
        JobRunInfo(
            outcome="success",
            exit_code=0,
            started_at=now - datetime.timedelta(seconds=3),
            finished_at=now,
            fail_reason=None,
            output=_closed_output(),
        ),
    )
    text = cron.metrics.render(cron)
    assert _last_run_cpu(text, job_name="alpha") is None
    assert _last_run_rss(text, job_name="alpha") is None


# ---------------------------------------------------------------------------
# resourceLimits families: cap gauges, the memory counter, last-run enforced
# ---------------------------------------------------------------------------

_cpu_limit = partial(sample_value, name="cronstable_job_cpu_limit_cpus")
_memory_limit = partial(sample_value, name="cronstable_job_memory_limit_bytes")
_process_limit = partial(sample_value, name="cronstable_job_process_limit")
_memory_exceeded = partial(
    sample_value, name="cronstable_job_memory_limit_exceeded_total"
)
_limits_enforced = partial(
    sample_value, name="cronstable_job_last_run_limits_enforced"
)

_CAPPED_JOBS = """
jobs:
  - name: capped
    command: echo hi
    schedule: "0 0 1 1 *"
    resourceLimits:
      cpu: 1.5
      memory: 512M
      processes: 64
  - name: cpuonly
    command: echo hi
    schedule: "0 0 1 1 *"
    resourceLimits:
      cpu: 0.5
  - name: memonly
    command: echo hi
    schedule: "0 0 1 1 *"
    resourceLimits:
      memory: 64M
  - name: plain
    command: echo hi
    schedule: "0 0 1 1 *"
"""


def _limits_record(**over):
    from cronstable.limits import LimitsRecord

    fields = {
        "cpu": 1.5,
        "memory_bytes": 512 * 1024 * 1024,
        "processes": 64,
        "required": False,
        "enforced": True,
        "mechanism": "cgroup-v2",
        "unenforced": (),
        "reason": None,
    }
    fields.update(over)
    return LimitsRecord(**fields)


def _capped_run(limits=None):
    now = datetime.datetime.now(datetime.UTC)
    return JobRunInfo(
        outcome="failure" if limits is not None else "success",
        exit_code=0,
        started_at=now - datetime.timedelta(seconds=3),
        finished_at=now,
        fail_reason=None,
        output=_closed_output(),
        limits=limits,
    )


async def test_limit_families_cover_capped_jobs_only():
    cron = Cron(None, config_yaml=_CAPPED_JOBS)
    text = cron.metrics.render(cron)
    assert _cpu_limit(text, job_name="capped") == 1.5
    assert _memory_limit(text, job_name="capped") == 512 * 1024 * 1024
    assert _process_limit(text, job_name="capped") == 64
    # zero-filled once the memory cap exists, so increase() sees it
    assert _memory_exceeded(text, job_name="capped") == 0
    # each family needs its own cap
    assert _cpu_limit(text, job_name="cpuonly") == 0.5
    assert _memory_limit(text, job_name="cpuonly") is None
    assert _process_limit(text, job_name="cpuonly") is None
    assert _memory_exceeded(text, job_name="cpuonly") is None
    assert _cpu_limit(text, job_name="memonly") is None
    assert _memory_limit(text, job_name="memonly") == 64 * 1024 * 1024
    assert _memory_exceeded(text, job_name="memonly") == 0
    for family in (_cpu_limit, _memory_limit, _process_limit):
        assert family(text, job_name="plain") is None
    assert _memory_exceeded(text, job_name="plain") is None
    # no run yet, so no last-run gauge
    assert _limits_enforced(text, job_name="capped") is None


async def test_uncapped_fleet_exports_no_limit_families():
    cron = Cron(None, config_yaml=_TWO_JOBS)
    text = cron.metrics.render(cron, openmetrics=True)
    for family in (
        "cronstable_job_cpu_limit_cpus",
        "cronstable_job_memory_limit_bytes",
        "cronstable_job_process_limit",
        "cronstable_job_memory_limit_exceeded",
        "cronstable_job_last_run_limits_enforced",
    ):
        assert family not in text


async def test_memory_limit_counter_and_last_run_gauge():
    cron = Cron(None, config_yaml=_CAPPED_JOBS)
    hit = _limits_record(memory_exceeded=True)
    cron._record_run("capped", _capped_run(hit))
    cron._record_run("capped", _capped_run(_limits_record()))
    cron._record_run("plain", _capped_run())
    text = cron.metrics.render(cron)
    assert _memory_exceeded(text, job_name="capped") == 1
    assert _limits_enforced(text, job_name="capped") == 1
    cron._record_run(
        "capped",
        _capped_run(_limits_record(enforced=False, unenforced=("memory",))),
    )
    text = cron.metrics.render(cron)
    assert _limits_enforced(text, job_name="capped") == 0
    # a capped job whose last run had no record has no gauge
    cron._record_run("cpuonly", _capped_run())
    text = cron.metrics.render(cron)
    assert _limits_enforced(text, job_name="cpuonly") is None


def test_memory_limit_counter_survives_a_snapshot_round_trip():
    metrics = PrometheusMetrics()
    hit = _limits_record(memory_exceeded=True)
    metrics.job_run_recorded("j", "failure", 1.0, limits=hit)
    metrics.job_run_recorded("j", "failure", 1.0, limits=hit)
    metrics.job_run_recorded("j", "success", 1.0, limits=_limits_record())
    metrics.job_run_recorded("other", "success", 1.0)
    snap = metrics.counters_snapshot()
    assert snap["jobs"]["j"]["memory_limit_exceeded"] == 2
    # an untouched job keeps its snapshot shape
    assert "memory_limit_exceeded" not in snap["jobs"]["other"]

    restored = PrometheusMetrics()
    restored.job_run_recorded("j", "failure", 1.0, limits=hit)
    assert restored.seed_counters(snap, keep=["j", "other"]) == 2
    assert restored._jobs["j"].memory_limit_exceeded == 3
    assert restored._jobs["other"].memory_limit_exceeded == 0


@pytest.mark.parametrize("bad", [-2, 0, True, "3", 2.5, None, [1]])
def test_seed_counters_rejects_a_corrupt_memory_limit_count(bad):
    metrics = PrometheusMetrics()
    snap = {
        "buckets": list(DEFAULT_DURATION_BUCKETS),
        "jobs": {"j": {"memory_limit_exceeded": bad}},
    }
    assert metrics.seed_counters(snap, keep=["j"]) == 1
    assert metrics._jobs["j"].memory_limit_exceeded == 0


# ---- the two-phase render seam (families / render_prepared) ----------------


def _pinned_cron():
    """A Cron whose exposition is byte-stable across scrapes.

    Seeding ``_next_fire`` takes the steady-state next-run path; without it
    the startup fallback recomputes the gauge from the wall clock and two
    renders of identical state differ in the last decimal.
    """
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.web_config = {}
    cron._next_fire["alpha"] = datetime.datetime(
        2026, 7, 25, 12, 0, tzinfo=datetime.UTC
    )
    return cron


async def test_two_phase_render_matches_the_one_shot_render():
    # phase one on the loop + phase two anywhere must be byte-identical to
    # render(), in both exposition formats, or the seam is not a seam.
    cron = _pinned_cron()
    cron.metrics.job_run_recorded("alpha", "success", 2.5)
    for openmetrics in (False, True):
        expected = cron.metrics.render(cron, openmetrics)
        got = cron.metrics.render_prepared(
            cron.metrics.families(cron), openmetrics
        )
        assert got == expected


async def test_families_returns_a_private_list_each_call():
    # phase two is only safe off the loop because the list it renders is
    # freshly built and shared with nobody.
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.web_config = {}
    first = cron.metrics.families(cron)
    second = cron.metrics.families(cron)
    assert first is not second
    assert all(a is not b for a, b in zip(first, second, strict=True))
    # and phase two does not consume or mutate what it renders
    before = [(f.name, len(f.samples)) for f in first]
    cron.metrics.render_prepared(first)
    assert [(f.name, len(f.samples)) for f in first] == before


async def test_render_prepared_matches_when_run_off_the_loop():
    # the shape the caller uses: families on the loop, render in an executor.
    import asyncio

    cron = _pinned_cron()
    cron.metrics.job_run_recorded("alpha", "success", 1.0)
    families = cron.metrics.families(cron)
    inline = cron.metrics.render_prepared(families)
    offloaded = await asyncio.get_running_loop().run_in_executor(
        None, cron.metrics.render_prepared, cron.metrics.families(cron)
    )
    assert offloaded == inline


async def test_label_blocks_memo_persists_across_scrapes():
    # the seam must not reintroduce a per-scrape rebuild of the label memo:
    # a second scrape reuses the blocks the first one built.
    cron = Cron(None, config_yaml=_TWO_JOBS)
    cron.web_config = {}
    cron.metrics.render(cron)
    warm = dict(cron.metrics._label_blocks)
    assert warm  # the first scrape populated it
    cron.metrics.render(cron)
    assert cron.metrics._label_blocks == warm


# ---- the label-block memo's cap -------------------------------------------


def test_label_block_memo_stops_accepting_at_the_cap(monkeypatch):
    # Past the cap the memo must PIN what it holds rather than drop it: a
    # clear-on-full thrashes, ending each pass holding a fraction of a
    # working set and starting the next one cold.
    monkeypatch.setattr(cronstable.prometheus, "LABEL_BLOCK_CACHE_MAX", 4)
    cache = {}
    block_for = cronstable.prometheus._make_label_block_builder(cache)
    for i in range(20):
        block_for({"job_name": "job%d" % i})
    assert len(cache) == 4  # capped, and never emptied along the way
    assert cache[(("job_name", "job0"),)] == '{job_name="job0"}'


def test_label_block_memo_still_correct_past_the_cap(monkeypatch):
    # an un-memoized overflow block is built fresh and is identical to the
    # memoized one, escaping included.
    monkeypatch.setattr(cronstable.prometheus, "LABEL_BLOCK_CACHE_MAX", 1)
    cache = {}
    block_for = cronstable.prometheus._make_label_block_builder(cache)
    block_for({"job_name": "first"})
    assert len(cache) == 1
    assert block_for({"job_name": 'q"uote'}) == '{job_name="q\\"uote"}'
    assert block_for({"job_name": "a", "le": "1.0"}) == (
        '{job_name="a",le="1.0"}'
    )
    assert len(cache) == 1  # still pinned to the first entry


def test_render_is_stable_when_the_memo_overflows(monkeypatch):
    # the exposition must not depend on whether a block was served warm.
    cron = _pinned_cron()
    cron.metrics.job_run_recorded("alpha", "success", 3.0)
    uncapped = cron.metrics.render(cron)
    cron.metrics._label_blocks.clear()
    monkeypatch.setattr(cronstable.prometheus, "LABEL_BLOCK_CACHE_MAX", 3)
    assert cron.metrics.render(cron) == uncapped


def _is_job_only(key):
    """Whether a memo key is one of the label sets _label_sets shares."""
    return {name for name, _ in key} <= {"job_name", "status", "le", "mode"}


def test_shared_job_label_blocks_stay_out_of_the_memo(monkeypatch):
    # A job's shared label dicts carry their own rendered block, so the
    # memo holds only the plain dicts a scrape builds fresh (info
    # families, the SLA dicts, the non-job families).
    cron = _pinned_cron()
    cron.metrics.job_run_recorded("alpha", "success", 2.0)
    text = cron.metrics.render(cron)
    assert 'cronstable_job_paused{job_name="alpha"} 0' in text
    assert (
        'cronstable_job_runs_total{job_name="alpha",status="success"} 1'
        in text
    )
    assert (
        'cronstable_job_duration_seconds_bucket{job_name="alpha",le="5.0"} 1'
        in text
    )
    memo = cron.metrics._label_blocks
    assert memo  # the plain dicts are memoized
    assert not any(_is_job_only(key) for key in memo)
    built = []
    real = cronstable.prometheus._render_label_block

    def counting(key):
        built.append(key)
        return real(key)

    monkeypatch.setattr(cronstable.prometheus, "_render_label_block", counting)
    # a warm scrape renders nothing: every block is pinned or memoized
    assert cron.metrics.render(cron) == text
    assert built == []
    # with the memo emptied, only the plain dicts are rendered again; the
    # shared dicts answer from their pinned block
    memo.clear()
    assert cron.metrics.render(cron) == text
    assert built
    assert not any(_is_job_only(key) for key in built)
    assert not any(_is_job_only(key) for key in memo)


def test_recording_a_new_job_refreshes_the_scrape_order():
    # _job() drops the memoized name order when it adds an accumulator, so
    # a job first seen between scrapes appears on the next one.
    metrics = PrometheusMetrics()
    metrics.job_run_recorded("a", "success", 1.0)
    text = _registry_text(metrics)
    assert _job_runs(text, job_name="a", status="success") == 1
    metrics.job_run_recorded("b", "success", 1.0)
    text = _registry_text(metrics)
    assert _job_runs(text, job_name="a", status="success") == 1
    assert _job_runs(text, job_name="b", status="success") == 1


def test_small_integral_table_fills_on_the_first_scrape():
    # The table is empty after an import and filled by the first render;
    # format_value renders the same digits either way. A subprocess, since
    # this process rendered long ago.
    code = (
        "import cronstable.prometheus as p\n"
        "assert p._SMALL_INTEGRAL_STRS == {}, p._SMALL_INTEGRAL_STRS\n"
        "assert p.format_value(7.0) == '7'\n"
        "fam = p.MetricFamily('t', 'gauge', 'x')\n"
        "fam.add({}, 7)\n"
        "assert 't 7\\n' in p.render_families([fam])\n"
        "assert len(p._SMALL_INTEGRAL_STRS) == 4096\n"
        "assert p._SMALL_INTEGRAL_STRS[7.0] == '7'\n"
        "assert p.format_value(7.0) == '7'\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr


def test_small_integral_table_fills_from_iter_family_samples():
    # the sample iterator is the other scrape entry point
    from cronstable.prometheus import _SMALL_INTEGRAL_STRS, iter_family_samples

    fam = MetricFamily("t", "gauge", "x")
    fam.add({}, 7)
    _SMALL_INTEGRAL_STRS.clear()
    try:
        assert format_value(7.0) == "7"
        assert list(iter_family_samples([fam])) == [("t", "", "7")]
        assert len(_SMALL_INTEGRAL_STRS) == 4096
        assert format_value(7.0) == "7"
    finally:
        cronstable.prometheus._fill_small_integral_strs()


# ---------------------------------------------------------------------------
# the /metrics response memo: single-flight, and bust-during-build


def _memo_cron(monkeypatch):
    """A pinned cron forced onto the offloaded (executor) build path.

    The threshold is dropped rather than the job set padded: it is the
    executor hop that opens the check-then-store window these tests are
    about, and a real 250-job config would cost seconds per test to build
    for no extra coverage.
    """
    monkeypatch.setattr(cronstable.cron, "_METRICS_OFFLOAD_MIN_JOBS", 0)
    return _pinned_cron()


async def test_metrics_memo_builds_once_for_concurrent_scrapers(monkeypatch):
    # The memo's whole point. Above the offload threshold the build spans an
    # executor hop, so a plain check-then-store memo lets every scraper that
    # lands during the render miss as well: N scrapers, N full family renders
    # and N gzips of a body that runs to tens of megabytes at fleet scale.
    cron = _memo_cron(monkeypatch)
    renders = []
    inner = cron.metrics.render_prepared

    def counted(families, openmetrics=False):
        renders.append(openmetrics)
        return inner(families, openmetrics=openmetrics)

    cron.metrics.render_prepared = counted
    await asyncio.sleep(0)  # let the loop settle so the eight really overlap
    products = await asyncio.gather(
        *(cron._metrics_product(False) for _ in range(8))
    )
    assert len(renders) == 1
    assert all(p == products[0] for p in products)
    assert cron._metrics_response_memo[False].inflight is None  # released
    assert cron._metrics_response_memo[False].cached is not None


async def test_metrics_memo_keeps_the_two_exposition_formats_apart(
    monkeypatch,
):
    # one slot per format, so a fleet scraped in both memoizes both rather
    # than thrashing a single slot.
    cron = _memo_cron(monkeypatch)
    plain, openmetrics = await asyncio.gather(
        cron._metrics_product(False), cron._metrics_product(True)
    )
    assert plain != openmetrics
    assert cron._metrics_response_memo[False].cached is not None
    assert cron._metrics_response_memo[True].cached is not None


async def test_a_bust_during_a_build_is_not_undone_by_the_late_product(
    monkeypatch,
):
    # _bust_response_memos promises a local change renders on the very next
    # poll. A build that started before the bust is holding a pre-bust
    # product, so storing it on the way out would reinstate exactly what the
    # bust dropped, for a further TTL.
    cron = _memo_cron(monkeypatch)

    async def bust():
        await asyncio.sleep(0)
        cron._bust_response_memos()

    await asyncio.gather(cron._metrics_product(False), bust())
    assert cron._metrics_response_memo[False].cached is None


async def test_a_failed_build_lets_the_followers_build_their_own(monkeypatch):
    # the follower path must not inherit the leader's failure as its own
    # cancellation, nor leave an exception nobody retrieves.
    cron = _memo_cron(monkeypatch)
    calls = []

    def boom(families, openmetrics=False):
        calls.append(1)
        raise RuntimeError("render exploded")

    cron.metrics.render_prepared = boom
    with pytest.raises(RuntimeError):
        await cron._metrics_product(False)
    assert cron._metrics_response_memo[False].inflight is None
    assert cron._metrics_response_memo[False].cached is None
    assert calls == [1]


async def test_a_scrape_arriving_after_a_bust_gets_a_fresh_product(
    monkeypatch,
):
    # A joiner compares the generation recorded with the leader's future
    # against the current one: without that, a scrape arriving AFTER a
    # bust could be served the pre-bust exposition the bust just declared
    # stale. Both interleavings (joining the stale future, or arriving
    # after it resolved) must end in a rebuild.
    cron = _memo_cron(monkeypatch)
    attempts = []
    release = threading.Event()
    inner = cron.metrics.render_prepared

    def gated(families, openmetrics=False):
        attempts.append(1)
        if len(attempts) == 1:
            release.wait(5)
        return inner(families, openmetrics=openmetrics)

    cron.metrics.render_prepared = gated
    leader = asyncio.create_task(cron._metrics_product(False))
    t2 = None
    try:
        await _wait_until(lambda: attempts)
        cron._bust_response_memos()
        t2 = asyncio.create_task(cron._metrics_product(False))
        release.set()
        await leader
        await t2
        assert len(attempts) == 2  # t2 rebuilt, not the pre-bust body
        assert cron._metrics_response_memo[False].cached is not None
        assert cron._metrics_response_memo[False].inflight is None
    finally:
        release.set()
        for task in (leader, t2):
            if task is not None and not task.done():
                task.cancel()


async def test_a_failed_build_promotes_exactly_one_follower(monkeypatch):
    # After a failed build resolves the shared future to None, exactly one
    # waiter self-promotes and the rest join ITS build: the old fall
    # through let every follower stampede into a build of its own.
    cron = _memo_cron(monkeypatch)
    attempts = []
    release = threading.Event()
    inner = cron.metrics.render_prepared

    def gated(families, openmetrics=False):
        attempts.append(1)
        if len(attempts) == 1:
            release.wait(5)
            raise RuntimeError("render exploded")
        return inner(families, openmetrics=openmetrics)

    cron.metrics.render_prepared = gated
    leader = asyncio.create_task(cron._metrics_product(False))
    followers = []
    started = []
    try:
        await _wait_until(lambda: attempts)

        async def follow():
            # runs synchronously from the append to the shield await, so
            # len(started) == 4 proves all four are joined on the leader
            started.append(1)
            return await cron._metrics_product(False)

        followers = [asyncio.create_task(follow()) for _ in range(4)]
        await _wait_until(lambda: len(started) == 4)
        release.set()
        results = await asyncio.gather(*followers)
        with pytest.raises(RuntimeError):
            await leader
        # one failed leader plus exactly one self-promoted follower
        assert len(attempts) == 2
        assert all(r == results[0] for r in results)
        assert cron._metrics_response_memo[False].inflight is None
    finally:
        release.set()
        for task in [leader] + list(followers):
            if not task.done():
                task.cancel()


async def test_a_cancelled_follower_does_not_cancel_the_shared_build(
    monkeypatch,
):
    # asyncio.shield: a follower whose client hangs up must not cancel the
    # build every other waiter shares, nor leave an unretrieved exception
    # on the future (it only ever carries results).
    cron = _memo_cron(monkeypatch)
    attempts = []
    release = threading.Event()
    inner = cron.metrics.render_prepared

    def gated(families, openmetrics=False):
        attempts.append(1)
        release.wait(5)
        return inner(families, openmetrics=openmetrics)

    cron.metrics.render_prepared = gated
    leader = asyncio.create_task(cron._metrics_product(False))
    follower = None
    started = []
    try:
        await _wait_until(lambda: attempts)

        async def follow():
            started.append(1)
            return await cron._metrics_product(False)

        follower = asyncio.create_task(follow())
        await _wait_until(lambda: started)
        follower.cancel()
        with pytest.raises(asyncio.CancelledError):
            await follower
        release.set()
        body, _gz = await leader
        assert body  # the shared build completed despite the cancellation
        assert cron._metrics_response_memo[False].cached is not None
        assert cron._metrics_response_memo[False].inflight is None
    finally:
        release.set()
        for task in (leader, follower):
            if task is not None and not task.done():
                task.cancel()

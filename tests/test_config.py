import ipaddress
import json
import logging
import os
import sys
import threading
from types import SimpleNamespace

import pytest

from cronstable import config, netutil, platform
from cronstable.config import (
    DEFAULT_CONFIG,
    ConfigError,
    DagConfig,
    JobConfig,
    mergedicts,
    parse_config_string,
)
from cronstable.platform import IS_WINDOWS
from tests._configs import REBOOT_NEAR_MISSES, REBOOT_SPELLINGS
from tests.test_netutil import (
    _lenient_getaddrinfo,
    _socket_layer,
    _strict_getaddrinfo,
)


def test_mergedicts():
    assert dict(config.mergedicts({"a": 1}, {"b": 2})) == {"a": 1, "b": 2}


def test_mergedicts_nested():
    assert dict(
        config.mergedicts(
            {"a": {"x": 1, "y": 2, "z": 3}}, {"a": {"y": 10}, "b": 2}
        )
    ) == {"a": {"x": 1, "y": 10, "z": 3}, "b": 2}


def test_mergedicts_right_none():
    assert dict(config.mergedicts({"a": {"x": 1}}, {"a": None, "b": 2})) == {
        "a": {"x": 1},
        "b": 2,
    }


def test_mergedicts_lists():
    assert dict(
        config.mergedicts({"env": [{"key": "FOO"}]}, {"env": [{"key": "BAR"}]})
    ) == {"env": [{"key": "FOO"}, {"key": "BAR"}]}


def test_simple_config1():
    conf = config.parse_config_string(
        """
defaults:
  shell: /bin/bash

jobs:
  - name: test-03
    command: |
      trap "echo '(ignoring SIGTERM)'" TERM
      echo "starting..."
      sleep 10
      echo "all done."
    schedule:
      minute: "*"
    captureStderr: true
    executionTimeout: 1
    killTimeout: 0.5
                       """,
        "",
    )
    assert conf.web_config is None
    assert len(conf.jobs) == 1
    job = conf.jobs[0]
    assert job.name == "test-03"
    assert job.command == (
        "trap \"echo '(ignoring SIGTERM)'\" TERM\n"
        'echo "starting..."\n'
        "sleep 10\n"
        'echo "all done."\n'
    )
    assert job.schedule_unparsed == {"minute": "*"}
    assert job.captureStderr is True
    assert job.captureStdout is False
    assert job.executionTimeout == 1
    assert job.killTimeout == 0.5


def test_config_default_report():
    conf = config.parse_config_string(
        """
defaults:
  onFailure:
    report:
      mail:
        from: example@foo.com
        to: example@bar.com
        smtpHost: 127.0.0.1
        smtpPort: 10025

jobs:
  - name: test-03
    command: foo
    schedule:
      minute: "*"
    captureStderr: true
                       """,
        "",
    )
    assert len(conf.jobs) == 1
    job = conf.jobs[0]
    assert job.onFailure == (
        {
            "report": {
                "mail": {
                    "from": "example@foo.com",
                    "smtpHost": "127.0.0.1",
                    "smtpPort": 10025,
                    "to": "example@bar.com",
                    "body": (
                        config.DEFAULT_CONFIG["onFailure"]["report"]["mail"][
                            "body"
                        ]
                    ),
                    "subject": (
                        config.DEFAULT_CONFIG["onFailure"]["report"]["mail"][
                            "subject"
                        ]
                    ),
                    "username": None,
                    "password": {
                        "fromEnvVar": None,
                        "fromFile": None,
                        "value": None,
                    },
                    "tls": False,
                    "starttls": False,
                    "validate_certs": True,
                    "html": False,
                },
                "sentry": (
                    config.DEFAULT_CONFIG["onFailure"]["report"]["sentry"]
                ),
                "shell": config.DEFAULT_CONFIG["onFailure"]["report"]["shell"],
                "webhook": (
                    config.DEFAULT_CONFIG["onFailure"]["report"]["webhook"]
                ),
                "push": config.DEFAULT_CONFIG["onFailure"]["report"]["push"],
                "eventlog": (
                    config.DEFAULT_CONFIG["onFailure"]["report"]["eventlog"]
                ),
            },
            "retry": {
                "backoffMultiplier": 2,
                "initialDelay": 1,
                "maximumDelay": 300,
                "maximumRetries": 0,
            },
        }
    )


def test_config_default_report_override():
    # even if the default says send email on error, it should be possible for
    # specific jobs to override the default and disable sending email.
    conf = config.parse_config_string(
        """
defaults:
  onFailure:
    report:
      mail:
        from: example@foo.com
        to: example@bar.com
        smtpHost: 127.0.0.1
        smtpPort: 10025

jobs:
  - name: test-03
    command: foo
    schedule:
      minute: "*"
    captureStderr: true
    onFailure:
      report:
        mail:
          to:
          from:
                       """,
        "",
    )
    assert len(conf.jobs) == 1
    job = conf.jobs[0]
    assert job.onFailure == (
        {
            "report": {
                "mail": {
                    "from": None,
                    "smtpHost": "127.0.0.1",
                    "smtpPort": 10025,
                    "to": None,
                    "body": (
                        config.DEFAULT_CONFIG["onFailure"]["report"]["mail"][
                            "body"
                        ]
                    ),
                    "subject": (
                        config.DEFAULT_CONFIG["onFailure"]["report"]["mail"][
                            "subject"
                        ]
                    ),
                    "username": None,
                    "password": {
                        "fromEnvVar": None,
                        "fromFile": None,
                        "value": None,
                    },
                    "tls": False,
                    "starttls": False,
                    "validate_certs": True,
                    "html": False,
                },
                "sentry": (
                    config.DEFAULT_CONFIG["onFailure"]["report"]["sentry"]
                ),
                "shell": config.DEFAULT_CONFIG["onFailure"]["report"]["shell"],
                "webhook": (
                    config.DEFAULT_CONFIG["onFailure"]["report"]["webhook"]
                ),
                "push": config.DEFAULT_CONFIG["onFailure"]["report"]["push"],
                "eventlog": (
                    config.DEFAULT_CONFIG["onFailure"]["report"]["eventlog"]
                ),
            },
            "retry": {
                "backoffMultiplier": 2,
                "initialDelay": 1,
                "maximumDelay": 300,
                "maximumRetries": 0,
            },
        }
    )


def test_empty_config1():
    conf = config.parse_config_string("", "")
    assert len(conf.jobs) == 0
    assert conf.web_config is None


def test_environ_file():
    conf = config.parse_config_string(
        """
defaults:
  shell: /bin/bash

jobs:
  - name: test
    command: |
      echo VAR_STD: $VAR_STD
      echo VAR_ENV_FILE: $VAR_ENV_FILE
      echo VAR_OVERRIDE: $VAR_OVERRIDE
    schedule:
      minute: "*"
    captureStderr: true
    environment:
        - key: VAR_STD
          value: STD
        - key: VAR_OVERRIDE
          value: STD
    env_file: tests/fixtures/.testenv
""",
        "",
    )
    job = conf.jobs[0]

    # NOTE: the file format implicitly verifies that the parsing is being
    # done correctly on these fronts:
    # * comments
    # * empty lines
    # * trailing spaces
    # * spaces around the separation character
    # * other ``=`` in the value

    dict_environment = {env["key"]: env["value"] for env in job.environment}
    # check config-only
    assert dict_environment["VAR_STD"] == "STD"
    # check file-only variable
    assert dict_environment["VAR_ENV_FILE"] == "ENV_FILE"
    # check config variables override env_file's
    assert dict_environment["VAR_OVERRIDE"] == "STD"
    # check the multiple ``=``
    assert dict_environment["VAR_TEST_EQUAL_SIGN"] == "ENV_FILE==="


@pytest.mark.parametrize(
    "env_file",
    [
        # invalid file (no key-value)
        pytest.param("tests/fixtures/.testenv-invalid", id="invalid-file"),
        # non-existent file should raise ConfigError, not OSError
        pytest.param(".testenv-nonexistent", id="nonexistent-file"),
    ],
)
def test_invalid_environ_file(env_file):
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            """
    defaults:
      shell: /bin/bash

    jobs:
      - name: test
        command: |
          echo VAR_STD: $VAR_STD
          echo VAR_ENV_FILE: $VAR_ENV_FILE
          echo VAR_OVERRIDE: $VAR_OVERRIDE
        schedule:
          minute: "*"
        captureStderr: true
        environment:
            - key: VAR_STD
              value: STD
            - key: VAR_OVERRIDE
              value: STD
        env_file: {}
    """.format(env_file),
            "",
        )

    assert "env_file" in str(exc.value)


def test_environ_file_with_utf8_bom(tmp_path):
    # Windows editors (Notepad historically, PowerShell `>` redirects)
    # prepend a UTF-8 BOM; it must not ride into the first variable's
    # name, where it silently produced a look-alike U+FEFF-prefixed FOO
    # with the expected FOO absent and no error anywhere. CRLF endings
    # are the same file's other Windows trait and already handled by
    # universal newlines; both are pinned here.
    env_path = tmp_path / "bom.env"
    env_path.write_bytes(b"\xef\xbb\xbfFOO=bar\r\nBAZ=qux\r\n")
    assert config.parse_environment_file(str(env_path)) == {
        "FOO": "bar",
        "BAZ": "qux",
    }


def test_config_include():
    conf = config.parse_config(
        os.path.join(os.path.dirname(__file__), "test_include_parent.yaml")
    )
    assert len(conf.jobs) == 2
    job1, job2 = conf.jobs
    assert job1.name == "common-task"
    assert job2.name == "test-03"
    assert job1.shell == "/bin/ksh"
    assert job2.shell == "/bin/ksh"


def test_logging_config():
    conf = config.parse_config_string(
        """
logging:
    version: 1
    incremental: false
    disable_existing_loggers: false
    formatters: one
    filters: two
    handlers: three
    loggers: four
    root: five
        """,
        "",
    )
    assert conf.logging_config == {
        "version": 1,
        "incremental": False,
        "disable_existing_loggers": False,
        "formatters": "one",
        "filters": "two",
        "handlers": "three",
        "loggers": "four",
        "root": "five",
    }


def test_mergedicts_environment_dedup():
    # when both defaults and a job define `environment`, the job's value must
    # override the default for the same key instead of producing a duplicate.
    merged = dict(
        config.mergedicts(
            {"environment": [{"key": "FOO", "value": "default"}]},
            {"environment": [{"key": "FOO", "value": "job"}]},
        )
    )
    assert merged["environment"] == [{"key": "FOO", "value": "job"}]


def test_defaults_environment_merge_with_job():
    conf = config.parse_config_string(
        """
defaults:
  environment:
    - key: SHARED
      value: from-default
    - key: ONLY_DEFAULT
      value: d

jobs:
  - name: test
    command: foo
    schedule: "* * * * *"
    environment:
      - key: SHARED
        value: from-job
      - key: ONLY_JOB
        value: j
""",
        "",
    )
    env = {e["key"]: e["value"] for e in conf.jobs[0].environment}
    assert env == {
        "SHARED": "from-job",  # job overrides default, no duplicate
        "ONLY_DEFAULT": "d",
        "ONLY_JOB": "j",
    }


def test_monitor_resources_default_off():
    conf = config.parse_config_string(
        """
jobs:
  - name: test
    command: foo
    schedule: "* * * * *"
""",
        "",
    )
    assert conf.jobs[0].monitorResources is False


def test_monitor_resources_from_defaults_and_override():
    conf = config.parse_config_string(
        """
defaults:
  monitorResources: true

jobs:
  - name: on-from-default
    command: foo
    schedule: "* * * * *"
  - name: explicit-off
    command: bar
    schedule: "* * * * *"
    monitorResources: false
""",
        "",
    )
    by_name = {j.name: j.monitorResources for j in conf.jobs}
    assert by_name == {"on-from-default": True, "explicit-off": False}


def test_monitor_resources_applies_to_dag_tasks():
    conf = config.parse_config_string(
        """
dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
        monitorResources: true
""",
        "",
    )
    task = conf.dags[0].tasks[0]
    assert task.id == "a"
    assert task.job_template.monitorResources is True


def test_defaults_block_applies_to_dag_tasks():
    # a top-level `defaults:` block inherits into a DAG task's launch template
    # exactly as it does into a regular job: global environment, shell, capture
    # and reporter config cover DAG tasks, with the task's own fields winning.
    conf = config.parse_config_string(
        """
defaults:
  shell: /bin/bash
  captureStdout: false
  environment:
    - key: SHARED
      value: from-default
    - key: ONLY_DEFAULT
      value: d
  onFailure:
    report:
      webhook:
        url:
          value: https://example.invalid/hook

dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
      - id: b
        command: bar
        shell: /bin/sh
        retries: 2
        dependsOn:
          - a
        environment:
          - key: SHARED
            value: from-task
""",
        "",
    )
    task_a = conf.dags[0].task_templates["a"]
    task_b = conf.dags[0].task_templates["b"]
    # the DAG-node fields are popped out before the defaults merge, so graph
    # shape is exactly what the tasks declared, defaults block or not.
    specs = {t.id: t.spec for t in conf.dags[0].tasks}
    assert specs["a"].depends_on == ()
    assert specs["a"].max_attempts == 1  # retries default 0
    assert specs["b"].depends_on == ("a",)
    assert specs["b"].max_attempts == 3  # the task's own retries: 2

    # inherited from the defaults block
    assert task_a.shell == "/bin/bash"
    assert task_a.captureStdout is False
    env_a = {e["key"]: e["value"] for e in task_a.environment}
    assert env_a == {"SHARED": "from-default", "ONLY_DEFAULT": "d"}
    # the global reporter config now reaches DAG tasks
    assert (
        task_a.onFailure["report"]["webhook"]["url"]["value"]
        == "https://example.invalid/hook"
    )

    # the task's own launch fields win over the defaults; env merges by key so
    # the task's SHARED overrides while ONLY_DEFAULT is still inherited.
    assert task_b.shell == "/bin/sh"
    env_b = {e["key"]: e["value"] for e in task_b.environment}
    assert env_b == {"SHARED": "from-task", "ONLY_DEFAULT": "d"}


def test_defaults_reporter_does_not_reach_dag_schedule_job():
    # the DAG's synthetic schedule-trigger job runs `true` every tick, so a
    # global reporter must NOT ride on it (that would alert per tick, not per
    # run); it stays on DEFAULT_CONFIG.
    conf = config.parse_config_string(
        """
defaults:
  onSuccess:
    report:
      webhook:
        url:
          value: https://example.invalid/hook

dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
""",
        "",
    )
    schedule_job = conf.dags[0].schedule_job
    assert schedule_job is not None
    assert schedule_job.onSuccess["report"]["webhook"]["url"]["value"] is None


def test_report_defaults_not_aliased():
    # onFailure/onPermanentFailure/onSuccess report blocks must be independent
    # objects so mutating one cannot corrupt the others (or the global
    # default).
    conf = config.parse_config_string(
        """
jobs:
  - name: test
    command: foo
    schedule: "* * * * *"
""",
        "",
    )
    job = conf.jobs[0]
    assert (
        job.onFailure["report"]["sentry"]["fingerprint"]
        is not job.onSuccess["report"]["sentry"]["fingerprint"]
    )


def test_parse_config_empty_dir(tmp_path):
    # an existing but empty config directory must yield an empty config,
    # not crash with UnboundLocalError.
    conf = config.parse_config(str(tmp_path))
    assert conf.jobs == []
    assert conf.web_config is None
    assert conf.logging_config is None


def test_parse_config_dir_aggregates(tmp_path):
    (tmp_path / "10-jobs.yaml").write_text(
        """
jobs:
  - name: job-a
    command: foo
    schedule: "* * * * *"
"""
    )
    (tmp_path / "20-web.yaml").write_text(
        """
web:
  listen:
    - http://127.0.0.1:8080
"""
    )
    (tmp_path / "30-logging.yaml").write_text(
        """
logging:
  version: 1
"""
    )
    # underscore-prefixed files are ignored
    (tmp_path / "_ignored.yaml").write_text(
        """
jobs:
  - name: ignored
    command: foo
    schedule: "* * * * *"
"""
    )
    conf = config.parse_config(str(tmp_path))
    assert [j.name for j in conf.jobs] == ["job-a"]
    # web config from one file is not dropped in favor of the last file
    assert conf.web_config == {"listen": ["http://127.0.0.1:8080"]}
    # logging config from a different file is aggregated, not lost
    assert conf.logging_config == {"version": 1}


def test_parse_config_dir_cache_validates_content_not_mtime(tmp_path):
    # The per-file dir cache must reuse a parse only when the bytes are
    # unchanged, NOT merely when (mtime_ns, size) match. A size-preserving
    # edit whose mtime is then pinned back (coarse-granularity network FS,
    # rsync -a, cp --preserve=timestamps, backup-restore) must still be
    # picked up -- otherwise a reparse triggered by a neighbouring file
    # would keep serving the stale schedule the pre-cache full reparse read.
    import os

    a = tmp_path / "a.yaml"
    a.write_text(
        'jobs:\n  - name: bak\n    command: echo x\n    schedule: "0 3 * * *"\n'
    )
    first = config.parse_config_with_sources(str(tmp_path))[0]
    assert str(first.jobs[0].schedule) == "0 3 * * *"
    st = os.stat(a)

    # "0 3" -> "0 5": identical byte length; then pin mtime + size back
    a.write_text(
        'jobs:\n  - name: bak\n    command: echo x\n    schedule: "0 5 * * *"\n'
    )
    os.utime(a, ns=(st.st_atime_ns, st.st_mtime_ns))
    again = os.stat(a)
    assert (again.st_mtime_ns, again.st_size) == (st.st_mtime_ns, st.st_size)

    second = config.parse_config_with_sources(str(tmp_path))[0]
    assert str(second.jobs[0].schedule) == "0 5 * * *"  # not the stale 0 3


def _write_one_job_files(directory, count, prefix="job", hour=3):
    directory.mkdir(exist_ok=True)
    for i in range(count):
        name = "{}-{:03d}".format(prefix, i)
        (directory / (name + ".yaml")).write_text(
            "jobs:\n"
            "  - name: {}\n"
            "    command: echo x\n"
            '    schedule: "0 {} * * *"\n'.format(name, hour)
        )


def _small_dir_file_cache(monkeypatch, floor=4):
    """An empty per-file cache with a floor small enough to cross cheaply."""
    from collections import OrderedDict

    cache = OrderedDict()
    monkeypatch.setattr(config, "_DIR_FILE_CACHE", cache)
    monkeypatch.setattr(config, "_DIR_FILE_CACHE_MAX", floor)
    monkeypatch.setattr(config, "_DIR_FILE_CACHE_KEPT", frozenset())
    return cache


def _record_file_parses(monkeypatch):
    parsed = []
    real = config.parse_config_file

    def recording(path, *args, **kwargs):
        parsed.append(os.path.basename(path))
        return real(path, *args, **kwargs)

    monkeypatch.setattr(config, "parse_config_file", recording)
    return parsed


def test_warm_dir_pass_reparses_nothing_past_the_cache_floor(
    tmp_path, monkeypatch
):
    # The per-file cache holds every file of the configuration being
    # loaded, however many there are. _DIR_FILE_CACHE_MAX bounds the
    # entries that configuration does not use.
    cache = _small_dir_file_cache(monkeypatch)
    _write_one_job_files(tmp_path, 7)
    first = config.parse_config_with_sources(str(tmp_path))[0]
    assert len(first.jobs) == 7
    assert len(cache) == 7

    parsed = _record_file_parses(monkeypatch)
    second = config.parse_config_with_sources(str(tmp_path))[0]
    assert parsed == []
    assert [j.name for j in second.jobs] == [j.name for j in first.jobs]

    # an edit reparses the edited file and no other
    _write_one_job_files(tmp_path, 1, prefix="job", hour=5)
    third = config.parse_config_with_sources(str(tmp_path))[0]
    assert parsed == ["job-000.yaml"]
    assert str(third.jobs[0].schedule) == "0 5 * * *"
    assert len(cache) == 7


def test_warm_include_tree_reparses_only_the_entry_past_the_cache_floor(
    tmp_path, monkeypatch
):
    # An include tree goes through the same cache. The entry file is the
    # one member parsed on every load.
    _small_dir_file_cache(monkeypatch)
    _write_one_job_files(tmp_path / "parts", 7)
    entry = tmp_path / "entry.yaml"
    entry.write_text(
        "include:\n"
        + "".join("  - parts/job-{:03d}.yaml\n".format(i) for i in range(7))
    )
    first = config.parse_config_with_sources(str(entry))[0]
    assert len(first.jobs) == 7

    parsed = _record_file_parses(monkeypatch)
    second = config.parse_config_with_sources(str(entry))[0]
    assert parsed == ["entry.yaml"]
    assert len(second.jobs) == 7


def test_warm_nested_include_tree_keeps_the_files_a_cached_parent_includes(
    tmp_path, monkeypatch
):
    # A cached file is served without a visit to the files it includes, so
    # those stay cached with it: editing a parent later reparses the parent
    # and none of its unchanged children.
    cache = _small_dir_file_cache(monkeypatch, floor=2)
    _write_one_job_files(tmp_path / "leaves", 3)
    for i in range(3):
        (tmp_path / "mid-{}.yaml".format(i)).write_text(
            "include:\n  - leaves/job-{:03d}.yaml\n".format(i)
        )
    entry = tmp_path / "entry.yaml"
    entry.write_text(
        "include:\n" + "".join("  - mid-{}.yaml\n".format(i) for i in range(3))
    )
    assert len(config.parse_config(str(entry)).jobs) == 3
    assert len(cache) == 6

    parsed = _record_file_parses(monkeypatch)
    config.parse_config(str(entry))
    assert parsed == ["entry.yaml"]
    assert len(cache) == 6

    del parsed[:]
    (tmp_path / "mid-1.yaml").write_text(
        "include:\n  - leaves/job-001.yaml\n# edited\n"
    )
    assert len(config.parse_config(str(entry)).jobs) == 3
    assert parsed == ["entry.yaml", "mid-1.yaml"]


def test_dir_file_cache_stays_bounded_as_the_config_shrinks_or_moves(
    tmp_path, monkeypatch
):
    cache = _small_dir_file_cache(monkeypatch)

    def cached_names():
        return sorted(os.path.basename(path) for path in cache)

    big = tmp_path / "big"
    _write_one_job_files(big, 9)
    config.parse_config(str(big))
    assert len(cache) == 9

    # the directory shrinks: its two files stay, and the entries of the
    # deleted ones fall back under the floor
    for i in range(2, 9):
        (big / "job-{:03d}.yaml".format(i)).unlink()
    config.parse_config(str(big))
    assert len(cache) == 4
    assert {"job-000.yaml", "job-001.yaml"} <= set(cached_names())

    # a different configuration: its files are cached, the total stays
    # at the floor
    other = tmp_path / "other"
    _write_one_job_files(other, 3, prefix="other")
    config.parse_config(str(other))
    assert len(cache) == 4
    assert {"other-000.yaml", "other-001.yaml", "other-002.yaml"} <= set(
        cached_names()
    )

    # a configuration larger than the floor is cached whole, alone
    wide = tmp_path / "wide"
    _write_one_job_files(wide, 6, prefix="wide")
    config.parse_config(str(wide))
    assert cached_names() == ["wide-{:03d}.yaml".format(i) for i in range(6)]


def test_failed_load_keeps_the_unbroken_files_cached(tmp_path, monkeypatch):
    cache = _small_dir_file_cache(monkeypatch)
    _write_one_job_files(tmp_path, 6)
    config.parse_config(str(tmp_path))

    broken = tmp_path / "job-002.yaml"
    good = broken.read_text()
    broken.write_text("jobs:\n  - name: job-002\n    bogus: 1\n")
    parsed = _record_file_parses(monkeypatch)
    with pytest.raises(ConfigError):
        config.parse_config(str(tmp_path))
    assert parsed == ["job-002.yaml"]
    # a load that raises evicts no file of the last load that returned
    assert len(cache) == 6

    # the repair is new content, so it is the one file parsed
    del parsed[:]
    broken.write_text(good.replace('"0 3', '"0 5'))
    conf = config.parse_config(str(tmp_path))
    assert parsed == ["job-002.yaml"]
    assert len(conf.jobs) == 6
    assert len(cache) == 6


def test_failed_include_load_keeps_the_files_it_did_not_reach(
    tmp_path, monkeypatch
):
    # An include tree stops at its first broken file, so the load that
    # raises has used only the files before it.  The rest stay cached.
    cache = _small_dir_file_cache(monkeypatch)
    _write_one_job_files(tmp_path / "parts", 12)
    entry = tmp_path / "entry.yaml"
    entry.write_text(
        "include:\n"
        + "".join("  - parts/job-{:03d}.yaml\n".format(i) for i in range(12))
    )
    assert len(config.parse_config(str(entry)).jobs) == 12
    assert len(cache) == 12

    broken = tmp_path / "parts" / "job-002.yaml"
    good = broken.read_text()
    broken.write_text("jobs:\n  - name: job-002\n    bogus: 1\n")
    with pytest.raises(ConfigError):
        config.parse_config(str(entry))
    assert len(cache) == 12

    # the repair is new content: it and the entry are the files parsed
    broken.write_text(good.replace('"0 3', '"0 5'))
    parsed = _record_file_parses(monkeypatch)
    assert len(config.parse_config(str(entry)).jobs) == 12
    assert parsed == ["entry.yaml", "job-002.yaml"]

    # A load that raises still trims.  It keeps its own files and those of
    # the last load that returned, so the files of an earlier load that
    # raised are the ones to go.
    for prefix in ("one", "two"):
        other = tmp_path / prefix
        _write_one_job_files(other, 3, prefix=prefix)
        (other / (prefix + "-001.yaml")).write_text("jobs:\n  - bogus: 1\n")
        with pytest.raises(ConfigError):
            config.parse_config(str(other))
    assert sorted(os.path.basename(path) for path in cache) == [
        "job-{:03d}.yaml".format(i) for i in range(12)
    ] + ["two-000.yaml", "two-002.yaml"]


# A cache entry is signed with the bytes its parse read.  Each test below
# edits a source after the parse read it and before the entry is stored,
# then checks that the next load parses the edit.


def _job_text(name, command, extra=""):
    return (
        "{}jobs:\n"
        "  - name: {}\n"
        "    command: {}\n"
        '    schedule: "0 3 * * *"\n'.format(extra, name, command)
    )


def _commands(conf):
    return {job.name: job.command for job in conf.jobs}


def _who(conf):
    return {
        job.name: {e["key"]: e["value"] for e in job.environment}["WHO"]
        for job in conf.jobs
    }


def _edit_when_reading(monkeypatch, basename, edit):
    """Run ``edit`` when parse_config_file is asked for ``basename``."""
    real = config.parse_config_file

    def editing(path, *args, **kwargs):
        if os.path.basename(path) == basename:
            edit()
        return real(path, *args, **kwargs)

    monkeypatch.setattr(config, "parse_config_file", editing)
    return real


def test_dir_file_edited_after_its_read_is_parsed_by_the_next_load(
    tmp_path, monkeypatch
):
    _small_dir_file_cache(monkeypatch)
    target = tmp_path / "a.yaml"
    target.write_text(_job_text("a", "echo old"))
    real = config.parse_config_string

    def edit_then_parse(data, path, *args, **kwargs):
        target.write_text(_job_text("a", "echo new"))
        return real(data, path, *args, **kwargs)

    monkeypatch.setattr(config, "parse_config_string", edit_then_parse)
    assert _commands(config.parse_config(str(tmp_path))) == {"a": "echo old"}

    monkeypatch.setattr(config, "parse_config_string", real)
    assert _commands(config.parse_config(str(tmp_path))) == {"a": "echo new"}


def test_included_file_edited_while_a_sibling_parses_is_seen_by_the_next_load(
    tmp_path, monkeypatch
):
    # The file that includes both is stored after the edit, and its
    # signature still holds the bytes the first leaf was parsed from.
    _small_dir_file_cache(monkeypatch)
    first = tmp_path / "leaf-1.yaml"
    first.write_text(_job_text("one", "echo old"))
    (tmp_path / "leaf-2.yaml").write_text(_job_text("two", "echo x"))
    (tmp_path / "mid.yaml").write_text(
        "include:\n  - leaf-1.yaml\n  - leaf-2.yaml\n"
    )
    entry = tmp_path / "entry.yaml"
    entry.write_text("include:\n  - mid.yaml\n")

    real = _edit_when_reading(
        monkeypatch,
        "leaf-2.yaml",
        lambda: first.write_text(_job_text("one", "echo new")),
    )
    loaded = config.parse_config(str(entry))
    assert _commands(loaded) == {"one": "echo old", "two": "echo x"}

    monkeypatch.setattr(config, "parse_config_file", real)
    parsed = _record_file_parses(monkeypatch)
    loaded = config.parse_config(str(entry))
    assert _commands(loaded) == {"one": "echo new", "two": "echo x"}
    assert parsed == ["entry.yaml", "mid.yaml", "leaf-1.yaml"]

    # the repaired tree is cached whole again
    del parsed[:]
    config.parse_config(str(entry))
    assert parsed == ["entry.yaml"]


def test_cached_file_edited_while_a_sibling_parses_is_seen_by_the_next_load(
    tmp_path, monkeypatch
):
    # A file served from the cache is signed with the bytes that validated
    # it, in the signature of the file that includes it.
    _small_dir_file_cache(monkeypatch)
    first = tmp_path / "leaf-1.yaml"
    first.write_text(_job_text("one", "echo old"))
    second = tmp_path / "leaf-2.yaml"
    second.write_text(_job_text("two", "echo x"))
    (tmp_path / "mid.yaml").write_text(
        "include:\n  - leaf-1.yaml\n  - leaf-2.yaml\n"
    )
    entry = tmp_path / "entry.yaml"
    entry.write_text("include:\n  - mid.yaml\n")
    config.parse_config(str(entry))

    # leaf-2 changed, so mid.yaml is parsed again and leaf-1 is a cache hit
    second.write_text(_job_text("two", "echo y"))
    real = _edit_when_reading(
        monkeypatch,
        "leaf-2.yaml",
        lambda: first.write_text(_job_text("one", "echo new")),
    )
    loaded = config.parse_config(str(entry))
    assert _commands(loaded) == {"one": "echo old", "two": "echo y"}

    monkeypatch.setattr(config, "parse_config_file", real)
    loaded = config.parse_config(str(entry))
    assert _commands(loaded) == {"one": "echo new", "two": "echo y"}


def test_env_file_edited_after_its_read_is_parsed_by_the_next_load(
    tmp_path, monkeypatch
):
    _small_dir_file_cache(monkeypatch)
    env = tmp_path / "shared.env"
    env.write_text("WHO=old\n")
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(
        _job_text("a", "echo x", "defaults:\n  env_file: {}\n".format(env))
    )
    real = config.parse_environment_file

    def read_then_edit(path):
        environ = real(path)
        env.write_text("WHO=new\n")
        return environ

    monkeypatch.setattr(config, "parse_environment_file", read_then_edit)
    assert _who(config.parse_config(str(confdir))) == {"a": "old"}

    monkeypatch.setattr(config, "parse_environment_file", real)
    assert _who(config.parse_config(str(confdir))) == {"a": "new"}


def test_env_file_read_in_two_states_by_one_tree_is_parsed_again(
    tmp_path, monkeypatch
):
    # Two documents under one including file read the same env_file, one
    # before an edit and one after.  The including file's signature matches
    # neither state, so the next load parses it again.
    _small_dir_file_cache(monkeypatch)
    env = tmp_path / "shared.env"
    env.write_text("WHO=old\n")
    defaults = "defaults:\n  env_file: {}\n".format(env)
    (tmp_path / "leaf-a.yaml").write_text(_job_text("a", "echo x", defaults))
    (tmp_path / "leaf-b.yaml").write_text(_job_text("b", "echo x", defaults))
    (tmp_path / "mid.yaml").write_text(
        "include:\n  - leaf-a.yaml\n  - leaf-b.yaml\n"
    )
    entry = tmp_path / "entry.yaml"
    entry.write_text("include:\n  - mid.yaml\n")

    real = _edit_when_reading(
        monkeypatch, "leaf-b.yaml", lambda: env.write_text("WHO=new\n")
    )
    assert _who(config.parse_config(str(entry))) == {"a": "old", "b": "new"}

    monkeypatch.setattr(config, "parse_config_file", real)
    parsed = _record_file_parses(monkeypatch)
    assert _who(config.parse_config(str(entry))) == {"a": "new", "b": "new"}
    assert parsed == ["entry.yaml", "mid.yaml", "leaf-a.yaml"]

    del parsed[:]
    config.parse_config(str(entry))
    assert parsed == ["entry.yaml"]


def test_env_file_put_back_after_two_states_is_parsed_again(
    tmp_path, monkeypatch
):
    # The env_file is back in its first state at the next load.  The
    # including file's signature holds the conflict marker, which matches
    # no state of the env_file.
    _small_dir_file_cache(monkeypatch)
    env = tmp_path / "shared.env"
    env.write_text("WHO=old\n")
    defaults = "defaults:\n  env_file: {}\n".format(env)
    (tmp_path / "leaf-a.yaml").write_text(_job_text("a", "echo x", defaults))
    (tmp_path / "leaf-b.yaml").write_text(_job_text("b", "echo x", defaults))
    (tmp_path / "mid.yaml").write_text(
        "include:\n  - leaf-a.yaml\n  - leaf-b.yaml\n"
    )
    entry = tmp_path / "entry.yaml"
    entry.write_text("include:\n  - mid.yaml\n")

    real = _edit_when_reading(
        monkeypatch, "leaf-b.yaml", lambda: env.write_text("WHO=new\n")
    )
    assert _who(config.parse_config(str(entry))) == {"a": "old", "b": "new"}

    monkeypatch.setattr(config, "parse_config_file", real)
    env.write_text("WHO=old\n")
    assert _who(config.parse_config(str(entry))) == {"a": "old", "b": "old"}


_ETCD_PASSWORD_FILE = (
    "cluster:\n"
    "  backend: etcd\n"
    "  nodeName: node-a\n"
    "  etcd:\n"
    "    endpoints:\n"
    "      - https://127.0.0.1:2379\n"
    "    password:\n"
    "      fromFile: {}\n"
)


def _etcd_password(conf):
    return conf.cluster_config["etcd"]["resolved_password"]


@pytest.mark.parametrize("shape", ["file", "directory", "include"])
def test_secret_file_rewritten_in_place_is_read_by_the_next_load(
    tmp_path, monkeypatch, shape
):
    # The parse resolves cluster.etcd.password.fromFile, so the secret file
    # is a source of the file that holds the section.
    _small_dir_file_cache(monkeypatch)
    secret = tmp_path / "etcd.pw"
    secret.write_text("old-password\n")
    cluster = _ETCD_PASSWORD_FILE.format(secret)
    if shape == "file":
        arg = tmp_path / "c.yaml"
        arg.write_text(cluster + _job_text("a", "echo x"))
    elif shape == "directory":
        arg = tmp_path / "conf"
        arg.mkdir()
        (arg / "cluster.yaml").write_text(cluster)
        (arg / "jobs.yaml").write_text(_job_text("a", "echo x"))
    else:
        (tmp_path / "cluster.yaml").write_text(cluster)
        arg = tmp_path / "entry.yaml"
        arg.write_text(
            _job_text("a", "echo x", "include:\n  - cluster.yaml\n")
        )

    loaded, sources = config.parse_config_with_sources(str(arg))
    assert _etcd_password(loaded) == "old-password"
    assert str(secret) in sources

    secret.write_text("new-password\n")
    loaded, sources = config.parse_config_with_sources(str(arg))
    assert _etcd_password(loaded) == "new-password"
    assert config.parsed_sources_unchanged(sources)


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
def test_secret_read_from_a_fifo_is_not_a_source(tmp_path, monkeypatch):
    # A FIFO that is written once has no writer for a second open, so a
    # load that validated the cached file against it would block.
    _small_dir_file_cache(monkeypatch)
    fifo = tmp_path / "etcd.pw"
    os.mkfifo(str(fifo))
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "cluster.yaml").write_text(_ETCD_PASSWORD_FILE.format(fifo))
    writer = threading.Thread(
        target=lambda: fifo.write_text("piped\n"), daemon=True
    )
    writer.start()
    loaded, sources = config.parse_config_with_sources(str(confdir))
    writer.join(5)
    assert _etcd_password(loaded) == "piped"
    assert sources == {str(confdir / "cluster.yaml")}


@pytest.fixture
def piped():
    """Serve text once, from the ``/dev/fd/N`` path of a pipe's read end."""
    read_ends = []

    def serve(text):
        read_end, write_end = os.pipe()
        read_ends.append(read_end)
        try:
            os.write(write_end, text.encode())
        finally:
            os.close(write_end)
        path = "/dev/fd/{}".format(read_end)
        # FreeBSD without fdescfs has nodes for 0, 1 and 2 alone.
        if not os.path.exists(path):
            pytest.skip("needs /dev/fd/N for an open descriptor")
        return path

    yield serve
    for read_end in read_ends:
        os.close(read_end)


@pytest.mark.parametrize("shape", ["directory", "include"])
def test_cached_file_keeps_the_env_file_it_read_from_a_pipe(
    tmp_path, monkeypatch, piped, shape
):
    # A pipe gives its bytes once, so the cached file is checked against
    # its other sources alone.
    _small_dir_file_cache(monkeypatch)
    job = _job_text("a", "echo x") + "    env_file: {}\n".format(
        piped("WHO=s3cret\n")
    )
    if shape == "directory":
        arg = tmp_path / "conf"
        arg.mkdir()
        (arg / "a.yaml").write_text(job)
        other = arg / "b.yaml"
        other.write_text("defaults:\n  utc: false\n")
        every_load = []
    else:
        (tmp_path / "a.yaml").write_text(job)
        (tmp_path / "mid.yaml").write_text("include:\n  - a.yaml\n")
        arg = other = tmp_path / "entry.yaml"
        arg.write_text("include:\n  - mid.yaml\n")
        every_load = ["entry.yaml"]
    assert _who(config.parse_config_with_sources(str(arg))[0]) == {
        "a": "s3cret"
    }

    # a reload request with nothing edited, then an edit to another file
    parsed = _record_file_parses(monkeypatch)
    assert _who(config.parse_config_with_sources(str(arg))[0]) == {
        "a": "s3cret"
    }
    assert parsed == every_load
    del parsed[:]
    other.write_text(other.read_text() + "# edited\n")
    assert _who(config.parse_config_with_sources(str(arg))[0]) == {
        "a": "s3cret"
    }
    assert parsed == [other.name]


def test_cached_include_keeps_the_jobs_it_read_from_a_pipe(
    tmp_path, monkeypatch, piped
):
    _small_dir_file_cache(monkeypatch)
    entry = tmp_path / "entry.yaml"
    entry.write_text(
        "include:\n  - {}\n".format(piped(_job_text("piped", "echo x")))
    )
    for _ in ("first load", "reload"):
        loaded = config.parse_config_with_sources(str(entry))[0]
        assert _commands(loaded) == {"piped": "echo x"}


def test_cached_file_is_checked_without_opening_a_source_read_once(
    tmp_path, monkeypatch
):
    # The stand-in gives every platform an env_file that reads as a pipe
    # does.  A second read of it would find other bytes.
    _small_dir_file_cache(monkeypatch)
    env = tmp_path / "once.env"
    env.write_text("WHO=first\n")
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(
        _job_text("a", "echo x", "defaults:\n  env_file: {}\n".format(env))
    )
    real_rereadable = config._rereadable
    monkeypatch.setattr(
        config,
        "_rereadable",
        lambda path: path != str(env) and real_rereadable(path),
    )
    loaded, sources = config.parse_config_with_sources(str(confdir))
    assert _who(loaded) == {"a": "first"}
    assert str(env) in sources

    env.write_text("WHO=second\n")
    opened = []

    def recording_open(file, *args, **kwargs):
        opened.append(os.path.basename(file))
        return open(file, *args, **kwargs)

    monkeypatch.setattr(config, "open", recording_open, raising=False)
    loaded, sources = config.parse_config_with_sources(str(confdir))
    assert _who(loaded) == {"a": "first"}
    assert opened == ["a.yaml"]
    assert str(env) in sources
    assert config.parsed_sources_unchanged(sources)

    # the file that names it is parsed again, and reads it again
    (confdir / "a.yaml").write_text(
        _job_text("a", "echo y", "defaults:\n  env_file: {}\n".format(env))
    )
    assert _who(config.parse_config(str(confdir))) == {"a": "second"}


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
def test_cached_file_is_checked_without_opening_its_fifo_env_file(
    tmp_path, monkeypatch
):
    # A FIFO that is written once has no writer for a second open, and
    # that open blocks.
    _small_dir_file_cache(monkeypatch)
    fifo = tmp_path / "secrets.env"
    os.mkfifo(str(fifo))
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(
        _job_text("a", "echo x", "defaults:\n  env_file: {}\n".format(fifo))
    )
    writer = threading.Thread(
        target=lambda: fifo.write_text("WHO=fifo\n"), daemon=True
    )
    writer.start()
    assert _who(config.parse_config(str(confdir))) == {"a": "fifo"}
    writer.join(5)

    loaded = []
    load = threading.Thread(
        target=lambda: loaded.append(config.parse_config(str(confdir))),
        daemon=True,
    )
    load.start()
    load.join(10)
    stuck = load.is_alive()
    if stuck:
        # release the open that waits for a writer
        os.close(os.open(str(fifo), os.O_WRONLY | os.O_NONBLOCK))
        load.join(5)
    assert not stuck
    assert _who(loaded[0]) == {"a": "fifo"}

    # a regular file in the FIFO's place can be read again, and the next
    # load reads it
    fifo.unlink()
    fifo.write_text("WHO=file\n")
    assert _who(config.parse_config(str(confdir))) == {"a": "file"}


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
def test_cached_file_is_parsed_again_when_its_env_file_becomes_a_fifo(
    tmp_path, monkeypatch
):
    # The FIFO is written once.  A check that opened it would take those
    # bytes, and the parse would wait for a second writer.
    _small_dir_file_cache(monkeypatch)
    env = tmp_path / "secrets.env"
    env.write_text("WHO=file\n")
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(
        _job_text("a", "echo x", "defaults:\n  env_file: {}\n".format(env))
    )
    assert _who(config.parse_config(str(confdir))) == {"a": "file"}

    env.unlink()
    os.mkfifo(str(env))
    writer = threading.Thread(
        target=lambda: env.write_text("WHO=fifo\n"), daemon=True
    )
    writer.start()
    loaded = []
    load = threading.Thread(
        target=lambda: loaded.append(config.parse_config(str(confdir))),
        daemon=True,
    )
    load.start()
    load.join(10)
    stuck = load.is_alive()
    if stuck:
        # release the open that waits for a writer
        os.close(os.open(str(env), os.O_WRONLY | os.O_NONBLOCK))
        load.join(5)
    writer.join(5)
    assert not stuck
    assert _who(loaded[0]) == {"a": "fifo"}


def test_cached_file_check_opens_no_source_that_turned_one_shot(
    tmp_path, monkeypatch
):
    # The stand-in gives every platform an env_file that reads as a FIFO
    # does once the parse has read it as a regular file.  The check opens
    # nothing, and the parse that follows reads each file once.
    _small_dir_file_cache(monkeypatch)
    monkeypatch.setattr(config, "_FIFOS", True)
    env = tmp_path / "secrets.env"
    env.write_text("WHO=file\n")
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(
        _job_text("a", "echo x", "defaults:\n  env_file: {}\n".format(env))
    )
    assert _who(config.parse_config(str(confdir))) == {"a": "file"}

    env.write_text("WHO=fifo\n")
    real_rereadable = config._rereadable
    monkeypatch.setattr(
        config,
        "_rereadable",
        lambda path: path != str(env) and real_rereadable(path),
    )
    opened = []

    def recording_open(file, *args, **kwargs):
        opened.append(os.path.basename(file))
        return open(file, *args, **kwargs)

    monkeypatch.setattr(config, "open", recording_open, raising=False)
    assert _who(config.parse_config(str(confdir))) == {"a": "fifo"}
    assert opened == ["a.yaml", "secrets.env"]


def test_parsed_sources_unchanged_compares_disk_with_the_bytes_parsed(
    tmp_path, monkeypatch
):
    _small_dir_file_cache(monkeypatch)
    env = tmp_path / "vars.env"
    env.write_text("WHO=old\n")
    part = tmp_path / "part.yaml"
    part.write_text(_job_text("part", "echo x"))
    entry = tmp_path / "entry.yaml"
    entry_text = _job_text(
        "entry",
        "echo x",
        "include:\n  - part.yaml\ndefaults:\n  env_file: {}\n".format(env),
    )
    entry.write_text(entry_text)

    _, sources = config.parse_config_with_sources(str(entry))
    assert sources == {str(entry), str(part), str(env)}
    assert config.parsed_sources_unchanged(sources)
    # only the set the load returned is vouched for
    assert not config.parsed_sources_unchanged(frozenset(set(sources)))

    for path, text in (
        (entry, entry_text),
        (part, _job_text("part", "echo x")),
        (env, "WHO=old\n"),
    ):
        path.write_text(text + "# edited\n")
        assert not config.parsed_sources_unchanged(sources), path.name
        path.write_text(text)
        assert config.parsed_sources_unchanged(sources), path.name
    env.unlink()
    assert not config.parsed_sources_unchanged(sources)


@pytest.mark.parametrize("edited", ["entry.yaml", "part.yaml", "vars.env"])
def test_parsed_sources_unchanged_is_false_after_an_edit_during_the_load(
    tmp_path, monkeypatch, edited
):
    _small_dir_file_cache(monkeypatch)
    env = tmp_path / "vars.env"
    env.write_text("WHO=old\n")
    (tmp_path / "part.yaml").write_text(_job_text("part", "echo x"))
    entry = tmp_path / "entry.yaml"
    entry.write_text(
        _job_text(
            "entry",
            "echo x",
            "include:\n  - part.yaml\ndefaults:\n  env_file: {}\n".format(env),
        )
    )
    real = config.parse_environment_file

    def read_then_edit(path):
        # the entry's jobs are built last, after every other read
        environ = real(path)
        with open(str(tmp_path / edited), "a") as handle:
            handle.write("# edited\n")
        return environ

    monkeypatch.setattr(config, "parse_environment_file", read_then_edit)
    _, sources = config.parse_config_with_sources(str(entry))
    assert not config.parsed_sources_unchanged(sources)

    monkeypatch.setattr(config, "parse_environment_file", real)
    _, sources = config.parse_config_with_sources(str(entry))
    assert config.parsed_sources_unchanged(sources)


def test_parsed_sources_unchanged_compares_the_directory_listing(
    tmp_path, monkeypatch
):
    # A file that joins the directory is no source of the load, so the
    # entries that the load listed are compared as well.
    _small_dir_file_cache(monkeypatch)
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(_job_text("a", "echo x"))
    _, sources = config.parse_config_with_sources(str(confdir))
    assert config.parsed_listing_unchanged(sources)
    assert config.parsed_sources_unchanged(sources)
    # only the set the load returned is vouched for
    assert not config.parsed_listing_unchanged(frozenset(set(sources)))

    # entries that the loader skips
    (confdir / "README").write_text("notes\n")
    (confdir / "_off.yaml").write_text(_job_text("off", "echo x"))
    assert config.parsed_listing_unchanged(sources)
    assert config.parsed_sources_unchanged(sources)

    for name in ("b.yaml", "B.YML", "extra.crontab"):
        (confdir / name).write_text("")
        assert not config.parsed_listing_unchanged(sources), name
        assert not config.parsed_sources_unchanged(sources), name
        (confdir / name).unlink()
        assert config.parsed_sources_unchanged(sources), name

    (confdir / "a.yaml").rename(confdir / "c.yaml")
    assert not config.parsed_listing_unchanged(sources)


def test_parsed_listing_unchanged_is_true_for_a_file_source(
    tmp_path, monkeypatch
):
    _small_dir_file_cache(monkeypatch)
    entry = tmp_path / "entry.yaml"
    entry.write_text(_job_text("entry", "echo x"))
    _, sources = config.parse_config_with_sources(str(entry))
    (tmp_path / "other.yaml").write_text(_job_text("other", "echo x"))
    assert config.parsed_listing_unchanged(sources)
    assert config.parsed_sources_unchanged(sources)


def test_parsed_sources_unchanged_is_false_after_a_file_joins_during_the_load(
    tmp_path, monkeypatch
):
    # The file joins after the directory is listed, so the load leaves it
    # out.
    _small_dir_file_cache(monkeypatch)
    confdir = tmp_path / "conf"
    confdir.mkdir()
    (confdir / "a.yaml").write_text(_job_text("a", "echo x"))
    real = _edit_when_reading(
        monkeypatch,
        "a.yaml",
        lambda: (confdir / "b.yaml").write_text(_job_text("b", "echo x")),
    )
    loaded, sources = config.parse_config_with_sources(str(confdir))
    assert [job.name for job in loaded.jobs] == ["a"]
    assert not config.parsed_sources_unchanged(sources)

    monkeypatch.setattr(config, "parse_config_file", real)
    loaded, sources = config.parse_config_with_sources(str(confdir))
    assert [job.name for job in loaded.jobs] == ["a", "b"]
    assert config.parsed_sources_unchanged(sources)


def test_parsed_listing_unchanged_is_false_when_the_directory_is_gone(
    tmp_path, monkeypatch
):
    _small_dir_file_cache(monkeypatch)
    confdir = tmp_path / "conf"
    confdir.mkdir()
    _, sources = config.parse_config_with_sources(str(confdir))
    assert config.parsed_listing_unchanged(sources)
    confdir.rmdir()
    assert not config.parsed_listing_unchanged(sources)


def test_config_file_bytes_are_decoded_with_universal_newlines(tmp_path):
    # CRLF and a lone CR each end a line, as in a file opened in text mode.
    (tmp_path / "a.yaml").write_bytes(
        b"jobs:\r\n  - name: j\r\n    command: |\r\n      echo a\r\n"
        b'      echo b\r\n    schedule: "0 3 * * *"\r\n'
    )
    (tmp_path / "b.crontab").write_bytes(
        b"*/5 * * * * echo one\r0 3 * * * echo two\r"
    )
    for _ in ("cold", "warm"):
        conf = config.parse_config(str(tmp_path))
        assert sorted(job.command for job in conf.jobs) == [
            "echo a\necho b\n",
            "echo one",
            "echo two",
        ]


def test_environ_file_that_is_not_utf8_is_a_config_error(tmp_path):
    env = tmp_path / "latin1.env"
    env.write_bytes(b"GREETING=h\xe9llo\n")
    with pytest.raises(ConfigError, match="Could not load env_file"):
        config.parse_environment_file(str(env))


@pytest.mark.parametrize("shape", ["file", "directory", "include"])
@pytest.mark.parametrize("encoding", ["utf-16", "latin-1"])
def test_config_file_that_is_not_utf8_is_a_config_error(
    tmp_path, monkeypatch, shape, encoding
):
    # UTF-16 is what a redirect in Windows PowerShell 5.1 writes.
    _small_dir_file_cache(monkeypatch)
    if shape == "file":
        bad = arg = tmp_path / "c.yaml"
    elif shape == "directory":
        arg = tmp_path / "conf"
        arg.mkdir()
        bad = arg / "jobs.yaml"
    else:
        bad = tmp_path / "part.yaml"
        arg = tmp_path / "entry.yaml"
        arg.write_text("include:\n  - part.yaml\n")
    text = _job_text("a", "echo x") + "# caf\xe9\n"
    bad.write_bytes(text.encode(encoding))
    with pytest.raises(ConfigError) as refused:
        config.parse_config_with_sources(str(arg))
    message = str(refused.value)
    assert "Could not load config file {!r}".format(str(bad)) in message
    assert "'utf-8' codec can't decode" in message


@pytest.mark.parametrize(
    "snippet, message",
    [
        pytest.param("    saveLimit: -1\n", "saveLimit", id="saveLimit"),
        pytest.param(
            "    maxLineLength: 0\n", "maxLineLength", id="maxLineLength"
        ),
        pytest.param("    killTimeout: -5\n", "killTimeout", id="killTimeout"),
        pytest.param(
            "    executionTimeout: -1\n",
            "executionTimeout",
            id="executionTimeout",
        ),
        pytest.param(
            "    onFailure:\n"
            "      retry:\n"
            "        maximumRetries: 3\n"
            "        initialDelay: 1\n"
            "        maximumDelay: 10\n"
            "        backoffMultiplier: 0\n",
            "backoffMultiplier",
            id="retry-backoffMultiplier",
        ),
    ],
)
def test_invalid_numeric_ranges(snippet, message):
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            "jobs:\n"
            "  - name: test\n"
            "    command: foo\n"
            '    schedule: "* * * * *"\n' + snippet,
            "",
        )
    assert message in str(exc.value)


@pytest.mark.parametrize(
    "snippet, message",
    [
        ("    killTimeout: .nan\n", "killTimeout"),
        ("    executionTimeout: .nan\n", "executionTimeout"),
        (
            "    monitorResources:\n      interval: .nan\n",
            "monitorResources.interval",
        ),
        (
            "    onFailure:\n      retry:\n        maximumRetries: 3\n"
            "        initialDelay: .nan\n        maximumDelay: 10\n"
            "        backoffMultiplier: 2\n",
            "initialDelay",
        ),
        (
            "    onFailure:\n      retry:\n        maximumRetries: 3\n"
            "        initialDelay: 1\n        maximumDelay: .nan\n"
            "        backoffMultiplier: 2\n",
            "maximumDelay",
        ),
        (
            "    onFailure:\n      retry:\n        maximumRetries: 3\n"
            "        initialDelay: 1\n        maximumDelay: 10\n"
            "        backoffMultiplier: .nan\n",
            "backoffMultiplier",
        ),
    ],
)
def test_nan_rejected_on_float_ranges(snippet, message):
    # strictyaml's Float() parses `.nan`, so these range checks are the only
    # gate between a NaN and the runtime timers/backoff math that would
    # otherwise consume it.  NaN fails every comparison, which is why the
    # checks use the negated `if not value >= bound` form; this pins that
    # form against a well-meaning `if value < bound` inversion.
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            "jobs:\n"
            "  - name: test\n"
            "    command: foo\n"
            '    schedule: "* * * * *"\n' + snippet,
            "",
        )
    assert message in str(exc.value)


# --- partial failsWhen and onFailure.retry blocks ---------------------------
#
# Every key of the two maps is optional.  A block takes each key it leaves
# out from the block it inherits: DEFAULT_CONFIG, then the `defaults:` blocks
# on the way to the job.

_FAILS_WHEN_DEFAULTS = DEFAULT_CONFIG["failsWhen"]
_RETRY_DEFAULTS = DEFAULT_CONFIG["onFailure"]["retry"]


def _block_job(snippet, defaults=""):
    conf = config.parse_config_string(
        defaults + "jobs:\n"
        "  - name: test\n"
        "    command: foo\n"
        '    schedule: "* * * * *"\n' + snippet,
        "",
    )
    (job,) = conf.jobs
    return job


@pytest.mark.parametrize(
    "key, text, value",
    [
        ("producesStdout", "true", True),
        ("producesStderr", "false", False),
        ("nonzeroReturn", "false", False),
        ("always", "true", True),
    ],
)
def test_fails_when_block_with_one_key_takes_the_other_defaults(
    key, text, value
):
    job = _block_job("    failsWhen:\n      {}: {}\n".format(key, text))
    assert job.failsWhen == dict(_FAILS_WHEN_DEFAULTS, **{key: value})
    # the block set the key away from its default, on the job alone
    assert _FAILS_WHEN_DEFAULTS[key] is not value


@pytest.mark.parametrize(
    "key, text, value",
    [
        ("maximumRetries", "3", 3),
        ("initialDelay", "5", 5.0),
        ("maximumDelay", "60", 60.0),
        ("backoffMultiplier", "1.5", 1.5),
    ],
)
def test_retry_block_with_one_key_takes_the_other_defaults(key, text, value):
    job = _block_job(
        "    onFailure:\n      retry:\n        {}: {}\n".format(key, text)
    )
    assert job.onFailure["retry"] == dict(_RETRY_DEFAULTS, **{key: value})
    # the block set the key away from its default, on the job alone
    assert _RETRY_DEFAULTS[key] != value
    assert job.onFailure["report"] == DEFAULT_CONFIG["onFailure"]["report"]


def test_partial_blocks_merge_key_by_key_from_defaults_to_job():
    conf = config.parse_config_string(
        """
defaults:
  failsWhen:
    producesStderr: false
  onFailure:
    retry:
      maximumRetries: 3
      maximumDelay: 60

jobs:
  - name: inherits
    command: foo
    schedule: "* * * * *"
  - name: overrides
    command: foo
    schedule: "* * * * *"
    failsWhen:
      nonzeroReturn: false
    onFailure:
      retry:
        maximumDelay: 30
        backoffMultiplier: 3
""",
        "",
    )
    jobs = {job.name: job for job in conf.jobs}
    inherited_fails_when = {
        "producesStdout": False,
        "producesStderr": False,
        "nonzeroReturn": True,
        "always": False,
    }
    inherited_retry = {
        "maximumRetries": 3,
        "initialDelay": 1,
        "maximumDelay": 60,
        "backoffMultiplier": 2,
    }
    assert jobs["inherits"].failsWhen == inherited_fails_when
    assert jobs["inherits"].onFailure["retry"] == inherited_retry
    assert conf.job_defaults["failsWhen"] == inherited_fails_when
    assert conf.job_defaults["onFailure"]["retry"] == inherited_retry
    assert jobs["overrides"].failsWhen == dict(
        inherited_fails_when, nonzeroReturn=False
    )
    assert jobs["overrides"].onFailure["retry"] == dict(
        inherited_retry, maximumDelay=30, backoffMultiplier=3
    )


def test_partial_blocks_merge_key_by_key_through_an_include(tmp_path):
    (tmp_path / "shared.yaml").write_text(
        "defaults:\n"
        "  failsWhen:\n"
        "    producesStderr: false\n"
        "  onFailure:\n"
        "    retry:\n"
        "      maximumRetries: 3\n"
        "jobs:\n"
        "  - name: included\n"
        "    command: echo x\n"
        '    schedule: "0 3 * * *"\n'
        "    failsWhen:\n"
        "      always: true\n"
        "    onFailure:\n"
        "      retry:\n"
        "        initialDelay: 5\n"
    )
    entry = tmp_path / "main.yaml"
    entry.write_text(
        "include:\n"
        "  - shared.yaml\n"
        "defaults:\n"
        "  failsWhen:\n"
        "    producesStdout: true\n"
        "  onFailure:\n"
        "    retry:\n"
        "      maximumDelay: 60\n"
        "jobs:\n"
        "  - name: inline\n"
        "    command: echo x\n"
        '    schedule: "0 3 * * *"\n'
        "    onFailure:\n"
        "      retry:\n"
        "        backoffMultiplier: 3\n"
    )
    jobs = {job.name: job for job in config.parse_config(str(entry)).jobs}
    # a job of the included file takes that file's defaults and no others
    assert jobs["included"].failsWhen == {
        "producesStdout": False,
        "producesStderr": False,
        "nonzeroReturn": True,
        "always": True,
    }
    assert jobs["included"].onFailure["retry"] == {
        "maximumRetries": 3,
        "initialDelay": 5,
        "maximumDelay": 300,
        "backoffMultiplier": 2,
    }
    # the inline job's retry block takes one key from each layer: the
    # included file, the built-in defaults, this file's `defaults:`, and
    # the job
    assert jobs["inline"].onFailure["retry"] == {
        "maximumRetries": 3,
        "initialDelay": 1,
        "maximumDelay": 60,
        "backoffMultiplier": 3,
    }
    assert jobs["inline"].failsWhen == {
        "producesStdout": True,
        "producesStderr": False,
        "nonzeroReturn": True,
        "always": False,
    }


_PARTIAL_DAG = """
defaults:
  failsWhen:
    producesStderr: false
  onFailure:
    retry:
      maximumRetries: 3

dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
      - id: b
        command: bar
        dependsOn:
          - a
        failsWhen:
          nonzeroReturn: false
"""

# _PARTIAL_DAG with every failsWhen and retry key written out
_SPELLED_OUT_DAG = """
defaults:
  failsWhen:
    producesStdout: false
    producesStderr: false
    nonzeroReturn: true
    always: false
  onFailure:
    retry:
      maximumRetries: 3
      initialDelay: 1
      maximumDelay: 300
      backoffMultiplier: 2

dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
      - id: b
        command: bar
        dependsOn:
          - a
        failsWhen:
          producesStdout: false
          producesStderr: false
          nonzeroReturn: false
          always: false
"""


def test_partial_fails_when_reaches_dag_task_templates():
    # failsWhen is a launch key: a task takes `defaults:` and may set its own
    (dag_config,) = config.parse_config_string(_PARTIAL_DAG, "").dags
    templates = dag_config.task_templates
    assert templates["a"].failsWhen == {
        "producesStdout": False,
        "producesStderr": False,
        "nonzeroReturn": True,
        "always": False,
    }
    assert templates["b"].failsWhen == {
        "producesStdout": False,
        "producesStderr": False,
        "nonzeroReturn": False,
        "always": False,
    }
    # a task has no retry key of its own, so its template holds the block
    # that `defaults:` left
    for template in templates.values():
        assert template.onFailure["retry"] == {
            "maximumRetries": 3,
            "initialDelay": 1,
            "maximumDelay": 300,
            "backoffMultiplier": 2,
        }
    # the schedule job stays on the built-in defaults
    assert dag_config.schedule_job.failsWhen == _FAILS_WHEN_DEFAULTS
    assert dag_config.schedule_job.onFailure["retry"] == _RETRY_DEFAULTS


def test_partial_fails_when_keeps_the_dag_recovery_revision():
    from cronstable import recovery

    (partial,) = config.parse_config_string(_PARTIAL_DAG, "").dags
    (spelled_out,) = config.parse_config_string(_SPELLED_OUT_DAG, "").dags
    assert recovery.configuration_revision(
        partial
    ) == recovery.configuration_revision(spelled_out)


@pytest.mark.parametrize(
    "line, message",
    [
        ("maximumRetries: -2", "onFailure.retry.maximumRetries must be >= -1"),
        ("initialDelay: -1", "onFailure.retry.initialDelay must be >= 0"),
        ("initialDelay: .nan", "onFailure.retry.initialDelay must be >= 0"),
        ("maximumDelay: 0", "onFailure.retry.maximumDelay must be > 0"),
        (
            "backoffMultiplier: 0",
            "onFailure.retry.backoffMultiplier must be > 0",
        ),
    ],
    ids=[
        "maximumRetries",
        "initialDelay",
        "initialDelay-nan",
        "maximumDelay",
        "backoffMultiplier",
    ],
)
def test_partial_retry_block_is_range_checked(line, message):
    with pytest.raises(ConfigError) as exc:
        _block_job("    onFailure:\n      retry:\n        " + line + "\n")
    assert str(exc.value) == "Job test: " + message


def test_partial_retry_block_is_range_checked_after_the_merge():
    # the value out of range comes from `defaults:`, and the job's own block
    # leaves that key out
    defaults = "defaults:\n  onFailure:\n    retry:\n      maximumDelay: 0\n"
    with pytest.raises(ConfigError) as exc:
        _block_job(
            "    onFailure:\n      retry:\n        maximumRetries: 3\n",
            defaults=defaults,
        )
    assert str(exc.value) == (
        "Job test: onFailure.retry.maximumDelay must be > 0"
    )
    # a job that sets the key itself replaces the inherited value
    job = _block_job(
        "    onFailure:\n      retry:\n        maximumDelay: 30\n",
        defaults=defaults,
    )
    assert job.onFailure["retry"] == dict(_RETRY_DEFAULTS, maximumDelay=30)


def test_sentry_fingerprint_override_replaces():
    # a job that supplies its own sentry fingerprint must replace the default
    # entirely, not have the three default entries prepended to it.
    conf = config.parse_config_string(
        """
jobs:
  - name: test
    command: foo
    schedule: "* * * * *"
    onFailure:
      report:
        sentry:
          fingerprint:
            - my-group
            - "{{ name }}"
""",
        "",
    )
    job = conf.jobs[0]
    assert job.onFailure["report"]["sentry"]["fingerprint"] == [
        "my-group",
        "{{ name }}",
    ]


def test_parse_config_dir_sorted_order(tmp_path):
    # job order across files must be deterministic (sorted by filename), not
    # dependent on the arbitrary order os.scandir returns.
    (tmp_path / "20-b.yaml").write_text(
        "jobs:\n  - name: b\n    command: foo\n    schedule: '* * * * *'\n"
    )
    (tmp_path / "10-a.yaml").write_text(
        "jobs:\n  - name: a\n    command: foo\n    schedule: '* * * * *'\n"
    )
    (tmp_path / "30-c.yaml").write_text(
        "jobs:\n  - name: c\n    command: foo\n    schedule: '* * * * *'\n"
    )
    conf = config.parse_config(str(tmp_path))
    assert [j.name for j in conf.jobs] == ["a", "b", "c"]


def test_include_cycle_detected(tmp_path):
    # a file that includes itself must raise a clear ConfigError instead of
    # recursing until RecursionError.
    cfg = tmp_path / "a.yaml"
    cfg.write_text("include:\n  - a.yaml\n")
    with pytest.raises(ConfigError) as exc:
        config.parse_config(str(cfg))
    assert "cycle" in str(exc.value)


def _who_defaults(who):
    return (
        "defaults:\n  environment:\n    - key: WHO\n"
        "      value: {}\n".format(who)
    )


def _write_diamond(tmp_path):
    """main.yaml includes two team files, and each includes common.yaml."""
    (tmp_path / "common.yaml").write_text(_who_defaults("common"))
    for team in ("a", "b"):
        (tmp_path / "team_{}.yaml".format(team)).write_text(
            _job_text(team, "echo x", "include:\n  - common.yaml\n")
        )
    entry = tmp_path / "main.yaml"
    entry.write_text("include:\n  - team_a.yaml\n  - team_b.yaml\n")
    return entry


def test_file_included_through_two_branches_is_no_cycle(
    tmp_path, monkeypatch
):
    # Each team file takes the defaults of common.yaml.  The first load
    # parses common.yaml for team_a.yaml and serves team_b.yaml the cached
    # parse.
    cache = _small_dir_file_cache(monkeypatch, floor=2)
    entry = _write_diamond(tmp_path)
    parsed = _record_file_parses(monkeypatch)
    expected = {"a": "common", "b": "common"}
    assert _who(config.parse_config(str(entry))) == expected
    assert parsed == [
        "main.yaml",
        "team_a.yaml",
        "common.yaml",
        "team_b.yaml",
    ]

    del parsed[:]
    assert _who(config.parse_config(str(entry))) == expected
    assert parsed == ["main.yaml"]

    # an edit to common.yaml reaches both team files
    (tmp_path / "common.yaml").write_text(_who_defaults("edited"))
    assert _who(config.parse_config(str(entry))) == {
        "a": "edited",
        "b": "edited",
    }

    # team_b.yaml keeps common.yaml cached when team_a.yaml drops it
    (tmp_path / "team_a.yaml").write_text(
        _job_text("a", "echo x", _who_defaults("own"))
    )
    assert _who(config.parse_config(str(entry))) == {
        "a": "own",
        "b": "edited",
    }
    assert len(cache) == 3


@pytest.mark.parametrize("cached", [True, False], ids=["cached", "cold"])
def test_include_cycle_below_a_shared_file_is_detected(
    tmp_path, monkeypatch, cached
):
    # common.yaml includes a file that is being parsed.  The cached parses
    # date from a load that had no cycle.
    cache = _small_dir_file_cache(monkeypatch)
    entry = _write_diamond(tmp_path)
    config.parse_config(str(entry))
    (tmp_path / "common.yaml").write_text("include:\n  - team_a.yaml\n")
    if not cached:
        cache.clear()
    with pytest.raises(ConfigError) as exc:
        config.parse_config(str(entry))
    assert str(exc.value) == "include cycle detected at {}".format(
        tmp_path / "team_a.yaml"
    )


# --- defaults merged across includes ----------------------------------------

_RUNTIME_DEFAULTS = (
    "  shell: /bin/bash\n"
    "  timezone: Europe/Berlin\n"
    "  concurrencyPolicy: Forbid\n"
)
_REPORTING_DEFAULTS = (
    "  onFailure:\n"
    "    retry:\n"
    "      maximumRetries: 3\n"
    "      initialDelay: 1\n"
    "      maximumDelay: 30\n"
    "      backoffMultiplier: 2\n"
    "    report:\n"
    "      sentry:\n"
    "        dsn:\n"
    "          value: https://k@e/1\n"
    "      mail:\n"
    "        from: a@b.com\n"
    "        to: ops@example.com\n"
)
_INCLUDED_SETTINGS = {
    "shell": "/bin/bash",
    "timezone": "Europe/Berlin",
    "concurrencyPolicy": "Forbid",
    "maximumRetries": 3,
    "dsn": "https://k@e/1",
    "mailTo": "ops@example.com",
}


def _inline_settings(tmp_path, includes, extra=""):
    """The settings the inline job of main.yaml inherits."""
    entry = tmp_path / "main.yaml"
    entry.write_text(
        _job_text(
            "inline",
            "echo x",
            "include:\n"
            + "".join("  - {}\n".format(name) for name in includes)
            + extra,
        )
    )
    conf = config.parse_config(str(entry))
    job = next(job for job in conf.jobs if job.name == "inline")
    report = job.onFailure["report"]
    return {
        "shell": job.shell,
        "timezone": str(job.timezone),
        "concurrencyPolicy": job.concurrencyPolicy,
        "maximumRetries": job.onFailure["retry"]["maximumRetries"],
        "dsn": report["sentry"]["dsn"]["value"],
        "mailTo": report["mail"]["to"],
    }


def _write_defaults_fragment(tmp_path):
    (tmp_path / "_defaults.yaml").write_text(
        "defaults:\n" + _RUNTIME_DEFAULTS + _REPORTING_DEFAULTS
    )


@pytest.mark.parametrize(
    "name, text",
    [
        ("jobs.yaml", _job_text("other", "echo y")),
        ("legacy.crontab", "0 0 * * * included\n"),
    ],
    ids=["yaml", "crontab"],
)
def test_include_without_defaults_keeps_earlier_included_defaults(
    tmp_path, name, text
):
    _write_defaults_fragment(tmp_path)
    (tmp_path / name).write_text(text)
    settings = _inline_settings(tmp_path, ["_defaults.yaml", name])
    assert settings == _INCLUDED_SETTINGS


@pytest.mark.parametrize(
    "includes",
    [
        ["_runtime.yaml", "_reporting.yaml"],
        ["_reporting.yaml", "_runtime.yaml"],
    ],
    ids=["runtime-first", "reporting-first"],
)
def test_defaults_only_includes_merge_in_either_order(tmp_path, includes):
    (tmp_path / "_runtime.yaml").write_text("defaults:\n" + _RUNTIME_DEFAULTS)
    (tmp_path / "_reporting.yaml").write_text(
        "defaults:\n" + _REPORTING_DEFAULTS
    )
    assert _inline_settings(tmp_path, includes) == _INCLUDED_SETTINGS


def _write_overlapping_defaults(directory, first, second):
    # Both set onFailure, environment, and verify; second has a bare verify:
    (directory / first).write_text(
        "defaults:\n"
        "  environment:\n"
        "    - key: FOO\n"
        "      value: a\n"
        "    - key: KEEP\n"
        "      value: a\n"
        "  verify:\n"
        "    command: check\n" + _REPORTING_DEFAULTS
    )
    (directory / second).write_text(
        "defaults:\n"
        "  environment:\n"
        "    - key: FOO\n"
        "      value: b\n"
        "    - key: BAR\n"
        "      value: b\n"
        "  verify:\n"
        "  onFailure:\n"
        "    report:\n"
        "      mail:\n"
        "        from: a@b.com\n"
        "        to: oncall@example.com\n"
    )


def _assert_overlapping_defaults_merged(on_failure, environment, verify):
    assert on_failure["retry"]["maximumRetries"] == 3
    assert on_failure["report"]["sentry"]["dsn"]["value"] == "https://k@e/1"
    assert on_failure["report"]["mail"]["to"] == "oncall@example.com"
    assert {e["key"]: e["value"] for e in environment} == {
        "FOO": "b",
        "KEEP": "a",
        "BAR": "b",
    }
    assert verify["command"] == "check"


def test_sibling_include_defaults_merge_deeply(tmp_path):
    _write_overlapping_defaults(tmp_path, "_a.yaml", "_b.yaml")
    entry = tmp_path / "main.yaml"
    entry.write_text(
        _job_text("inline", "echo x", "include:\n  - _a.yaml\n  - _b.yaml\n")
    )
    (job,) = config.parse_config(str(entry)).jobs
    _assert_overlapping_defaults_merged(
        job.onFailure, job.environment, job.verify
    )


def test_config_dir_defaults_merge_deeply(tmp_path):
    _write_overlapping_defaults(tmp_path, "10-a.yaml", "20-b.yaml")
    defaults = config.parse_config(str(tmp_path)).job_defaults
    _assert_overlapping_defaults_merged(
        defaults["onFailure"], defaults["environment"], defaults["verify"]
    )


def test_own_defaults_override_included_defaults(tmp_path):
    _write_defaults_fragment(tmp_path)
    (tmp_path / "jobs.yaml").write_text(_job_text("other", "echo y"))
    settings = _inline_settings(
        tmp_path,
        ["_defaults.yaml", "jobs.yaml"],
        "defaults:\n"
        "  timezone: Asia/Tokyo\n"
        "  onFailure:\n"
        "    report:\n"
        "      mail:\n"
        "        from: a@b.com\n"
        "        to: oncall@example.com\n",
    )
    assert settings == dict(
        _INCLUDED_SETTINGS, timezone="Asia/Tokyo", mailTo="oncall@example.com"
    )


@pytest.mark.parametrize(
    "own, overrides",
    [("", {}), ("defaults:\n  shell: /bin/zsh\n", {"shell": "/bin/zsh"})],
    ids=["no-own-defaults", "own-defaults"],
)
def test_nested_include_defaults_reach_the_top_file(tmp_path, own, overrides):
    # main.yaml includes a.yaml, which includes b.yaml and a crontab
    (tmp_path / "b.yaml").write_text(
        "defaults:\n" + _RUNTIME_DEFAULTS + _REPORTING_DEFAULTS
    )
    (tmp_path / "legacy.crontab").write_text("0 0 * * * included\n")
    (tmp_path / "a.yaml").write_text(
        "include:\n  - b.yaml\n  - legacy.crontab\n" + own
    )
    settings = _inline_settings(
        tmp_path, ["a.yaml"], "defaults:\n  concurrencyPolicy: Replace\n"
    )
    assert settings == dict(
        _INCLUDED_SETTINGS, concurrencyPolicy="Replace", **overrides
    )


def test_warm_include_tree_keeps_the_included_defaults(tmp_path, monkeypatch):
    _small_dir_file_cache(monkeypatch)
    (tmp_path / "_runtime.yaml").write_text("defaults:\n" + _RUNTIME_DEFAULTS)
    (tmp_path / "a.yaml").write_text(
        "include:\n  - _runtime.yaml\ndefaults:\n" + _REPORTING_DEFAULTS
    )
    (tmp_path / "jobs.yaml").write_text(_job_text("other", "echo y"))
    includes = ["a.yaml", "jobs.yaml"]
    assert _inline_settings(tmp_path, includes) == _INCLUDED_SETTINGS

    parsed = _record_file_parses(monkeypatch)
    assert _inline_settings(tmp_path, includes) == _INCLUDED_SETTINGS
    assert parsed == ["main.yaml"]


def test_config_dir_defaults_keep_earlier_files_defaults(tmp_path):
    (tmp_path / "10-defaults.yaml").write_text(
        "defaults:\n" + _RUNTIME_DEFAULTS
    )
    (tmp_path / "20-jobs.yaml").write_text(_job_text("other", "echo y"))
    job_defaults = config.parse_config(str(tmp_path)).job_defaults
    assert job_defaults["shell"] == "/bin/bash"
    assert job_defaults["concurrencyPolicy"] == "Forbid"


def test_environ_file_utf8(tmp_path):
    # env files are decoded as UTF-8 regardless of the system locale.
    env = tmp_path / "vars.env"
    env.write_text("GREETING=héllo\n", encoding="utf-8")
    conf = config.parse_config_string(
        f"""
jobs:
  - name: test
    command: foo
    schedule: "* * * * *"
    env_file: {env}
""",
        "",
    )
    environment = {e["key"]: e["value"] for e in conf.jobs[0].environment}
    assert environment["GREETING"] == "héllo"


def test_env_file_is_read_once_per_document_dag_tasks_included(
    tmp_path, monkeypatch
):
    # A DAG task builds its launch template through JobConfig, as a job
    # does, so the jobs and tasks of one document share one read of an
    # env_file they name or inherit from `defaults:`.
    env = tmp_path / "vars.env"
    env.write_text("SHARED=file\nLEVEL=file\n", encoding="utf-8")
    reads = []
    real = config.parse_environment_file

    def counting(path):
        reads.append(path)
        return real(path)

    monkeypatch.setattr(config, "parse_environment_file", counting)
    conf = config.parse_config_string(
        f"""
defaults:
  env_file: {env}
jobs:
  - name: job-a
    command: foo
    schedule: "* * * * *"
dags:
  - name: etl
    tasks:
      - id: extract
        command: foo
        environment:
          - key: LEVEL
            value: task
      - id: transform
        command: foo
        env_file: {env}
        dependsOn:
          - extract
      - id: load
        command: foo
        dependsOn:
          - transform
""",
        "",
    )
    assert len(reads) == 1, reads

    def environment(job):
        return {e["key"]: e["value"] for e in job.environment}

    templates = conf.dags[0].task_templates
    assert environment(conf.jobs[0]) == {"SHARED": "file", "LEVEL": "file"}
    # one task's own variable overrides the file for that task alone
    assert environment(templates["extract"]) == {
        "SHARED": "file",
        "LEVEL": "task",
    }
    assert environment(templates["transform"]) == {
        "SHARED": "file",
        "LEVEL": "file",
    }
    assert environment(templates["load"]) == {
        "SHARED": "file",
        "LEVEL": "file",
    }


# ---------------------------------------------------------------------------
# POSIX user/group resolution (_resolve_user_group) -- POSIX only.
#
# Resolving a configured user/group to a uid/gid runs on every deploy that uses
# the feature, yet was entirely untested. A regression here runs a job as the
# wrong account or fails to fail-closed when not root. The passwd/group lookups
# and os.geteuid are mocked, so the tests need no real users or root.
# ---------------------------------------------------------------------------


def _passwd(name, uid, gid):
    return SimpleNamespace(pw_name=name, pw_uid=uid, pw_gid=gid)


def _mock_userdb(monkeypatch, *, pwnam=None, pwuid=None, grnam=None, euid=0):
    # Imported here (not at module top) so the module still imports on Windows,
    # where grp/pwd do not exist; only the POSIX-gated tests below call this.
    import grp
    import pwd

    if pwnam is not None:
        monkeypatch.setattr(pwd, "getpwnam", pwnam)
    if pwuid is not None:
        monkeypatch.setattr(pwd, "getpwuid", pwuid)
    if grnam is not None:
        monkeypatch.setattr(grp, "getgrnam", grnam)
    monkeypatch.setattr(os, "geteuid", lambda: euid)


def _parse_user_group(line):
    return config.parse_config_string(
        "jobs:\n"
        "  - name: t\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n'
        "    " + line + "\n",
        "",
    )


@pytest.mark.skipif(IS_WINDOWS, reason="user/group resolution is POSIX-only")
def test_user_string_resolves_uid_gid_and_name(monkeypatch):
    _mock_userdb(monkeypatch, pwnam=lambda n: _passwd("svc", 1000, 2000))
    job = _parse_user_group("user: svc").jobs[0]
    assert (job.uid, job.gid, job.username) == (1000, 2000, "svc")
    # the *configured* value is retained (for the fingerprint), not resolved
    assert job.user == "svc" and job.group is None


@pytest.mark.skipif(IS_WINDOWS, reason="user/group resolution is POSIX-only")
def test_numeric_user_resolves_uid_and_derives_gid_name(monkeypatch):
    # a numeric `user: 1000` is taken directly as the uid; the primary gid and
    # login name are derived from the passwd db so a numeric user does not
    # silently keep cronstable's (root) gid. (The schema is Int() | Str(), so a
    # bare number parses as an int and reaches this branch.)
    def getpwnam(name):
        raise AssertionError("a numeric user must not be looked up by name")

    _mock_userdb(
        monkeypatch,
        pwnam=getpwnam,
        pwuid=lambda u: _passwd("svc", 1000, 2000),
    )
    job = _parse_user_group("user: 1000").jobs[0]
    assert (job.uid, job.gid, job.username) == (1000, 2000, "svc")
    assert job.user == 1000  # configured value retained, as an int


@pytest.mark.skipif(IS_WINDOWS, reason="user/group resolution is POSIX-only")
def test_numeric_user_unknown_to_passwd_keeps_uid_only(monkeypatch):
    # a numeric uid absent from the passwd db is still honored (uid set); no
    # gid/name can be derived, so they stay None.
    def getpwuid(uid):
        raise KeyError(uid)

    _mock_userdb(monkeypatch, pwuid=getpwuid)
    job = _parse_user_group("user: 1000").jobs[0]
    assert job.uid == 1000
    assert job.gid is None
    assert job.username is None


@pytest.mark.skipif(IS_WINDOWS, reason="user/group resolution is POSIX-only")
def test_quoted_numeric_user_is_still_a_uid(monkeypatch):
    # LIMITATION: Int() validates on the scalar's text, so even a quoted
    # `user: "1000"` parses as the integer 1000 (a uid), not the login name
    # "1000". An all-digits username therefore cannot be expressed; use the
    # numeric uid, or a non-numeric name. Documented so the limitation is a
    # conscious contract, not an accident.
    _mock_userdb(monkeypatch, pwuid=lambda u: _passwd("svc", 1000, 2000))
    job = _parse_user_group('user: "1000"').jobs[0]
    assert job.uid == 1000
    assert job.user == 1000


@pytest.mark.skipif(IS_WINDOWS, reason="user/group resolution is POSIX-only")
@pytest.mark.parametrize(
    "db_kwarg, line, match",
    [
        pytest.param("pwnam", "user: ghost", "User not found", id="user"),
        pytest.param(
            "grnam", "group: nogroup", "Group not found", id="group"
        ),
    ],
)
def test_user_or_group_not_found_raises(monkeypatch, db_kwarg, line, match):
    def not_found(name):
        raise KeyError(name)

    _mock_userdb(monkeypatch, **{db_kwarg: not_found})
    with pytest.raises(ConfigError, match=match):
        _parse_user_group(line)


@pytest.mark.skipif(IS_WINDOWS, reason="user/group resolution is POSIX-only")
def test_group_string_resolves_gid(monkeypatch):
    _mock_userdb(monkeypatch, grnam=lambda n: SimpleNamespace(gr_gid=3000))
    job = _parse_user_group("group: staff").jobs[0]
    assert job.gid == 3000
    assert job.uid is None
    assert job.group == "staff"


@pytest.mark.skipif(IS_WINDOWS, reason="user/group resolution is POSIX-only")
def test_numeric_group_sets_gid_directly(monkeypatch):
    # a numeric `group: 3000` is used directly as the gid, with no name lookup.
    def getgrnam(name):
        raise AssertionError("a numeric group must not be looked up by name")

    _mock_userdb(monkeypatch, grnam=getgrnam)
    job = _parse_user_group("group: 3000").jobs[0]
    assert job.gid == 3000
    assert job.group == 3000


@pytest.mark.skipif(IS_WINDOWS, reason="user/group resolution is POSIX-only")
def test_user_group_requires_superuser(monkeypatch):
    # changing user/group while not root must fail closed at config time, not
    # silently run the job as the wrong (current) account.
    _mock_userdb(
        monkeypatch, pwnam=lambda n: _passwd("svc", 1000, 2000), euid=1000
    )
    with pytest.raises(ConfigError, match="not running as superuser"):
        _parse_user_group("user: svc")


# ---------------------------------------------------------------------------
# web.metrics (the native Prometheus endpoint; see cronstable/prometheus.py)
# ---------------------------------------------------------------------------

_WEB_METRICS_BASE = """
web:
  listen:
    - http://127.0.0.1:8080
"""


def test_web_metrics_absent_by_default():
    conf = config.parse_config_string(_WEB_METRICS_BASE, "")
    # the key is simply absent; enabled-by-default is applied at the use
    # site (cronstable.prometheus.resolve_metrics_config)
    assert "metrics" not in conf.web_config


def test_web_metrics_bool_shorthand():
    conf = config.parse_config_string(
        _WEB_METRICS_BASE + "  metrics: false\n", ""
    )
    assert conf.web_config["metrics"] is False


def test_web_metrics_map_form():
    conf = config.parse_config_string(
        _WEB_METRICS_BASE
        + "  metrics:\n"
        + "    public: true\n"
        + "    durationBuckets:\n"
        + "      - 0.5\n"
        + "      - 30\n",
        "",
    )
    metrics = conf.web_config["metrics"]
    assert metrics["public"] is True
    assert metrics["durationBuckets"] == [0.5, 30.0]


@pytest.mark.parametrize(
    "buckets_yaml",
    [
        pytest.param("      - 10\n      - 5\n", id="decreasing"),
        pytest.param("      - -1\n      - 5\n", id="negative"),
    ],
)
def test_web_metrics_buckets_must_increase(buckets_yaml):
    with pytest.raises(ConfigError, match="strictly increasing"):
        config.parse_config_string(
            _WEB_METRICS_BASE
            + "  metrics:\n"
            + "    durationBuckets:\n"
            + buckets_yaml,
            "",
        )


# strictyaml cannot express an empty block sequence, so these cases are
# validated directly against the builder-level check
@pytest.mark.parametrize(
    "buckets, match",
    [
        pytest.param([], "must not be empty", id="empty"),
        pytest.param([1.0, float("inf")], "finite", id="non-finite"),
    ],
)
def test_web_metrics_buckets_builder_level_checks(buckets, match):
    with pytest.raises(ConfigError, match=match):
        config._validate_web_config(
            config.WebConfig({"metrics": {"durationBuckets": buckets}})
        )


# --- second-level scheduling -------------------------------------------------


def _one_job(schedule_yaml: str):
    conf = config.parse_config_string(
        "jobs:\n  - name: t\n    command: echo hi\n" + schedule_yaml, ""
    )
    return conf.jobs[0]


def test_schedule_object_second_builds_seven_field_crontab():
    # An explicit second: opts into second-level scheduling; the object form
    # renders to a full 7-field crontab line (year defaults to "*").
    job = _one_job('    schedule:\n      second: "*/15"\n      minute: "*"\n')
    assert job.has_seconds is True
    from cronstable.cronexpr import CronTab

    assert isinstance(job.schedule, CronTab)
    # fires at seconds 0,15,30,45 of the minute (7-field dialect)
    assert config.schedule_object_to_crontab(job.schedule_unparsed) == (
        "*/15 * * * * * *"
    )


def test_schedule_string_seven_field_has_seconds():
    job = _one_job('    schedule: "*/10 * * * * * *"\n')
    assert job.has_seconds is True


@pytest.mark.parametrize(
    "schedule, expect_seconds",
    [
        ('    schedule: "*/5 * * * *"\n', False),  # 5-field minute
        ('    schedule: "0 12 * * * 2030"\n', False),  # 6-field year, not sec
        ('    schedule: "0 0 12 * * * *"\n', True),  # 7-field, explicit second
        ('    schedule: "@reboot"\n', False),
        ('    schedule: "@daily"\n', False),
        ('    schedule: "@midnight"\n', False),
    ],
)
def test_has_seconds_string_forms(schedule, expect_seconds):
    assert _one_job(schedule).has_seconds is expect_seconds


def test_schedule_object_year_now_honored_six_field():
    # Regression: the object-form year: used to be silently dropped. It now
    # maps to the trailing year column (6-field line), no seconds.
    job = _one_job(
        '    schedule:\n      minute: "*/5"\n'
        '      dayOfMonth: "19"\n      month: "7"\n      year: "2017"\n'
    )
    assert job.has_seconds is False
    assert config.schedule_object_to_crontab(job.schedule_unparsed) == (
        "*/5 * 19 7 * 2017"
    )


def test_schedule_object_minute_only_unchanged():
    # No second/year -> the exact 5-field line it always produced (so existing
    # job-set fingerprints are unperturbed).
    job = _one_job('    schedule:\n      minute: "*/5"\n')
    assert job.has_seconds is False
    assert config.schedule_object_to_crontab(job.schedule_unparsed) == (
        "*/5 * * * *"
    )


@pytest.mark.parametrize(
    "schedule",
    [
        pytest.param(
            '    schedule: "99 * * * * * *"\n', id="second-out-of-range"
        ),
        # a malformed field is a ConfigError (was an anonymous ValueError
        # before)
        pytest.param(
            '    schedule: "* * * notamonth *"\n', id="malformed-field"
        ),
    ],
)
def test_bad_schedule_string_reports_config_error(schedule):
    with pytest.raises(ConfigError, match="invalid schedule"):
        _one_job(schedule)


def test_midnight_nickname_loads_as_the_daily_schedule():
    # @midnight is man 5 crontab's synonym of @daily, so a line copied from
    # a crontab into a YAML job loads.  The job keeps its own spelling and
    # runs on the schedule @daily spells.
    from cronstable.cronexpr import CronTab

    job = _one_job('    schedule: "@midnight"\n')
    daily = _one_job('    schedule: "@daily"\n')
    assert job.schedule_unparsed == "@midnight"
    assert job.schedule_display == "@midnight"
    assert isinstance(job.schedule, CronTab)
    assert job.schedule == daily.schedule
    assert str(job.schedule) == "@midnight"
    assert job.has_seconds is False
    assert job.schedule_findings == []
    assert job.schedule_resolved_or_none is None
    # letter case and stray spacing read like every other nickname's
    for spelling in ("@MIDNIGHT", "@Midnight", " @midnight "):
        other = _one_job('    schedule: "{}"\n'.format(spelling))
        assert other.schedule == daily.schedule, spelling
        assert other.schedule_unparsed == spelling


@pytest.mark.parametrize("nickname", ["@midnite", "@noon", "@midnight 5"])
def test_unknown_schedule_nickname_is_a_config_error(nickname):
    with pytest.raises(ConfigError, match="invalid schedule") as exc:
        _one_job('    schedule: "{}"\n'.format(nickname))
    assert nickname in str(exc.value)
    assert "@-nickname" in str(exc.value)


def _schedule_yaml(text: str) -> str:
    # JSON string escapes are YAML double-quoted escapes, so the tab and
    # the newline in a spelling reach the loader as written
    return "    schedule: {}\n".format(json.dumps(text))


@pytest.mark.parametrize("spelling", REBOOT_SPELLINGS)
def test_reboot_nickname_loads_in_any_letter_case_and_spacing(spelling):
    # the reboot nickname reads like the engine's own nicknames: in any
    # letter case, with the whitespace around it ignored
    job = _one_job(_schedule_yaml(spelling))
    # the scheduler tells a reboot job by this exact string, so the parsed
    # schedule is the lowercase nickname whatever the config wrote
    assert type(job.schedule) is str
    assert job.schedule == "@reboot"
    # the job keeps its own spelling, as a job written @DAILY does
    assert job.schedule_unparsed == spelling
    assert job.schedule_display == spelling
    assert job.has_seconds is False
    assert job.schedule_findings == []
    assert job.schedule_findings_json == []
    assert job.schedule_resolved_or_none is None


def test_reboot_nickname_in_a_block_scalar_loads():
    # a block scalar hands the loader the nickname with a trailing newline
    job = _one_job("    schedule: |\n      @Reboot\n")
    assert job.schedule_unparsed == "@Reboot\n"
    assert job.schedule == "@reboot"


@pytest.mark.parametrize("text", REBOOT_NEAR_MISSES)
def test_text_that_resembles_the_reboot_nickname_is_a_config_error(text):
    with pytest.raises(ConfigError, match="invalid schedule") as exc:
        _one_job(_schedule_yaml(text))
    assert repr(text) in str(exc.value)


@pytest.mark.parametrize("blank", ['""', '" "'])
def test_blank_second_is_rejected_not_column_shifted(blank):
    # A blank/whitespace `second:` value used to render a vanishing column
    # (so has_seconds quietly read False); but the same collapse silently
    # shifted every LATER field one column left -- a 60x fire-rate change
    # with no error -- so the renderer now rejects any value that is not
    # exactly one whitespace-free token, naming the offending key.
    with pytest.raises(ConfigError, match="schedule.second"):
        _one_job(
            '    schedule:\n      second: {}\n      minute: "5"\n'.format(
                blank
            )
        )


# ---- monitorResources: bool-or-map forms ------------------------------------


def _monitor_job(snippet):
    conf = config.parse_config_string(
        "jobs:\n"
        "  - name: mon\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n' + snippet,
        "",
    )
    return conf.jobs[0]


def test_monitor_resources_defaults_off():
    job = _monitor_job("")
    assert job.monitorResources is False
    # the sampling knobs still normalize so consumers never branch on shape
    assert job.monitorResourcesInterval == config.SAMPLE_INTERVAL
    assert job.monitorResourcesHistory == config.MONITOR_HISTORY_DEFAULT


def test_the_resource_monitor_takes_its_sampling_defaults_from_config():
    # config defines the two defaults, so building a job does not import
    # cronstable.resources, and the monitor's own defaults are those values.
    import inspect

    from cronstable import resources

    params = inspect.signature(resources.ResourceMonitor).parameters
    assert params["interval"].default is config.SAMPLE_INTERVAL
    assert params["history"].default is config.MONITOR_HISTORY_DEFAULT


def test_validating_a_config_loads_no_asyncio(tmp_path):
    # --validate-config and --job-set-id parse and exit. asyncio is the
    # largest import the daemon makes and neither of them runs a loop.
    import subprocess
    import textwrap

    path = tmp_path / "one.yaml"
    path.write_text(
        "jobs:\n"
        "  - name: a\n"
        "    command: echo a\n"
        '    schedule: "0 * * * *"\n'
        "    monitorResources: true\n"
        # caps parse in config.py; the runtime modules that apply them stay
        # unloaded
        "    resourceLimits:\n"
        "      cpu: 0.5\n"
        "      memory: 256MiB\n"
        "      processes: 32\n"
    )
    code = textwrap.dedent(
        """
        import sys

        sys.argv = ["cronstable", "-c", sys.argv[1], sys.argv[2]]
        import cronstable.__main__ as main

        try:
            main.main_loop()
        except SystemExit as stop:
            print("EXIT", stop.code)
        print(sorted(
            m for m in sys.modules
            if m in (
                "asyncio",
                "aiohttp",
                "psutil",
                "cronstable.resources",
                "cronstable.limits",
                "cronstable._cgroups",
                "cronstable._jobobjects",
            )
        ))
        """
    )
    for flag in ("--validate-config", "--job-set-id"):
        done = subprocess.run(
            [sys.executable, "-c", code, str(path), flag],
            capture_output=True,
            text=True,
        )
        assert done.returncode == 0, done.stderr
        lines = done.stdout.strip().splitlines()
        assert lines[-2] == "EXIT 0", done.stdout + done.stderr
        assert lines[-1] == "[]", flag


def test_monitor_resources_bool_form():
    job = _monitor_job("    monitorResources: true\n")
    assert job.monitorResources is True
    assert job.monitorResourcesInterval == config.SAMPLE_INTERVAL
    assert job.monitorResourcesHistory == config.MONITOR_HISTORY_DEFAULT


def test_monitor_resources_map_form():
    job = _monitor_job(
        "    monitorResources:\n      interval: 0.25\n      history: 100\n"
    )
    # writing the map at all opts in (enabled defaults true)
    assert job.monitorResources is True
    assert job.monitorResourcesInterval == 0.25
    assert job.monitorResourcesHistory == 100


def test_monitor_resources_map_enabled_false():
    job = _monitor_job(
        "    monitorResources:\n      enabled: false\n      interval: 0.5\n"
    )
    assert job.monitorResources is False


def test_monitor_resources_history_zero_allowed():
    # 0 = summary numbers only, no chart series
    job = _monitor_job("    monitorResources:\n      history: 0\n")
    assert job.monitorResources is True
    assert job.monitorResourcesHistory == 0


def test_monitor_resources_defaults_block_merges_with_job_map():
    conf = config.parse_config_string(
        "defaults:\n"
        "  monitorResources:\n"
        "    interval: 0.5\n"
        "jobs:\n"
        "  - name: mon\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n'
        "    monitorResources:\n"
        "      history: 50\n",
        "",
    )
    job = conf.jobs[0]
    # both map forms merge key-wise (mergedicts), like every nested section
    assert job.monitorResources is True
    assert job.monitorResourcesInterval == 0.5
    assert job.monitorResourcesHistory == 50


@pytest.mark.parametrize(
    "snippet, match",
    [
        pytest.param(
            "    monitorResources:\n      interval: 0.01\n",
            "monitorResources.interval",
            id="interval-floor",
        ),
        pytest.param(
            "    monitorResources:\n      history: 5000\n",
            "monitorResources.history",
            id="history-ceiling",
        ),
    ],
)
def test_monitor_resources_out_of_range(snippet, match):
    with pytest.raises(ConfigError, match=match):
        _monitor_job(snippet)


# ---- workingDirectory: normalization and inheritance ------------------------
#
# Every fixture path below is built from tmp_path or the process CWD, never
# from a POSIX-looking literal like "/srv/app": the set of strings that count
# as absolute is not the same on both platforms (and, for ntpath, not even the
# same across the interpreters this project supports), so a literal would pin
# the tests to whichever box wrote them.


def _wd_job(snippet):
    """The single job of a config carrying ``snippet`` as an extra key."""
    return config.parse_config_string(
        "jobs:\n"
        "  - name: wd\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n' + snippet,
        "",
    ).jobs[0]


def test_working_directory_absolute_path_is_kept_as_written(tmp_path):
    # The ordinary case: an already-absolute directory reaches the job
    # unchanged, so what the operator reads in the config is what the spawn
    # gets.  Single-quoted in the YAML because a Windows path carries
    # backslashes and a drive colon.
    job = _wd_job("    workingDirectory: '{}'\n".format(tmp_path))
    assert job.workingDirectory == str(tmp_path)


def test_working_directory_defaults_to_none():
    # No key means "inherit the daemon's CWD", which is what every job got
    # before the key existed; RunningJob.start omits the cwd kwarg for it
    # rather than passing None.
    assert _wd_job("").workingDirectory is None


def test_working_directory_expands_tilde():
    # `~/jobs` must mean the home directory, not a literal "~" directory
    # under wherever the daemon happened to start (cronstable.state expands
    # its own `path:` for the same reason).
    job = _wd_job('    workingDirectory: "~/jobs"\n')
    assert job.workingDirectory == os.path.abspath(
        os.path.expanduser("~/jobs")
    )


def test_relative_working_directory_is_settled_at_load():
    # Relative values are accepted, not rejected.  An absolute-only gate
    # would have to ask os.path.isabs, whose answer for the same string
    # changed in 3.13, so the same config would load on one supported
    # interpreter and fail on the next.  Settling it here instead means the
    # directory is decided once, and the resolved form is what the spawn log
    # and any start failure show.
    job = _wd_job("    workingDirectory: data/in\n")
    assert job.workingDirectory == os.path.abspath("data/in")


@pytest.mark.parametrize(
    "snippet",
    [
        pytest.param("    workingDirectory:\n", id="valueless"),
        pytest.param('    workingDirectory: ""\n', id="quoted-empty"),
        pytest.param("    workingDirectory: ${WD_EMPTY}\n", id="empty-var"),
    ],
)
def test_blank_working_directory_means_inherit(snippet, monkeypatch):
    # A blank value must land on None, never on abspath(""), which would
    # silently freeze the daemon's load-time CWD into the job as if the
    # operator had named that directory on purpose.
    monkeypatch.setenv("WD_EMPTY", "")
    assert _wd_job(snippet).workingDirectory is None


def test_working_directory_inherits_from_defaults_and_is_overridable(
    tmp_path,
):
    # The key lives in _job_defaults_common, so `defaults:` covers it with no
    # new mechanism.  The third job is why the schema is EmptyNone() | Str():
    # under an inherited value, a bare `workingDirectory:` is the only
    # spelling that means "inherit the daemon's CWD instead".
    base = tmp_path / "base"
    own = tmp_path / "own"
    conf = config.parse_config_string(
        """
defaults:
  workingDirectory: '{base}'

jobs:
  - name: inherits
    command: echo hi
    schedule: "* * * * *"
  - name: overrides
    command: echo hi
    schedule: "* * * * *"
    workingDirectory: '{own}'
  - name: opts-out
    command: echo hi
    schedule: "* * * * *"
    workingDirectory:
""".format(base=base, own=own),
        "",
    )
    assert {job.name: job.workingDirectory for job in conf.jobs} == {
        "inherits": str(base),
        "overrides": str(own),
        "opts-out": None,
    }


def test_working_directory_reaches_dag_task_templates(tmp_path):
    # A task is a job invocation and where it runs from is a launch field, so
    # it has to be in _DAG_TASK_LAUNCH_KEYS.  Without that entry a `defaults:`
    # value still reaches the template (DagTaskConfig merges the whole
    # defaults base) while a per-task key is a schema error, which is a
    # confusing asymmetry rather than a clean failure.
    base = tmp_path / "base"
    own = tmp_path / "own"
    conf = config.parse_config_string(
        """
defaults:
  workingDirectory: '{base}'

dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
      - id: b
        command: bar
        dependsOn:
          - a
        workingDirectory: '{own}'
""".format(base=base, own=own),
        "",
    )
    templates = {
        task.id: task.job_template.workingDirectory
        for task in conf.dags[0].tasks
    }
    assert templates == {"a": str(base), "b": str(own)}


def test_working_directory_interpolates_env_vars(monkeypatch, tmp_path):
    # workingDirectory is an ordinary scalar, so ${VAR} expands at load
    # against the DAEMON environment; it is not on the skip list that leaves
    # `command` and `shell` for the runtime shell to expand.
    monkeypatch.setenv("WD_ROOT", str(tmp_path))
    job = _wd_job("    workingDirectory: ${WD_ROOT}/app\n")
    assert job.workingDirectory == os.path.join(str(tmp_path), "app")


def test_unset_working_directory_variable_is_a_config_error(monkeypatch):
    # And, being ordinary, it gets the standard unset-variable diagnostic
    # naming the config location rather than a directory literally called
    # "${WD_MISSING}".
    #
    # The two assertions below are the interpolation diagnostic and nothing
    # else.  Do not weaken them to "WD_MISSING" in message or to the file
    # name: interpolation runs after schema validation, so on a tree without
    # this key the same YAML raises the strictyaml "unexpected key not in
    # schema" error, which quotes the offending source line (WD_MISSING and
    # all) and names prod.yaml too.  Either of those would pass against a
    # workingDirectory that does not exist.
    monkeypatch.delenv("WD_MISSING", raising=False)
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            "jobs:\n"
            "  - name: wd\n"
            "    command: echo hi\n"
            '    schedule: "* * * * *"\n'
            "    workingDirectory: ${WD_MISSING}\n",
            "prod.yaml",
        )
    message = str(exc.value)
    assert "jobs[0].workingDirectory" in message
    assert "which is not set" in message


# ---- priority: the vocabulary, its default, and the load-time advisory ------


def _priority_job(snippet):
    """The single job of a config carrying ``snippet`` as an extra key."""
    return config.parse_config_string(
        "jobs:\n"
        "  - name: p\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n' + snippet,
        "",
    ).jobs[0]


def test_priority_parses_and_defaults_to_the_inherit_level():
    assert (
        _priority_job("    priority: below-normal\n").priority
        == "below-normal"
    )
    # No key means the level nothing is ever applied for, so the spawn stays
    # what it always was.  The literal, not platform.DEFAULT_PRIORITY, since
    # this is the place that pins the constant's value: product code compares
    # against the name, so only a test can say what the name has to be.
    assert _priority_job("").priority == "normal"


def test_priority_inherits_from_defaults_and_is_overridable():
    # The key lives in _job_defaults_common, so a `defaults:` block covers a
    # whole fleet with no new mechanism, and a job can still say otherwise.
    conf = config.parse_config_string(
        """
defaults:
  priority: idle

jobs:
  - name: inherits
    command: echo hi
    schedule: "* * * * *"
  - name: overrides
    command: echo hi
    schedule: "* * * * *"
    priority: normal
""",
        "",
    )
    assert {job.name: job.priority for job in conf.jobs} == {
        "inherits": "idle",
        "overrides": "normal",
    }


@pytest.mark.parametrize(
    "level",
    [
        # Excluded on purpose, not by oversight: REALTIME outranks the
        # threads servicing disk, keyboard and mouse, so a runaway job at
        # that class can put the host out of its operator's reach.  This
        # test is the executable record of that decision, and goes red if
        # anyone adds it to PRIORITY_LEVELS.
        pytest.param("realtime", id="realtime"),
        pytest.param("turbo", id="unknown"),
        # a Task Scheduler number, which is a different vocabulary (0 to 10,
        # highest first); refusing it is better than reading it as a level.
        pytest.param("7", id="task-scheduler-number"),
    ],
)
def test_priority_refuses_levels_outside_the_vocabulary(level):
    with pytest.raises(ConfigError) as exc:
        _priority_job("    priority: {}\n".format(level))
    # the load error lists what IS accepted, so the fix is in the message
    message = str(exc.value)
    for accepted in platform.PRIORITY_LEVELS:
        assert accepted in message


def test_priority_applies_to_dag_tasks():
    # A task is a job invocation, so it takes the launch keys a job takes;
    # without the _DAG_TASK_LAUNCH_KEYS entry a `defaults:` value would
    # still reach the template while a per-task key was a schema error.
    conf = config.parse_config_string(
        """
dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
        priority: idle
""",
        "",
    )
    task = conf.dags[0].tasks[0]
    assert task.id == "a"
    assert task.job_template.priority == "idle"


# Not skipped on Windows.  config.py reads sys.platform at call time, so
# both arms of the advisory run on every matrix cell instead of only on the
# OS they ship for, which is the injection its platform.py siblings got.  The
# POSIX-only names are stood in for with raising=False, the same pattern
# tests/test_platform.py::_record_setpriority uses for os.setpriority.
@pytest.mark.parametrize(
    "platform_name, level, euid, expected",
    [
        # A raise from an unprivileged daemon is the case worth saying out
        # loud, once, at load: the kernel may refuse it every run, and the
        # per-run refusal is only DEBUG (see platform.apply_priority).
        pytest.param("linux", "high", 1000, True, id="unprivileged-raise"),
        # root can renice freely, so there is nothing to advise about
        pytest.param("linux", "high", 0, False, id="root-raise"),
        # and a LOWERING never needs privilege, whoever is asking
        pytest.param("linux", "idle", 1000, False, id="unprivileged-lowering"),
        # Windows hands every class in this vocabulary to an unprivileged
        # account, so the advisory has nothing to say there.  Same inputs as
        # the first case: only the platform differs, so a lost win32 guard
        # shows up as the advisory firing where the docs promise silence.
        pytest.param("win32", "high", 1000, False, id="windows-never-refuses"),
    ],
)
def test_a_raise_that_may_be_refused_is_advised_at_load(
    monkeypatch, caplog, platform_name, level, euid, expected
):
    monkeypatch.setattr(sys, "platform", platform_name)
    monkeypatch.setattr(os, "geteuid", lambda: euid, raising=False)
    # cronstable's own nice, pinned so the comparison does not depend on
    # what the test runner happens to have been started at.
    monkeypatch.setattr(os, "nice", lambda increment: 0, raising=False)
    with caplog.at_level("WARNING", logger="cronstable"):
        job = _priority_job("    priority: {}\n".format(level))
    assert job.priority == level
    advisories = [
        rec.getMessage()
        for rec in caplog.records
        if "priority" in rec.getMessage()
    ]
    assert (len(advisories) == 1) is expected
    if expected:
        # it has to name the job, or an operator with 300 of them cannot act
        assert "'p'" in advisories[0]
        assert "high" in advisories[0]


# ---- successExitCodes: the exact list, its range, and inheritance ----------


def _exit_codes(*codes):
    """``codes`` as an already-indented ``successExitCodes`` job key."""
    items = "".join("      - {}\n".format(code) for code in codes)
    return "    successExitCodes:\n" + items


def _exit_codes_job(snippet):
    """The single job of a config carrying ``snippet`` as an extra key."""
    return config.parse_config_string(
        "jobs:\n"
        "  - name: copy\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n' + snippet,
        "",
    ).jobs[0]


def test_success_exit_codes_default_to_zero():
    assert _exit_codes_job("").successExitCodes == (0,)
    assert config.DEFAULT_SUCCESS_EXIT_CODES == (0,)
    assert DEFAULT_CONFIG["successExitCodes"] == [0]


def test_success_exit_codes_load_sorted_and_deduplicated():
    job = _exit_codes_job(_exit_codes(3, 0, 1, 3))
    assert job.successExitCodes == (0, 1, 3)
    # the list is exact: it holds 0 only when the job writes it
    assert _exit_codes_job(_exit_codes(1)).successExitCodes == (1,)
    # both ends of the range of an exit code
    assert _exit_codes_job(_exit_codes(255, 0)).successExitCodes == (0, 255)


_INHERITED_EXIT_CODES = """
defaults:
  successExitCodes:
    - 0
    - 1

jobs:
  - name: inherits
    command: echo hi
    schedule: "* * * * *"
  - name: replaces
    command: echo hi
    schedule: "* * * * *"
    successExitCodes:
      - 24
  - name: resets
    command: echo hi
    schedule: "* * * * *"
    successExitCodes:
      - 0
"""


def test_success_exit_codes_replace_an_inherited_list():
    # A job's list takes the place of the one in `defaults:`. Appending, as
    # most lists do, would leave a job with no way to drop an inherited code.
    merged = config.mergedicts(
        {"successExitCodes": [0, 1]}, {"successExitCodes": [24]}
    )
    assert merged == {"successExitCodes": [24]}
    conf = config.parse_config_string(_INHERITED_EXIT_CODES, "")
    assert {job.name: job.successExitCodes for job in conf.jobs} == {
        "inherits": (0, 1),
        "replaces": (24,),
        "resets": (0,),
    }


@pytest.mark.parametrize(
    "codes, listed",
    [
        pytest.param((256,), "256", id="above-255"),
        pytest.param((0, -1), "-1", id="negative"),
        # every code out of range is named once, in order
        pytest.param((300, 0, -100, 300), "-100, 300", id="several"),
    ],
)
def test_success_exit_codes_outside_the_exit_code_range_are_refused(
    codes, listed
):
    with pytest.raises(ConfigError) as exc:
        _exit_codes_job(_exit_codes(*codes))
    message = "Job copy: successExitCodes must be exit codes from 0 to 255"
    assert "{}, got {}".format(message, listed) in str(exc.value)


@pytest.mark.parametrize(
    "snippet",
    [
        pytest.param("    successExitCodes: 1\n", id="scalar"),
        pytest.param("    successExitCodes:\n      - one\n", id="text"),
    ],
)
def test_success_exit_codes_are_a_list_of_integers(snippet):
    with pytest.raises(ConfigError):
        _exit_codes_job(snippet)


def test_success_exit_codes_from_a_dict_built_config_cannot_be_empty():
    # with no code listed, every run would fail its exit-code test
    job_dict = mergedicts(
        DEFAULT_CONFIG,
        {
            "name": "copy",
            "command": "echo hi",
            "schedule": "* * * * *",
            "successExitCodes": [],
        },
    )
    with pytest.raises(
        ConfigError,
        match="Job copy: successExitCodes must list at least one exit code",
    ):
        JobConfig(job_dict)


_EXIT_CODE_DAG = """
defaults:
  successExitCodes:
    - 0
    - 1

dags:
  - name: pipe
    tasks:
      - id: inherits
        command: foo
      - id: own
        command: foo
        successExitCodes:
          - 0
          - 24
      - id: gate
        type: approval
"""


def test_success_exit_codes_apply_to_dag_tasks():
    # A launch key, like failsWhen: a task sets its own list, or inherits
    # the one in `defaults:`.
    conf = config.parse_config_string(_EXIT_CODE_DAG, "")
    templates = conf.dags[0].task_templates
    assert templates["inherits"].successExitCodes == (0, 1)
    assert templates["own"].successExitCodes == (0, 24)
    # a gate runs no command, so the inherited list does not reach it
    assert templates["gate"].successExitCodes == (0,)


@pytest.mark.parametrize(
    "task, message",
    [
        pytest.param(
            "      - id: a\n        command: foo\n"
            "        skipExitCodes:\n          - 99\n          - 3\n"
            "        successExitCodes:\n          - 0\n          - 99\n"
            "          - 3\n",
            "dag 'pipe': task 'a': skipExitCodes and successExitCodes both "
            "list 3, 99. An exit code either skips the task or ends it as a "
            "success, so list each code under one of the two keys",
            id="code-in-both-lists",
        ),
        pytest.param(
            "      - id: gate\n        type: approval\n"
            "        successExitCodes:\n          - 0\n          - 1\n",
            "dag 'pipe': task 'gate': an approval gate runs no command, so "
            "it cannot set successExitCodes",
            id="codes-on-a-gate",
        ),
        pytest.param(
            "      - id: a\n        command: foo\n"
            "        successExitCodes:\n          - 256\n",
            "dag 'pipe': task 'a': Job pipe.a: successExitCodes must be "
            "exit codes from 0 to 255, got 256",
            id="out-of-range",
        ),
    ],
)
def test_success_exit_codes_on_a_dag_task_are_checked(task, message):
    dags_yaml = "dags:\n  - name: pipe\n    tasks:\n" + task
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(dags_yaml, "")
    assert message in str(exc.value)


_SKIP_CODE_INHERITED_AS_SUCCESS = """
defaults:
  successExitCodes:
    - 0
    - 99

dags:
  - name: pipe
    tasks:
      - id: a
        command: foo
        skipExitCodes:
          - 99
"""


def test_a_skip_code_cannot_be_an_inherited_success_code():
    # the overlap is read from the effective list, wherever it was written
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(_SKIP_CODE_INHERITED_AS_SUCCESS, "")
    overlap = "task 'a': skipExitCodes and successExitCodes both list 99."
    assert overlap in str(exc.value)
    # the task's own list replaces the inherited one, which ends the overlap
    own_list = "        successExitCodes:\n          - 0\n"
    conf = config.parse_config_string(
        _SKIP_CODE_INHERITED_AS_SUCCESS + own_list, ""
    )
    task = conf.dags[0].tasks[0]
    assert task.spec.skip_exit_codes == (99,)
    assert task.job_template.successExitCodes == (0,)


_UNRUNNABLE_EXIT_CODES = """
jobs:
  - name: grep
    command: x
    schedule: "* * * * *"
    successExitCodes:
      - 0
      - 1
      - 2
  - name: odd
    command: x
    schedule: "* * * * *"
    successExitCodes:
      - 127
      - 0
      - 126
  - name: plain
    command: x
    schedule: "* * * * *"

dags:
  - name: pipe
    tasks:
      - id: copy
        command: x
        successExitCodes:
          - 0
          - 1
      - id: find
        command: x
        successExitCodes:
          - 0
          - 127
"""

_UNRUNNABLE_CODE_WARNING = (
    "{}: successExitCodes holds {}. A shell exits with 126 for a file it "
    "cannot run and 127 for a command it cannot find, so a broken command "
    "would end the run as a success. List only the codes that the program "
    "returns for a run that worked"
)


def test_unrunnable_success_exit_codes_warn_at_load(caplog):
    conf = config.parse_config_string(_UNRUNNABLE_EXIT_CODES, "")
    with caplog.at_level(logging.WARNING, logger="cronstable.config"):
        config._warn_if_success_exit_codes_hide_failures(conf)
    # 1 and 2 are what grep, diff, and robocopy return for a run that
    # worked, so they are no cause for a warning
    assert [record.getMessage() for record in caplog.records] == [
        _UNRUNNABLE_CODE_WARNING.format("job 'odd'", "126, 127"),
        _UNRUNNABLE_CODE_WARNING.format("dag 'pipe': task 'find'", "127"),
    ]
    # the warning changes nothing: the job keeps the codes it lists
    assert conf.jobs[1].successExitCodes == (0, 126, 127)


def test_a_config_load_warns_about_unrunnable_success_exit_codes(
    tmp_path, caplog
):
    path = tmp_path / "cronstable.yaml"
    job = "jobs:\n  - name: copy\n    command: x\n    schedule: '@reboot'\n"
    path.write_text(job + _exit_codes(0, 127), encoding="utf-8")
    with caplog.at_level(logging.WARNING, logger="cronstable.config"):
        conf = config.parse_config(str(path))
    warned = [
        record.getMessage()
        for record in caplog.records
        if "successExitCodes" in record.getMessage()
    ]
    assert warned == [_UNRUNNABLE_CODE_WARNING.format("job 'copy'", "127")]
    assert conf.jobs[0].successExitCodes == (0, 127)


# ---- resourceLimits: grammar, bounds, inheritance and the OS advisory ------

_MIB = 1024 * 1024
_GIB = 1024 * _MIB


def _limits_job(snippet):
    """The single job of a config with ``snippet`` under resourceLimits."""
    return config.parse_config_string(
        "jobs:\n"
        "  - name: lim\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n'
        "    resourceLimits:\n" + snippet,
        "",
    ).jobs[0]


def test_resource_limits_default_to_none():
    job = _priority_job("")
    assert job.resourceLimits is None
    assert job.limits_payload is None


def test_resource_limits_normalize_and_precompute_the_payload():
    job = _limits_job(
        "      cpu: 1.5\n"
        "      memory: 512M\n"
        "      processes: 64\n"
        "      required: true\n"
    )
    assert job.resourceLimits == config.ResourceLimits(
        cpu=1.5, memory=512 * _MIB, processes=64, required=True
    )
    assert job.limits_payload == {
        "cpu": 1.5,
        "memory_bytes": 512 * _MIB,
        "processes": 64,
        "required": True,
    }


# Every cap reaches JobConfig as text, so a literal and a ${VAR} value take
# the same path; the grammar tests run both spellings anyway.
_SPELLINGS = pytest.mark.parametrize(
    "interpolated",
    [
        pytest.param(False, id="literal"),
        pytest.param(True, id="interpolated"),
    ],
)


def _cap_job(monkeypatch, interpolated, key, text, others=""):
    """The job of :func:`_limits_job` with ``key`` set to the text ``text``."""
    if interpolated:
        monkeypatch.setenv("LIM_VALUE", text)
        scalar = "${LIM_VALUE}"
    elif text and text == text.strip():
        scalar = text
    else:
        # a plain scalar cannot be empty or keep edge whitespace
        scalar = "'{}'".format(text)
    return _limits_job("      {}: {}\n{}".format(key, scalar, others))


@_SPELLINGS
@pytest.mark.parametrize(
    "value, expected",
    [
        pytest.param("536870912", 512 * _MIB, id="int-bytes"),
        pytest.param("+1048576", _MIB, id="plus-sign"),
        pytest.param("1_048_576", _MIB, id="underscores"),
        pytest.param("+1_024K", _MIB, id="signed-underscored-unit"),
        # 10.5 MiB
        pytest.param("1_0.5_0M", 11010048, id="underscored-decimal"),
        pytest.param("1048576b", _MIB, id="b"),
        pytest.param("1048576B", _MIB, id="B"),
        pytest.param("1024k", _MIB, id="k"),
        pytest.param("1024K", _MIB, id="K"),
        pytest.param("1024kb", _MIB, id="kb"),
        pytest.param("1024KiB", _MIB, id="KiB"),
        pytest.param("1024Ki", _MIB, id="Ki"),
        pytest.param("512m", 512 * _MIB, id="m"),
        pytest.param("512M", 512 * _MIB, id="M"),
        pytest.param("512MB", 512 * _MIB, id="MB"),
        pytest.param("512MiB", 512 * _MIB, id="MiB"),
        pytest.param("512mIb", 512 * _MIB, id="mixed-case"),
        pytest.param("1g", _GIB, id="g"),
        pytest.param("1GB", _GIB, id="GB"),
        pytest.param("2Gi", 2 * _GIB, id="Gi"),
        pytest.param("1t", 1024 * _GIB, id="t"),
        pytest.param("1TiB", 1024 * _GIB, id="TiB"),
        pytest.param("1.5g", 3 * _GIB // 2, id="decimal"),
        pytest.param(".5G", _GIB // 2, id="leading-point"),
        pytest.param("1024.k", _MIB, id="trailing-point"),
        # exact arithmetic, truncated toward zero: 1.1 * 2**20 = 1153433.6
        pytest.param("1.1m", 1153433, id="truncates"),
        pytest.param("1." + "0" * 30 + "M", _MIB, id="30-digit-fraction"),
        pytest.param("512 MiB", 512 * _MIB, id="space-before-unit"),
        pytest.param(" 512M ", 512 * _MIB, id="padded"),
        pytest.param("max", None, id="max"),
        pytest.param("MAX", None, id="max-upper"),
        pytest.param(" max ", None, id="max-padded"),
    ],
)
def test_resource_limits_memory_grammar(
    monkeypatch, interpolated, value, expected
):
    job = _cap_job(
        monkeypatch, interpolated, "memory", value, "      cpu: 1\n"
    )
    assert job.resourceLimits.memory == expected


@_SPELLINGS
@pytest.mark.parametrize(
    "value, expected",
    [
        pytest.param("2", 2.0, id="int"),
        pytest.param("0.5", 0.5, id="decimal"),
        pytest.param(".5", 0.5, id="leading-point"),
        pytest.param("2.", 2.0, id="trailing-point"),
        pytest.param("+1.5", 1.5, id="plus-sign"),
        pytest.param("1_000.5", 1000.5, id="underscores"),
        pytest.param("2.5e1", 25.0, id="exponent"),
        pytest.param("1E-2", 0.01, id="negative-exponent"),
        pytest.param("0.01", 0.01, id="floor"),
        pytest.param("1000000", 1e6, id="ceiling"),
        pytest.param("1e6", 1e6, id="ceiling-exponent"),
        pytest.param(" 1.5 ", 1.5, id="padded"),
        pytest.param("Max", None, id="max"),
    ],
)
def test_resource_limits_cpu_grammar(
    monkeypatch, interpolated, value, expected
):
    job = _cap_job(
        monkeypatch, interpolated, "cpu", value, "      processes: 1\n"
    )
    assert job.resourceLimits.cpu == expected
    assert job.resourceLimits.cpu is None or isinstance(
        job.resourceLimits.cpu, float
    )


@_SPELLINGS
@pytest.mark.parametrize(
    "value, expected",
    [
        pytest.param("64", 64, id="int"),
        pytest.param("+64", 64, id="plus-sign"),
        pytest.param("1_024", 1024, id="underscores"),
        pytest.param("0064", 64, id="leading-zeros"),
        pytest.param("1", 1, id="floor"),
        pytest.param("4194304", 4194304, id="ceiling"),
        pytest.param(" 64 ", 64, id="padded"),
        pytest.param("max", None, id="max"),
    ],
)
def test_resource_limits_processes_grammar(
    monkeypatch, interpolated, value, expected
):
    job = _cap_job(
        monkeypatch, interpolated, "processes", value, "      cpu: 1\n"
    )
    assert job.resourceLimits.processes == expected


def test_resource_limits_interpolate_env_vars(monkeypatch):
    # ${VAR} expands after the schema; the text reads like a literal
    monkeypatch.setenv("LIM_CPU", "0.25")
    monkeypatch.setenv("LIM_MEM", "268435456")
    monkeypatch.setenv("LIM_PROCS", "16")
    job = _limits_job(
        "      cpu: ${LIM_CPU}\n"
        "      memory: ${LIM_MEM}\n"
        "      processes: ${LIM_PROCS}\n"
    )
    assert job.resourceLimits == config.ResourceLimits(
        cpu=0.25, memory=256 * _MIB, processes=16
    )
    monkeypatch.setenv("LIM_MEM", "1G")
    monkeypatch.setenv("LIM_CPU", "max")
    job = _limits_job("      cpu: ${LIM_CPU}\n      memory: ${LIM_MEM}\n")
    assert job.resourceLimits == config.ResourceLimits(memory=_GIB)


_MEMORY_FORMS = (
    "as a size; use a byte count or a number with a K, M, G, or T suffix "
    "(powers of 1024), at least 1 MiB and below 8 EiB, such as 512M, or max"
)
_CPU_FORMS = (
    "as a CPU count; use a number between 0.01 and 1000000, such as 0.5 "
    "or 2, or max"
)
_PROCESSES_FORMS = (
    "as a process count; use a whole number between 1 and 4194304, or max"
)


@_SPELLINGS
@pytest.mark.parametrize(
    "key, text, forms",
    [
        pytest.param("memory", "512X", _MEMORY_FORMS, id="memory-unit"),
        pytest.param("memory", "1P", _MEMORY_FORMS, id="memory-petabytes"),
        pytest.param("memory", "1e9", _MEMORY_FORMS, id="memory-exponent"),
        pytest.param("memory", "-1M", _MEMORY_FORMS, id="memory-negative"),
        pytest.param("memory", "-5", _MEMORY_FORMS, id="memory-minus-bytes"),
        pytest.param("memory", "1,024M", _MEMORY_FORMS, id="memory-comma"),
        pytest.param("memory", "512Bi", _MEMORY_FORMS, id="memory-bytes-i"),
        pytest.param("memory", "512 M B", _MEMORY_FORMS, id="memory-split"),
        pytest.param("memory", "", _MEMORY_FORMS, id="memory-empty"),
        pytest.param("memory", "G", _MEMORY_FORMS, id="memory-unit-only"),
        pytest.param("memory", "1__0M", _MEMORY_FORMS, id="memory-double-_"),
        pytest.param("memory", "_1M", _MEMORY_FORMS, id="memory-leading-_"),
        pytest.param("memory", "1_M", _MEMORY_FORMS, id="memory-trailing-_"),
        pytest.param("memory", "1._5M", _MEMORY_FORMS, id="memory-point-_"),
        pytest.param("memory", ".", _MEMORY_FORMS, id="memory-point"),
        pytest.param("cpu", "two", _CPU_FORMS, id="cpu-word"),
        pytest.param("cpu", "1.5 CPUs", _CPU_FORMS, id="cpu-unit"),
        pytest.param("cpu", "", _CPU_FORMS, id="cpu-empty"),
        pytest.param("cpu", ".", _CPU_FORMS, id="cpu-point"),
        # YAML's spellings; float() syntax is inf and nan
        pytest.param("cpu", ".inf", _CPU_FORMS, id="cpu-yaml-inf"),
        pytest.param("cpu", "-.inf", _CPU_FORMS, id="cpu-yaml-minus-inf"),
        pytest.param("cpu", ".nan", _CPU_FORMS, id="cpu-yaml-nan"),
        pytest.param("cpu", "e5", _CPU_FORMS, id="cpu-exponent-only"),
        pytest.param("cpu", "1e", _CPU_FORMS, id="cpu-empty-exponent"),
        pytest.param("cpu", "1__0", _CPU_FORMS, id="cpu-double-_"),
        pytest.param("cpu", "_1", _CPU_FORMS, id="cpu-leading-_"),
        pytest.param("cpu", "0x10", _CPU_FORMS, id="cpu-hex"),
        pytest.param("cpu", "1,5", _CPU_FORMS, id="cpu-comma"),
        # float() reads these, but every cap takes ASCII digits only
        pytest.param(
            "cpu", "\N{FULLWIDTH DIGIT TWO}", _CPU_FORMS, id="cpu-fullwidth"
        ),
        pytest.param(
            "cpu",
            "\N{ARABIC-INDIC DIGIT ONE}",
            _CPU_FORMS,
            id="cpu-arabic-indic",
        ),
        pytest.param("processes", "1.5", _PROCESSES_FORMS, id="proc-fraction"),
        pytest.param("processes", "lots", _PROCESSES_FORMS, id="proc-word"),
        pytest.param("processes", "1e3", _PROCESSES_FORMS, id="proc-exponent"),
        pytest.param("processes", "0x10", _PROCESSES_FORMS, id="proc-hex"),
        pytest.param("processes", "", _PROCESSES_FORMS, id="proc-empty"),
        pytest.param("processes", "1__0", _PROCESSES_FORMS, id="proc-2-_"),
        pytest.param("processes", "+-1", _PROCESSES_FORMS, id="proc-2-signs"),
        pytest.param(
            "processes",
            "\N{ARABIC-INDIC DIGIT ONE}",
            _PROCESSES_FORMS,
            id="proc-arabic-indic",
        ),
    ],
)
def test_resource_limits_refuse_unreadable_values(
    monkeypatch, interpolated, key, text, forms
):
    with pytest.raises(ConfigError) as exc:
        _cap_job(monkeypatch, interpolated, key, text)
    assert str(exc.value) == (
        "Job lim: resourceLimits.{}: cannot read {!r} {}".format(
            key, text, forms
        )
    )


@pytest.mark.parametrize("key", ["cpu", "memory", "processes"])
def test_resource_limits_refuse_a_bare_key(key):
    # `cpu:` is the text '', which no reader accepts
    with pytest.raises(ConfigError) as exc:
        _limits_job("      {}:\n".format(key))
    assert str(exc.value).startswith(
        "Job lim: resourceLimits.{}: cannot read '' as".format(key)
    )


_RANGES = {
    "cpu": "must be a finite number between 0.01 and 1000000 (CPUs)",
    "memory": "must be at least 1 MiB and below 8 EiB",
    "processes": "must be between 1 and 4194304",
}


@_SPELLINGS
@pytest.mark.parametrize(
    "key, text",
    [
        pytest.param("cpu", "0.009", id="cpu-floor"),
        pytest.param("cpu", "0", id="cpu-zero"),
        pytest.param("cpu", "-1", id="cpu-negative"),
        pytest.param("cpu", "1000001", id="cpu-ceiling"),
        pytest.param("cpu", "1000000.5", id="cpu-ceiling-fraction"),
        # float()'s spellings; NaN fails every comparison
        pytest.param("cpu", "nan", id="cpu-nan"),
        pytest.param("cpu", "inf", id="cpu-inf"),
        pytest.param("cpu", "-inf", id="cpu-negative-inf"),
        pytest.param("cpu", "Infinity", id="cpu-infinity"),
        # finite, but round() in the backends overflows on it
        pytest.param("cpu", "1e308", id="cpu-1e308"),
        pytest.param("memory", "1048575", id="memory-floor"),
        pytest.param("memory", "1023K", id="memory-kib"),
        pytest.param("memory", "0", id="memory-zero"),
        pytest.param("memory", "+0", id="memory-plus-zero"),
        pytest.param("memory", "8388608T", id="memory-ceiling"),
        pytest.param("processes", "0", id="processes-zero"),
        pytest.param("processes", "+0", id="processes-plus-zero"),
        pytest.param("processes", "-1", id="processes-negative"),
        pytest.param("processes", "4194305", id="processes-ceiling"),
    ],
)
def test_resource_limits_out_of_range(monkeypatch, interpolated, key, text):
    with pytest.raises(ConfigError) as exc:
        _cap_job(monkeypatch, interpolated, key, text)
    assert str(exc.value) == "Job lim: resourceLimits.{} {}".format(
        key, _RANGES[key]
    )


_GIANT = "9" * 5000


@_SPELLINGS
@pytest.mark.parametrize(
    "key, text, failure",
    [
        # float() has no digit limit: these are numbers out of range
        pytest.param("cpu", _GIANT, "cpu must be", id="cpu"),
        pytest.param(
            "cpu", "0." + "0" * 5000 + "1", "cpu must be", id="cpu-tiny"
        ),
        pytest.param("memory", _GIANT, "memory: cannot read", id="memory"),
        pytest.param(
            "memory", _GIANT + "K", "memory: cannot read", id="memory-unit"
        ),
        pytest.param(
            "memory",
            "1." + _GIANT + "G",
            "memory: cannot read",
            id="memory-fraction",
        ),
        pytest.param(
            "processes", _GIANT, "processes: cannot read", id="processes"
        ),
    ],
)
def test_resource_limits_refuse_giant_digit_runs(
    monkeypatch, interpolated, key, text, failure
):
    # int() of more than 4300 digits raises a bare ValueError; the grammar
    # stops at 30, so the refusal is a ConfigError naming the key
    with pytest.raises(ConfigError) as exc:
        _cap_job(monkeypatch, interpolated, key, text)
    assert str(exc.value).startswith("Job lim: resourceLimits." + failure)


@pytest.mark.parametrize(
    "key, text, failure",
    [
        pytest.param("memory", "9" * 30, " must be", id="memory-30"),
        pytest.param("memory", "9" * 31, ": cannot read", id="memory-31"),
        pytest.param(
            "memory", "9" * 30 + "K", " must be", id="memory-30-unit"
        ),
        pytest.param(
            "memory", "9" * 31 + "K", ": cannot read", id="memory-31-unit"
        ),
        # separators do not count
        pytest.param(
            "memory", "9_" * 29 + "9", " must be", id="memory-30-separated"
        ),
        pytest.param(
            "memory",
            "1." + "0" * 31 + "M",
            ": cannot read",
            id="memory-31-fraction",
        ),
        pytest.param("processes", "9" * 30, " must be", id="procs-30"),
        pytest.param("processes", "9" * 31, ": cannot read", id="procs-31"),
    ],
)
def test_resource_limits_read_digit_runs_up_to_30_digits(key, text, failure):
    # a run of 30 digits reaches the range check; one more is unreadable
    with pytest.raises(ConfigError) as exc:
        _limits_job("      {}: {}\n".format(key, text))
    assert str(exc.value).startswith(
        "Job lim: resourceLimits." + key + failure
    )


def test_a_giant_cap_in_a_config_dir_is_a_config_error(tmp_path):
    # the unreadable file joins the directory's ConfigError report; a raw
    # ValueError would abort the whole load
    job = "jobs:\n  - name: {}\n    command: x\n    schedule: '* * * * *'\n"
    (tmp_path / "a.yaml").write_text(job.format("a"), encoding="utf-8")
    (tmp_path / "b.yaml").write_text(
        job.format("b")
        + "    resourceLimits:\n      memory: {}K\n".format("9" * 4400),
        encoding="utf-8",
    )
    with pytest.raises(
        ConfigError, match=r"Job b: resourceLimits\.memory: cannot read"
    ):
        config.parse_config(str(tmp_path))


def test_resource_limits_read_numbers_from_a_dict_built_config():
    # str() puts a number from a config built in Python on the text path
    job = config.JobConfig(
        config.mergedicts(
            config.DEFAULT_CONFIG,
            {
                "name": "lim",
                "command": "echo hi",
                "schedule": "* * * * *",
                "resourceLimits": {
                    "cpu": 2,
                    "memory": 512 * _MIB,
                    "processes": 8,
                },
            },
        )
    )
    assert job.resourceLimits == config.ResourceLimits(
        cpu=2.0, memory=512 * _MIB, processes=8
    )


def test_resource_limits_upper_bounds_are_inclusive():
    job = _limits_job(
        "      cpu: 1000000\n"
        "      memory: {}\n"
        "      processes: 4194304\n".format(2**63 - 1)
    )
    assert job.resourceLimits.cpu == 1_000_000.0
    assert job.resourceLimits.memory == 2**63 - 1
    assert job.resourceLimits.processes == 4194304


@pytest.mark.parametrize(
    "snippet",
    [
        pytest.param("      required: true\n", id="required-only"),
        pytest.param(
            "      cpu: max\n      memory: MAX\n      processes: max\n"
            "      required: true\n",
            id="all-max",
        ),
    ],
)
def test_resource_limits_without_a_cap_are_none(snippet):
    job = _limits_job(snippet)
    assert job.resourceLimits is None
    assert job.limits_payload is None


def test_resource_limits_required_defaults_false():
    assert _limits_job("      cpu: 1\n").resourceLimits.required is False


def test_resource_limits_merge_from_defaults_key_by_key():
    # mergedicts merges the two maps per key, so a job overrides one cap
    # and keeps the rest, and `max` lifts a single inherited cap
    conf = config.parse_config_string(
        """
defaults:
  resourceLimits:
    cpu: 1
    memory: 1G
    required: true

jobs:
  - name: inherits
    command: echo hi
    schedule: "* * * * *"
  - name: overrides
    command: echo hi
    schedule: "* * * * *"
    resourceLimits:
      memory: 256M
  - name: lifts-memory
    command: echo hi
    schedule: "* * * * *"
    resourceLimits:
      memory: max
  - name: lifts-all
    command: echo hi
    schedule: "* * * * *"
    resourceLimits:
      cpu: max
      memory: max
""",
        "",
    )
    assert {job.name: job.resourceLimits for job in conf.jobs} == {
        "inherits": config.ResourceLimits(
            cpu=1.0, memory=_GIB, required=True
        ),
        "overrides": config.ResourceLimits(
            cpu=1.0, memory=256 * _MIB, required=True
        ),
        "lifts-memory": config.ResourceLimits(cpu=1.0, required=True),
        "lifts-all": None,
    }


def test_resource_limits_reach_dag_task_templates():
    # a launch key: `defaults:` reaches every task and a task may set its own
    conf = config.parse_config_string(
        """
defaults:
  resourceLimits:
    memory: 1G

dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
      - id: b
        command: bar
        dependsOn:
          - a
        resourceLimits:
          cpu: 2
          memory: max
""",
        "",
    )
    templates = {
        task.id: task.job_template.resourceLimits
        for task in conf.dags[0].tasks
    }
    assert templates == {
        "a": config.ResourceLimits(memory=_GIB),
        "b": config.ResourceLimits(cpu=2.0),
    }


def test_approval_gates_drop_inherited_resource_limits():
    # a gate runs no process, so caps inherited from `defaults:` are reset
    conf = config.parse_config_string(
        """
defaults:
  resourceLimits:
    memory: 1G

dags:
  - name: pipe
    tasks:
      - id: gate
        type: approval
      - id: work
        command: foo
        dependsOn:
          - gate
""",
        "",
    )
    templates = {
        task.id: task.job_template.resourceLimits
        for task in conf.dags[0].tasks
    }
    assert templates == {
        "gate": None,
        "work": config.ResourceLimits(memory=_GIB),
    }


def test_approval_gates_refuse_their_own_resource_limits():
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            """
dags:
  - name: pipe
    tasks:
      - id: gate
        type: approval
        resourceLimits:
          cpu: 1
""",
            "",
        )
    assert str(exc.value) == (
        "dag 'pipe': task 'gate': an approval gate runs no process, so it "
        "cannot use resourceLimits"
    )


def test_approval_gates_keep_the_pool_and_verify_refusal():
    # pool and verify share this message; resourceLimits has its own
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            """
dags:
  - name: pipe
    tasks:
      - id: gate
        type: approval
        verify:
          command: "true"
""",
            "",
        )
    assert str(exc.value) == "approval gates cannot use pool or verify"


@pytest.mark.parametrize(
    "caps, expected",
    [
        pytest.param(
            config.ResourceLimits(cpu=1.5, memory=512 * _MIB, processes=64),
            "1.5 CPUs, 512 MiB, 64 processes",
            id="all",
        ),
        pytest.param(
            config.ResourceLimits(cpu=1.0, processes=1),
            "1 CPU, 1 process",
            id="singular",
        ),
        pytest.param(
            config.ResourceLimits(memory=3 * _GIB // 2),
            "1.5 GiB",
            id="memory-only",
        ),
        pytest.param(config.ResourceLimits(), "", id="none"),
        # fixed point, trailing zeros stripped: 1e6 reads 1000000
        pytest.param(config.ResourceLimits(cpu=0.01), "0.01 CPUs", id="floor"),
        pytest.param(config.ResourceLimits(cpu=2.0), "2 CPUs", id="whole"),
        pytest.param(
            config.ResourceLimits(cpu=1e6), "1000000 CPUs", id="ceiling"
        ),
        pytest.param(
            config.ResourceLimits(cpu=1234567.0), "1234567 CPUs", id="large"
        ),
        pytest.param(
            config.ResourceLimits(cpu=1 / 3), "0.333333 CPUs", id="six-places"
        ),
        # the plural follows the text shown
        pytest.param(
            config.ResourceLimits(cpu=1.0000001), "1 CPU", id="rounds-to-one"
        ),
    ],
)
def test_resource_limits_describe(caps, expected):
    assert caps.describe() == expected


@pytest.mark.parametrize(
    "num_bytes, expected",
    [
        pytest.param(0, "0 B", id="zero"),
        pytest.param(1023, "1023 B", id="bytes"),
        pytest.param(1024, "1 KiB", id="one-kib"),
        pytest.param(1536, "1.5 KiB", id="fraction"),
        pytest.param(512 * _MIB, "512 MiB", id="whole"),
        # 1023.94 KiB rounds below 1024; 1023.98 KiB rounds to it
        pytest.param(1048514, "1023.9 KiB", id="below-promotion"),
        pytest.param(1048552, "1 MiB", id="promotes"),
        pytest.param(_GIB - 1, "1 GiB", id="one-byte-short-of-gib"),
        pytest.param(_GIB - 1024, "1 GiB", id="one-kib-short-of-gib"),
        pytest.param(1024 * _GIB - 1, "1 TiB", id="promotes-to-largest"),
        pytest.param(2**50, "1024 TiB", id="largest-unit"),
        pytest.param(2**63 - 1, "8388608 TiB", id="memory-ceiling"),
    ],
)
def test_format_size_uses_binary_units(num_bytes, expected):
    assert config.format_size(num_bytes) == expected


_CAPPED_LOAD = """
state:
  path: /tmp/x
defaults:
  resourceLimits:
    memory: 1G
jobs:
  - name: a
    command: echo hi
    schedule: "* * * * *"
dags:
  - name: pipe
    tasks:
      - id: gate
        type: approval
      - id: t
        command: foo
        dependsOn:
          - gate
"""


def _capped_conf(tmp_path, text=_CAPPED_LOAD):
    """Parse through parse_config, which runs the cross-section checks."""
    (tmp_path / "jobs.yaml").write_text(text, encoding="utf-8")
    return config.parse_config(str(tmp_path))


def test_capped_jobs_names_every_capped_job_and_task(tmp_path):
    conf = _capped_conf(tmp_path)
    caps = config.ResourceLimits(memory=_GIB)
    # the gate inherits nothing, so it is not listed
    assert config.capped_jobs(conf) == [
        ("job a", caps),
        ("dag pipe task t", caps),
    ]


def test_resource_limits_on_an_unsupported_os_warn_once_naming_every_user(
    tmp_path, caplog, monkeypatch
):
    monkeypatch.setattr(config, "limits_supported_os", lambda: False)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        _capped_conf(tmp_path)
    warnings = [
        r.getMessage()
        for r in caplog.records
        if "resourceLimits is set" in r.getMessage()
    ]
    assert warnings == [
        "resourceLimits is set (job a, dag pipe task t), but this platform "
        "has neither cgroup v2 nor Job Objects, so those jobs run without "
        "caps; runs of jobs with resourceLimits.required fail"
    ]


def test_resource_limits_on_linux_or_windows_stay_quiet(
    tmp_path, caplog, monkeypatch
):
    monkeypatch.setattr(config, "limits_supported_os", lambda: True)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        _capped_conf(tmp_path)
    assert "resourceLimits is set" not in caplog.text


def test_no_resource_limits_means_no_advisory_anywhere(
    tmp_path, caplog, monkeypatch
):
    monkeypatch.setattr(config, "limits_supported_os", lambda: False)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        _capped_conf(
            tmp_path,
            "jobs:\n  - name: a\n    command: x\n    schedule: '* * * * *'\n",
        )
    assert "resourceLimits is set" not in caplog.text


@pytest.mark.parametrize(
    "is_windows, platform_name, expected",
    [
        pytest.param(False, "linux", True, id="linux"),
        pytest.param(True, "win32", True, id="windows"),
        pytest.param(False, "darwin", False, id="macos"),
        pytest.param(False, "freebsd14", False, id="freebsd"),
    ],
)
def test_limits_supported_os(monkeypatch, is_windows, platform_name, expected):
    monkeypatch.setattr(config.platform, "IS_WINDOWS", is_windows)
    monkeypatch.setattr(sys, "platform", platform_name)
    assert config.limits_supported_os() is expected


# ---- web.nodeHistory validation ---------------------------------------------


def _web_config(snippet):
    return config.parse_config_string(
        "web:\n  listen:\n    - http://127.0.0.1:8080\n" + snippet, ""
    ).web_config


def test_web_node_history_forms_parse():
    assert _web_config("")["listen"]  # no nodeHistory key at all
    assert _web_config("  nodeHistory: false\n")["nodeHistory"] is False
    cfg = _web_config("  nodeHistory:\n    interval: 2.0\n    points: 120\n")
    assert cfg["nodeHistory"] == {"interval": 2.0, "points": 120}


@pytest.mark.parametrize(
    "snippet, match",
    [
        pytest.param(
            "  nodeHistory:\n    interval: 0.5\n",
            "nodeHistory.interval",
            id="interval-floor",
        ),
        pytest.param(
            "  nodeHistory:\n    points: 5\n",
            "nodeHistory.points",
            id="points-too-few",
        ),
        pytest.param(
            "  nodeHistory:\n    points: 999999\n",
            "nodeHistory.points",
            id="points-too-many",
        ),
    ],
)
def test_web_node_history_out_of_range(snippet, match):
    with pytest.raises(ConfigError, match=match):
        _web_config(snippet)


# ---- _resolve_secret hardening ----------------------------------------------


# A fromFile that cannot be read must surface as ConfigError -- the only
# exception callers handle: the job-secret staging path
# (cron._prepare_job_api_run) then skips the secret with a warning, instead
# of the raw error escaping the scheduler loop and crash-looping the daemon
# at every fire of that job.
@pytest.mark.parametrize(
    "content",
    [
        # Binary data (a .p12 bundle, a gzip, a key with a stray high byte)
        # raises UnicodeDecodeError from read().  These bytes are invalid in
        # UTF-8 (lone continuation bytes), cp1252 (0x9d undefined) and, via
        # the dangling 0xff lead at EOF, the common CJK multibyte codecs too.
        pytest.param(b"\x9d\x80\x00\xff", id="binary-data"),
        # a missing file raises OSError from open(); same ConfigError contract
        pytest.param(None, id="missing-file"),
    ],
)
def test_resolve_secret_unreadable_file_is_config_error(tmp_path, content):
    blob = tmp_path / "secret.bin"
    if content is not None:
        blob.write_bytes(content)
    with pytest.raises(ConfigError, match="could not be read"):
        config._resolve_secret({"fromFile": str(blob)}, "job j secret s")


def test_resolve_secret_file_is_utf8_and_tolerates_a_bom(tmp_path):
    # The sibling of parse_environment_file's utf-8-sig.  Read with the
    # locale codec this file is two different secrets on two OSes: on
    # Windows "rt" decodes the ANSI code page, so the non-ASCII byte is
    # mojibake from a file that is correct on Linux.  And a BOM (Notepad's
    # "UTF-8 with BOM", a PowerShell redirect) is not whitespace, so
    # .strip() cannot remove it and it rides into the secret itself.
    blob = tmp_path / "secret.txt"
    blob.write_bytes("\ufeffs\xfcper-secret\n".encode("utf-8"))
    resolved = config._resolve_secret({"fromFile": str(blob)}, "what")
    assert resolved == "s\xfcper-secret"


def test_web_allowed_origins_parse():
    cfg = _web_config("  allowedOrigins:\n    - https://dash.example\n")
    assert cfg["allowedOrigins"] == ["https://dash.example"]


# ===========================================================================
# Parse edges: schedule/timezone failures, section merge conflicts,
# cluster/state/mcp guards, and the pure address/secret helpers.
# ===========================================================================

# ---------------------------------------------------------------------------
# schedule / timezone edges
# ---------------------------------------------------------------------------


def test_schedule_has_seconds_non_schedule_type():
    assert config.schedule_has_seconds(None) is False
    assert config.schedule_has_seconds(1234) is False


def test_schedule_invalid_type_is_config_error():
    job_dict = mergedicts(
        DEFAULT_CONFIG,
        {"name": "j", "command": "true", "schedule": 1234},
    )
    with pytest.raises(ConfigError, match="invalid schedule"):
        JobConfig(job_dict)


@pytest.mark.parametrize(
    "yaml, match",
    [
        pytest.param(
            "jobs:\n"
            "  - name: j\n"
            "    command: true\n"
            "    schedule: '* * * * *'\n"
            "    timezone: Not/AZone\n",
            "unknown timezone",
            id="job-unknown-timezone",
        ),
        # the same failure on a dag surfaces wrapped with the dag's name
        pytest.param(
            "dags:\n"
            "  - name: etl\n"
            "    schedule: '0 2 * * *'\n"
            "    timezone: Not/AZone\n"
            "    tasks:\n"
            "      - id: a\n"
            "        command: 'true'\n",
            "dag 'etl'.*unknown timezone",
            id="dag-error-names-the-dag",
        ),
    ],
)
def test_unknown_timezone_is_config_error(yaml, match):
    with pytest.raises(ConfigError, match=match):
        parse_config_string(yaml, "")


# ---------------------------------------------------------------------------
# cluster validation guards
# ---------------------------------------------------------------------------

_TLS = "  tls:\n    ca: /ca\n    cert: /cert\n    key: /key\n"


def _cluster_yaml(extra):
    return (
        "cluster:\n"
        "  listen: '0.0.0.0:8443'\n" + _TLS + "  peers:\n"
        "    - host: b:8443\n" + extra
    )


@pytest.mark.parametrize(
    "yaml, match",
    [
        pytest.param(
            _cluster_yaml("  connectTimeout: 0\n"),
            "connectTimeout must be > 0",
            id="connect-timeout-zero",
        ),
        pytest.param(
            "cluster:\n"
            "  listen: '0.0.0.0:8443'\n" + _TLS + "  peers:\n"
            "    - host: '[::1]:notaport'\n",
            r"must be \[ipv6\]:port",
            id="ipv6-peer-bad-port",
        ),
        pytest.param(
            "cluster:\n"
            "  backend: kubernetes\n"
            "  nodeName: node-a\n"
            "  kubernetes:\n"
            "    leaseNamespace: 'Bad_NS'\n",
            "leaseNamespace must be a valid",
            id="k8s-lease-namespace-charset",
        ),
    ],
)
def test_cluster_validation_guards(yaml, match):
    with pytest.raises(ConfigError, match=match):
        parse_config_string(yaml, "")


def test_observability_mesh_tuning_keys_forwarded():
    yaml = (
        "cluster:\n"
        "  backend: kubernetes\n"
        "  nodeName: node-a\n"
        "  observability:\n"
        "    listen: '0.0.0.0:8140'\n"
        "    tls:\n      ca: /oca\n      cert: /ocert\n      key: /okey\n"
        "    peers:\n      - host: b:8140\n"
        "    nodeName: obs-a\n"
        "    interval: 7\n"
    )
    cfg = parse_config_string(yaml, "").cluster_config
    mesh = cfg["observabilityMesh"]
    assert mesh["nodeName"] == "obs-a"
    assert mesh["interval"] == 7


# ---------------------------------------------------------------------------
# state.jobApi validation guards
# ---------------------------------------------------------------------------


def _state_yaml(extra):
    return "state:\n  path: /tmp/st\n  jobApi:\n    enabled: true\n" + extra


@pytest.mark.parametrize(
    "yaml, match",
    [
        pytest.param(
            _state_yaml("    maxValueBytes: -1\n"),
            "maxValueBytes must be >= 0",
            id="maxValueBytes-negative",
        ),
        pytest.param(
            _state_yaml("    maxArtifactBytes: -1\n"),
            "maxArtifactBytes must be >= 0",
            id="maxArtifactBytes-negative",
        ),
        pytest.param(
            _state_yaml("    listen: 'http://127.0.0.1:70000'\n"),
            "invalid port",
            id="listen-url-port-out-of-range",
        ),
        # a listen authority whose port is out of range makes urlparse.port
        # raise ValueError; the state builder turns that into a clean
        # ConfigError instead of letting it escape and permanently disable the
        # loopback endpoint.
        pytest.param(
            "state:\n  path: /x\n  jobApi:\n    listen: 127.0.0.1:70000\n",
            "invalid port",
            id="listen-bare-port-out-of-range",
        ),
    ],
)
def test_job_api_validation_guards(yaml, match):
    with pytest.raises(ConfigError, match=match):
        parse_config_string(yaml, "")


# ---------------------------------------------------------------------------
# web metrics / mcp cross-checks
# ---------------------------------------------------------------------------


def test_web_metrics_map_without_buckets_keeps_defaults():
    yaml = (
        "web:\n"
        "  listen:\n    - http://127.0.0.1:8080\n"
        "  metrics:\n    public: true\n"
    )
    conf = parse_config_string(yaml, "")
    assert conf.web_config["metrics"]["public"] is True


def test_mcp_act_with_read_only_warns_but_loads(caplog):
    yaml = (
        "web:\n  listen:\n    - http://127.0.0.1:8080\n"
        "mcp:\n  enabled: true\n"
        "  toolsets:\n    - observe\n    - act\n"
    )
    with caplog.at_level("WARNING", logger="cronstable.config"):
        conf = parse_config_string(yaml, "")
        config._validate_cross_sections(conf)
    assert conf.mcp_config["enabled"] is True
    assert "mutating tools stay suppressed" in caplog.text


# ---------------------------------------------------------------------------
# web.authTokens (scoped bearer tokens)
# ---------------------------------------------------------------------------


def test_web_auth_tokens_parse():
    yaml = (
        "web:\n  listen:\n    - http://127.0.0.1:8080\n"
        "  authTokens:\n"
        "    - label: phone\n"
        "      scopes:\n        - view\n        - control\n"
        "      value: secret-tok\n"
    )
    conf = parse_config_string(yaml, "")
    entries = conf.web_config["authTokens"]
    assert len(entries) == 1
    assert entries[0]["label"] == "phone"
    assert entries[0]["scopes"] == ["view", "control"]
    assert entries[0]["value"] == "secret-tok"


@pytest.mark.parametrize(
    "tokens_yaml",
    [
        pytest.param(
            "    - scopes:\n        - bogus\n      value: secret-tok\n",
            id="unknown-scope",
        ),
        # `scopes` is required on each entry (a scopeless token is
        # meaningless).
        pytest.param("    - value: secret-tok\n", id="missing-scopes"),
    ],
)
def test_web_auth_tokens_rejected(tokens_yaml):
    yaml = (
        "web:\n  listen:\n    - http://127.0.0.1:8080\n"
        "  authTokens:\n" + tokens_yaml
    )
    with pytest.raises(ConfigError):
        parse_config_string(yaml, "")


# ---------------------------------------------------------------------------
# web.anonymousScopes (opt-in public read-only access)
# ---------------------------------------------------------------------------

_ANON_TOKEN_YAML = (
    "web:\n  listen:\n    - http://127.0.0.1:8080\n"
    "  authTokens:\n"
    "    - label: public-viewer\n"
    "      scopes:\n        - view\n"
    "      value: secret-tok\n"
)


def test_web_anonymous_scopes_parse():
    conf = parse_config_string(
        _ANON_TOKEN_YAML + "  anonymousScopes:\n    - view\n", ""
    )
    assert conf.web_config["anonymousScopes"] == ["view"]


@pytest.mark.parametrize(
    "scope", [pytest.param("control"), pytest.param("approve")]
)
def test_web_anonymous_scopes_refuses_mutating_scopes(scope):
    # the schema itself is the gate: there is no anonymous path to a
    # mutating scope, so no downstream validator has to reason about one.
    with pytest.raises(ConfigError):
        parse_config_string(
            _ANON_TOKEN_YAML + "  anonymousScopes:\n    - " + scope + "\n", ""
        )


def test_web_anonymous_scopes_requires_a_configured_token():
    # with no token the web API installs no auth middleware and every
    # request already holds every scope, so the key would read as a
    # restriction while restricting nothing.
    yaml = (
        "web:\n  listen:\n    - http://127.0.0.1:8080\n"
        "  anonymousScopes:\n    - view\n"
    )
    with pytest.raises(ConfigError) as exc:
        parse_config_string(yaml, "")
    assert "anonymousScopes" in str(exc.value)
    assert "authTokens" in str(exc.value)


def test_web_anonymous_scopes_accepts_the_scalar_auth_token():
    yaml = (
        "web:\n  listen:\n    - http://127.0.0.1:8080\n"
        "  authToken:\n    value: secret-tok\n"
        "  anonymousScopes:\n    - view\n"
    )
    assert parse_config_string(yaml, "").web_config["anonymousScopes"] == [
        "view"
    ]


def test_web_anonymous_scopes_rejects_an_empty_list():
    with pytest.raises(ConfigError):
        parse_config_string(_ANON_TOKEN_YAML + "  anonymousScopes: []\n", "")


def test_web_auth_token_label_anonymous_is_refused():
    # /whoami and the pairing audit log use 'anonymous' for the
    # credential-less grant; a real token wearing the label would
    # masquerade as it there.
    yaml = (
        "web:\n  listen:\n    - http://127.0.0.1:8080\n"
        "  authTokens:\n"
        "    - label: anonymous\n"
        "      scopes:\n        - view\n"
        "      value: secret-tok\n"
    )
    with pytest.raises(ConfigError) as exc:
        parse_config_string(yaml, "")
    assert "reserved" in str(exc.value)


# ---------------------------------------------------------------------------
# pure helpers
# ---------------------------------------------------------------------------


def test_resolve_secret_unset_is_none():
    assert config._resolve_secret(None, "x") is None
    assert config._resolve_secret({}, "x") is None


def test_likely_self_fqdn_exact_match_is_not_degenerate():
    # an exact self-listing was already dropped by _is_self_listed; the
    # fuzzy FQDN heuristic must not re-flag it.
    assert (
        config._likely_self_fqdn("node1:8443", "0.0.0.0:8443", "node1")
        is False
    )


def test_is_local_listener_forms():
    assert config._is_local_listener("unix:///tmp/x.sock") is True
    assert config._is_local_listener("localhost:8080") is True
    assert config._is_local_listener("127.0.0.1:8080") is True
    # a hostname is not an IP literal: fails the loopback check closed
    assert config._is_local_listener("example.com:8080") is False


def test_listener_checks_read_a_host_as_the_socket_layer_does():
    # one reader, cronstable.netutil.ip_literal, for every spelling
    assert config._is_local_listener("http://[::1]:8080") is True
    assert config._loopback_ip_version("[::1]") == 6
    assert config._is_wildcard_host("[::]") is True
    # a short or hexadecimal form is an address on a host whose socket
    # layer reads it, and a name on any other
    short = _socket_layer("127.1") == {"127.0.0.1"}
    assert config._is_local_listener("http://127.1:8080") is short
    assert config._loopback_ip_version("127.1") == (4 if short else None)
    hexadecimal = _socket_layer("0x7f.0.0.1") == {"127.0.0.1"}
    assert config._is_local_listener("http://0x7f.0.0.1:8080") is hexadecimal
    assert config._is_wildcard_host("0") is (_socket_layer("0") == {"0.0.0.0"})
    # every address is no local one, and a name is neither
    assert config._is_local_listener("http://0.0.0.0:8080") is False
    assert config._is_local_listener("http://127.0.0.1.example:8080") is False
    assert config._loopback_ip_version("192.168.1.50") is None
    assert config._loopback_ip_version("localhost") is None
    assert config._is_wildcard_host("nas.local") is False


_JOB_API_LISTEN = "state:\n  path: /x\n  jobApi:\n    listen: http://{}:9000\n"
_MCP_LISTEN = "web:\n  listen:\n    - http://{}:8080\nmcp:\n  enabled: true\n"


def test_listener_checks_read_a_short_form_where_getaddrinfo_reads_it(
    monkeypatch,
):
    monkeypatch.setattr(netutil.socket, "getaddrinfo", _lenient_getaddrinfo)
    assert config._is_local_listener("http://127.1:8080") is True
    assert config._is_local_listener("http://0x7f.0.0.1:8080") is True
    assert config._loopback_ip_version("127.1") == 4
    assert config._is_wildcard_host("0") is True
    assert config._wildcard_listen_versions("0") == {4}
    assert config._is_self_listed("127.1:7946", "0:7946", "n")
    parse_config_string(_JOB_API_LISTEN.format("127.1"), "")
    local_mcp = parse_config_string(_MCP_LISTEN.format("127.1"), "")
    config._validate_cross_sections(local_mcp)


def test_loopback_checks_refuse_a_form_that_getaddrinfo_looks_up(monkeypatch):
    # a getaddrinfo that reads an address in the dotted quad alone: a bind
    # on that host resolves 127.1 as a hostname
    monkeypatch.setattr(netutil.socket, "getaddrinfo", _strict_getaddrinfo)
    assert netutil.ip_literal("127.1") is None
    assert config._is_local_listener("http://127.1:8080") is False
    assert config._is_local_listener("http://0x7f.0.0.1:8080") is False
    assert config._loopback_ip_version("127.1") is None
    with pytest.raises(ConfigError, match="'127.1' is not loopback"):
        parse_config_string(_JOB_API_LISTEN.format("127.1"), "")
    open_mcp = parse_config_string(_MCP_LISTEN.format("127.1"), "")
    with pytest.raises(ConfigError, match="without authentication"):
        config._validate_cross_sections(open_mcp)
    # a bare 0 is a name there too, so it is not a wildcard bind
    assert config._is_wildcard_host("0") is False
    assert config._wildcard_listen_versions("0") == frozenset()
    assert not config._is_self_listed("127.0.0.1:7946", "0:7946", "n")
    assert not config._is_self_listed("127.1:7946", "0.0.0.0:7946", "n")
    # the dotted quad is an address to every C library
    assert config._is_local_listener("http://127.0.0.1:8080") is True
    assert config._loopback_ip_version("127.0.0.1") == 4
    assert config._is_wildcard_host("0.0.0.0") is True
    assert config._wildcard_listen_versions("0.0.0.0") == {4}
    assert config._is_self_listed("127.0.0.1:7946", "0.0.0.0:7946", "n")
    parse_config_string(_JOB_API_LISTEN.format("127.0.0.1"), "")
    local_mcp = parse_config_string(_MCP_LISTEN.format("127.0.0.1"), "")
    config._validate_cross_sections(local_mcp)


@pytest.mark.parametrize(
    "host", ["0177.0.0.1", "0177.20.30.40", "0127.0.0.1", "010.0.0.1"]
)
def test_loopback_checks_refuse_a_host_that_binds_elsewhere(host):
    # a leading zero is octal to some calls of the socket layer and decimal
    # to others, and the C libraries differ in which
    bound = [ipaddress.ip_address(found) for found in _socket_layer(host)]
    if all(address.is_loopback for address in bound):
        pytest.skip("{} is no address beyond loopback here".format(host))
    assert config._is_local_listener("http://{}:8080".format(host)) is False
    assert config._loopback_ip_version(host) is None
    assert not config._is_self_listed(host + ":7946", "0.0.0.0:7946", "n")
    with pytest.raises(ConfigError, match="is not loopback"):
        parse_config_string(
            "state:\n  path: /x\n  jobApi:\n"
            "    listen: http://{}:9000\n".format(host),
            "",
        )
    open_mcp = parse_config_string(
        "web:\n  listen:\n    - http://{}:8080\n"
        "mcp:\n  enabled: true\n".format(host),
        "",
    )
    with pytest.raises(ConfigError, match="without authentication"):
        config._validate_cross_sections(open_mcp)


# ---------------------------------------------------------------------------
# include: per-section merge + conflicts
# ---------------------------------------------------------------------------

_CHILD_ALL = (
    "web:\n  listen:\n    - http://127.0.0.1:8080\n"
    "cluster:\n"
    "  listen: '0.0.0.0:8443'\n" + _TLS + "  peers:\n"
    "    - host: b:8443\n"
    "state:\n  path: /tmp/st\n"
    "mcp:\n  enabled: true\n"
    "logging:\n  version: 1\n"
)


def _write(path, text):
    path.write_text(text)
    return str(path)


def test_include_adopts_child_sections(tmp_path):
    _write(tmp_path / "child.yaml", _CHILD_ALL)
    parent = _write(tmp_path / "parent.yaml", "include:\n  - child.yaml\n")
    conf = config.parse_config_file(parent)
    assert conf.web_config is not None
    assert conf.cluster_config is not None
    assert conf.state_config is not None
    assert conf.mcp_config["enabled"] is True
    assert conf.logging_config is not None


@pytest.mark.parametrize(
    "section,inline",
    [
        ("web", "web:\n  listen:\n    - http://127.0.0.1:9090\n"),
        (
            "cluster",
            "cluster:\n"
            "  listen: '0.0.0.0:9443'\n" + _TLS + "  peers:\n"
            "    - host: c:9443\n",
        ),
        ("mcp", "mcp:\n  enabled: false\n"),
        ("logging", "logging:\n  version: 1\n"),
    ],
)
def test_include_duplicate_section_conflicts(tmp_path, section, inline):
    _write(tmp_path / "child.yaml", _CHILD_ALL)
    parent = _write(
        tmp_path / "parent.yaml", inline + "include:\n  - child.yaml\n"
    )
    with pytest.raises(
        ConfigError, match="multiple {} configs".format(section)
    ):
        config.parse_config_file(parent)


# ---------------------------------------------------------------------------
# directory loading: per-section conflicts + unreadable files
# ---------------------------------------------------------------------------


_CLUSTER_SECTION = (
    "cluster:\n"
    "  listen: '0.0.0.0:8443'\n" + _TLS + "  peers:\n"
    "    - host: b:8443\n"
)


@pytest.mark.parametrize(
    "section, text_a, text_b",
    [
        pytest.param(
            "web",
            "web:\n  listen:\n    - http://127.0.0.1:8080\n",
            "web:\n  listen:\n    - http://127.0.0.1:8081\n",
            id="web",
        ),
        pytest.param(
            "cluster", _CLUSTER_SECTION, _CLUSTER_SECTION, id="cluster"
        ),
        pytest.param(
            "mcp",
            "mcp:\n  enabled: true\n",
            "mcp:\n  enabled: false\n",
            id="mcp",
        ),
        pytest.param(
            "logging",
            "logging:\n  version: 1\n",
            "logging:\n  version: 1\n",
            id="logging",
        ),
    ],
)
def test_parse_config_dir_multiple_section_conflicts(
    tmp_path, section, text_a, text_b
):
    _write(tmp_path / "a.yaml", text_a)
    _write(tmp_path / "b.yaml", text_b)
    with pytest.raises(ConfigError, match="Multiple '{}'".format(section)):
        config.parse_config(str(tmp_path))


def test_parse_config_dir_records_oserror(tmp_path, monkeypatch):
    _write(tmp_path / "a.yaml", "jobs: []\n")
    real = config.parse_config_file

    def flaky(path, *args, **kwargs):
        if path.endswith("a.yaml"):
            raise OSError("disk on fire")
        return real(path, *args, **kwargs)

    monkeypatch.setattr(config, "parse_config_file", flaky)
    # the collected per-file errors surface as one aggregate ConfigError
    with pytest.raises(ConfigError, match="disk on fire"):
        config.parse_config(str(tmp_path))


# ---------------------------------------------------------------------------
# dag + state/etcd builder error branches
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "dag_dict, match",
    [
        # a launch field that JobConfig rejects (executionTimeout must be > 0)
        # surfaces wrapped with the dag/task context, not as a bare Job error.
        pytest.param(
            {
                "name": "d",
                "tasks": [
                    {"id": "t1", "command": "true", "executionTimeout": 0}
                ],
            },
            r"dag 'd': task 't1':",
            id="task-wraps-job-template-error",
        ),
        pytest.param(
            {"name": "d", "tasks": []},
            "needs at least one task",
            id="needs-at-least-one-task",
        ),
    ],
)
def test_dag_config_builder_errors(dag_dict, match):
    with pytest.raises(ConfigError, match=match):
        DagConfig(dag_dict)


def test_etcd_endpoints_must_be_non_empty():
    # an etcd cluster with an empty endpoints list has nothing to talk to.
    with pytest.raises(ConfigError, match="at least one URL"):
        config._build_etcd_cluster_config(
            {
                "backend": "etcd",
                "nodeName": "node-a",
                "etcd": {"endpoints": []},
            }
        )


# ---------------------------------------------------------------------------
# fuzzing findings: schedule-object token validation, _resolve_secret's
# except tuple, and strictyaml's bare-ValueError escape
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec, key",
    [
        ({"second": "0", "year": ""}, "year"),  # blank drops a column
        ({"minute": ""}, "minute"),
        ({"minute": " "}, "minute"),
        ({"minute": "0 12"}, "minute"),  # embedded space adds a column
        ({"dayOfWeek": "* 2030"}, "dayOfWeek"),  # would pin the YEAR
        ({"minute": "0\xa0"}, "minute"),  # NBSP: str.split() eats it too
        ({"minute": "0 "}, "minute"),
        ({"hour": "1\t2"}, "hour"),
    ],
)
def test_schedule_object_rejects_blank_or_split_values(spec, key):
    # the rendered line is re-read under a whitespace split, so a blank
    # value used to DELETE its column and an embedded space to ADD one --
    # silently shifting every later field (second: "0" + a leftover year:
    # turned "every second at :00" into "hourly at minute 0", a 60x rate
    # change with no error and no lint finding).
    with pytest.raises(ConfigError, match="schedule.{}".format(key)):
        config.schedule_object_to_crontab(spec)


def test_schedule_object_valid_forms_render_exactly_as_before():
    assert config.schedule_object_to_crontab({}) == "* * * * *"
    assert config.schedule_object_to_crontab({"minute": "*/5"}) == (
        "*/5 * * * *"
    )
    assert config.schedule_object_to_crontab({"second": "0"}) == (
        "0 * * * * * *"
    )
    assert config.schedule_object_to_crontab({"year": "2030"}) == (
        "* * * * * 2030"
    )
    assert (
        config.schedule_object_to_crontab({"second": "30", "year": "2030"})
        == "30 * * * * * 2030"
    )
    assert config.schedule_has_seconds({"second": "0"}) is True
    assert config.schedule_has_seconds({"minute": "5"}) is False


def test_blank_schedule_object_value_is_config_error_from_yaml():
    # reachable straight from a config file: a leftover `year:` with no
    # value used to silently retarget the second column into the minute
    # column; now it is a parse-time ConfigError naming the key.
    with pytest.raises(ConfigError, match="schedule.year"):
        parse_config_string(
            "jobs:\n"
            "  - name: heartbeat\n"
            "    command: echo tick\n"
            "    schedule:\n"
            '      second: "0"\n'
            "      year:\n",
            "",
        )


def test_resolve_secret_nul_and_surrogate_sources_are_config_errors():
    # open() raises ValueError for a NUL in the path and UnicodeEncodeError
    # for a lone surrogate; os.environ.get raises UnicodeEncodeError too.
    # None is an OSError, and on the per-fire job-secret staging path
    # anything but ConfigError crash-loops the daemon at every fire.
    with pytest.raises(ConfigError, match="fromFile could not be read"):
        config._resolve_secret({"name": "s", "fromFile": "a\x00b"}, "what")
    with pytest.raises(ConfigError, match="fromFile could not be read"):
        config._resolve_secret(
            {"name": "s", "fromFile": "/tmp/A\ud800.txt"}, "what"
        )
    # POSIX encodes environ to bytes, so a lone surrogate in the name fails
    # to encode; Windows environ is native UTF-16, where that name is merely
    # absent and the empty result fails closed on the same ConfigError path.
    with pytest.raises(
        ConfigError,
        match=(
            "resolved to an empty secret"
            if IS_WINDOWS
            else "fromEnvVar could not be read"
        ),
    ):
        config._resolve_secret({"name": "s", "fromEnvVar": "A\ud800B"}, "what")


@pytest.mark.parametrize(
    "yaml_escape_block",
    [
        # config-parse route, from a PURE-ASCII file via YAML \u escapes
        '    password:\n      fromFile: "/tmp/A\\uD800.txt"\n',
        '    password:\n      fromEnvVar: "A\\uD800B"\n',
        '    password:\n      fromFile: "a\\u0000b"\n',
    ],
)
def test_resolve_secret_yaml_escaped_sources_stay_config_errors(
    yaml_escape_block,
):
    yaml = (
        "cluster:\n  backend: etcd\n  etcd:\n"
        "    endpoints:\n      - https://127.0.0.1:2379\n"
        "    username: u\n" + yaml_escape_block
    )
    with pytest.raises(ConfigError):
        parse_config_string(yaml, "cronstable.yaml")


@pytest.mark.parametrize(
    "snippet, label",
    [
        ("    executionTimeout:\n", "empty Float"),
        ('    killTimeout: "."\n', "lone dot Float"),
        ('    saveLimit: "_"\n', "underscore Int"),
        ('    catchupJitterSeconds: "__"\n', "double underscore Int"),
    ],
)
def test_strictyaml_scalar_validator_valueerror_is_config_error(
    snippet, label
):
    # strictyaml's is_decimal/is_integer prefilters accept '', '.', '_' ...
    # which float()/int() then reject with a BARE ValueError -- previously
    # escaping parse_config_string entirely: a raw traceback at startup and
    # a 'please report this as a bug' log on every reload, for an ordinary
    # config typo.  ~26 Float()/Int() keys shared this escape.
    yaml = (
        "jobs:\n  - name: j\n    command: x\n"
        '    schedule: "* * * * *"\n' + snippet
    )
    with pytest.raises(ConfigError):
        parse_config_string(yaml, "t.yaml")


def test_control_character_in_config_is_config_error_not_attributeerror():
    # strictyaml's reader raises AttributeError (its ReaderError lacks
    # context_mark) for a control character in the file; it must surface as
    # ConfigError so a config-directory load reports the one bad file
    # instead of aborting wholesale.
    try:
        parse_config_string("jobs:\x07\n", "t.yaml")
    except ConfigError:
        pass  # the expected translation
    # any other exception type propagates and fails the test


@pytest.mark.parametrize(
    "text",
    [
        # fuzz/fuzz_config.py's inputs: strictyaml's constructor raises
        # TypeError for a sequence used as a mapping key, and for a comment
        # it cannot place.
        "web:\n  listen:\n    - http://126d\n  ? - http://254: 0\n",
        "web:\neprocessesw= eb:\neprocessesw= :\nbe:\n    #:\n  :\nbe:\n"
        "    #:\n    - Pp:aee\n",
        # the same key at the top level trips an assert instead
        "? - a\n: b\n",
    ],
    ids=["complex-key", "comment", "top-level-complex-key"],
)
def test_strictyaml_constructor_errors_are_config_errors(text):
    with pytest.raises(ConfigError):
        parse_config_string(text, "t.yaml")


# ---------------------------------------------------------------------------
# sla + onLate (per-job SLA thresholds and the late-report hook)
# ---------------------------------------------------------------------------


def _sla_job(snippet):
    conf = config.parse_config_string(
        "jobs:\n"
        "  - name: sla-job\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n' + snippet,
        "",
    )
    return conf.jobs[0]


def test_sla_defaults_off():
    job = _sla_job("")
    assert job.sla == {
        "maxTimeSinceSuccessSeconds": None,
        "lateAfterSeconds": None,
        "maxRuntimeSeconds": None,
    }


def test_sla_partial_block_merges_over_defaults():
    job = _sla_job("    sla:\n      lateAfterSeconds: 300\n")
    assert job.sla == {
        "maxTimeSinceSuccessSeconds": None,
        "lateAfterSeconds": 300,
        "maxRuntimeSeconds": None,
    }


def test_sla_all_keys_parse():
    job = _sla_job(
        "    sla:\n"
        "      maxTimeSinceSuccessSeconds: 86400\n"
        "      lateAfterSeconds: 300\n"
        "      maxRuntimeSeconds: 1200\n"
    )
    assert job.sla == {
        "maxTimeSinceSuccessSeconds": 86400,
        "lateAfterSeconds": 300,
        "maxRuntimeSeconds": 1200,
    }


def test_sla_empty_value_means_off():
    # the EmptyNone() arm: an empty scalar disables the check, matching
    # startingDeadlineSeconds
    job = _sla_job("    sla:\n      lateAfterSeconds:\n")
    assert job.sla["lateAfterSeconds"] is None


def test_sla_inherited_from_defaults_and_overridable():
    conf = config.parse_config_string(
        """
defaults:
  sla:
    maxTimeSinceSuccessSeconds: 3600

jobs:
  - name: inherits
    command: foo
    schedule: "* * * * *"
  - name: overrides
    command: bar
    schedule: "* * * * *"
    sla:
      maxTimeSinceSuccessSeconds: 60
      lateAfterSeconds: 30
""",
        "",
    )
    by_name = {j.name: j.sla for j in conf.jobs}
    assert by_name["inherits"] == {
        "maxTimeSinceSuccessSeconds": 3600,
        "lateAfterSeconds": None,
        "maxRuntimeSeconds": None,
    }
    assert by_name["overrides"] == {
        "maxTimeSinceSuccessSeconds": 60,
        "lateAfterSeconds": 30,
        "maxRuntimeSeconds": None,
    }


@pytest.mark.parametrize(
    "key",
    [
        "maxTimeSinceSuccessSeconds",
        "lateAfterSeconds",
        "maxRuntimeSeconds",
    ],
)
@pytest.mark.parametrize("value", [0, -5])
def test_sla_values_must_be_positive(key, value):
    with pytest.raises(ConfigError, match="sla.{} must be > 0".format(key)):
        _sla_job("    sla:\n      {}: {}\n".format(key, value))


def test_onlate_defaults_use_late_templates():
    report = config.DEFAULT_CONFIG["onLate"]["report"]
    assert report["mail"]["subject"] == config.DEFAULT_LATE_SUBJECT_TEMPLATE
    assert report["mail"]["body"] == config.DEFAULT_LATE_BODY_TEMPLATE
    assert report["webhook"]["body"] == (
        config.DEFAULT_LATE_WEBHOOK_BODY_TEMPLATE
    )
    assert report["sentry"]["fingerprint"] == [
        "cronstable",
        "sla",
        "{{ name }}",
    ]
    # everything else keeps the standard report defaults
    assert report["shell"] == config._REPORT_DEFAULTS["shell"]
    assert (
        report["mail"]["smtpPort"]
        == (config._REPORT_DEFAULTS["mail"]["smtpPort"])
    )
    # and the shared defaults were not repointed at the late templates
    assert config._REPORT_DEFAULTS["mail"]["subject"] == (
        config.DEFAULT_SUBJECT_TEMPLATE
    )


def test_onlate_report_defaults_not_aliased():
    # the onLate report block must be an independent object like the other
    # three, so mutating one cannot corrupt the others.
    job = _sla_job("")
    assert (
        job.onLate["report"]["sentry"]["fingerprint"]
        is not job.onFailure["report"]["sentry"]["fingerprint"]
    )
    assert (
        job.onLate["report"]["sentry"]["fingerprint"]
        is not job.onSuccess["report"]["sentry"]["fingerprint"]
    )


def test_onlate_report_merges_over_late_defaults():
    job = _sla_job(
        "    sla:\n"
        "      lateAfterSeconds: 300\n"
        "    onLate:\n"
        "      report:\n"
        "        mail:\n"
        "          from: example@foo.com\n"
        "          to: example@bar.com\n"
    )
    mail = job.onLate["report"]["mail"]
    assert mail["from"] == "example@foo.com"
    assert mail["to"] == "example@bar.com"
    # unset keys inherit the late-specific defaults
    assert mail["subject"] == config.DEFAULT_LATE_SUBJECT_TEMPLATE
    assert mail["body"] == config.DEFAULT_LATE_BODY_TEMPLATE


def test_sla_and_onlate_via_defaults_block():
    conf = config.parse_config_string(
        """
defaults:
  sla:
    lateAfterSeconds: 300
  onLate:
    report:
      mail:
        from: example@foo.com
        to: example@bar.com

jobs:
  - name: test
    command: foo
    schedule: "* * * * *"
""",
        "",
    )
    job = conf.jobs[0]
    assert job.sla["lateAfterSeconds"] == 300
    assert job.onLate["report"]["mail"]["to"] == "example@bar.com"


@pytest.mark.parametrize(
    "snippet",
    [
        "        sentry:\n          dsn:\n            value: https://k@e/1\n",
        (
            "        sentry:\n          dsn:\n"
            "            fromEnvVar: SENTRY_DSN\n"
        ),
        "        mail:\n          from: a@b.com\n          to: c@d.com\n",
        "        shell:\n          command: notify\n",
        "        webhook:\n          url:\n            value: https://h/x\n",
        "        webhook:\n          url:\n            fromFile: /run/hook\n",
    ],
)
def test_onlate_without_sla_is_rejected(snippet):
    # a configured onLate reporter with no sla thresholds would never fire;
    # that is a config mistake, not a silent no-op.
    with pytest.raises(ConfigError, match="onLate requires sla"):
        _sla_job("    onLate:\n      report:\n" + snippet)


def test_onlate_with_only_push_requires_sla():
    # push is a report destination like the other four, so an onLate that
    # enables only push and sets no sla threshold is the same dead hook.
    # It is its own test rather than a row in the list above because it is
    # the one destination that also has a cross-section validator: without
    # the sla check firing first, this config fails later and elsewhere,
    # with the "no push: section" message, which names the wrong mistake.
    with pytest.raises(ConfigError, match="onLate requires sla"):
        _sla_job(
            "    onLate:\n"
            "      report:\n"
            "        push:\n"
            "          enabled: true\n"
        )


def test_onlate_with_sla_is_accepted():
    job = _sla_job(
        "    sla:\n"
        "      maxRuntimeSeconds: 600\n"
        "    onLate:\n"
        "      report:\n"
        "        shell:\n"
        "          command: notify\n"
    )
    assert job.onLate["report"]["shell"]["command"] == "notify"
    assert job.sla["maxRuntimeSeconds"] == 600


def test_onlate_with_no_reporter_configured_needs_no_sla():
    # an onLate block whose reporters are all left at their null defaults
    # would never fire, so it does not demand an sla block (a defaults block
    # may carry an onLate skeleton that only some jobs activate).
    job = _sla_job(
        "    onLate:\n"
        "      report:\n"
        "        mail:\n"
        "          from:\n"
        "          to:\n"
    )
    assert job.sla["lateAfterSeconds"] is None


# --- mail tls and starttls ---------------------------------------------------

_MAIL_SENDER = "          from: a@b.com\n          to: c@d.com\n"


@pytest.mark.parametrize(
    "hook", ["onFailure", "onPermanentFailure", "onSuccess", "onLate"]
)
def test_mail_tls_with_starttls_is_rejected(hook):
    # The aiosmtplib client constructor refuses the pair, so every send fails
    with pytest.raises(
        ConfigError,
        match=r"Job sla-job: {}\.report\.mail sets both tls and "
        "starttls".format(hook),
    ):
        _sla_job(
            "    sla:\n"
            "      maxRuntimeSeconds: 600\n"
            "    {}:\n"
            "      report:\n"
            "        mail:\n".format(hook)
            + _MAIL_SENDER
            + "          tls: true\n"
            "          starttls: true\n"
        )


def _mail_job_over_defaults(defaults_key, job_keys):
    return parse_config_string(
        "defaults:\n"
        "  onFailure:\n"
        "    report:\n"
        "      mail:\n"
        "        from: a@b.com\n"
        "        to: c@d.com\n"
        "        {}: true\n"
        "jobs:\n"
        "  - name: backup\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n'
        "    onFailure:\n"
        "      report:\n"
        "        mail:\n".format(defaults_key)
        + _MAIL_SENDER
        + "".join("          {}\n".format(key) for key in job_keys),
        "",
    )


@pytest.mark.parametrize(
    "inherited, own", [("tls", "starttls"), ("starttls", "tls")]
)
def test_mail_tls_with_starttls_is_rejected_when_one_is_inherited(
    inherited, own
):
    with pytest.raises(
        ConfigError,
        match=r"Job backup: onFailure\.report\.mail sets both tls and "
        "starttls",
    ):
        _mail_job_over_defaults(inherited, ["{}: true".format(own)])


def test_mail_job_can_switch_off_an_inherited_tls():
    conf = _mail_job_over_defaults("tls", ["tls: false", "starttls: true"])
    mail = conf.jobs[0].onFailure["report"]["mail"]
    assert (mail["tls"], mail["starttls"]) == (False, True)


@pytest.mark.parametrize(
    "sender,recipient", [("", ""), ("a@b.com", ""), ("", "c@d.com")]
)
def test_mail_tls_with_starttls_is_accepted_while_mail_is_off(
    sender, recipient
):
    # without both from and to the reporter never connects
    job = _sla_job(
        "    onFailure:\n"
        "      report:\n"
        "        mail:\n"
        f"          from: {sender}\n"
        f"          to: {recipient}\n"
        "          tls: true\n"
        "          starttls: true\n"
    )
    assert job.onFailure["report"]["mail"]["tls"] is True


def test_mail_tls_with_starttls_is_rejected_on_dag_tasks():
    with pytest.raises(
        ConfigError,
        match=r"dag 'etl': task 'load': .*onFailure\.report\.mail sets "
        "both tls and starttls",
    ):
        parse_config_string(
            "defaults:\n"
            "  onFailure:\n"
            "    report:\n"
            "      mail:\n"
            "        from: a@b.com\n"
            "        to: c@d.com\n"
            "        tls: true\n"
            "dags:\n"
            "  - name: etl\n"
            "    tasks:\n"
            "      - id: load\n"
            "        command: echo hi\n"
            "        onFailure:\n"
            "          report:\n"
            "            mail:\n"
            "              from: a@b.com\n"
            "              to: c@d.com\n"
            "              starttls: true\n",
            "",
        )


def test_mail_tls_with_starttls_is_rejected_in_notify():
    with pytest.raises(
        ConfigError,
        match=r"notify\.report\.mail sets both tls and starttls",
    ):
        parse_config_string(
            "notify:\n"
            "  report:\n"
            "    mail:\n"
            "      from: a@b.com\n"
            "      to: c@d.com\n"
            "      tls: true\n"
            "      starttls: true\n",
            "",
        )


# --- mail login without tls or starttls --------------------------------------

_PLAIN_LOGIN = "mail reporting sends its SMTP login unencrypted"


def _plain_login_message(destination, username="alerts"):
    return (
        "{} to {} as {!r}, because tls and starttls are both false; set "
        "starttls: true if the server offers STARTTLS".format(
            _PLAIN_LOGIN, destination, username
        )
    )


def _login_mail(pad, password="value: hunter2", **keys):
    """A sending mail block with a login; ``keys`` override its fields.

    ``password`` is the source line under ``password:``. A ``None`` key or
    password is left out.
    """
    fields = {
        "from": "a@b.com",
        "to": "c@d.com",
        "smtpHost": "smtp.example.com",
        "smtpPort": "587",
        "username": "alerts",
    }
    fields.update(keys)
    text = pad + "mail:\n"
    for key, value in fields.items():
        if value is not None:
            text += "{}  {}: {}\n".format(pad, key, value)
    if password is not None:
        text += "{0}  password:\n{0}    {1}\n".format(pad, password)
    return text


def _login_jobs(*mails):
    """One job per mail block, each reporting onFailure with it."""
    return "jobs:\n" + "".join(
        "  - name: job{}\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n'
        "    onFailure:\n"
        "      report:\n".format(index) + mail
        for index, mail in enumerate(mails)
    )


def _plain_login_warnings(caplog, path):
    """The plaintext-login warnings one parse_config of ``path`` logs."""
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        config.parse_config(str(path))
    return [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith(_PLAIN_LOGIN)
    ]


def _plain_login_file(tmp_path, caplog, text):
    path = tmp_path / "cronstable.yaml"
    path.write_text(text, encoding="utf-8")
    return _plain_login_warnings(caplog, path)


@pytest.mark.parametrize(
    "source, secret",
    [
        ("value: hunter2", "hunter2"),
        ("fromEnvVar: SMTP_PASSWORD", "SMTP_PASSWORD"),
        ("fromFile: /run/secrets/smtp", "/run/secrets/smtp"),
    ],
    ids=["value", "fromEnvVar", "fromFile"],
)
def test_mail_login_without_tls_warns_once_for_inherited_defaults(
    tmp_path, caplog, source, secret
):
    text = (
        "defaults:\n  onFailure:\n    report:\n"
        + _login_mail("      ", password=source)
        + "jobs:\n"
        + "".join(
            "  - name: job{}\n"
            "    command: echo hi\n"
            '    schedule: "* * * * *"\n'.format(index)
            for index in range(3)
        )
    )
    warnings = _plain_login_file(tmp_path, caplog, text)
    assert warnings == [_plain_login_message("smtp.example.com:587")]
    assert secret not in caplog.text


@pytest.mark.parametrize(
    "second, destination, username",
    [
        ({"smtpHost": "mail2.example.com"}, "mail2.example.com:587", "alerts"),
        ({"smtpPort": "2525"}, "smtp.example.com:2525", "alerts"),
        ({"username": "backup"}, "smtp.example.com:587", "backup"),
    ],
    ids=["host", "port", "username"],
)
def test_mail_login_without_tls_warns_per_destination(
    tmp_path, caplog, second, destination, username
):
    text = _login_jobs(
        _login_mail("        "),
        _login_mail("        ", **second),
        _login_mail("        "),
    )
    assert _plain_login_file(tmp_path, caplog, text) == [
        _plain_login_message("smtp.example.com:587"),
        _plain_login_message(destination, username),
    ]


def test_mail_login_without_tls_compares_host_names_case_insensitively(
    tmp_path, caplog
):
    text = _login_jobs(
        _login_mail("        ", smtpHost="SMTP.Example.com"),
        _login_mail("        ", smtpHost="smtp.example.com."),
    )
    assert _plain_login_file(tmp_path, caplog, text) == [
        _plain_login_message("SMTP.Example.com:587")
    ]


@pytest.mark.parametrize(
    "host, destination",
    [
        ("10.0.0.5", "10.0.0.5:587"),
        ("'2001:db8::5'", "[2001:db8::5]:587"),
        # names are never resolved, so this counts as remote
        ("relay", "relay:587"),
    ],
)
def test_mail_login_without_tls_warns_for_a_remote_host(
    tmp_path, caplog, host, destination
):
    text = _login_jobs(_login_mail("        ", smtpHost=host))
    warnings = _plain_login_file(tmp_path, caplog, text)
    assert warnings == [_plain_login_message(destination)]


@pytest.mark.parametrize(
    "keys",
    [
        {"smtpHost": "localhost"},
        {"smtpHost": "LOCALHOST"},
        {"smtpHost": "localhost."},
        {"smtpHost": "127.0.0.1"},
        {"smtpHost": "127.3.4.5"},
        {"smtpHost": "'::1'"},
        {"smtpHost": None},
        {"tls": "true", "smtpPort": "465"},
        {"starttls": "true"},
        {"username": None},
        {"password": None},
        {"to": ""},
        {"from": ""},
    ],
    ids=[
        "localhost",
        "localhost-uppercase",
        "localhost-trailing-dot",
        "ipv4-loopback",
        "ipv4-loopback-range",
        "ipv6-loopback",
        "host-unset",
        "tls",
        "starttls",
        "no-username",
        "no-password",
        "mail-off-no-to",
        "mail-off-no-from",
    ],
)
def test_mail_login_without_tls_stays_quiet(tmp_path, caplog, keys):
    text = _login_jobs(_login_mail("        ", **keys))
    assert _plain_login_file(tmp_path, caplog, text) == []


@pytest.mark.parametrize(
    "hook", ["onFailure", "onPermanentFailure", "onSuccess", "onLate"]
)
def test_mail_login_without_tls_warns_for_every_report_hook(
    tmp_path, caplog, hook
):
    text = (
        "jobs:\n"
        "  - name: job\n"
        "    command: echo hi\n"
        '    schedule: "* * * * *"\n'
        "    sla:\n"
        "      maxRuntimeSeconds: 600\n"
        "    {}:\n"
        "      report:\n".format(hook) + _login_mail("        ")
    )
    warnings = _plain_login_file(tmp_path, caplog, text)
    assert warnings == [_plain_login_message("smtp.example.com:587")]


@pytest.mark.parametrize(
    "text",
    [
        "state:\n"
        "  path: /tmp/x\n"
        "dags:\n"
        "  - name: etl\n"
        "    tasks:\n"
        "      - id: load\n"
        "        command: echo hi\n"
        "        onFailure:\n"
        "          report:\n" + _login_mail(" " * 12),
        "state:\n"
        "  path: /tmp/x\n"
        "dags:\n"
        "  - name: etl\n"
        "    tasks:\n"
        "      - id: load\n"
        "        command: echo hi\n"
        "        onSuccess:\n"
        "          report:\n" + _login_mail(" " * 12),
        "notify:\n  report:\n" + _login_mail("    "),
    ],
    ids=["dag-task-onFailure", "dag-task-onSuccess", "notify"],
)
def test_mail_login_without_tls_warns_for_dag_tasks_and_notify(
    tmp_path, caplog, text
):
    warnings = _plain_login_file(tmp_path, caplog, text)
    assert warnings == [_plain_login_message("smtp.example.com:587")]


@pytest.mark.parametrize(
    "text",
    [
        # a DAG task sends only onFailure and onSuccess reports
        "defaults:\n"
        "  onPermanentFailure:\n"
        "    report:\n" + _login_mail("      ") + "state:\n"
        "  path: /tmp/x\n"
        "dags:\n"
        "  - name: etl\n"
        "    tasks:\n"
        "      - id: load\n"
        "        command: echo hi\n",
        # an approval gate starts no process, so it sends no report
        "state:\n"
        "  path: /tmp/x\n"
        "dags:\n"
        "  - name: etl\n"
        "    tasks:\n"
        "      - id: gate\n"
        "        type: approval\n"
        "        onFailure:\n"
        "          report:\n" + _login_mail(" " * 12),
    ],
    ids=["dag-task-onPermanentFailure", "approval-gate"],
)
def test_mail_login_without_tls_skips_reports_a_dag_never_sends(
    tmp_path, caplog, text
):
    assert _plain_login_file(tmp_path, caplog, text) == []


@pytest.mark.parametrize("layout", ["config-dir", "include"])
def test_mail_login_without_tls_warns_once_per_load(tmp_path, caplog, layout):
    defaults = "defaults:\n  onFailure:\n    report:\n" + _login_mail("      ")
    include = "include:\n  - 10-a.yaml\n" if layout == "include" else ""
    (tmp_path / "10-a.yaml").write_text(
        _job_text("a", "echo hi", defaults), encoding="utf-8"
    )
    (tmp_path / "20-b.yaml").write_text(
        _job_text("b", "echo hi", include + defaults), encoding="utf-8"
    )
    path = tmp_path / "20-b.yaml" if include else tmp_path
    expected = [_plain_login_message("smtp.example.com:587")]
    assert _plain_login_warnings(caplog, path) == expected
    # a reload parses again and warns once more
    assert _plain_login_warnings(caplog, path) == expected


# --- ${ENV} interpolation over the validated config document -----------------


def test_env_interp_basic_and_default(monkeypatch):
    monkeypatch.setenv("PORT", "9000")
    monkeypatch.delenv("BIND_HOST", raising=False)
    conf = config.parse_config_string(
        """
web:
  listen:
    - "0.0.0.0:${PORT}"
    - "${BIND_HOST:-127.0.0.1}:8080"
""",
        "test.yaml",
    )
    assert conf.web_config["listen"] == ["0.0.0.0:9000", "127.0.0.1:8080"]


def test_env_interp_in_job_scalar_fields(monkeypatch):
    monkeypatch.setenv("ENVNAME", "staging")
    monkeypatch.setenv("TZONE", "Europe/Berlin")
    conf = config.parse_config_string(
        """
jobs:
  - name: sync-${ENVNAME}
    command: echo hi
    schedule:
      minute: "*"
    timezone: ${TZONE}
""",
        "test.yaml",
    )
    job = conf.jobs[0]
    assert job.name == "sync-staging"
    assert str(job.timezone) == "Europe/Berlin"


def test_env_interp_skips_command_and_shell(monkeypatch):
    # A ${VAR} inside a job command or the shell interpreter belongs to the
    # runtime shell and must survive verbatim -- even when the variable is
    # unset (so it is never a load-time error either).
    monkeypatch.delenv("HOME_DIR", raising=False)
    monkeypatch.delenv("MY_SHELL", raising=False)
    conf = config.parse_config_string(
        """
jobs:
  - name: n
    shell: ${MY_SHELL}
    command:
      echo ${HOME_DIR}
    schedule:
      minute: "*"
""",
        "test.yaml",
    )
    job = conf.jobs[0]
    assert job.command == "echo ${HOME_DIR}"
    assert job.shell == "${MY_SHELL}"


def test_env_interp_skips_shell_reporter_command(monkeypatch):
    # The shell reporter runs a command too; the whole `report.shell` block is
    # left untouched, so an unset ${VAR} there is not a load-time error, while
    # a sibling webhook URL still expands.
    monkeypatch.setenv("HOOK", "abc123")
    monkeypatch.delenv("PAGER_CMD_ARG", raising=False)
    conf = config.parse_config_string(
        """
jobs:
  - name: n
    command: c
    schedule:
      minute: "*"
    onFailure:
      report:
        shell:
          command: page ${PAGER_CMD_ARG}
        webhook:
          url:
            value: https://hooks.example/${HOOK}
""",
        "test.yaml",
    )
    report = conf.jobs[0].onFailure["report"]
    assert report["shell"]["command"] == "page ${PAGER_CMD_ARG}"
    assert report["webhook"]["url"]["value"] == "https://hooks.example/abc123"


def test_env_interp_unset_without_default_raises_naming_key(monkeypatch):
    monkeypatch.delenv("NEEDED_PORT", raising=False)
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            """
web:
  listen:
    - "0.0.0.0:${NEEDED_PORT}"
""",
            "prod.yaml",
        )
    msg = str(exc.value)
    # names the missing variable, the config location, and the source file
    assert "NEEDED_PORT" in msg
    assert "web.listen[0]" in msg
    assert "prod.yaml" in msg


def test_env_interp_dollar_escape(monkeypatch):
    monkeypatch.setenv("X", "val")
    conf = config.parse_config_string(
        """
jobs:
  - name: n
    command: c
    schedule:
      minute: "*"
    streamPrefix: "$$5 and $${X} literal but ${X} expands"
""",
        "test.yaml",
    )
    assert conf.jobs[0].streamPrefix == "$5 and ${X} literal but val expands"


def test_env_interp_default_used_only_when_unset_or_empty(monkeypatch):
    # `:-` mirrors the shell: default when unset OR set-but-empty; a bare
    # ${VAR} on a set-but-empty variable expands to empty (never an error).
    monkeypatch.setenv("EMPTY", "")
    monkeypatch.setenv("SET", "here")
    conf = config.parse_config_string(
        """
jobs:
  - name: n
    command: c
    schedule:
      minute: "*"
    streamPrefix: "[${EMPTY}][${EMPTY:-fb}][${SET:-fb}]"
""",
        "test.yaml",
    )
    assert conf.jobs[0].streamPrefix == "[][fb][here]"


def test_env_interp_leaves_unbraced_and_malformed_literal(monkeypatch):
    # Only the braced forms are recognised; a bare $VAR, a lone $, and a
    # malformed ${...} are passed through untouched so pre-existing configs
    # that never used the syntax keep their exact values.
    monkeypatch.delenv("VAR", raising=False)
    conf = config.parse_config_string(
        """
jobs:
  - name: n
    command: c
    schedule:
      minute: "*"
    streamPrefix: "price $5, $VAR, ${unclosed and a{brace}"
""",
        "test.yaml",
    )
    assert (
        conf.jobs[0].streamPrefix == "price $5, $VAR, ${unclosed and a{brace}"
    )
    # A `${` followed by anything but a name (a digit, a `}`, a `-`, or a
    # `:-` with no name) is literal too, even with a `}` in reach.
    conf = config.parse_config_string(
        """
jobs:
  - name: n
    command: c
    schedule:
      minute: "*"
    streamPrefix: "${5} ${} ${-x} ${:-d}"
""",
        "test.yaml",
    )
    assert conf.jobs[0].streamPrefix == "${5} ${} ${-x} ${:-d}"


def test_env_interp_expands_state_path_and_include_path(monkeypatch, tmp_path):
    # A whole section (state.path) and an include path can both come from the
    # environment; the included file is resolved after expansion.
    monkeypatch.setenv("STATE_DIR", str(tmp_path / "state"))
    (tmp_path / "extra.yaml").write_text(
        "jobs:\n  - name: extra\n    command: c\n    schedule:\n"
        "      minute: '*'\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("EXTRA", "extra.yaml")
    main = tmp_path / "main.yaml"
    main.write_text(
        "state:\n  path: ${STATE_DIR}\ninclude:\n  - ${EXTRA}\n"
        "jobs:\n  - name: inline\n    command: c\n    schedule:\n"
        "      minute: '*'\n",
        encoding="utf-8",
    )
    conf = config.parse_config(str(main))
    assert conf.state_config["path"] == str(tmp_path / "state")
    assert sorted(j.name for j in conf.jobs) == ["extra", "inline"]


def test_env_interp_empty_config_is_noop(monkeypatch):
    assert config.parse_config_string("", "test.yaml").jobs == []


def test_env_interp_skips_logging_section(monkeypatch):
    # The `logging` section is handed to logging.config.dictConfig verbatim; a
    # `$`-style formatter legitimately writes ${asctime}/${message} in its
    # format string, so the whole section must be left untouched (not treated
    # as unset environment variables, which would fail an otherwise valid
    # config to load).
    monkeypatch.delenv("asctime", raising=False)
    monkeypatch.delenv("message", raising=False)
    conf = config.parse_config_string(
        """
logging:
  version: 1
  formatters:
    tmpl:
      style: "$"
      format: "${asctime} ${levelname} ${message}"
  root:
    level: INFO
jobs:
  - name: j
    command: c
    schedule:
      minute: "*"
""",
        "test.yaml",
    )
    fmt = conf.logging_config["formatters"]["tmpl"]["format"]
    assert fmt == "${asctime} ${levelname} ${message}"


def test_env_interp_in_defaults_block_inherited(monkeypatch):
    # A ${VAR} in a `defaults:` value expands and is inherited by jobs; the
    # `shell` default is skipped like any other shell field.
    monkeypatch.setenv("PREFIX", "east-")
    conf = config.parse_config_string(
        """
defaults:
  streamPrefix: ${PREFIX}
jobs:
  - name: j
    command: c
    schedule:
      minute: "*"
""",
        "test.yaml",
    )
    assert conf.jobs[0].streamPrefix == "east-"


def test_env_interp_skips_dag_task_command(monkeypatch):
    monkeypatch.setenv("TID", "load")
    monkeypatch.delenv("TASK_ARG", raising=False)
    conf = config.parse_config_string(
        """
state:
  path: /tmp/st
  jobApi:
    enabled: true
dags:
  - name: d
    schedule:
      minute: "*"
    tasks:
      - id: t-${TID}
        command: run ${TASK_ARG}
""",
        "test.yaml",
    )
    task = conf.dags[0].tasks[0]
    assert task.id == "t-load"
    assert task.job_template.command == "run ${TASK_ARG}"


def test_env_interp_expanded_value_feeds_section_validator(monkeypatch):
    # Expansion runs before the section builders, so an interpolated value that
    # is invalid is rejected by the normal validator (here: an empty state
    # path), not silently accepted.
    monkeypatch.setenv("SDIR", "")
    with pytest.raises(ConfigError, match="state.path is required"):
        config.parse_config_string("state:\n  path: ${SDIR}\n", "test.yaml")


def test_env_interp_unterminated_default_is_linear_not_quadratic():
    # A value carrying many unterminated ``${x:-`` fragments made the old
    # re.sub restart its ``[^}]*`` default scan to end-of-string at every
    # ``${`` offset: O(n^2), a config-load / --validate-config / hot-reload
    # stall.  The hand-written scanner keeps it amortised linear; assert via
    # growth ratio (4x runtime per 2x input for the quadratic scan, ~2x for
    # the linear one) rather than wall-clock.  One sample of a few
    # milliseconds can absorb a scheduler stall on a shared CI runner, so
    # each size keeps its best of five interleaved runs, and an 8x input gap
    # keeps linear (~8x) far from quadratic (~64x).
    import time

    # unterminated (no closing ``}``): every fragment is left verbatim, and a
    # leading ``}`` sitting *behind* the fragments must not rescue the match.
    assert config._interpolate_env_value("${a:-" * 40, "p", "loc") == (
        "${a:-" * 40
    )
    assert config._interpolate_env_value("}" + "${a:-" * 40, "p", "loc") == (
        "}" + "${a:-" * 40
    )
    values = ["${a:-" * n for n in (8_000, 64_000)]
    timings = [float("inf")] * len(values)
    for _ in range(5):
        for i, value in enumerate(values):
            started = time.perf_counter()
            config._interpolate_env_value(value, "p", "loc")
            timings[i] = min(timings[i], time.perf_counter() - started)
    assert timings[1] < timings[0] * 24, timings


def test_env_interp_skip_is_structural_not_by_key_name(monkeypatch):
    # command/shell/logging are skipped only where they are runtime-shell or
    # logging.config territory (a job/task field, a shell reporter block, the
    # top-level logging section).  The very same names as user-chosen keys in
    # an arbitrary-key map (web.headers here) are ordinary values and must
    # interpolate like any other.
    monkeypatch.setenv("HDR", "expanded")
    conf = config.parse_config_string(
        "web:\n"
        "  listen:\n"
        '    - "127.0.0.1:8080"\n'
        "  headers:\n"
        '    command: "c=${HDR}"\n'
        '    shell: "s=${HDR}"\n'
        '    logging: "l=${HDR}"\n'
        '    normal: "n=${HDR}"\n',
        "test.yaml",
    )
    assert conf.web_config["headers"] == {
        "command": "c=expanded",
        "shell": "s=expanded",
        "logging": "l=expanded",
        "normal": "n=expanded",
    }


def test_env_interp_in_reporter_value_maps(monkeypatch):
    # Inside a report block only the shell reporter sub-block is skipped; a
    # webhook header or a sentry extra keyed command/shell still interpolates.
    monkeypatch.setenv("TOK", "xyz")
    conf = config.parse_config_string(
        "jobs:\n"
        "  - name: n\n"
        "    command: c\n"
        "    schedule:\n"
        '      minute: "*"\n'
        "    onFailure:\n"
        "      report:\n"
        "        webhook:\n"
        "          url:\n"
        "            value: https://h/x\n"
        "          headers:\n"
        '            command: "Bearer ${TOK}"\n'
        "        sentry:\n"
        "          dsn:\n"
        "            value: https://k@o/1\n"
        "          extra:\n"
        '            shell: "ctx-${TOK}"\n',
        "test.yaml",
    )
    report = conf.jobs[0].onFailure["report"]
    assert report["webhook"]["headers"]["command"] == "Bearer xyz"
    assert report["sentry"]["extra"]["shell"] == "ctx-xyz"


def test_env_interp_unset_under_value_map_key_named_shell_fails_fast(
    monkeypatch,
):
    # The over-broad skip used to swallow an unset ${VAR} under a header keyed
    # ``shell``; it now fail-fasts like any other value, naming the location.
    monkeypatch.delenv("MISSING", raising=False)
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            "web:\n"
            "  listen:\n"
            '    - "127.0.0.1:8080"\n'
            "  headers:\n"
            '    shell: "${MISSING}"\n',
            "prod.yaml",
        )
    msg = str(exc.value)
    assert "MISSING" in msg
    assert "web.headers.shell" in msg
    assert "prod.yaml" in msg


def test_env_interp_hostile_timezone_raises_configerror_not_oserror(
    monkeypatch,
):
    # ${ENV} interpolation lets an environment value flow into `timezone`;
    # an over-long / OS-invalid component makes ZoneInfo raise OSError
    # (ENAMETOOLONG / EINVAL), which _resolve_timezone must surface as a
    # ConfigError so config load only ever fails with ConfigError (never a raw
    # traceback that crashes startup / a hot-reload tick).
    monkeypatch.setenv("TZ_FROM_ENV", "A" * 4096)
    with pytest.raises(ConfigError, match="unknown timezone"):
        config.parse_config_string(
            "jobs:\n"
            "  - name: n\n"
            "    command: c\n"
            "    schedule:\n"
            '      minute: "*"\n'
            "    timezone: ${TZ_FROM_ENV}\n",
            "test.yaml",
        )


def test_duplicate_job_names_rejected(tmp_path):
    # the scheduler tracks jobs by name (concurrency, pause state, run
    # history), so of two same-named jobs only the last would ever run,
    # silently; the assembled config refuses the collision instead.
    cfg = tmp_path / "dup.yaml"
    cfg.write_text(
        "jobs:\n"
        "  - name: backup\n"
        '    schedule: "0 1 * * *"\n'
        "    command: echo one\n"
        "  - name: backup\n"
        '    schedule: "0 2 * * *"\n'
        "    command: echo two\n"
    )
    with pytest.raises(ConfigError) as exc:
        config.parse_config(str(cfg))
    assert "duplicate job name" in str(exc.value)
    assert "backup" in str(exc.value)


_DAG_X = """
dags:
  - name: x
    schedule: "0 1 * * *"
    tasks:
      - id: a
        command: echo a
"""


@pytest.mark.parametrize("enabled", [True, False])
def test_job_name_colliding_with_dag_schedule_rejected(enabled):
    dag_section = _DAG_X.replace(
        "  - name: x", "  - name: x\n    enabled: " + str(enabled).lower()
    )
    with pytest.raises(ConfigError) as exc:
        config.parse_config_string(
            "jobs:\n"
            "  - name: 'dag:x'\n"
            '    schedule: "0 1 * * *"\n'
            "    command: echo one\n" + dag_section,
            "test.yaml",
        )
    assert "'dag:x'" in str(exc.value)
    assert "schedule of dag 'x'" in str(exc.value)
    assert "rename" in str(exc.value)


@pytest.mark.parametrize("name", ["dagx", "mydag:x", "dag:x", "dag:"])
def test_job_name_without_dag_schedule_collision_loads(name):
    conf = config.parse_config_string(
        "jobs:\n"
        "  - name: '{}'\n"
        '    schedule: "0 1 * * *"\n'
        "    command: echo one\n".format(name),
        "test.yaml",
    )
    assert conf.jobs[0].name == name


@pytest.mark.parametrize(
    "dag_section",
    [
        _DAG_X.replace("name: x", "name: other"),
        _DAG_X.replace('    schedule: "0 1 * * *"\n', ""),
    ],
    ids=["different-name", "manual-dag"],
)
def test_prefixed_job_with_unrelated_dag_loads(dag_section):
    conf = config.parse_config_string(
        "jobs:\n  - name: 'dag:x'\n    command: echo ok\n"
        '    schedule: "0 1 * * *"\n' + dag_section,
        "test.yaml",
    )
    assert conf.jobs[0].name == "dag:x"


def test_classic_crontab_named_dag_keeps_its_job_identity(tmp_path):
    path = tmp_path / "dag"
    path.write_text("* * * * * echo ok\n", encoding="utf-8")
    assert config.parse_config(str(path)).jobs[0].name == "dag:1"


@pytest.mark.parametrize("assembly", ["directory", "include"])
def test_dag_schedule_collision_across_files_rejected(tmp_path, assembly):
    jobs = tmp_path / "jobs.yaml"
    jobs.write_text(
        "jobs:\n  - name: 'dag:x'\n    command: echo ok\n"
        '    schedule: "0 1 * * *"\n',
        encoding="utf-8",
    )
    dags = tmp_path / "dags.yaml"
    dags.write_text(_DAG_X, encoding="utf-8")
    if assembly == "include":
        parent = tmp_path / "config.yaml"
        parent.write_text(
            "include:\n  - jobs.yaml\n  - dags.yaml\n", encoding="utf-8"
        )
    else:
        parent = tmp_path
    with pytest.raises(ConfigError, match="schedule of dag 'x'"):
        config.parse_config(str(parent))


def test_classic_crontab_dag_schedule_collision_names_the_source_fix(tmp_path):
    (tmp_path / "dag").write_text("* * * * * echo ok\n", encoding="utf-8")
    (tmp_path / "dags.yaml").write_text(
        "include:\n  - dag\n" + _DAG_X.replace("name: x", "name: '1'"),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="rename its source file"):
        config.parse_config(str(tmp_path))


# ---------------------------------------------------------------------------
# report.eventlog (the Windows Event Log reporter)
# ---------------------------------------------------------------------------

_EVENTLOG_JOB = """
jobs:
  - name: el
    command: echo hi
    schedule: "* * * * *"
    onFailure:
      report:
        eventlog:
          enabled: {enabled}
          source: {source}
"""


def _eventlog_conf(tmp_path, source="cronstable", enabled="true"):
    """Parse through parse_config, the only entry point that runs the
    cross-section validators the eventlog checks live in."""
    (tmp_path / "jobs.yaml").write_text(
        _EVENTLOG_JOB.format(enabled=enabled, source=source), encoding="utf-8"
    )
    return config.parse_config(str(tmp_path))


def test_eventlog_report_defaults():
    job = config.parse_config_string(
        "jobs:\n  - name: a\n    command: x\n    schedule: '* * * * *'\n", ""
    ).jobs[0]
    for hook in ("onFailure", "onPermanentFailure", "onSuccess", "onLate"):
        assert getattr(job, hook)["report"]["eventlog"] == {
            "enabled": False,
            "source": "cronstable",
            "includeOutput": False,
        }


@pytest.mark.parametrize(
    "source", ["''", r"'a\b'", "'a/b'", "Application", "security"]
)
def test_eventlog_source_rejects_a_separator_or_a_log_name(source, tmp_path):
    # the source names a registry key UNDER a log, so a path separator
    # addresses something else, and the three log names are not source names
    # at all (Security additionally needs a privilege the daemon lacks).
    with pytest.raises(ConfigError, match="report.eventlog.source"):
        _eventlog_conf(tmp_path, source=source)


def test_eventlog_source_is_validated_on_dag_task_templates(tmp_path):
    # the walker once covered jobs and notify only, so a source refused on
    # a job loaded clean on a DAG task template and only failed at runtime
    (tmp_path / "jobs.yaml").write_text(
        """
state:
  path: /tmp/x
dags:
  - name: pipe
    schedule: "* * * * *"
    tasks:
      - id: a
        command: foo
        onFailure:
          report:
            eventlog:
              enabled: true
              source: Application
""",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="dag pipe task a"):
        config.parse_config(str(tmp_path))


def test_eventlog_source_is_ignored_in_a_disabled_block(tmp_path):
    # `source` carries a default into every report block of every hook, so
    # inspecting disabled blocks would let a stray value in a block nobody
    # turned on refuse the whole configuration.
    conf = _eventlog_conf(tmp_path, source="Application", enabled="false")
    assert conf.jobs[0].onFailure["report"]["eventlog"]["enabled"] is False


def test_eventlog_on_posix_warns_once_naming_every_user(
    tmp_path, caplog, monkeypatch
):
    monkeypatch.setattr(config.platform, "IS_WINDOWS", False)
    with caplog.at_level(logging.WARNING):
        _eventlog_conf(tmp_path)
    warnings = [
        r for r in caplog.records if "report.eventlog is enabled" in r.message
    ]
    assert len(warnings) == 1
    assert "job el" in warnings[0].getMessage()


def test_eventlog_on_windows_stays_quiet(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr(config.platform, "IS_WINDOWS", True)
    with caplog.at_level(logging.WARNING):
        _eventlog_conf(tmp_path)
    assert "report.eventlog is enabled" not in caplog.text


def test_onlate_with_only_eventlog_requires_sla():
    with pytest.raises(ConfigError, match="onLate requires sla"):
        _sla_job(
            "    onLate:\n"
            "      report:\n"
            "        eventlog:\n"
            "          enabled: true\n"
        )

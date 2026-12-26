"""Test failures between release preparation, builds, and publication."""

import hashlib
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess
import tarfile
from pathlib import Path

import pytest
from packaging.requirements import Requirement
from strictyaml.ruamel import YAML

ROOT = Path(__file__).resolve().parents[2]


def load(name):
    spec = importlib.util.spec_from_file_location(
        name, ROOT / ".github/scripts" / (name + ".py")
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def workflow(name="release"):
    return YAML(typ="safe").load(
        (ROOT / f".github/workflows/{name}.yml").read_text()
    )


def ancestors(jobs, name):
    needs = jobs[name].get("needs", [])
    if isinstance(needs, str):
        needs = [needs]
    return set(needs).union(*(ancestors(jobs, n) for n in needs))


def test_binary_crypto_policy_accepts_the_security_floor():
    floor = (ROOT / "pyinstaller/requirements/cryptography.txt").read_text()
    jobs = workflow()["jobs"]
    for name in (
        "binaries-macos",
        "binaries-macos-experimental",
        "binaries-windows",
    ):
        for row in jobs[name]["strategy"]["matrix"]["include"]:
            source_only = (
                name.startswith("binaries-macos") and row["arch"] != "arm64"
            ) or (
                name == "binaries-windows" and row["arch"] in ("i686", "arm64")
            )
            assert row["pq"] == ("soft" if source_only else "hard")
            assert bool(row.get("pq_src")) == source_only
            spec = Requirement(floor.strip() + row.get("pqcap", ""))
            assert "50.0.2" in spec.specifier, (name, row)
            assert "48.0.1" not in spec.specifier, (name, row)
            if name == "binaries-windows" and source_only:
                arch = "x86" if row["arch"] == "i686" else "arm64"
                target = "i686" if row["arch"] == "i686" else "aarch64"
                assert row["pq_vcpkg_triplet"] == f"{arch}-windows-static"
                assert row["pq_rust_target"] == f"{target}-pc-windows-msvc"


@pytest.mark.parametrize(
    "installed,failures",
    [(True, 5), (False, 0), (False, 2), (False, 5)],
)
def test_netbsd_package_download_retries_preserve_failures(
    installed, failures
):
    shell = shutil.which("bash")
    if os.name == "nt":
        shell = str(Path(os.environ["ProgramFiles"]) / "Git/bin/bash.exe")
    if shell is None or not Path(shell).is_file():
        pytest.skip("Bash required for the NetBSD package setup harness")
    step = next(
        s
        for s in workflow()["jobs"]["binaries-netbsd"]["steps"]
        if s.get("uses", "").startswith("vmactions/netbsd-vm@")
    )
    prepare = step["with"]["prepare"].replace("/usr/sbin/pkg_", "pkg_")
    prelude = """
attempts=0
pkg_info() {
    if [ "$2" = rust ]; then
        [ "$RUST_INSTALLED" = 1 ]
    else
        return 0
    fi
}
pkg_add() {
    [ "$1" = rust ] || return 2
    attempts=$((attempts + 1))
    echo "INSTALL:$1:$attempts"
    [ "$attempts" -gt "$FAILURES" ]
}
sleep() { echo "DELAY:$1"; }
"""
    result = subprocess.run(
        [shell, "-c", prelude + prepare],
        cwd=ROOT,
        env={
            **os.environ,
            "RUST_INSTALLED": str(int(installed)),
            "FAILURES": str(failures),
        },
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert (result.returncode == 0) == (installed or failures < 5), (
        result.stdout + result.stderr
    )
    expected_attempts = 0 if installed else min(failures + 1, 5)
    assert result.stdout.count("INSTALL:rust:") == expected_attempts
    assert result.stdout.count("DELAY:") == max(expected_attempts - 1, 0)
    if result.returncode:
        assert "still failing after 5 attempts" in result.stderr


@pytest.mark.parametrize(
    "failures,stalled,digest_ok",
    [
        (0, False, True),
        (2, False, True),
        (5, False, True),
        (0, False, False),
        (1, True, True),
        (5, True, True),
    ],
)
def test_workflow_lint_runs_a_pinned_binary_fetched_with_retries(
    failures, stalled, digest_ok, tmp_path
):
    # Every test job needs tox-static, so a download that fails once, or a
    # registry that rate-limits an image pull, would skip the whole suite.
    shell = shutil.which("bash")
    if os.name == "nt":
        shell = str(Path(os.environ["ProgramFiles"]) / "Git/bin/bash.exe")
    if shell is None or not Path(shell).is_file():
        pytest.skip("Bash required for the workflow lint harness")
    job = workflow()["jobs"]["tox-static"]
    step = next(
        s for s in job["steps"] if s.get("name") == "Validate workflow syntax"
    )
    assert "docker" not in step["run"]
    version = step["env"]["ACTIONLINT_VERSION"]
    digest = step["env"]["ACTIONLINT_SHA256"]
    assert re.fullmatch(r"[0-9a-f]{64}", digest)
    temp = tmp_path.as_posix()
    # The stubs stand in for the network, the digest check, and the
    # archive: `tar` leaves a script that reports how the linter is called.
    # A stalled `curl` returns only when its time limit runs out. With no
    # limit, it waits until the job timeout cancels the step. The stub
    # reports that case as a hang and ends the script.
    prelude = r"""
attempts=0
curl() {
    attempts=$((attempts + 1))
    limit=
    url=
    for arg in "$@"; do
        if [ "$url" = --max-time ]; then limit=$arg; fi
        url=$arg
    done
    echo "FETCH:$attempts:$url"
    if [ "$STALLED" = 1 ] && [ "$attempts" -le "$FAILURES" ]; then
        if [ -z "$limit" ]; then
            echo "HANG:$attempts"
            exit 1
        fi
        echo "LIMIT:$limit"
    fi
    [ "$attempts" -gt "$FAILURES" ]
}
sha256sum() {
    read -r line
    echo "VERIFY:$line"
    [ "$DIGEST_OK" = 1 ]
}
tar() {
    printf '#!/bin/sh\necho "RUN:$*"\n' > "$RUNNER_TEMP/actionlint"
    chmod +x "$RUNNER_TEMP/actionlint"
}
sleep() { echo "DELAY:$1"; }
"""
    result = subprocess.run(
        [shell, "-c", prelude + step["run"]],
        cwd=ROOT,
        env={
            **os.environ,
            **step["env"],
            "RUNNER_TEMP": temp,
            "FAILURES": str(failures),
            "STALLED": str(int(stalled)),
            "DIGEST_OK": str(int(digest_ok)),
        },
        capture_output=True,
        text=True,
        timeout=30,
    )
    # Every attempt has a time limit, so a stalled one fails and the retry
    # handles it like any other failed attempt.
    assert "HANG:" not in result.stdout, result.stdout + result.stderr
    fetched = failures < 5
    assert (result.returncode == 0) == (fetched and digest_ok), (
        result.stdout + result.stderr
    )
    out = result.stdout.splitlines()
    url = (
        "https://github.com/rhysd/actionlint/releases/download/"
        f"v{version}/actionlint_{version}_linux_amd64.tar.gz"
    )
    expected_attempts = min(failures + 1, 5)
    assert [line for line in out if line.startswith("FETCH:")] == [
        f"FETCH:{n}:{url}" for n in range(1, expected_attempts + 1)
    ]
    assert result.stdout.count("DELAY:") == expected_attempts - 1
    # A stalled attempt lasts for its whole time limit. The limits and the
    # delays between attempts fit inside the job timeout with two minutes
    # to spare for the checkout and the steps after this one, so a download
    # that stalls on every attempt ends with the retry error.
    limits = [float(line[6:]) for line in out if line.startswith("LIMIT:")]
    delays = [float(line[6:]) for line in out if line.startswith("DELAY:")]
    assert len(limits) == (failures if stalled else 0)
    assert sum(limits) + sum(delays) <= job["timeout-minutes"] * 60 - 120
    # The digest check sees the pinned digest and the downloaded archive,
    # and only a download that succeeded reaches it.
    assert [line for line in out if line.startswith("VERIFY:")] == (
        [f"VERIFY:{digest}  {temp}/actionlint.tar.gz"] if fetched else []
    )
    # The linter runs once, and never on an archive that failed its
    # download or its digest check.
    runs = [line for line in out if line.startswith("RUN:")]
    assert len(runs) == (1 if fetched and digest_ok else 0)
    if not fetched:
        assert "still failing after 5 attempts" in result.stderr


# GitHub cancels a job that sets no timeout-minutes after six hours.
DEFAULT_JOB_MINUTES = 360
# No step uses wget or a PowerShell downloader. A step that starts to use
# one first needs its stall flags in stalled_seconds.
DOWNLOADERS = (
    "curl",
    "fetch",
    "ftp",
    "wget",
    "Invoke-WebRequest",
    "iwr",
    "Invoke-RestMethod",
    "irm",
)


def strings(node):
    if isinstance(node, str):
        yield node
    elif isinstance(node, dict):
        for value in node.values():
            yield from strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from strings(value)


def workflow_jobs():
    """Return every job of every workflow, keyed by file and job name."""
    return {
        (path, job): body
        for path in sorted((ROOT / ".github/workflows").glob("*.yml"))
        for job, body in workflow(path.stem)["jobs"].items()
    }


def downloads(jobs):
    """Yield each downloader call in a script, an action, or a workflow.

    Each item holds the file, the job (None outside a workflow), the
    command with only its `retry` wrapper, the tool, and the tool's
    arguments.
    """
    github = ROOT / ".github"
    texts = [
        (path, None, path.read_text(encoding="utf-8"))
        for path in sorted(github.glob("scripts/*.sh"))
        + sorted(github.glob("scripts/*.ps1"))
    ]
    for path in sorted(github.glob("actions/*/action.yml")):
        action = YAML(typ="safe").load(path.read_text(encoding="utf-8"))
        texts += [(path, None, text) for text in strings(action)]
    for (path, job), body in jobs.items():
        texts += [(path, job, text) for text in strings(body)]
    keywords = (
        *("if", "then", "else", "elif", "do", "while", "until"),
        *("!", "{", "(", "time", "exec", "command"),
    )
    for path, job, text in texts:
        for line in text.replace("\\\n", " ").splitlines():
            if line.lstrip().startswith("#"):
                continue
            for command in re.split(r"&&|\|\||[;|`]|\$\(", line):
                words = command.split()
                while words and words[0] in keywords:
                    del words[0]
                retry = words[:2] if words[:1] == ["retry"] else []
                words = words[len(retry) :]
                # An assignment, a variable, or `sudo` or `env` with its
                # options can come before the tool.
                while words and (
                    "=" in words[0]
                    or words[0].startswith(("$", "-"))
                    or words[0] in ("sudo", "env")
                ):
                    del words[0]
                if not words:
                    continue
                # A step can name the tool with a directory or as curl.exe.
                # The command carries the bare name, so the stubs of the
                # stalled download harness stand in for it.
                words[0] = words[0].rsplit("/", 1)[-1].removesuffix(".exe")
                if words[0] not in DOWNLOADERS:
                    continue
                # A probe of a service on the runner is not a download.
                if re.search(r"://(127\.0\.0\.1|localhost)[:/]", command):
                    continue
                yield path, job, " ".join(retry + words), words[0], words[1:]


def stalled_seconds(tool, args):
    """Return the longest that one call waits on a transfer that stalls.

    None means that the call has no limit: it waits until the job timeout
    cancels the step, so no retry ever runs.
    """
    # Each word maps to the word after it, so a flag maps to its value.
    value = dict(zip(args, args[1:], strict=False))
    if tool == "curl":
        detector = ("--connect-timeout", "--speed-limit", "--speed-time")
        if "--max-time" in value:
            attempt = float(value["--max-time"])
        elif all(flag in value for flag in detector):
            # curl averages the speed over five seconds, so up to six
            # seconds pass before it sees a stopped transfer as slow.
            connect, quiet = value["--connect-timeout"], value["--speed-time"]
            attempt = float(connect) + float(quiet) + 6
            # curl reads a zero as the absence of that limit.
            if min(float(value[flag]) for flag in detector) <= 0:
                return None
        else:
            return None
        if attempt <= 0:
            return None
        # curl counts a timeout as retryable. Without --retry-delay it
        # waits one second before the first retry and doubles the wait.
        retries = int(value.get("--retry", 0))
        waits = [
            float(value.get("--retry-delay", 2**n)) for n in range(retries)
        ]
        total = (retries + 1) * attempt + sum(waits)
        if "--retry-max-time" in value:
            # No retry starts after this window. The last retry to start
            # waits for the retry delay and then runs to its own limit.
            window = float(value["--retry-max-time"])
            total = min(total, window + max(waits, default=0) + attempt)
        return total
    # fetch and ftp apply the limit to each phase on its own. fetch has
    # two phases (the connection, then a read) and ftp has four (the
    # connection, the TLS handshake, the response, then the body).
    if tool == "fetch" and "-T" in value:
        return 2 * float(value["-T"])
    if tool == "ftp" and "-q" in value:
        return 4 * float(value["-q"])
    return None


def job_minutes(jobs, path, job):
    """Return the shortest timeout among the jobs that run a download."""
    if job is None:
        # A script or an action: every job that names it runs it.
        name = path.parent.name if path.name == "action.yml" else path.name
        bodies = [body for body in jobs.values() if name in str(body)]
    else:
        bodies = [jobs[path, job]]
    return min(
        (body.get("timeout-minutes", DEFAULT_JOB_MINUTES) for body in bodies),
        default=DEFAULT_JOB_MINUTES,
    )


def test_every_download_has_a_stall_limit():
    # A download with no time limit never fails when the transfer stalls,
    # so the retry around it never runs and the step waits for the job
    # timeout.
    found = list(downloads(workflow_jobs()))
    unlimited = [
        f"{path.name} ({job}): {command}"
        for path, job, command, tool, args in found
        if stalled_seconds(tool, args) is None
    ]
    assert not unlimited, "no stall limit:\n" + "\n".join(unlimited)
    # The scan sees every kind of download that the files under .github
    # hold.
    assert {
        ("install_pbs.sh", "curl"),
        ("build_packages.sh", "curl"),
        ("build-pq-wheels.yml", "curl"),
        ("release.yml", "curl"),
        ("release.yml", "fetch"),
        ("release.yml", "ftp"),
    } <= {(path.name, tool) for path, _, _, tool, _ in found}
    # The Python helpers download through urllib, which takes its limit as
    # an argument.
    for path in sorted((ROOT / ".github/scripts").glob("*.py")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if "urlopen(" in line:
                assert "timeout=" in line, f"{path.name}: {line.strip()}"


def test_downloads_that_stall_on_every_attempt_fit_the_job_timeout(tmp_path):
    shell = shutil.which("bash")
    if os.name == "nt":
        shell = str(Path(os.environ["ProgramFiles"]) / "Git/bin/bash.exe")
    if shell is None or not Path(shell).is_file():
        pytest.skip("Bash required for the stalled download harness")
    # Each stub stands in for a downloader whose transfer stalls: the call
    # fails once its limits run out. `retry` is the real one, so the
    # attempts and the delays between them are the ones that a job makes.
    prelude = """
. "$RETRY_SH"
download() { echo "FETCH:$*"; return 1; }
curl() { download curl "$@"; }
fetch() { download fetch "$@"; }
ftp() { download ftp "$@"; }
sleep() { echo "DELAY:$1"; }
"""
    retry_sh = (ROOT / ".github/scripts/retry.sh").as_posix()
    jobs = workflow_jobs()
    for path, job, command, _, _ in downloads(jobs):
        where = f"{path.name} ({job}): {command}"
        result = subprocess.run(
            [shell, "-c", prelude + re.sub(r"\$\{\{.*?\}\}", "x", command)],
            cwd=tmp_path,
            env={**os.environ, "RETRY_SH": retry_sh},
            capture_output=True,
            text=True,
            timeout=30,
        )
        out = result.stdout.splitlines()
        calls = [line[6:].split() for line in out if line.startswith("FETCH:")]
        assert calls and result.returncode != 0, where + result.stderr
        if command.startswith("retry "):
            assert "still failing after" in result.stderr, where
        limits = [stalled_seconds(call[0], call[1:]) for call in calls]
        assert None not in limits, "no stall limit: " + where
        delays = [float(line[6:]) for line in out if line.startswith("DELAY:")]
        # Every attempt and every delay fits inside the job timeout. A job
        # of up to 20 minutes keeps two minutes for its other steps, and a
        # longer job keeps 60 percent of its timeout for the build that it
        # runs. A download that stalls on every attempt then ends with its
        # own error.
        minutes = job_minutes(jobs, path, job)
        reserve = 120 if minutes <= 20 else minutes * 36
        assert sum(limits) + sum(delays) <= minutes * 60 - reserve, where


@pytest.mark.parametrize(
    "failures,digest_ok", [(0, True), (2, True), (5, True), (0, False)]
)
def test_python_runtime_download_is_retried_then_verified(
    failures, digest_ok, tmp_path
):
    # The glibc binary lanes freeze with this interpreter, so the retry
    # keeps one failed download from costing a lane its binary.
    shell = shutil.which("bash")
    if os.name == "nt":
        shell = str(Path(os.environ["ProgramFiles"]) / "Git/bin/bash.exe")
    if shell is None or not Path(shell).is_file():
        pytest.skip("Bash required for the Python runtime harness")
    script = (ROOT / ".github/scripts/install_pbs.sh").as_posix()
    url = "https://example.invalid/python.tar.gz"
    digest = "0" * 64
    prefix = (tmp_path / "pbs").as_posix()
    # The stubs stand in for the network, the digest check, and the
    # archive: `tar` leaves an interpreter that reports how it is called.
    prelude = r"""
attempts=0
curl() {
    attempts=$((attempts + 1))
    echo "FETCH:$*"
    [ "$attempts" -gt "$FAILURES" ]
}
sha256sum() {
    read -r line
    echo "VERIFY:$line"
    [ "$DIGEST_OK" = 1 ]
}
tar() {
    echo "UNPACK:$*"
    mkdir -p "$4/bin"
    printf '#!/bin/sh\necho "RUN:$*"\n' > "$4/bin/python3"
    chmod +x "$4/bin/python3"
}
rm() { :; }
sleep() { echo "DELAY:$1"; }
. "$0"
"""
    result = subprocess.run(
        [shell, "-c", prelude, script, url, digest, prefix],
        cwd=ROOT,
        env={
            **os.environ,
            "FAILURES": str(failures),
            "DIGEST_OK": str(int(digest_ok)),
        },
        capture_output=True,
        text=True,
        timeout=30,
    )
    fetched = failures < 5
    assert (result.returncode == 0) == (fetched and digest_ok), (
        result.stdout + result.stderr
    )
    out = result.stdout.splitlines()
    calls = [line[6:].split() for line in out if line.startswith("FETCH:")]
    expected_attempts = min(failures + 1, 5)
    assert len(calls) == expected_attempts
    assert result.stdout.count("DELAY:") == expected_attempts - 1
    # Every attempt names the pinned archive and carries a stall limit,
    # so a transfer that stalls fails and the retry handles it.
    for args in calls:
        assert args[-1] == url
        assert stalled_seconds("curl", args) is not None, args
    # The digest check sees the pinned digest and the downloaded archive,
    # and only a download that succeeded reaches it.
    archive = "/tmp/pbs-python.tar.gz"
    assert [line for line in out if line.startswith("VERIFY:")] == (
        [f"VERIFY:{digest}  {archive}"] if fetched else []
    )
    # The script unpacks only a verified archive and runs the interpreter
    # only from one: once for its version, once for the libpython and ssl
    # probe, and once to drop the build flags the image gcc rejects.
    installed = fetched and digest_ok
    assert [line for line in out if line.startswith("UNPACK:")] == (
        [f"UNPACK:-xzf {archive} -C {prefix} --strip-components=1"]
        if installed
        else []
    )
    cflags = (ROOT / ".github/scripts/pbs_cflags.py").as_posix()
    assert [line for line in out if line.startswith("RUN:")] == (
        ["RUN:-VV", "RUN:-", f"RUN:{cflags}"] if installed else []
    )
    if not fetched:
        assert "still failing after 5 attempts" in result.stderr


@pytest.mark.parametrize(
    "text,expected",
    [
        # The sysconfig data module, with a literal that pprint split.
        (
            "'BASECFLAGS': '-fno-omit-frame-pointer "
            "-mno-omit-leaf-frame-pointer '\n"
            "               '-marm -mno-thumb -Wsign-compare',\n",
            "'BASECFLAGS': '-fno-omit-frame-pointer '\n"
            "               '-marm -Wsign-compare',\n",
        ),
        # The config Makefile.
        (
            "BASECFLAGS=-mno-thumb -marm\nCFLAGS=$(BASECFLAGS) -O3\n",
            "BASECFLAGS=-marm\nCFLAGS=$(BASECFLAGS) -O3\n",
        ),
        # The JSON copy, where the flag ends a string.
        ('"CFLAGS": "-marm -mno-thumb"', '"CFLAGS": "-marm "'),
        # A longer flag that starts with a rejected one stays.
        (
            "-mno-thumb-interwork -mno-thumb",
            "-mno-thumb-interwork ",
        ),
    ],
)
def test_rejected_frame_pointer_flags_leave_whole_tokens(text, expected):
    # gcc rejects these two on armv7; the others in each sample stay.
    flags = ["-mno-omit-leaf-frame-pointer", "-mno-thumb"]
    assert load("pbs_cflags").strip_flags(text, flags) == expected


@pytest.mark.skipif(os.name == "nt", reason="POSIX compiler stub")
def test_frame_pointer_flags_are_tested_like_configure(tmp_path):
    # configure keeps a flag only when an empty file compiles with it and
    # -Werror. The stub compiler rejects -mno-thumb, as armv7 gcc does.
    compiler = tmp_path / "cc"
    compiler.write_text(
        "#!/bin/sh\n"
        'echo "$*" >> "$0.log"\n'
        "for arg; do\n"
        '    [ "$arg" = -mno-thumb ] && exit 1\n'
        "done\n"
        "exit 0\n",
        encoding="utf-8",
    )
    compiler.chmod(0o755)
    pbs_cflags = load("pbs_cflags")
    assert pbs_cflags.accepts([str(compiler)], "-marm")
    assert not pbs_cflags.accepts([str(compiler)], "-mno-thumb")
    calls = (tmp_path / "cc.log").read_text(encoding="utf-8").splitlines()
    assert calls == [
        f"-Werror {flag} -x c -c - -o {os.devnull}"
        for flag in ("-marm", "-mno-thumb")
    ]


# The binaries-freebsd prepare script for one matrix row, safe to run on the
# test host: openssl resolves through $PATH.
def freebsd_prepare(row):
    step = next(
        s
        for s in workflow()["jobs"]["binaries-freebsd"]["steps"]
        if s.get("uses", "").startswith("vmactions/freebsd-vm@")
    )
    return (
        step["with"]["prepare"]
        .replace("${{ matrix.pkgs }}", row["pkgs"])
        .replace("/usr/local/bin/openssl", "openssl")
    )


@pytest.mark.parametrize(
    "version,ok",
    [
        ("OpenSSL 3.5.9 (stub)", True),
        ("OpenSSL 4.0.1 (stub)", True),
        ("OpenSSL 3.0.22 (stub)", False),
    ],
)
def test_freebsd_installs_the_openssl_port_at_35_or_later(version, ok):
    # The step installs the security/openssl port and fails when that port
    # is older than OpenSSL 3.5. Against an older OpenSSL, the soft
    # cryptography build drops ML-KEM and still passes.
    shell = shutil.which("bash")
    if os.name == "nt":
        shell = str(Path(os.environ["ProgramFiles"]) / "Git/bin/bash.exe")
    if shell is None or not Path(shell).is_file():
        pytest.skip("Bash required for the FreeBSD package setup harness")
    job = workflow()["jobs"]["binaries-freebsd"]
    # Only `pkg install` succeeds: `pkg rquery` exits without output on a
    # VM that has no catalogue yet, so the step cannot use it.
    prelude = """
pkg() {
    [ "$1" = install ] || return 1
    shift
    echo "INSTALL:$*"
}
openssl() { echo "$OPENSSL_VERSION"; }
"""
    for row in job["strategy"]["matrix"]["include"]:
        assert "openssl" not in row["pkgs"], row
        prepare = freebsd_prepare(row)
        result = subprocess.run(
            [shell, "-c", prelude + prepare],
            cwd=ROOT,
            env={**os.environ, "OPENSSL_VERSION": version},
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert (result.returncode == 0) == ok, result.stdout + result.stderr
        installs = [
            line
            for line in result.stdout.splitlines()
            if line.startswith("INSTALL:")
        ]
        assert installs == [
            f"INSTALL:-y {row['pkgs']}",
            "INSTALL:-y openssl",
        ]
        if not ok:
            assert "must be 3.5 or later" in result.stderr
            assert version in result.stderr


# pkg fails its first $FAILURES installs, and sleep only records the backoff.
FREEBSD_RETRY_STUBS = """
attempts=0
pkg() {
    [ "$1" = install ] || return 1
    attempts=$((attempts + 1))
    echo "INSTALL:$attempts"
    [ "$attempts" -gt "$FAILURES" ]
}
openssl() { echo "OpenSSL 3.5.9 (stub)"; }
sleep() { echo "DELAY:$1"; }
"""


@pytest.mark.parametrize("failures", [0, 2, 5])
def test_freebsd_retries_package_downloads(failures):
    # The step retries a package install that fails on a mirror error.
    shell = shutil.which("bash")
    if os.name == "nt":
        shell = str(Path(os.environ["ProgramFiles"]) / "Git/bin/bash.exe")
    if shell is None or not Path(shell).is_file():
        pytest.skip("Bash required for the FreeBSD package setup harness")
    job = workflow()["jobs"]["binaries-freebsd"]
    for row in job["strategy"]["matrix"]["include"]:
        result = subprocess.run(
            [shell, "-c", FREEBSD_RETRY_STUBS + freebsd_prepare(row)],
            cwd=ROOT,
            env={**os.environ, "FAILURES": str(failures)},
            capture_output=True,
            text=True,
            timeout=30,
        )
        ok = failures < 5
        assert (result.returncode == 0) == ok, result.stdout + result.stderr
        # The package install succeeds on attempt failures + 1, and the
        # openssl install on the next attempt. Five failures use up the
        # retry before openssl.
        installs = failures + 2 if ok else 5
        assert result.stdout.count("INSTALL:") == installs
        assert result.stdout.count("DELAY:") == min(failures, 4)
        if not ok:
            assert "still failing after 5 attempts" in result.stderr


# Processes are files in $STATE/proc, named by pid and holding the parent
# pid and the binary. When the supervisor's child exits, the supervisor
# respawns it from the current binary. pkg(8) kills every process a package
# script leaves running, so start, restart, onestart, onerestart, and
# daemon(8) only record the call. pkg reads messages from fd $PKG_MSGFD.
FREEBSD_PKG_STUBS = r"""
alive() { [ -n "$1" ] && [ -f "$STATE/proc/$1" ]; }
daemon() { echo "daemon $*" >> "$STATE/starts"; }
supervisor() { cat "$RUN/cronstable.pid" 2>/dev/null; }
service() {
    case "$2" in
        status) alive "$(supervisor)" ;;
        enabled) [ -f "$STATE/enabled" ] ;;
        stop)
            s=$(supervisor)
            alive "$s" || return 1
            for f in "$STATE"/proc/*; do
                read ppid bin < "$f"
                if [ "$ppid" = "$s" ]; then rm "$f"; fi
            done
            rm -f "$STATE/proc/$s" "$RUN"/cronstable*.pid
            ;;
        start|restart|onestart|onerestart) echo "$2" >> "$STATE/starts" ;;
        *) return 2 ;;
    esac
}
ps() {
    if [ "$#" -ne 4 ] || [ "$1 $2 $3" != "-o ppid= -p" ]; then
        echo "ps: unexpected arguments: $*" >&2
        return 2
    fi
    alive "$4" || return 1
    read ppid bin < "$STATE/proc/$4"
    printf '%5s\n' "$ppid"
}
kill() {
    sig=TERM
    case "$1" in
        -s) sig=$2; shift 2 ;;
        -*) sig=${1#-}; shift ;;
    esac
    if [ "$sig" = 0 ]; then alive "$1"; return; fi
    echo "$sig $*" >> "$STATE/signals"
    alive "$1" || return 1
    read ppid bin < "$STATE/proc/$1"
    rm "$STATE/proc/$1"
    if [ "$ppid" = "$(supervisor)" ]; then
        pid=$(($(cat "$STATE/lastpid") + 1))
        printf %s "$pid" > "$STATE/lastpid"
        echo "$ppid $(cat "$STATE/binary")" > "$STATE/proc/$pid"
        printf %s "$pid" > "$RUN/cronstable-child.pid"
    fi
}
pw() {
    case "$1" in
        *show) return 1 ;;
    esac
}
exec 4>> "$STATE/messages"
"""

# The processes and child pidfile of each starting state. The supervisor
# is pid 100 in every state but "stopped".
FREEBSD_SERVICE_STATES = {
    "stopped": ({}, None),
    "running": ({"100": "1 daemon", "101": "100 old"}, "101"),
    # The child exited and the supervisor waits to respawn it.
    "empty": ({"100": "1 daemon"}, ""),
    "missing": ({"100": "1 daemon"}, None),
    "dead": ({"100": "1 daemon"}, "157"),
    "reused": ({"100": "1 daemon", "157": "1 other"}, "157"),
    "supervisor": ({"100": "1 daemon"}, "100"),
}

# The scripts pkg(8) runs, with PKG_UPGRADE.
FREEBSD_PKG_STEPS = {
    # An in-place upgrade.
    "upgrade": [("preremove", "true"), ("postinstall", "true")],
    # A fresh install, or pkg add of a newer package.
    "install": [("postinstall", None)],
    # A split upgrade deletes the old package, here before any script sets
    # PKG_UPGRADE.
    "split": [("preremove", None), ("postinstall", "true")],
    "deinstall": [("preremove", None)],
}


@pytest.mark.parametrize(
    "how,enabled,start,after,reminder",
    [
        ("upgrade", True, "running", "respawned", False),
        ("install", True, "running", "respawned", False),
        # Started with onestart while disabled.
        ("upgrade", False, "running", "respawned", False),
        ("install", False, "running", "respawned", False),
        ("upgrade", True, "stopped", "unchanged", True),
        ("install", True, "stopped", "unchanged", True),
        ("upgrade", False, "stopped", "unchanged", False),
        ("install", False, "stopped", "unchanged", False),
        *(
            ("upgrade", True, start, "unchanged", False)
            for start in ("empty", "missing", "dead", "reused", "supervisor")
        ),
        ("split", True, "running", "stopped", True),
        ("deinstall", True, "running", "stopped", False),
    ],
)
def test_freebsd_package_scripts_manage_the_service(
    how, enabled, start, after, reminder, tmp_path
):
    shell = shutil.which("sh")
    if os.name == "nt":
        shell = str(Path(os.environ["ProgramFiles"]) / "Git/bin/sh.exe")
    if shell is None or not Path(shell).is_file():
        pytest.skip("POSIX sh required for the package script harness")
    state = tmp_path / "state"
    (state / "proc").mkdir(parents=True)
    run = tmp_path / "run"
    run.mkdir()
    stubs = tmp_path / "stubs.sh"
    stubs.write_bytes(FREEBSD_PKG_STUBS.encode())
    # The rc.d script and service(8) share the service model.
    commands = {
        "/usr/local/etc/rc.d/cronstable": 'service cronstable "$@"',
        "/usr/sbin/service": 'service "$@"',
        "/usr/sbin/daemon": 'daemon "$@"',
    }
    (tmp_path / "bin").mkdir()
    for command, body in list(commands.items()):
        stub = tmp_path / "bin" / Path(command).name
        stub.write_bytes(f'#!/bin/sh\n. "$STUBS"\n{body}\n'.encode())
        stub.chmod(0o755)
        commands[command] = stub.as_posix()
    procs, child = FREEBSD_SERVICE_STATES[start]
    for pid, entry in procs.items():
        (state / "proc" / pid).write_bytes(entry.encode() + b"\n")
    if procs:
        (run / "cronstable.pid").write_bytes(b"100")
    if child is not None:
        (run / "cronstable-child.pid").write_bytes(child.encode())
    (state / "binary").write_bytes(b"old")
    (state / "lastpid").write_bytes(b"200")
    if enabled:
        (state / "enabled").touch()
    for name, upgrade in FREEBSD_PKG_STEPS[how]:
        if name == "postinstall":
            (state / "binary").write_bytes(b"new")
        script = (
            (ROOT / "packaging/freebsd" / (name + ".sh"))
            .read_text()
            .replace("/var/run/", run.as_posix() + "/")
        )
        for command, stub in commands.items():
            script = script.replace(command, stub)
        env = {k: v for k, v in os.environ.items() if k != "PKG_UPGRADE"}
        env.update(
            STATE=state.as_posix(),
            RUN=run.as_posix(),
            STUBS=stubs.as_posix(),
            PKG_MSGFD="4",
        )
        if upgrade is not None:
            env["PKG_UPGRADE"] = upgrade
        # pkg(8) runs a script as `sh -c` with "$@" set to name-version.
        result = subprocess.run(
            [shell, "-c", '. "$STUBS"\nset -- cronstable-1.2.3\n' + script],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert result.stdout == ""

    def read(path):
        return path.read_text().strip() if path.exists() else None

    assert read(state / "starts") is None
    final = {p.name: read(p) for p in (state / "proc").iterdir()}
    if after == "respawned":
        assert read(state / "signals") == "TERM 101"
        assert final == {"100": "1 daemon", "201": "100 new"}
        assert read(run / "cronstable.pid") == "100"
        assert read(run / "cronstable-child.pid") == "201"
    else:
        assert read(state / "signals") is None
        assert final == ({} if after == "stopped" else procs)
    messages = read(state / "messages")
    if reminder:
        assert len(messages.splitlines()) == 1
        assert "service cronstable start" in messages
    else:
        assert messages == ""


# The ${name}_ suffixes that run_rc_command reads itself, in rc.subr on
# releng/14.2, 14.3, 15.0, and main.
RC_SUBR_SUFFIXES = (
    "program chroot chdir cpuset flags env env_file fib nice oomprotect"
    " umask user group groups prepend setup login_class limits offcmd"
    " audit_user svcj svcj_options svcj_ipaddrs"
).split()


def rc_subr_reserved(suffix):
    # _enable is the rcvar. rc.subr also reads ${name}_<command>_svcj_enable.
    return suffix in RC_SUBR_SUFFIXES or suffix.endswith("_svcj_enable")


def test_freebsd_rc_knobs_avoid_rc_subr_names():
    # cronstable_user would run daemon(8) through su(1), and
    # cronstable_flags would reach daemon(8) as well as cronstable. The
    # script check covers its assignments, defaults, and knob list, so the
    # start warning can still read those two. The wiki check covers its
    # settings table.
    script = (ROOT / "packaging/freebsd/cronstable.rc").read_text()
    wiki = (ROOT / "wiki/Installation.md").read_text()
    section = wiki.split("## Install using a FreeBSD package\n", 1)[1]
    section = section.split("\n## ", 1)[0]
    for patterns, text, expected in (
        (
            (
                r"(?:\bcronstable|\$\{name\})_(\w+):?=",
                r"(?m)^#\s+cronstable_(\w+)\s",
            ),
            script,
            {"enable", "runas", "statedir", "config", "args"},
        ),
        (
            (r"(?m)^\| `cronstable_(\w+)`",),
            section,
            {"runas", "statedir", "config", "args"},
        ),
    ):
        names = {n for p in patterns for n in re.findall(p, text)}
        assert sorted(n for n in names if rc_subr_reserved(n)) == []
        assert expected <= names


# run_rc_command records what rc.subr would read. id(1) knows cronstable
# and root, whose primary group is wheel.
FREEBSD_RC_SUBR = r"""
load_rc_config() { . "@RC_CONF@"; }
id() {
    case "$1 $2" in
        "-gn cronstable") echo cronstable ;;
        "-gn root") echo wheel ;;
        *) echo "id: $2: no such user" >&2; return 1 ;;
    esac
}
install() { echo "INSTALL:$*"; }
warn() { echo "WARN:$*"; }
run_rc_command() {
    for _v in @SUFFIXES@; do
        if eval "[ -n \"\${${name}_${_v}+set}\" ]"; then
            echo "SET:$_v"
        fi
    done
    echo "COMMAND:$command"
    echo "ARGS:$command_args"
    eval "$start_precmd"
    echo "PRECMD:$?"
}
"""


def run_freebsd_rc(tmp_path, rc_conf):
    shell = shutil.which("sh")
    if os.name == "nt":
        shell = str(Path(os.environ["ProgramFiles"]) / "Git/bin/sh.exe")
    if shell is None or not Path(shell).is_file():
        pytest.skip("POSIX sh required for the rc.d script harness")
    conf = tmp_path / "rc.conf"
    conf.write_text(rc_conf)
    stub = tmp_path / "rc.subr"
    stub.write_text(
        FREEBSD_RC_SUBR.replace("@RC_CONF@", conf.as_posix()).replace(
            "@SUFFIXES@", " ".join(RC_SUBR_SUFFIXES)
        )
    )
    script = tmp_path / "cronstable"
    script.write_text(
        (ROOT / "packaging/freebsd/cronstable.rc")
        .read_text()
        .replace(". /etc/rc.subr\n", f". {stub.as_posix()}\n")
    )
    result = subprocess.run(
        [shell, script.as_posix(), "start"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout.splitlines()


@pytest.mark.parametrize(
    "rc_conf,user,group,extra",
    [
        ("", "cronstable", "cronstable", []),
        (
            'cronstable_runas=root\ncronstable_args="--log-level DEBUG"\n',
            "root",
            "wheel",
            ["--log-level", "DEBUG"],
        ),
        ("cronstable_runas=ghost\n", "ghost", None, []),
    ],
)
def test_freebsd_rc_script_drops_privileges_in_daemon(
    rc_conf, user, group, extra, tmp_path
):
    out = run_freebsd_rc(tmp_path, rc_conf)
    assert [line for line in out if line.startswith("SET:")] == []
    assert [line for line in out if line.startswith("WARN:")] == []
    assert "COMMAND:/usr/sbin/daemon" in out
    args = next(line for line in out if line.startswith("ARGS:"))
    args = args.removeprefix("ARGS:").split()
    binary = args.index("/usr/local/bin/cronstable")
    daemon = args[:binary]
    assert daemon[0] == "-P"
    assert daemon[daemon.index("-u") + 1] == user
    assert args[binary + 1 :] == ["-c", "/usr/local/etc/cronstable.d", *extra]
    install = [line for line in out if line.startswith("INSTALL:")]
    if group is None:
        assert install == []
        assert "PRECMD:1" in out
    else:
        assert install == [
            f"INSTALL:-d -o {user} -g {group} -m 0750 /var/db/cronstable"
        ]
        assert "PRECMD:0" in out


@pytest.mark.parametrize(
    "setting,value,instead",
    [("user", "root", "runas"), ("flags", '"--log-level DEBUG"', "args")],
)
def test_freebsd_rc_script_warns_on_rc_subr_settings(
    setting, value, instead, tmp_path
):
    # rc.subr applies cronstable_user and cronstable_flags to daemon(8).
    out = run_freebsd_rc(tmp_path, f"cronstable_{setting}={value}\n")
    warnings = [line for line in out if line.startswith("WARN:")]
    assert len(warnings) == 1, out
    assert f"cronstable_{setting}" in warnings[0]
    assert f"cronstable_{instead}" in warnings[0]
    assert "PRECMD:0" in out


@pytest.mark.parametrize(
    "name,job,field",
    [
        ("release", "binaries-container", "platform"),
        ("build-pq-wheels", "wheel", "platform"),
        ("build-docker", "build", "platforms"),
    ],
)
def test_native_i686_uses_patched_docker_before_containers(name, job, field):
    steps = workflow(name)["jobs"][job]["steps"]
    setup = next(
        s for s in steps if s.get("uses") == "./.github/actions/setup-docker"
    )
    assert setup["if"] == f"matrix.{field} == 'linux/386'"
    first_container = next(
        s
        for s in steps
        if "docker/setup-" in s.get("uses", "")
        or "docker pull" in s.get("run", "")
        or "pull_base " in s.get("run", "")
    )
    assert steps.index(setup) < steps.index(first_container)
    if name != "release":
        # The shared action must exist even for a refresh of an old release.
        checkout = next(
            s
            for s in steps
            if s.get("name") == "Check out the application revision"
        )
        assert steps.index(setup) < steps.index(checkout)
        assert (
            checkout["with"]["ref"] == "${{ steps.source.outputs.revision }}"
        )
        validation = next(s for s in steps if s.get("id") == "source")
        assert steps.index(validation) < steps.index(checkout)
        assert validation["run"].endswith("docker_refresh.py validate-ref")
        assert "ref" not in steps[0].get("with", {})


def source_crypto_block(name, arch):
    """Return a matrix row and the cryptography block of its build step."""
    job = workflow()["jobs"][name]
    row = next(
        r for r in job["strategy"]["matrix"]["include"] if r["arch"] == arch
    )
    run = next(
        s["run"] for s in job["steps"] if s.get("name") == "Build binary"
    )
    start = run.index('if [ -n "${{ matrix.pq }}" ]; then')
    block = run[start : run.index("# Bundle zeroconf", start)]
    block = re.sub(
        r"\$\{\{ matrix\.(\w+) \}\}",
        lambda match: str(row.get(match[1], "")),
        block,
    )
    return row, block


@pytest.mark.parametrize("fail_setup", [False, True])
@pytest.mark.parametrize(
    "name,arch",
    [
        ("binaries-macos", "amd64"),
        ("binaries-windows", "arm64"),
        ("binaries-windows", "i686"),
    ],
)
def test_source_crypto_setup_failure_skips_install(
    tmp_path, name, arch, fail_setup
):
    if os.name == "nt" or shutil.which("bash") is None:
        pytest.skip("POSIX shell harness for the CI bash steps")
    row, block = source_crypto_block(name, arch)
    for command in ("bootstrap-vcpkg.bat", "vcpkg"):
        path = tmp_path / command
        path.write_text("#!/bin/sh\nexit 0\n")
        path.chmod(0o755)
    # Exercise the actual workflow block, substituting only external tools.
    # A failed setup must neither install nor fetch/build more dependencies.
    prelude = """set -eu
brew() { return "$FAIL_SETUP"; }
cargo() { return 0; }
rustup() { return "$FAIL_SETUP"; }
git() { return 0; }
sh() {
    echo "INSTALL:$*"
    echo "TARGET:${CARGO_BUILD_TARGET:-native}"
    echo "STATIC:${OPENSSL_STATIC:-0}"
}
"""
    result = subprocess.run(
        ["bash", "-c", prelude + block],
        env={
            **os.environ,
            "FAIL_SETUP": str(int(fail_setup)),
            "VCPKG_INSTALLATION_ROOT": str(tmp_path),
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    if fail_setup:
        assert "INSTALL:" not in result.stdout
        assert "source-build toolchain setup failed" in result.stdout
    else:
        assert "INSTALL:pyinstaller/install_extra.sh cryptography @ soft" in (
            result.stdout
        )
        assert f"TARGET:{row.get('pq_rust_target', 'native')}" in result.stdout
        assert "STATIC:1" in result.stdout


# Homebrew builds no bottles for Intel macOS. There it compiles each formula
# that a step installs, and each dependency that the image lacks.
MACOS_FORMULAE = {"openssl@3", "libffi", "sqlite", "xz", "pkgconf"}


def test_homebrew_installs_no_formula_that_builds_a_compiler():
    # Homebrew's rust depends on llvm, and an LLVM build outlasts the job.
    # Before adding a formula, check that its dependency tree holds no
    # compiler.
    installed = set()
    for text in strings(list(workflow_jobs().values())):
        for command in re.split(r"&&|\|\||[;\n]", text):
            words = command.split()
            while words and words[0] in ("if", "!"):
                del words[0]
            if words[:2] == ["brew", "install"]:
                installed.update(words[2:])
    assert installed == MACOS_FORMULAE


@pytest.mark.parametrize("has_cargo", [True, False])
def test_macos_source_crypto_builds_with_the_image_rust(tmp_path, has_cargo):
    if os.name == "nt" or shutil.which("bash") is None:
        pytest.skip("POSIX shell harness for the CI bash steps")
    _, block = source_crypto_block("binaries-macos", "amd64")
    # PATH is an empty directory, so the function is the only cargo.
    prelude = """set -eu
brew() {
    echo "BREW:$*" >&2
    [ "$1" != --prefix ] || echo /opt/openssl
}
sh() { echo "INSTALL:$* with ${OPENSSL_DIR:-no OpenSSL}"; }
"""
    if has_cargo:
        prelude += "cargo() { :; }\n"
    result = subprocess.run(
        [shutil.which("bash"), "-c", prelude + block],
        env={"PATH": str(tmp_path)},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    calls = [
        line[5:]
        for line in result.stderr.splitlines()
        if line.startswith("BREW:")
    ]
    if has_cargo:
        assert calls == ["install openssl@3", "--prefix openssl@3"]
        assert (
            "INSTALL:pyinstaller/install_extra.sh cryptography @ soft "
            "post-quantum push not bundled with /opt/openssl"
        ) in result.stdout
    else:
        # No Rust means no build, so the row skips the OpenSSL compile too.
        assert calls == []
        assert "INSTALL:" not in result.stdout
        assert "source-build toolchain setup failed" in result.stdout


def test_every_macos_job_gives_its_runner_back():
    # The account runs five macOS jobs at a time. With no timeout, a job
    # whose step hangs holds one of those runners for six hours, and the
    # macOS jobs of every other run wait behind it.
    macos = {
        job: body.get("timeout-minutes", DEFAULT_JOB_MINUTES)
        for (path, job), body in workflow_jobs().items()
        if "macos" in str(body.get("runs-on"))
        or "macos" in str(body.get("strategy"))
    }
    assert {"tox", "nix", "binaries-macos"} <= set(macos)
    assert max(macos.values()) <= 90, macos


@pytest.mark.parametrize(
    "sign_failures,verify_failure,notary_failure",
    [(1, 0, 0), (3, 0, 0), (0, 1, 0), (0, 0, 1)],
)
def test_macos_signing_retries_but_never_bypasses_verification(
    tmp_path, sign_failures, verify_failure, notary_failure
):
    if os.name == "nt" or shutil.which("bash") is None:
        pytest.skip("POSIX shell harness for the CI bash steps")
    step = next(
        s
        for s in workflow()["jobs"]["binaries-macos"]["steps"]
        if s.get("name") == "Sign and notarize"
    )
    prelude = """
signing=0
codesign() {
    if [ "$1" = --verify ]; then
        echo VERIFY
        return "$FAIL_VERIFY"
    fi
    signing=$((signing + 1))
    echo "SIGN:$*"
    [ "$signing" -gt "$FAIL_SIGN" ]
}
sleep() { :; }
ditto() { :; }
xcrun() { echo NOTARY; return "$FAIL_NOTARY"; }
"""
    result = subprocess.run(
        ["bash", "-c", prelude + step["run"]],
        cwd=ROOT,
        env={
            **os.environ,
            "RUNNER_TEMP": str(tmp_path),
            "MACOS_CERT_P12_BASE64": "configured",
            "MACOS_SIGN_IDENTITY": "test-identity",
            "MACOS_NOTARY_KEY_BASE64": "dGVzdA==",
            "MACOS_NOTARY_KEY_ID": "test-key",
            "MACOS_NOTARY_ISSUER_ID": "test-issuer",
            "FAIL_SIGN": str(sign_failures),
            "FAIL_VERIFY": str(verify_failure),
            "FAIL_NOTARY": str(notary_failure),
        },
        capture_output=True,
        text=True,
    )
    signed = sign_failures < 3
    assert (result.returncode == 0) == (
        signed and not verify_failure and not notary_failure
    ), result.stderr
    assert result.stdout.count("SIGN:") == min(sign_failures + 1, 3)
    assert "--options runtime --timestamp" in result.stdout
    assert ("VERIFY" in result.stdout) == signed
    assert ("NOTARY" in result.stdout) == (signed and not verify_failure)


def test_every_required_build_and_preparation_gates_publication():
    jobs = workflow()["jobs"]
    gate = ancestors(jobs, "release")
    assert {
        n
        for n in jobs
        if n.startswith("binaries-") and "experimental" not in n
    } <= gate
    assert {
        "binaries",
        "tox",
        "tox-mindeps",
        "backends-live",
        "cgroups-live",
        "tls-openssl1",
        "fips-mode",
        "tox-static",
        "licenses",
        "preflight",
        "dist",
        "packages",
        "sign-windows",
        "perf",
        "docker",
        "docker-glibc",
        "docker-musl",
        "docker-assemble",
        "release-prepare",
    } <= gate
    assert (
        not {
            "tox-experimental",
            "binaries-macos-experimental",
            "compiler-cache-budget",
            "nix",
        }
        & gate
    )
    assert "pq-wheel-armv6" not in ancestors(jobs, "binaries-armel")
    assert "pq-wheels" not in ancestors(jobs, "docker")
    assert "pq-wheels-musl" not in ancestors(jobs, "docker-glibc")
    assert "pq-wheels" not in ancestors(jobs, "docker-musl")


def test_the_job_that_checks_the_credentials_installs_nothing():
    jobs = workflow()["jobs"]
    assert "if" not in jobs["credentials"]
    steps = jobs["credentials"]["steps"]
    assert [step["run"] for step in steps if "run" in step] == [
        "python .github/scripts/release_preflight.py"
    ]
    # preflight installs packages, so it gets no secret and no identity token.
    assert "secrets." not in json.dumps(jobs["preflight"])
    assert "permissions" not in jobs["preflight"]
    for name, job in jobs.items():
        if name == "preflight" or "outputs.release ==" in job.get("if", ""):
            assert "credentials" in ancestors(jobs, name), name


def test_builds_overlap_tests_but_advisory_jobs_wait_for_required_rows():
    jobs = workflow()["jobs"]
    checks = {
        "tox",
        "tox-mindeps",
        "backends-live",
        "cgroups-live",
        "tls-openssl1",
        "fips-mode",
        "dist",
    }
    for name in checks:
        assert "tox-static" in ancestors(jobs, name)
        assert "preflight" not in ancestors(jobs, name)
    for name in jobs:
        if (
            name.startswith(("binaries", "docker", "pq-wheel"))
            and "experimental" not in name
            and name != "docker-push"
        ):
            parents = ancestors(jobs, name)
            assert {"tox-static", "dist"} <= parents, name
            assert not (checks - {"dist"}) & parents, name
    for name in ("nix", "tox-experimental", "binaries-macos-experimental"):
        assert {"preflight", "tox"} <= ancestors(jobs, name), name
        assert jobs[name]["if"] == (
            "${{ !cancelled() && needs.preflight.result == 'success' }}"
        ), name
    assert checks <= ancestors(jobs, "release")
    # The license check must scan the resolved version used in the bundles.
    assert "preflight" in ancestors(jobs, "licenses")


def test_publication_consumes_only_prepared_artifacts():
    jobs = workflow()["jobs"]
    steps = jobs["release"]["steps"]
    names = [s.get("name") for s in steps]
    assert (
        names.index("Download prepared release")
        < names.index("Verify prepared artifact checksums")
        < names.index("Publish to PyPI (Trusted Publishing)")
    )
    assert "prepared-release" in str(steps)
    for name in ("release", "docker-push", "homebrew"):
        text = str(jobs[name]["steps"])
        assert "docker/build-push-action" not in text
        assert "build_packages.sh" not in text
        assert "pip download" not in text
    push = str(jobs["docker-push"]["steps"])
    assert "skopeo copy --all --preserve-digests" in push
    assert "docker-release-${{ matrix.distro }}" in push
    assert "oci-archive:image.tar:release" in push
    assert jobs["docker-push"]["strategy"]["fail-fast"] is False


@pytest.mark.parametrize(
    "name,layouts",
    [
        ("binaries", 1),
        ("binaries-container", 1),
        ("binaries-macos", 1),
        ("binaries-windows", 2),
    ],
)
def test_native_binary_acceptance_is_in_the_release_gate(name, layouts):
    jobs = workflow()["jobs"]
    assert name in ancestors(jobs, "release")
    steps = jobs[name]["steps"]
    acceptance = [s for s in steps if "--cronstable-bin" in s.get("run", "")]
    assert len(acceptance) == layouts
    for step in acceptance:
        assert not step.get("continue-on-error", False)
        run = step["run"]
        assert "-m pytest -c acceptance/pytest.ini acceptance" in run
        assert "--expected-version" in run
        assert "--junitxml acceptance-results/" in run
        assert "--acceptance-output acceptance-results" in run
        # The test invocation must not be followed by shell error suppression.
        invocation = run[run.index("-m pytest") :].split("--junitxml", 1)[1]
        assert "||" not in invocation.splitlines()[0]
    evidence = [
        s
        for s in steps
        if s.get("name") == "Upload binary acceptance evidence"
    ]
    assert len(evidence) == 1
    assert "always()" in evidence[0]["if"]
    assert evidence[0]["with"]["path"] == "acceptance-results/"
    assert evidence[0]["with"]["name"].startswith("acceptance-")
    if name == "binaries-macos":
        names = [s.get("name") for s in steps]
        assert names.index("Sign and notarize") < names.index(
            "Test binary acceptance"
        )
        assert names.index("Test binary acceptance") < names.index(
            "Rename binary"
        )
    elif name == "binaries":
        assert (
            'if [ "${{ matrix.native }}" = "1" ]; then' in acceptance[0]["run"]
        )
        native = [
            r["arch"]
            for r in jobs[name]["strategy"]["matrix"]["include"]
            if r.get("native") == "1"
        ]
        assert {"amd64", "amd64v3", "arm64"} <= set(native)
    elif name == "binaries-container":
        assert (
            'if [ "${{ matrix.qemu }}" != "true" ]; then'
            in acceptance[0]["run"]
        )
    else:
        assert "--cronstable-bin dist/cronstable.exe" in acceptance[0]["run"]
        assert (
            "--cronstable-bin dist/cronstable/cronstable.exe"
            in acceptance[1]["run"]
        )


def build_scripts(job):
    """Yield each script of a job: its `run` steps and its action inputs."""
    for step in job.get("steps") or []:
        yield from (
            text
            for text in [step.get("run"), *(step.get("with") or {}).values()]
            if isinstance(text, str)
        )


def test_every_binary_lane_verifies_uvloop_before_it_freezes():
    # Except as root on macOS, the daemon runs on uvloop whenever it
    # imports, so a bundled uvloop that cannot launch a subprocess fails
    # every job. install_extra.sh runs verify_extra.py, which launches one,
    # and its soft policy uninstalls a build that fails, so the binary runs
    # on asyncio. "@" is the generated requirement, which carries the cap of
    # the `speedups` extra.
    install = (
        'sh pyinstaller/install_extra.sh uvloop "@" soft "using asyncio"'
    )
    package = re.compile(r"\bpy3\d*-uvloop\b")
    verified = set()
    for name, job in workflow()["jobs"].items():
        scripts = [
            [line.strip() for line in script.splitlines()]
            for script in build_scripts(job)
        ]
        mentions = [
            line
            for lines in scripts
            for line in lines
            if "uvloop" in line and not line.startswith("#")
        ]
        # No lane takes uvloop by another route or with its own requirement:
        # each mention is the verified install or an operating system
        # package that it checks.
        assert all(
            line == install or package.search(line) for line in mentions
        ), (name, mentions)
        if not mentions:
            continue
        assert mentions.count(install) == 1, (name, mentions)
        (lines,) = (lines for lines in scripts if install in lines)
        # The project comes first, because the probe imports cronstable.
        # The freeze comes last, because the spec bundles uvloop only when
        # the build environment still holds it.
        order = [
            next(i for i, line in enumerate(lines) if re.search(step, line))
            for step in (
                r"(pip|\$PIP) install \.(\s|$)",
                re.escape(install),
                r"pyinstaller pyinstaller/cronstable\.spec$",
            )
        ]
        assert order == sorted(order), (name, order)
        verified.add(name)
    # The fence must find the lanes it guards.
    assert {"binaries", "binaries-container", "binaries-macos"} <= verified


def test_each_docker_platform_has_one_build_and_only_its_required_wheel():
    matrix = load("docker_matrix")
    source = json.loads((ROOT / ".github/docker-matrix.json").read_text())
    expected = {
        (r["distro"], p)
        for r in matrix.expand(source)
        for p in r["platforms"].split(",")
    }
    rows = matrix.platforms(source)
    assert len(rows) == len(expected)
    assert {(r["distro"], r["platforms"]) for r in rows} == expected
    for row in rows:
        if row["platforms"] in ("linux/amd64", "linux/arm64"):
            assert row["wheel"] == "" and row["wheel_group"] == "none"
            assert not row["qemu"]
        if row["platforms"] == "linux/arm64":
            assert row["runner"] == "ubuntu-26.04-arm"
        if row["wheel"]:
            assert row["wheel"].startswith(
                "pq-wheel-" + row["wheel_group"] + "-"
            )
    build = workflow("build-docker")["jobs"]["build"]
    step = next(
        s
        for s in build["steps"]
        if s.get("uses", "").startswith("docker/build-push-action")
    )
    assert step["with"]["push"] is False
    assert step["with"]["outputs"].startswith("type=oci,")
    assert "matrix.platform_id" in step["with"]["cache-from"]


def test_source_offer_resolution_reaches_every_bundled_artifact():
    jobs = workflow()["jobs"]
    for name, job in jobs.items():
        if not name.startswith("binaries"):
            continue
        assert "preflight" in ancestors(jobs, name)
        run = str(job["steps"])
        assert "zeroconf==${{ needs.preflight.outputs.zeroconf }}" in run
        assert "Check every declared binary artifact" in run
    build = workflow("build-docker")["jobs"]["build"]
    assert "ZEROCONF_VERSION=${{ inputs.zeroconf }}" in str(build["steps"])


def test_partial_upload_is_rejected(tmp_path):
    check = load("check_artifacts").check
    (tmp_path / "one.exe").write_bytes(b"exe")
    with pytest.raises(ValueError, match="Missing or empty"):
        check([str(tmp_path / "one.exe"), str(tmp_path / "two.msi")])
    (tmp_path / "two.msi").write_bytes(b"msi")
    check([str(tmp_path / "one.exe"), str(tmp_path / "two.msi")])


@pytest.fixture
def release_env():
    return dict.fromkeys(load("release_preflight").REQUIRED, "configured")


@pytest.mark.parametrize(
    "version",
    ["v1.2.3", "01.2.3", "256.1.1", "1.256.1", "1.1.65535", "1.2.3.dev1"],
)
def test_release_preflight_rejects_versions_before_building(
    version, release_env
):
    with pytest.raises(ValueError):
        load("release_preflight").validate(version, release_env)


@pytest.mark.parametrize("secret", load("release_preflight").REQUIRED)
def test_missing_release_secret_blocks_fanout(secret, release_env):
    del release_env[secret]
    with pytest.raises(ValueError, match=secret):
        load("release_preflight").validate("1.2.3", release_env)


def test_optional_channels_require_consistent_configuration(release_env):
    pre = load("release_preflight")
    pre.validate("1.2.3", release_env)
    with pytest.raises(ValueError, match="macOS"):
        pre.validate("1.2.3", dict(release_env, MACOS_CERT_P12_BASE64="cert"))
    with pytest.raises(ValueError, match="Docker Hub"):
        pre.validate("1.2.3", dict(release_env, DOCKERHUB_USERNAME="user"))


@pytest.mark.parametrize("token", [None, "", "custom-release-token"])
def test_release_token_override_is_optional(monkeypatch, release_env, token):
    pre = load("release_preflight")
    env = dict(release_env, GITHUB_REPOSITORY="ptweezy/cronstable")
    if token is not None:
        env["RELEASE_TOKEN"] = token
    calls = []

    def github(path, credential):
        calls.append((path, credential))
        return {"permissions": {"push": True}}, {
            "X-OAuth-Scopes": "repo, workflow"
        }

    monkeypatch.setattr(pre, "github", github)
    pre.validate("1.2.51", env)
    pre.authenticate(env)
    assert ("repos/ptweezy/homebrew-tap", env["HOMEBREW_TAP_TOKEN"]) in calls
    assert ("user", env["WINGET_TOKEN"]) in calls
    release_calls = [c for c in calls if c[0] == "repos/ptweezy/cronstable"]
    assert release_calls == (
        [("repos/ptweezy/cronstable", token)] if token else []
    )
    release = workflow()["jobs"]["release"]
    assert release["permissions"]["contents"] == "write"
    tag = next(
        s for s in release["steps"] if s.get("name") == "Tag the release"
    )
    assert 'git push origin "refs/tags/$NEW"' in tag["run"]


@pytest.mark.parametrize(
    "push, scopes", [(False, "repo, workflow"), (True, "repo")]
)
def test_configured_release_token_still_requires_access(
    monkeypatch, release_env, push, scopes
):
    pre = load("release_preflight")

    def github(path, credential):
        if credential == "invalid-release-token":
            return {"permissions": {"push": push}}, {"X-OAuth-Scopes": scopes}
        return {"permissions": {"push": True}}, {"X-OAuth-Scopes": "repo"}

    monkeypatch.setattr(pre, "github", github)
    with pytest.raises(ValueError, match="RELEASE_TOKEN"):
        pre.authenticate(
            dict(
                release_env,
                GITHUB_REPOSITORY="ptweezy/cronstable",
                RELEASE_TOKEN="invalid-release-token",
            )
        )


def test_pypi_preflight_exchanges_identity_without_publishing(monkeypatch):
    pre = load("release_preflight")
    calls = []

    def request(req, timeout):
        calls.append(req)
        if len(calls) == 1:
            return io.BytesIO(b'{"value":"identity"}')
        return io.BytesIO(b'{"token":"discarded-pypi-token"}')

    monkeypatch.setattr(pre.urllib.request, "urlopen", request)
    pre.authenticate_pypi(
        {
            "ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.invalid/oidc?job=1",
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "request-token",
        }
    )
    assert calls[0].full_url.endswith("&audience=pypi")
    assert calls[1].full_url == "https://pypi.org/_/oidc/mint-token"
    assert json.loads(calls[1].data) == {"token": "identity"}
    assert len(calls) == 2


def test_source_download_digest_failure_blocks_builders(monkeypatch, tmp_path):
    inputs = load("release_inputs")
    metadata = {
        "releases": {
            "48.0.1": [
                {
                    "packagetype": "sdist",
                    "filename": "cryptography-48.0.1.tar.gz",
                    "url": "https://example.invalid/source",
                    "digests": {"sha256": "0" * 64},
                }
            ]
        }
    }
    monkeypatch.setattr(
        inputs,
        "fetch",
        lambda url: (
            json.dumps(metadata).encode() if url.endswith("/json") else b"bad"
        ),
    )
    with pytest.raises(ValueError, match="Source digest mismatch"):
        inputs.resolve("cryptography", ">=48", "3.11", tmp_path)
    assert not list(tmp_path.iterdir())


def test_input_resolution_ignores_yanked_prerelease_and_incompatible_sources():
    source = {
        "packagetype": "sdist",
        "requires_python": ">=3.11",
        "filename": "source.tar.gz",
    }
    data = {
        "releases": {
            "48.0.0": [dict(source)],
            "48.0.1": [dict(source)],
            "49.0.0": [dict(source, requires_python=">=3.12")],
            "49.0.1": [dict(source, yanked=True)],
            "50.0.0rc1": [dict(source)],
        }
    }
    assert (
        load("release_inputs").select_source(data, ">=48", "3.11")[0]
        == "48.0.1"
    )


@pytest.mark.parametrize(
    "name,extra", [("zeroconf", "discovery"), ("cryptography", "push")]
)
def test_source_constraints_come_from_pyproject(name, extra):
    import tomllib

    from packaging.requirements import Requirement

    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    inputs = load("release_inputs")
    # Compare the complete canonical constraint, including any upper bound.
    # Resolve the Linux build target even when these tests run on another OS.
    target = {
        "sys_platform": "linux",
        "platform_system": "Linux",
        "os_name": "posix",
        "platform_machine": "x86_64",
    }
    requirements = map(
        Requirement, project["project"]["optional-dependencies"][extra]
    )
    expected = [
        str(req.specifier)
        for req in requirements
        if req.name == name
        and (req.marker is None or req.marker.evaluate(target))
    ]
    assert len(expected) == 1
    assert inputs.requirement_for(name, project) == expected[0]


def test_prepared_release_rejects_changed_bytes(tmp_path):
    verifier = load("verify_release_checksums")
    (tmp_path / "binaries").mkdir()
    binary = tmp_path / "binaries/cronstable-linux-amd64"
    binary.write_bytes(b"validated")
    for manifest, algorithm in verifier.MANIFESTS:
        digest = hashlib.new(algorithm, binary.read_bytes()).hexdigest()
        (tmp_path / manifest).write_text(digest + "  " + binary.name + "\n")
    # no committed release key: tests/test_release_manifest.py covers signing
    unsigned = tmp_path / "no-key.pem"
    assert verifier.verify(tmp_path, unsigned) is False
    binary.write_bytes(b"changed")
    with pytest.raises(ValueError, match="checksum mismatch"):
        verifier.verify(tmp_path, unsigned)


def image_archive(
    tmp_path,
    platform="linux/amd64",
    version="1.2.3",
    revision="abc",
    corrupt=False,
):
    oci = load("oci_images")
    files = {}

    def blob(value, media):
        data = json.dumps(value).encode()
        digest = hashlib.sha256(data).hexdigest()
        files["blobs/sha256/" + digest] = data
        return {
            "mediaType": media,
            "digest": "sha256:" + digest,
            "size": len(data),
        }

    os_name, arch, *variant = platform.split("/")
    config = {
        "os": os_name,
        "architecture": arch,
        "config": {
            "Labels": {
                "org.opencontainers.image.version": version,
                "org.opencontainers.image.revision": revision,
            }
        },
    }
    if variant:
        config["variant"] = variant[0]
    descriptor = blob(
        {
            "schemaVersion": 2,
            "config": blob(config, "application/vnd.oci.image.config.v1+json"),
            "layers": [],
        },
        oci.MANIFEST,
    )
    files["index.json"] = json.dumps(
        {"schemaVersion": 2, "manifests": [descriptor]}
    ).encode()
    files["oci-layout"] = b'{"imageLayoutVersion":"1.0.0"}'
    if corrupt:
        files[next(n for n in files if n.startswith("blobs/"))] = b"tampered"
    folder = tmp_path / ("image-debian-" + platform.replace("/", "-"))
    folder.mkdir()
    archive = folder / "image.tar"
    with tarfile.open(archive, "w") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return archive


def test_oci_merge_keeps_all_platforms_and_original_manifest_digests(tmp_path):
    oci = load("oci_images")
    expected = []
    for platform in ("linux/amd64", "linux/arm64", "linux/arm/v7"):
        archive = image_archive(tmp_path, platform)
        with tarfile.open(archive) as tar:
            expected.append(
                json.load(tar.extractfile("index.json"))["manifests"][0][
                    "digest"
                ]
            )
    output = tmp_path / "merged"
    oci.merge(
        tmp_path,
        "debian",
        "linux/amd64,linux/arm64,linux/arm/v7",
        output,
        "1.2.3",
        "abc",
    )
    top = json.loads((output / "index.json").read_text())["manifests"][0]
    assert top["annotations"]["org.opencontainers.image.ref.name"] == "release"
    merged = json.loads(oci.blob(output, top).read_text())
    assert [d["digest"] for d in merged["manifests"]] == expected
    assert merged["manifests"][2]["platform"]["variant"] == "v7"


@pytest.mark.parametrize("flat", [False, True])
def test_oci_merge_single_platform_download(tmp_path, flat):
    oci = load("oci_images")
    archive = image_archive(tmp_path)
    if flat:
        archive = archive.replace(tmp_path / "image.tar")
    with tarfile.open(archive) as tar:
        original = json.load(tar.extractfile("index.json"))["manifests"][0]
    output = tmp_path / "merged"
    oci.merge(tmp_path, "debian", "linux/amd64", output, "1.2.3", "abc")
    top = json.loads((output / "index.json").read_text())["manifests"][0]
    merged = json.loads(oci.blob(output, top).read_text())
    assert len(merged["manifests"]) == 1
    assert merged["manifests"][0]["digest"] == original["digest"]
    assert merged["manifests"][0]["platform"] == {
        "os": "linux",
        "architecture": "amd64",
    }


@pytest.mark.parametrize(
    "case",
    ["corrupt", "version", "revision", "missing", "wrong-arch", "duplicate"],
)
@pytest.mark.parametrize("flat", [False, True])
def test_oci_assembly_blocks_invalid_release_images(tmp_path, case, flat):
    oci = load("oci_images")
    archive = image_archive(
        tmp_path,
        version="9.9.9" if case == "version" else "1.2.3",
        revision="wrong" if case == "revision" else "abc",
        corrupt=case == "corrupt",
    )
    platforms = "linux/amd64"
    if case == "missing":
        platforms += ",linux/arm64"
    if case == "duplicate":
        platforms += ",linux/amd64"
    if flat:
        archive.replace(tmp_path / "image.tar")
    if case == "wrong-arch":
        if not flat:
            archive.parent.rename(tmp_path / "image-debian-linux-arm64")
        platforms = "linux/arm64"
    with pytest.raises((ValueError, FileNotFoundError)):
        oci.merge(
            tmp_path, "debian", platforms, tmp_path / "merged", "1.2.3", "abc"
        )


def test_oci_archive_rejects_path_traversal(tmp_path):
    archive = tmp_path / "bad.tar"
    with tarfile.open(archive, "w") as tar:
        info = tarfile.TarInfo("../escape")
        info.size = 1
        tar.addfile(info, io.BytesIO(b"x"))
    with pytest.raises(ValueError, match="Unexpected OCI archive member"):
        load("oci_images").unpack(archive, tmp_path / "layout")
    assert not (tmp_path / "escape").exists()


def test_cache_budget_does_not_delete_other_cache_families_or_branches():
    prune = load("prune_ci_caches")
    base = {
        "ref": "refs/heads/main",
        "size_in_bytes": 100,
        "last_accessed_at": "2026-09-08",
    }
    caches = [
        dict(base, id=1, key="pq-work-musl-s390x"),
        dict(base, id=2, key="slow-pip-loong64"),
        dict(base, id=3, key="docker-cache"),
        dict(base, id=4, key="pq-work-other", ref="refs/heads/feature"),
    ]
    assert prune.victims(caches, budget=100) == [1]


@pytest.mark.parametrize("job", ["binaries-mips", "binaries-loong64"])
def test_source_wheel_cache_is_owned_before_pip_runs(job):
    steps = workflow()["jobs"][job]["steps"]
    build = next(
        step["run"]
        for step in steps
        if step.get("name", "").startswith("Build binary")
    )
    # A cache miss leaves no directory, and a hit restores runner ownership.
    # Both must be handled inside the root container before its first pip.
    create = build.index("mkdir -p /src/.pip-cache")
    own = build.index("chown -R root:root /src/.pip-cache")
    install = build.index("pip install")
    assert build.index("sh -euc '") < create < own < install


def test_compiler_cache_changes_with_toolchain_flags_and_openssl(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace

    compiler = load("compiler_fingerprint")
    monkeypatch.setattr(compiler.shutil, "which", lambda name: name == "rustc")
    toolchain = {"version": b"compiler version one"}
    monkeypatch.setattr(
        compiler.subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(stdout=toolchain["version"]),
    )
    monkeypatch.setenv("OPENSSL_DIR", str(tmp_path))
    lib = tmp_path / "lib"
    lib.mkdir()
    archive = lib / "libcrypto.a"
    archive.write_bytes(b"OpenSSL one")
    first = compiler.fingerprint()
    assert compiler.fingerprint() == first
    toolchain["version"] = b"compiler version two"
    second = compiler.fingerprint()
    assert second != first
    monkeypatch.setenv("RUSTFLAGS", "-C target-cpu=arm1176jzf-s")
    third = compiler.fingerprint()
    assert third != second
    archive.write_bytes(b"OpenSSL two")
    assert compiler.fingerprint() != third

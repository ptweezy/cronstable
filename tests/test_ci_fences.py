"""Keep browser test enforcement attached to a live CI matrix cell.

One tox cell installs Chromium and reruns the browser tests. JUnit counts
must show results with no unexpected skips. These checks verify that both
steps select the same existing matrix cell and inspect the JUnit counts.
"""

import ast
import fnmatch
import os
import re

# strictyaml's VENDORED ruamel (the same import cronstable.backends.kubernetes
# uses): guaranteed present wherever cronstable is, unlike the standalone
# ruamel.yaml distribution, which is NOT a dependency.
from strictyaml.ruamel import YAML

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOW = os.path.join(ROOT, ".github", "workflows", "release.yml")
WIKI_WORKFLOW = os.path.join(ROOT, ".github", "workflows", "wiki.yml")
INSTALL_STEP = "Install Chromium for the web engine differential"
ENFORCE_STEP = "Enforce the web engine differential ran (no silent skip)"


def _workflow():
    with open(WORKFLOW, encoding="utf-8") as fobj:
        return YAML(typ="safe").load(fobj.read())


def _yaml_load(text):
    return YAML(typ="safe").load(text)


def _tox_job():
    return _workflow()["jobs"]["tox"]


def _named_steps(job):
    return {step["name"]: step for step in job["steps"] if "name" in step}


def test_parity_fence_steps_gate_on_a_live_matrix_cell():
    job = _tox_job()
    steps = _named_steps(job)
    assert INSTALL_STEP in steps, "the Chromium install step is gone"
    assert ENFORCE_STEP in steps, "the enforcement step is gone"
    install = steps[INSTALL_STEP]
    enforce = steps[ENFORCE_STEP]
    # one cell, one pair: if the two conditions diverge, one of the steps
    # silently stops running.
    assert install["if"] == enforce["if"]
    os_match = re.search(r"matrix\.os == '([^']+)'", install["if"])
    py_match = re.search(r"matrix\.python == '([^']+)'", install["if"])
    assert os_match and py_match, install["if"]
    matrix = job["strategy"]["matrix"]
    cells = {(str(o), str(p)) for o in matrix["os"] for p in matrix["python"]}
    cells |= {
        (str(row["os"]), str(row["python"]))
        for row in matrix.get("include", [])
    }
    assert (os_match.group(1), py_match.group(1)) in cells, (
        "the parity fence gates on a matrix cell that no longer exists; "
        "update the two `if:` literals in release.yml"
    )


def test_parity_enforcement_reads_junitxml_counts():
    run = _named_steps(_tox_job())[ENFORCE_STEP]["run"]
    assert "--junitxml" in run
    assert "skipped" in run
    # Matching "1 passed" in stdout also accepts "11 passed" and rejects
    # other valid test counts.
    assert '"1 passed"' not in run


# --------------------------------------------------------------------------
# Actions cache writers: one 10 GB pool per repository
# --------------------------------------------------------------------------


def _cache_writers():
    """Every step in the workflow that can WRITE to the Actions cache.

    Three shapes: an explicit ``actions/cache/save``, a bare
    ``actions/cache@`` (restore plus an implicit post-job save), and a
    buildx ``cache-to`` naming the ``type=gha`` backend.  Yields
    ``(job_name, label, gate)`` where ``gate`` is the step's ``if:``
    (``""`` when it has none).
    """
    out = []
    for job_name, job in _workflow()["jobs"].items():
        for step in job.get("steps", []):
            uses = str(step.get("uses", ""))
            with_block = step.get("with") or {}
            cache_to = str(with_block.get("cache-to", ""))
            writes = (
                "actions/cache/save" in uses
                or re.match(r"actions/cache@", uses) is not None
                or "type=gha" in cache_to
            )
            if writes:
                label = step.get("name") or uses
                gate = str(step.get("if", "")) + cache_to
                out.append((job_name, label, gate))
    return out


def test_every_actions_cache_write_is_branch_gated():
    # The Actions cache is ONE quota per repository (10 GB), shared by the
    # buildx layer exporter and every other writer, and it evicts
    # least-recently-used across the whole pool. binaries-container alone
    # is 13 matrix rows. A writer that runs on every branch and every fork
    # PR evicts the docker layer cache the build depends on, which is how
    # 1.2.31 broke: the release build hit a `not_found` on an evicted
    # blob. Restores stay ungated on purpose; every branch reads through
    # to what main stored.
    writers = _cache_writers()
    assert writers, "no cache writers found: the detector went stale"
    ungated = [
        (job, label)
        for job, label, gate in writers
        if "refs/heads/main" not in gate
    ]
    assert not ungated, (
        "these Actions cache writers are not gated to main, so they write "
        "from every branch and fork PR against a shared 10 GB quota: "
        "{}".format(ungated)
    )


def test_workflow_names_no_retired_branch():
    # The repository develops on a single trunk. A leftover
    # `refs/heads/develop` condition is dead but silent: it evaluates false
    # forever, so the cache write or wiki publish it guards simply stops
    # happening.
    with open(WORKFLOW, encoding="utf-8") as fobj:
        body = fobj.read()
    assert "refs/heads/develop" not in body, (
        "release.yml still gates on the retired `develop` branch; those "
        "conditions are now permanently false"
    )


def test_release_runs_are_never_cancelled():
    # The release test is spelled twice, in `group` and again in
    # `cancel-in-progress`. Let them drift and a release lands in the
    # cancellable group, where the next push kills it mid-publish. A queued
    # run loses its slot too (cancel-in-progress false protects only a run
    # already in flight), so the split group is the whole protection.
    con = _workflow()["concurrency"]
    group = str(con["group"])
    cancel = str(con["cancel-in-progress"])
    for probe in ("workflow_dispatch", "'[release'", "commits[19]"):
        assert probe in group, "concurrency.group lost {}".format(probe)
        assert probe in cancel, "cancel-in-progress lost {}".format(probe)
    # and it must split the group on that test, so check for both arms
    assert "'release'" in group and "'ci'" in group, group


def test_only_dispatches_and_main_pushes_reach_the_release_group():
    # `decide` releases only on a dispatch or a push to main, so the
    # message and commit-count probes apply only to a push to main. Without
    # that gate, a branch push carrying `[release` commits merged from main,
    # or a Dependabot body with a "[Release notes]" link, lands in the
    # uncancellable group and runs in full beside its PR.
    con = _workflow()["concurrency"]
    gated = (
        "(github.event_name == 'push' && github.ref == 'refs/heads/main' "
        "&& (contains("
    )
    for key in ("group", "cancel-in-progress"):
        assert gated in str(con[key]), "{} lost the main-push gate".format(key)


# --------------------------------------------------------------------------
# One working run per commit
# --------------------------------------------------------------------------

# A commit on a branch of this repository raises a push event, and a pull
# request from that branch raises a pull_request event for the same commit.
# The push run does the work. This condition skips the work in the other run.
SAME_REPO_PR = (
    "github.event_name != 'pull_request' || "
    "github.event.pull_request.head.repo.full_name != github.repository"
)


def _needs(job):
    needs = job.get("needs") or []
    return [needs] if isinstance(needs, str) else list(needs)


def _ancestors(jobs, name):
    seen = set()
    pending = _needs(jobs[name])
    while pending:
        parent = pending.pop()
        if parent not in seen:
            seen.add(parent)
            pending.extend(_needs(jobs[parent]))
    return seen


def test_a_same_repository_pull_request_run_keeps_only_the_dco_check():
    jobs = _workflow()["jobs"]
    # A job with no `needs` starts on its own, so each one either carries
    # the condition or is a job that the pull_request run keeps.
    roots = {name for name, job in jobs.items() if not _needs(job)}
    assert roots == {"version", "tox-static", "dco"}, roots
    for name in ("version", "tox-static"):
        assert jobs[name]["if"] == SAME_REPO_PR, name
    assert jobs["dco"]["if"] == "github.event_name == 'pull_request'"
    # The wiki publishes from its own workflow, which no pull request starts.
    with open(WIKI_WORKFLOW, encoding="utf-8") as fobj:
        wiki = _yaml_load(fobj.read())
    triggers = wiki.get("on") or wiki.get(True)
    assert set(triggers) == {"push", "workflow_dispatch"}, triggers
    for name, job in jobs.items():
        if name in roots:
            continue
        # A skipped job skips the jobs that need it, so the two conditions
        # above reach every job that descends from them.
        assert {"version", "tox-static"} & _ancestors(jobs, name), name
        # A status function lets a job run after a skipped one. The rest of
        # such a condition must be false in a pull_request run.
        condition = str(job.get("if", ""))
        if re.search(r"\b(always|cancelled|failure)\(\)", condition):
            assert (
                "needs.preflight.result == 'success'" in condition
                or "github.ref == 'refs/heads/main'" in condition
            ), "{} can run in a skipped pull_request run".format(name)


def test_a_pull_request_run_and_its_push_run_do_not_share_a_group():
    # In one group, the later of the two runs cancels the earlier one on
    # every commit of a pull request from this repository.
    con = _workflow()["concurrency"]
    group = str(con["group"])
    release = group.index("&& 'release'")
    pull_request = group.index("github.event_name == 'pull_request' && 'pr'")
    # The release arm comes first, so a release keeps its own group.
    assert release < pull_request < group.index("|| 'ci'"), group
    # A newer commit replaces the older run of its own kind.
    assert "pull_request" not in str(con["cancel-in-progress"])


def test_perf_gate_override_is_resolved_once_and_honoured_everywhere():
    # The override is resolved in ONE place (the decide step) and read in
    # three that must agree: the perf job's continue-on-error, its compare
    # flags, and the release job's tolerance of a report that never came.
    # Let one drift and either a perf failure blocks a release the operator
    # asked to ship, or a second scan lets a marker mean two things.
    wf = _workflow()
    inputs = (wf.get("on") or wf.get(True))["workflow_dispatch"]["inputs"]
    perf_input = inputs["perf"]
    assert perf_input["options"] == ["gate", "accept", "ignore"], perf_input
    assert perf_input["default"] == "gate", perf_input

    version = wf["jobs"]["version"]
    assert version["outputs"]["perf"] == "${{ steps.d.outputs.perf }}"
    decide = _named_steps(version)["Decide release"]
    assert "INPUT_PERF" in decide["env"], "the decide step lost the input"
    for marker in ("perf:accept", "perf:ignore"):
        assert "'^\\[{}\\]'".format(marker) in decide["run"], marker
    assert "perf_source=" in decide["run"]

    perf = wf["jobs"]["perf"]
    ignore = "needs.version.outputs.perf == 'ignore'"
    assert ignore in str(perf["continue-on-error"]), perf.get(
        "continue-on-error"
    )
    compare = _named_steps(perf)["Compare and gate"]
    assert "PERF_MODE" in compare["env"], "the compare step lost the mode"
    scan = "'^\\[perf:accept\\]'"
    assert scan not in compare["run"], "a second marker scan"
    assert '"$PERF_MODE" = "ignore"' in compare["run"]
    assert '"$PERF_MODE" = "accept"' in compare["run"]
    assert "Performance checks overridden" in compare["run"]

    release = wf["jobs"]["release-prepare"]
    steps = _named_steps(release)
    download = steps["Download performance report"]
    assert ignore in str(download.get("continue-on-error")), download
    notes = steps["Build release notes from HISTORY.md"]
    assert "if [ -f perf/perf-summary.md ]" in notes["run"], notes["run"]


def _compare_commands(run):
    """Each ``benchmarks/compare.py`` command of a step, as a word list.

    The script is read as the shell reads it: a comment is dropped and a
    trailing backslash joins the next line, so a flag that only a comment
    names is part of no command.
    """
    commands, words = [], []
    for line in run.splitlines():
        tokens = line.split()
        for index, token in enumerate(tokens):
            if token.startswith("#"):
                del tokens[index:]
                break
        continued = tokens[-1:] == ["\\"]
        words += tokens[:-1] if continued else tokens
        if not continued:
            if "benchmarks/compare.py" in words:
                commands.append(words)
            words = []
    return commands


def _word_after(words, flag):
    """The word that follows ``flag`` in a command, or ``None``."""
    if flag not in words[:-1]:
        return None
    return words[words.index(flag) + 1]


def test_perf_gate_reads_the_budgets_and_the_expected_gated_list():
    # compare.py runs neither check unless its flag names the file. The
    # paths are the checked-in files that tests/test_benchmarks.py vets.
    perf = _workflow()["jobs"]["perf"]
    commands = _compare_commands(_named_steps(perf)["Compare and gate"]["run"])
    assert any("--baseline" in words for words in commands), (
        "no compare.py call with a baseline: the detector went stale"
    )
    for words in commands:
        command = " ".join(words)
        budgets = _word_after(words, "--budgets")
        assert budgets == "benchmarks/budgets.json", (
            "this call passes when a metric exceeds its checked-in "
            "ceiling: " + command
        )
        if "--baseline" in words:  # nothing is compared without one
            gated = _word_after(words, "--expected-gated")
            assert gated == "benchmarks/expected_gated.txt", (
                "this call passes when a metric on the checked-in list is "
                "not compared: " + command
            )


def test_every_browser_backed_test_module_is_fenced():
    # The enforcement step is the ONLY thing standing between a
    # browser-backed module and running nowhere: these all self-skip
    # without Chromium, which is every environment but the one cell that
    # provisions it. Listing the files by hand let the heat E2E ship
    # outside the fence, so derive the set from disk instead: any module
    # that importorskips playwright must be named in the step.
    tests_dir = os.path.join(ROOT, "tests")
    browser_backed = set()
    myself = os.path.basename(__file__)  # this file names the probe string
    for name in os.listdir(tests_dir):
        if not name.startswith("test_") or not name.endswith(".py"):
            continue
        if name == myself:
            continue
        with open(os.path.join(tests_dir, name), encoding="utf-8") as fobj:
            if 'importorskip("playwright' in fobj.read():
                browser_backed.add(name)
    assert browser_backed, "the playwright detector went stale"
    run = _named_steps(_tox_job())[ENFORCE_STEP]["run"]
    missing = sorted(n for n in browser_backed if n not in run)
    assert not missing, (
        "these browser-backed modules self-skip everywhere and are not "
        "re-driven by the enforcement step, so nothing proves they ever "
        "ran: {}".format(missing)
    )


def test_release_hashes_exactly_what_it_attaches():
    # The SHA256SUMS cp list and the gh-release files: list are both
    # deliberately explicit (a glob would fold the CI-only macos26 assets
    # in), and the attach is one-shot under immutable-release protection,
    # so a name present in one list and missing from the other ships an
    # unhashed asset or a hashed-but-unattached one with no red anywhere.
    steps = _named_steps(_workflow()["jobs"]["release"])
    prepared = _named_steps(_workflow()["jobs"]["release-prepare"])
    hashed = set(
        re.findall(r"binaries/\S+", prepared["Generate SHA256SUMS"]["run"])
    )
    attached = set(
        re.findall(
            r"binaries/\S+", steps["Create GitHub Release"]["with"]["files"]
        )
    )
    assert hashed == attached, (
        "SHA256SUMS and the release files: list disagree; hashed-only: "
        "{}, attached-only: {}".format(
            sorted(hashed - attached), sorted(attached - hashed)
        )
    )


def test_msi_build_recipe_is_shared_and_pinned():
    # The MSI is built in TWO jobs (the gate build, whose msiexec smoke
    # proves the .wxs semantics, and the signed rebuild). The recipe
    # must be one code path or a release ships a signed MSI built
    # differently from the one the gate proved: both jobs must invoke
    # the shared script without regrowing a private wix invocation, and
    # the script's tool and extension pins must match. A docs-only PR
    # never runs the Windows lane, so pin it here.
    script_path = os.path.join(ROOT, ".github", "scripts", "build_msi.sh")
    with open(script_path, encoding="utf-8") as fobj:
        script = fobj.read()
    tool = re.search(r"^WIX_TOOL_VERSION=(\S+)$", script, re.M)
    ext = re.search(r"^WIX_UTIL_VERSION=(\S+)$", script, re.M)
    assert tool is not None, "build_msi.sh lost its wix tool pin"
    assert ext is not None, "build_msi.sh lost its Util extension pin"
    assert tool.group(1) == ext.group(1), (
        "wix pins moved apart: tool {}, extension {}".format(
            tool.group(1), ext.group(1)
        )
    )
    for job_name, step_name in [
        ("binaries-windows", "Build MSI"),
        ("sign-windows", "Rebuild the MSIs from the signed payload"),
    ]:
        run = _named_steps(_workflow()["jobs"][job_name])[step_name]["run"]
        assert ".github/scripts/build_msi.sh" in run, (
            "{}: no longer builds through the shared script".format(job_name)
        )
        assert "wix build" not in run, (
            "{}: grew a private wix invocation beside the shared "
            "script".format(job_name)
        )


def test_setup_window_icon_is_a_bundle_payload():
    # build_setup.sh names the setup window's icon in the theme, and
    # WixStdBA refuses a theme whose icon is missing, so the file must be
    # a payload of the bundle under the same name.
    script_path = os.path.join(ROOT, ".github", "scripts", "build_setup.sh")
    with open(script_path, encoding="utf-8") as fobj:
        script = fobj.read()
    icons = set(re.findall(r'<Window IconFile="([^"]+)" ', script))
    assert len(icons) == 1, "build_setup.sh must name one window icon"
    (icon,) = icons
    with open(
        os.path.join(ROOT, "packaging", "msi", "setup.wxs"), encoding="utf-8"
    ) as fobj:
        payloads = re.findall(r'<Payload SourceFile="([^"]+)"', fobj.read())
    assert [p.rsplit("\\", 1)[-1] for p in payloads] == [icon], payloads
    assert os.path.isfile(os.path.join(ROOT, "packaging", "windows", icon))


def test_msi_smoke_checks_first_launch_before_uninstall():
    for job_name, step_name in [
        ("binaries-windows", "Smoke-test MSI (install, verify, uninstall)"),
        (
            "sign-windows",
            "Smoke-test the signed amd64 MSI (install, uninstall)",
        ),
    ]:
        step = _named_steps(_workflow()["jobs"][job_name])[step_name]
        assert not step.get("continue-on-error", False)
        run = step["run"]
        smoke = run.index("python .github/scripts/smoke_windows_first_run.py")
        assert run.index("msi_install ") < smoke
        assert smoke < run.rindex("msi_uninstall ")


def test_msi_smoke_steps_share_the_msiexec_helpers():
    # The msiexec incantation (MSYS2_ARG_CONV_EXCL, exit 3010 counted
    # as the reboot-required success it is, the log tail on failure)
    # lives once in msi_smoke.sh. A step spelling msiexec by hand
    # regrows the duplicate and its 3010 flake, which in sign-windows
    # fails the release.
    for job_name, step_name in [
        ("binaries-windows", "Smoke-test MSI (install, verify, uninstall)"),
        (
            "binaries-windows",
            "Smoke-test MSI upgrade (remembered properties, restart, reload)",
        ),
        (
            "sign-windows",
            "Smoke-test the signed amd64 MSI (install, uninstall)",
        ),
    ]:
        run = _named_steps(_workflow()["jobs"][job_name])[step_name]["run"]
        assert ".github/scripts/msi_smoke.sh" in run, step_name
        assert "msiexec /i" not in run, step_name
        assert "msiexec /x" not in run, step_name


# --------------------------------------------------------------------------
# Windows signing: the signed set must be what actually ships
# --------------------------------------------------------------------------

SIGN_JOB = "sign-windows"
UPLOAD_STEP = "Upload the signed set"
OVERLAY_STEP = "Overlay the signed Windows artifacts"


def test_signed_upload_name_dodges_the_broad_release_download():
    # The release job merges every cronstable-* artifact into one
    # directory, so a signed artifact matching that pattern would leave
    # signed and unsigned copies of the same filenames to fight over
    # download order. The overlay step must also name exactly the
    # artifact the sign job uploads.
    upload = _named_steps(_workflow()["jobs"][SIGN_JOB])[UPLOAD_STEP]
    name = str(upload["with"]["name"])
    release_steps = _named_steps(_workflow()["jobs"]["release-prepare"])
    broad = str(release_steps["Download release binaries"]["with"]["pattern"])
    assert not fnmatch.fnmatch(name, broad), (
        "signed artifact name {!r} matches the broad download pattern "
        "{!r}".format(name, broad)
    )
    assert str(release_steps[OVERLAY_STEP]["with"]["name"]) == name


def test_release_overlays_the_signed_set_before_hashing():
    # The overlay must sit after the broad download (or the unsigned
    # set wins) and before SHA256SUMS (or the sums describe bytes that
    # are not attached). It runs unconditionally: release-prepare needs
    # sign-windows, so the signed set exists whenever this job runs, and
    # any condition could only let a release ship unsigned.
    job = _workflow()["jobs"]["release-prepare"]
    assert SIGN_JOB in job["needs"]
    names = [step.get("name") for step in job["steps"]]
    assert (
        names.index("Download release binaries")
        < names.index(OVERLAY_STEP)
        < names.index("Generate SHA256SUMS")
    )
    overlay = _named_steps(job)[OVERLAY_STEP]
    assert "if" not in overlay


def test_signed_set_covers_every_windows_release_asset():
    # A Windows asset added to the release lists must go through the
    # sign job too, and one that stops shipping must leave it, or a new
    # asset ships unsigned beside its signed siblings.
    upload = _named_steps(_workflow()["jobs"][SIGN_JOB])[UPLOAD_STEP]
    signed = {
        os.path.basename(line.strip())
        for line in str(upload["with"]["path"]).splitlines()
        if line.strip()
    }
    release_steps = _named_steps(_workflow()["jobs"]["release"])
    attached = set(
        re.findall(
            r"binaries/(cronstable-windows-\S+)",
            release_steps["Create GitHub Release"]["with"]["files"],
        )
    )
    assert signed == attached, "signed-only: {}, attached-only: {}".format(
        sorted(signed - attached), sorted(attached - signed)
    )


def test_decide_step_env_covers_every_signing_secret():
    # The check step's env block is the single enumeration of the
    # signing secrets (its shell derives the missing-secret check from
    # the AZURE_* env vars). A secret referenced by a later step but
    # absent from the env block is not checked: the step passes and the
    # job then fails mid-release.
    job = _workflow()["jobs"][SIGN_JOB]
    check = _named_steps(job)["Require the signing secrets"]
    env_keys = set(check.get("env") or {})
    referenced = set()
    for step in job["steps"]:
        referenced |= set(re.findall(r"secrets\.(AZURE_\w+)", str(step)))
    assert referenced, "no AZURE_ secret references: the detector went stale"
    missing = sorted(referenced - env_keys)
    assert not missing, (
        "signing secrets referenced by sign-windows steps but not gated "
        "by the decide step's env block: {}".format(missing)
    )


def test_refusal_message_assets_are_release_assets():
    # The one-file refusal names the zips, and the names are owned by
    # the release attach list: a rename there must move the message too,
    # or it sends users hunting for a filename no release carries.
    from cronstable import winservice

    release_steps = _named_steps(_workflow()["jobs"]["release"])
    attached = set(
        re.findall(
            r"binaries/(cronstable-windows-\S+)",
            release_steps["Create GitHub Release"]["with"]["files"],
        )
    )
    for asset in winservice.ONEDIR_RELEASE_ASSETS:
        assert asset in attached, (
            "the refusal message names {}, which the release does not "
            "attach".format(asset)
        )


def _sign_action():
    path = os.path.join(
        ROOT, ".github", "actions", "sign-artifacts", "action.yml"
    )
    with open(path, encoding="utf-8") as fobj:
        return YAML(typ="safe").load(fobj.read())


def _sign_attempts():
    """The signing calls inside the local retrying action, in order."""
    return [
        step
        for step in _sign_action()["runs"]["steps"]
        if "artifact-signing-action" in str(step.get("uses", ""))
    ]


def test_every_signing_step_carries_a_timestamp():
    # Artifact Signing rotates its leaf certificates within days and
    # the signing action does not timestamp by default, so an
    # untimestamped signature dies with its certificate. Every attempt
    # must pin both timestamp inputs.
    attempts = _sign_attempts()
    assert attempts, "no signing steps found: the detector went stale"
    for step in attempts:
        with_block = step.get("with") or {}
        assert with_block.get("timestamp-rfc3161"), step.get("name")
        assert with_block.get("timestamp-digest"), step.get("name")


def test_signing_goes_through_the_retrying_action():
    # A call site that reaches for the vendor action directly gets no
    # retry, so one gallery blip fails the release again.
    for step in _workflow()["jobs"][SIGN_JOB]["steps"]:
        assert "artifact-signing-action" not in str(step.get("uses", "")), (
            "{}: signs outside the retrying local action".format(
                step.get("name")
            )
        )
    call_sites = [
        step
        for step in _workflow()["jobs"][SIGN_JOB]["steps"]
        if str(step.get("uses", "")) == "./.github/actions/sign-artifacts"
    ]
    assert call_sites, "no signing call sites: the detector went stale"


def test_signing_retries_a_transient_failure():
    # The vendor action reinstalls its module from the PowerShell
    # gallery on every call, and a gallery blip fails the step before a
    # byte is signed (a 2026-08-17 release run died on "Unable to find
    # repository 'PSGallery'" and a plain re-run signed fine). So the
    # ladder must keep more than one attempt, every attempt but the
    # last must be non-fatal, and the last must NOT be: an exhausted
    # ladder has to fail the release rather than ship unsigned bytes
    # under a green check.
    attempts = _sign_attempts()
    assert len(attempts) > 1, "the signing retry ladder lost its retries"
    for step in attempts[:-1]:
        assert step.get("continue-on-error") is True, step.get("name")
    assert not attempts[-1].get("continue-on-error"), (
        "the last signing attempt swallows its own failure, so an "
        "exhausted ladder would ship unsigned"
    )
    # Each retry runs only when the attempt before it failed, so a
    # first attempt that signs costs nothing.
    for previous, step in zip(attempts, attempts[1:]):
        gate = "steps.{}.outcome".format(previous["id"])
        assert gate in str(step.get("if", "")), step.get("name")


def test_signing_retries_repeat_the_same_call():
    # One call written three times: a `with` or a version that drifts
    # between attempts means the retry signs on terms the first attempt
    # was never given.
    attempts = _sign_attempts()
    for step in attempts[1:]:
        assert step["uses"] == attempts[0]["uses"], step.get("name")
        assert step["with"] == attempts[0]["with"], step.get("name")


def _matrix_images():
    """(job, image) for every container base image the matrices name."""
    out = []
    for name, job in _workflow()["jobs"].items():
        for entry in (
            job.get("strategy", {}).get("matrix", {}).get("include", []) or []
        ):
            if isinstance(entry, dict) and "image" in entry:
                out.append((name, entry["image"]))
    return out


def test_every_container_base_image_is_pinned_to_a_distro_release():
    # The libc floor of a container-built binary is a property of the base
    # image, so a floating tag makes it drift on its own: `python:3.14-alpine`
    # walked from Alpine 3.19 to 3.24 and took the musl floor from 1.2.4 to
    # 1.2.6 with it, with CI green throughout because the smoke test runs on
    # the same image that raised it.  Every base must therefore name a distro
    # release, not just a Python version.
    floating = []
    for job, image in _matrix_images():
        _, _, tag = image.rpartition(":")
        if tag == image or tag in ("latest", ""):
            floating.append((job, image))
            continue
        if image.startswith("python:") and not re.search(
            r"(alpine\d+\.\d+|slim-[a-z]+)$", tag
        ):
            floating.append((job, image))
    assert not floating, (
        "these base images float, so the libc floor moves without an edit: "
        "{}".format(sorted(floating))
    )


def _declared_floors():
    """arch -> the glibc floor its build lane declares."""
    floors = {}
    for job in _workflow()["jobs"].values():
        for entry in (
            job.get("strategy", {}).get("matrix", {}).get("include", []) or []
        ):
            if not isinstance(entry, dict):
                continue
            if entry.get("floor") and entry.get("arch"):
                floors[entry["arch"]] = str(entry["floor"])
    return floors


def test_package_dependencies_declare_the_floor_the_lane_enforces():
    # The .deb/.rpm `libc6 >= X` dependency is the only thing that stops a
    # package installing on a host the binary cannot start on, and it is
    # spelled in a second place: build_packages.sh's table.  elf_floor.py
    # enforces the workflow's number against the actual bytes, so if the two
    # disagree the packages promise something nothing checks.
    script = os.path.join(ROOT, ".github", "scripts", "build_packages.sh")
    with open(script, encoding="utf-8") as fobj:
        body = fobj.read()
    rows = re.search(r'ROWS="\n(.*?)\n"', body, re.S)
    assert rows, "build_packages.sh no longer carries a ROWS table"
    packaged = {}
    for line in rows.group(1).splitlines():
        fields = line.split()
        if len(fields) == 4:
            packaged[fields[0]] = fields[3]
    assert packaged, "the ROWS table parsed to nothing"

    declared = _declared_floors()
    mismatched = {
        arch: (floor, declared.get(arch))
        for arch, floor in packaged.items()
        if declared.get(arch) != floor
    }
    assert not mismatched, (
        "packaged floor != the floor the build lane declares and elf_floor.py "
        "enforces, as {{arch: (packaged, lane)}}: {}".format(mismatched)
    )


def test_every_32_bit_arm_row_asserts_its_abi():
    # On 32-bit ARM the glibc version is only half the ABI, and the other half
    # is invisible to every functional test: the float ABI, and the newest
    # instruction set anything in the bundle needs.  The 1.2.41 armv6 binary
    # shipped 27 members of ARMv7 object code, because under QEMU an ARMv6
    # container reports armv7l from uname and pip installed armv7l wheels; it
    # passed every smoke test and could not have run on the Raspberry Pi 1 the
    # row exists for.  elf_floor.py's --arm-float/--max-arm-arch checks are what
    # catch that, so no ARM row may ship without them.
    arm = {"armv5", "armv6", "armv7", "armel"}
    missing = []
    for name, job in _workflow()["jobs"].items():
        # Only the lanes that freeze a binary. pq-wheels compiles one
        # dependency wheel for the container images and never runs
        # PyInstaller, so it has no bundle for elf_floor.py to hold to an
        # ABI.
        if "dist/cronstable" not in str(job.get("steps", [])):
            continue
        # Actions merges every `include` entry naming an arch into that
        # arch's rows, so the gate can sit on one entry (the per-arch row)
        # while another (a per-libc-and-arch row adding pq) names the same
        # arch without it. Judge the merged row: an arch is gated when any
        # of its entries carries armgate.
        gated = {}
        for entry in (
            job.get("strategy", {}).get("matrix", {}).get("include", []) or []
        ):
            if not isinstance(entry, dict) or entry.get("arch") not in arm:
                continue
            gated[entry["arch"]] = gated.get(entry["arch"], False) or bool(
                entry.get("armgate")
            )
        missing.extend(
            (name, arch) for arch, ok in sorted(gated.items()) if not ok
        )
    assert not missing, (
        "these 32-bit ARM rows declare no armgate, so nothing checks their "
        "float ABI or instruction set: {}".format(sorted(missing))
    )


def test_nfpm_recipes_avoid_the_broken_tree_content_type():
    # nfpm 2.47.0 emits a GNU base-256 tar mode header for `type: tree`
    # entries, which apk-tools rejects outright (nfpm issue #1112; the fix
    # landed upstream after that release and is in no released version).  The
    # current recipes use explicit src/dst entries only, so they are unaffected,
    # and one future `type: tree` edit would silently produce an Alpine package
    # that cannot be installed.
    for name in ("nfpm.yaml", "apk.yaml"):
        path = os.path.join(ROOT, "packaging", "nfpm", name)
        with open(path, encoding="utf-8") as fobj:
            body = fobj.read()
        assert "type: tree" not in body, (
            "{} uses `type: tree`, which the pinned nfpm packages in a form "
            "apk-tools rejects".format(name)
        )


def test_apk_packages_are_built_from_the_musl_binaries():
    # nfpm never inspects what it packages, so an .apk built from the glibc
    # manylinux binary installs cleanly on Alpine and then fails at exec, with
    # nothing in the build able to notice.  The apk loop must therefore read the
    # -musl artifacts, and its recipe must not carry a glibc dependency.
    script = os.path.join(ROOT, ".github", "scripts", "build_packages.sh")
    with open(script, encoding="utf-8") as fobj:
        body = fobj.read()
    apk_loop = body.split("while read -r arch alpine_arch")[-1]
    assert "cronstable-linux-$arch-musl" in apk_loop, (
        "the apk loop no longer reads the musl binaries"
    )
    deb_loop = body.split("while read -r arch nfpm_arch deb_arch floor")[-1]
    assert (
        "cronstable-linux-$arch-musl"
        not in deb_loop.split("while read -r arch alpine_arch")[0]
    ), "the deb/rpm loop reads a musl binary"
    # And the recipe must declare no libc dependency: a musl binary carries its
    # own requirement, and a glibc floor here would be both wrong and untested.
    with open(
        os.path.join(ROOT, "packaging", "nfpm", "apk.yaml"), encoding="utf-8"
    ) as fobj:
        recipe = _yaml_load(fobj.read())
    assert not recipe.get("depends"), (
        "the apk recipe declares dependencies: {}".format(
            recipe.get("depends")
        )
    )
    assert not recipe.get("overrides"), (
        "the apk recipe carries format overrides it cannot use"
    )


def _unit_settings(path):
    """``{section: {key: [values]}}`` of a systemd unit file."""
    settings = {}
    section = None
    with open(path, encoding="utf-8") as fobj:
        for line in fobj.read().splitlines():
            line = line.strip()
            if not line or line.startswith(("#", ";")):
                continue
            if line.startswith("[") and line.endswith("]"):
                section = settings.setdefault(line[1:-1], {})
                continue
            key, _, value = line.partition("=")
            section.setdefault(key.strip(), []).append(value.strip())
    return settings


def test_the_systemd_unit_delegates_its_cgroup_and_survives_job_oom_kills():
    # resourceLimits needs the unit's cgroup, chowned to the User= the daemon
    # runs as. The unit delegates memory and pids only: Delegate=yes would
    # turn on the cpu controller in system.slice, which makes every service
    # a CPU group of its own, so a job's priority would order it only
    # against cronstable's own processes. A job killed at its own memory cap
    # must not stop the service (OOMPolicy=continue), and KillMode=mixed lets
    # the daemon drain its jobs on stop. A value listed twice is a later
    # override.
    unit = "packaging/systemd/cronstable.service"
    service = _unit_settings(os.path.join(ROOT, *unit.split("/")))["Service"]
    expected = {
        "Delegate": ["memory pids"],
        "OOMPolicy": ["continue"],
        "KillMode": ["mixed"],
        "User": ["cronstable"],
    }
    assert {key: service.get(key) for key in expected} == expected
    # the fenced file is the one the .deb and .rpm install
    with open(
        os.path.join(ROOT, "packaging", "nfpm", "nfpm.yaml"), encoding="utf-8"
    ) as fobj:
        recipe = _yaml_load(fobj.read())
    (entry,) = [
        item
        for item in recipe["contents"]
        if item["dst"] == "/usr/lib/systemd/system/cronstable.service"
    ]
    assert entry["src"] == "./" + unit


# --------------------------------------------------------------------------
# Frozen builds: the cap backends must reach every bundle
# --------------------------------------------------------------------------

_CRONSTABLE_MODULE = re.compile(r"cronstable(?:\.\w+)+")


def _select_backend():
    """The ``limits._select_backend`` function definition."""
    with open(
        os.path.join(ROOT, "cronstable", "limits.py"), encoding="utf-8"
    ) as fobj:
        tree = ast.parse(fobj.read())
    (func,) = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_select_backend"
    ]
    return func


def _cap_backend_modules(func):
    """Every module ``_select_backend`` can load.

    That is each ``cronstable.*`` name the function spells out, plus each
    top-level module defining the ``Backend`` class it instantiates, so a
    backend whose name is computed is counted too.
    """
    named = {
        node.value
        for node in ast.walk(func)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and _CRONSTABLE_MODULE.fullmatch(node.value)
    }
    package = os.path.join(ROOT, "cronstable")
    for name in sorted(os.listdir(package)):
        if not name.endswith(".py"):
            continue
        with open(os.path.join(package, name), encoding="utf-8") as fobj:
            if re.search(r"^class Backend\b", fobj.read(), re.MULTILINE):
                named.add("cronstable." + name[: -len(".py")])
    return named


def _static_imports(func):
    """Module names the import statements inside ``func`` load."""
    names = set()
    for node in ast.walk(func):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            # limits.py sits in the cronstable package itself
            parts = ["cronstable"] if node.level else []
            base = ".".join(parts + ([node.module] if node.module else []))
            names.add(base)
            names.update(base + "." + alias.name for alias in node.names)
    return names


def _spec_hiddenimports():
    """The spec's unconditional ``hiddenimports`` entries.

    Only top-level statements count: an entry inside ``try:`` or ``if``
    depends on the build env, and a backend belongs in every bundle.
    """
    with open(
        os.path.join(ROOT, "pyinstaller", "cronstable.spec"), encoding="utf-8"
    ) as fobj:
        tree = ast.parse(fobj.read())

    def names_hiddenimports(node):
        return isinstance(node, ast.Name) and node.id == "hiddenimports"

    names = set()
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            names_hiddenimports(target) for target in node.targets
        ):
            value = node.value
        elif isinstance(node, ast.AugAssign) and names_hiddenimports(
            node.target
        ):
            value = node.value
        elif (
            isinstance(node, ast.Expr)
            and isinstance(node.value, ast.Call)
            and isinstance(node.value.func, ast.Attribute)
            and node.value.func.attr in ("append", "extend")
            and names_hiddenimports(node.value.func.value)
        ):
            value = node.value
        else:
            continue
        names.update(
            item.value
            for item in ast.walk(value)
            if isinstance(item, ast.Constant) and isinstance(item.value, str)
        )
    return names


def test_every_cap_backend_is_visible_to_the_frozen_build():
    # limits._select_backend loads the cap backend inside a function.
    # PyInstaller's analysis follows an import statement there and misses an
    # importlib call on a computed name, and a bundle without the backend
    # leaves every cap on its platform unenforced and refuses every run of
    # a resourceLimits.required job. So each backend is imported statically
    # in _select_backend or listed in the spec's hiddenimports.
    func = _select_backend()
    backends = _cap_backend_modules(func)
    # the fence must find the backends it guards
    assert {"cronstable._cgroups", "cronstable._jobobjects"} <= backends, (
        backends
    )
    visible = _static_imports(func) | _spec_hiddenimports()
    missing = sorted(backends - visible)
    assert not missing, (
        "frozen builds ship without these cap backends: limits."
        "_select_backend has no static import of them and the spec's "
        "hiddenimports does not list them: {}".format(", ".join(missing))
    )


def test_the_bundle_check_names_every_cap_backend():
    # pyinstaller/check_bundle.sh proves the built bundle holds what the
    # fence above proves the analysis can see. A backend it does not name
    # goes unchecked in the artifacts.
    script = os.path.join(ROOT, "pyinstaller", "check_bundle.sh")
    with open(script, encoding="utf-8") as fobj:
        match = re.search(r'^modules="([^"]*)"$', fobj.read(), re.MULTILINE)
    assert match, 'check_bundle.sh no longer sets modules="..."'
    assert set(match.group(1).split()) == _cap_backend_modules(
        _select_backend()
    )


def test_every_frozen_build_checks_its_bundle():
    # Every lane that freezes a binary runs check_bundle.sh on it, through
    # smoke_frozen.sh on the POSIX lanes or directly on Windows, for each
    # layout it ships.
    with open(
        os.path.join(ROOT, "pyinstaller", "smoke_frozen.sh"), encoding="utf-8"
    ) as fobj:
        assert 'sh pyinstaller/check_bundle.sh "$bin"' in fobj.read()
    freezing = {}
    for name, job in _workflow()["jobs"].items():
        runs = "\n".join(
            step["run"]
            for step in job.get("steps", [])
            if isinstance(step.get("run"), str)
        )
        if "pyinstaller/cronstable.spec" in runs:
            freezing[name] = runs
    # the fence must find the binary lanes
    assert "binaries" in freezing and "binaries-windows" in freezing
    unchecked = sorted(
        name
        for name, runs in freezing.items()
        if "pyinstaller/smoke_frozen.sh" not in runs
        and "pyinstaller/check_bundle.sh" not in runs
    )
    assert not unchecked, (
        "these jobs freeze a binary without checking its bundle: {}".format(
            unchecked
        )
    )
    windows = freezing["binaries-windows"]
    for exe in ("dist/cronstable.exe", "dist/cronstable/cronstable.exe"):
        assert "sh pyinstaller/check_bundle.sh " + exe in windows, exe


def _single_quoted_scripts():
    """Every (job, step, line) inside a `sh -euc '...'` container script.

    The container lanes hand their whole build to `docker run ... sh -euc '`
    as one single-quoted argument that closes on a line holding only the
    quote.  Bash ends the argument at the first apostrophe, so one inside
    (a comment that said "the interpreter's ssl module" did it) splits the
    script: the container runs the head, and the runner's own bash runs
    the tail, which fails on the first helper only the container provides
    (`retry: command not found`).  Every row of the job fails.
    """
    opener = re.compile(r"\b(?:ba)?sh -[a-z]*c '$")
    for name, job in _workflow()["jobs"].items():
        for step in job.get("steps", []):
            run = step.get("run")
            if not isinstance(run, str):
                continue
            inside = False
            for line in run.splitlines():
                if inside:
                    if line.strip() == "'":
                        inside = False
                    else:
                        yield name, step.get("name", "?"), line
                elif opener.search(line.rstrip()):
                    inside = True


def test_container_scripts_carry_no_apostrophe():
    offenders = [
        "{} / {}: {}".format(job, step, line.strip())
        for job, step, line in _single_quoted_scripts()
        if "'" in line
    ]
    assert not offenders, (
        "an apostrophe inside a single-quoted container script ends the "
        "script early and runs the rest on the runner: {}".format(offenders)
    )
    # The fence must also find something to check: the container lanes
    # still use this shape.
    assert any(True for _ in _single_quoted_scripts()), (
        "no single-quoted container script found; the fence is blind"
    )

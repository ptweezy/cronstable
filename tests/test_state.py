"""The optional durable state backend: config, records, cursor, lease, probe.

Exercises :mod:`cronstable.state` and its config/lifecycle wiring end to end
against a real temp directory (the "local filesystem == Amazon S3 Files, one
backend" path), with the topology probe and clock stubbed where a test needs to
drive them deterministically.
"""

import asyncio
import contextlib
import datetime
import json
import logging
import os
import shutil
import sys
import threading
import time
import types

import pytest

from cronstable import state
from cronstable.config import ConfigError, parse_config_string
from cronstable.cron import Cron, JobRunInfo, _job_run_info_from_dict
from cronstable.dag import DAG_LEASE_PREFIX
from cronstable.job import JobOutputStream
from cronstable.platform import exclusive_file_lock
from cronstable.state import (
    DOCS_DIR,
    RECORDS_DIR,
    FilesystemStateBackend,
    Lease,
    RenewalPace,
    _fs_safe,
    _record_epoch,
    _unescape_mount,
    detect_topology,
    make_state_backend,
)
from tests._configs import _DEP_JOB, _ONE_JOB
from tests._helpers import (
    start_state,
    _UTC,
    _backend,
    _drain_state_writes,
    _reap_running,
    _state_cfg,
    _wait_until,
    _write_raw_record,
)


def _info(second=0, outcome="success", exit_code=0, fail_reason=None):
    dt = datetime.datetime(2026, 7, 1, 0, 0, second, tzinfo=_UTC)
    return JobRunInfo(
        outcome=outcome,
        exit_code=exit_code,
        started_at=dt,
        finished_at=dt,
        fail_reason=fail_reason,
        output=JobOutputStream(),
    )


# --- config parsing -------------------------------------------------------


def test_no_state_section_is_none():
    # stateless by default: no `state:` -> no config, nothing constructed.
    assert _state_cfg("") is None


def test_state_defaults_filled():
    cfg = _state_cfg("state:\n  path: /var/lib/cronstable\n")
    assert cfg is not None
    assert cfg["path"] == "/var/lib/cronstable"
    assert cfg["topology"] == "auto"
    assert cfg["deploymentId"] is None


def test_state_all_fields():
    cfg = _state_cfg(
        "state:\n"
        "  path: /mnt/s3files/cronstable\n"
        "  topology: shared\n"
        "  deploymentId: my-app\n"
    )
    assert cfg["topology"] == "shared"
    assert cfg["deploymentId"] == "my-app"


def test_state_path_required_by_schema():
    # `path` is a required key in the schema.
    with pytest.raises(ConfigError):
        _state_cfg("state:\n  topology: shared\n")


def test_state_path_rejects_blank():
    with pytest.raises(ConfigError, match="state.path is required"):
        _state_cfg("state:\n  path: '   '\n")


def test_state_topology_enum_validated():
    with pytest.raises(ConfigError):
        _state_cfg("state:\n  path: /x\n  topology: bogus\n")


def test_multiple_state_sections_via_include_rejected(tmp_path):
    child = tmp_path / "child.yaml"
    child.write_text("state:\n  path: /b\n")
    parent = tmp_path / "parent.yaml"
    parent.write_text("state:\n  path: /a\ninclude:\n  - child.yaml\n")
    from cronstable.config import parse_config_file

    with pytest.raises(ConfigError, match="multiple state configs"):
        parse_config_file(str(parent))


def test_state_section_from_config_dir(tmp_path):
    # a config directory: the `state` section is picked up from whichever file
    # carries it (the multi-file merge path in _parse_config_dir).
    (tmp_path / "10-jobs.yaml").write_text(
        "jobs:\n  - name: j\n    command: 'true'\n    schedule: '* * * * *'\n"
    )
    (tmp_path / "20-state.yaml").write_text("state:\n  path: /srv/state\n")
    from cronstable.config import parse_config

    cfg = parse_config(str(tmp_path))
    assert cfg.state_config is not None
    assert cfg.state_config["path"] == "/srv/state"


def test_multiple_state_sections_in_dir_rejected(tmp_path):
    (tmp_path / "a.yaml").write_text("state:\n  path: /a\n")
    (tmp_path / "b.yaml").write_text("state:\n  path: /b\n")
    from cronstable.config import parse_config

    with pytest.raises(ConfigError, match="Multiple 'state' configurations"):
        parse_config(str(tmp_path))


# --- backend construction / factory --------------------------------------


def test_factory_builds_filesystem(tmp_path):
    cfg = _state_cfg("state:\n  path: " + str(tmp_path) + "\n")
    backend = make_state_backend(cfg, lambda: "js")
    assert isinstance(backend, FilesystemStateBackend)


def test_factory_unknown_backend_raises(tmp_path):
    cfg = {"path": str(tmp_path), "backend": "nope"}
    with pytest.raises(ConfigError, match="unknown state.backend"):
        make_state_backend(cfg, lambda: "js")  # type: ignore[arg-type]


async def test_start_creates_layout(fs_backend_factory, tmp_path):
    await fs_backend_factory(deploymentId="app1")
    base = os.path.join(str(tmp_path), "app1")
    for sub in ("records", "leases", "quarantine", "tmp"):
        assert os.path.isdir(os.path.join(base, sub))
    # the write-probe file is cleaned up after start.
    assert not any(
        n.endswith(".probe")
        for n in os.listdir(os.path.join(base, "tmp"))
    )


async def test_default_namespace(fs_backend, tmp_path):
    backend = fs_backend  # deploymentId None
    assert backend.namespace == "default"
    assert os.path.isdir(os.path.join(str(tmp_path), "default", "records"))


async def test_start_failure_on_unwritable_path(tmp_path):
    # point the store at an existing *file*: makedirs under it raises OSError.
    afile = tmp_path / "not-a-dir"
    afile.write_text("x")
    backend = _backend(tmp_path, path=str(afile))
    with pytest.raises(OSError):
        await backend.start()


# --- records + derived cursor --------------------------------------------


async def test_append_and_list_roundtrip(fs_backend):
    backend = fs_backend
    rid = await backend.append_record("runs", {"outcome": "success", "n": 1})
    assert isinstance(rid, str) and rid
    await backend.append_record("runs", {"outcome": "failure", "n": 2})
    got = await backend.list_records("runs")
    assert [r["n"] for r in got] == [1, 2]
    assert got[0]["outcome"] == "success"


async def test_list_missing_stream_is_empty(fs_backend):
    backend = fs_backend
    assert await backend.list_records("never-written") == []


async def test_list_newest_first_and_limit(fs_backend):
    backend = fs_backend
    for i in range(5):
        await backend.append_record("s", {"i": i})
    newest = await backend.list_records("s", newest_first=True, limit=2)
    assert [r["i"] for r in newest] == [4, 3]
    oldest = await backend.list_records("s", limit=3)
    assert [r["i"] for r in oldest] == [0, 1, 2]


async def test_list_records_predicate_and_max_matches(fs_backend):
    backend = fs_backend
    for i in range(10):
        await backend.append_record(
            "s", {"i": i, "kind": "even" if i % 2 == 0 else "odd"}
        )
    # predicate + max_matches=1: the single newest matching record, and the
    # scan stops at it (the early-stop the artifact-name lookup relies on).
    newest_odd = await backend.list_records(
        "s",
        newest_first=True,
        predicate=lambda r: r.get("kind") == "odd",
        max_matches=1,
    )
    assert [r["i"] for r in newest_odd] == [9]
    # predicate with no max_matches: the whole filtered window, newest first.
    evens = await backend.list_records(
        "s", newest_first=True, predicate=lambda r: r.get("kind") == "even"
    )
    assert [r["i"] for r in evens] == [8, 6, 4, 2, 0]
    # `limit` still bounds the WINDOW of records considered, so a predicate
    # only ever matches within the newest `limit`: no "even" in {9, 8} beyond
    # index 8, so limiting to 2 yields just index 8.
    limited = await backend.list_records(
        "s",
        newest_first=True,
        limit=2,
        predicate=lambda r: r.get("kind") == "even",
    )
    assert [r["i"] for r in limited] == [8]
    # no predicate/max_matches => unchanged behaviour.
    assert [r["i"] for r in await backend.list_records("s", limit=3)] == [
        0,
        1,
        2,
    ]


async def test_records_are_immutable_and_versioned(fs_backend):
    backend = fs_backend
    await backend.append_record("s", {"k": "v"})
    stream_dir = backend._stream_dir("s")
    files = [n for n in os.listdir(stream_dir) if n.endswith(".json")]
    assert len(files) == 1
    with open(os.path.join(stream_dir, files[0])) as fobj:
        on_disk = json.loads(fobj.read())
    assert on_disk["schemaVersion"] == state.SCHEMA_VERSION
    assert on_disk["data"] == {"k": "v"}


def test_the_old_scheme_version_spelling_still_resolves():
    # SCHEMA_VERSION was renamed off its collision with the unrelated
    # fingerprint.SCHEME_VERSION. The old spelling is a module-level name a
    # downstream script may import, so it stays as an alias.
    assert state.SCHEME_VERSION == state.SCHEMA_VERSION


async def test_derive_max_is_order_independent(fs_backend):
    backend = fs_backend
    for ts in (5, 3, 8, 1, 4):
        await backend.append_record("s", {"ts": ts})
    assert await backend.derive_max("s", "ts") == 8


async def test_derive_max_empty_and_missing_field(fs_backend):
    backend = fs_backend
    assert await backend.derive_max("s", "ts") is None
    await backend.append_record("s", {"other": 1})
    assert await backend.derive_max("s", "ts") is None


async def test_derive_max_ignores_incomparable(fs_backend):
    backend = fs_backend
    await backend.append_record("s", {"v": "abc"})
    await backend.append_record("s", {"v": 5})  # int vs str: incomparable
    # does not raise; keeps the first-seen value.
    assert await backend.derive_max("s", "v") == "abc"


async def test_derive_max_fails_closed_on_read_error(fs_backend):
    # H1: an ENVIRONMENTAL read error (NFS blip, AV hold, cross-user EACCES)
    # on one record must fail the whole derive (raise), never silently return
    # the max over the SURVIVORS -- a value below the true max, which regresses
    # the "last fired" watermark and makes catch-up replay an already-run slot.
    backend = fs_backend
    for ts in (1, 2, 3):
        await backend.append_record("s", {"ts": ts})
    stream_dir = backend._stream_dir("s")
    names = sorted(n for n in os.listdir(stream_dir) if n.endswith(".json"))
    # make the NEWEST record raise OSError on open: swap the file for a
    # directory of the same name (open() on a dir raises OSError everywhere).
    victim = os.path.join(stream_dir, names[-1])
    os.remove(victim)
    os.mkdir(victim)
    with pytest.raises(OSError):
        await backend.derive_max("s", "ts")
    # list_records stays BEST-EFFORT (non-strict): it still swallows the
    # unreadable record and returns the survivors, so the fix is localized to
    # the watermark path.
    survived = await backend.list_records("s")
    assert {r["ts"] for r in survived} == {1, 2}


async def test_derive_max_still_skips_poison_record(fs_backend):
    # the strict path fails closed only for ENVIRONMENTAL errors; a genuinely
    # corrupt (content-bad) record is unrecoverable and is still quarantined
    # and skipped, so one poison object can never wedge the watermark forever.
    backend = fs_backend
    await backend.append_record("s", {"ts": 5})
    stream_dir = backend._stream_dir("s")
    with open(os.path.join(stream_dir, "00000-bad.json"), "w") as fobj:
        fobj.write("{not json")
    assert await backend.derive_max("s", "ts") == 5


def _spy_reads(backend):
    """Wrap ``_read_record`` to record which record files a derive parses."""
    read = []
    real = FilesystemStateBackend._read_record

    def spying(stream_dir, name, **kwargs):
        read.append(name)
        return real(backend, stream_dir, name, **kwargs)

    backend._read_record = spying
    return read


async def test_derive_max_incremental_fold_reads_only_new_records(fs_backend):
    # the watermark memo: a repeat derive over an unchanged stream is one
    # listdir and ZERO record parses, and after appends it parses only the
    # records that landed since the previous call (the performance fix: the
    # catch-up path derives per job per service pass over a ledger of up to
    # ~1000 multi-KB records, which used to be fully re-parsed every time).
    backend = fs_backend
    for ts in (1, 2, 3):
        await backend.append_record("s", {"ts": ts})
    assert await backend.derive_max("s", "ts") == 3  # full scan primes memo
    read = _spy_reads(backend)
    assert await backend.derive_max("s", "ts") == 3
    assert read == []  # unchanged stream: nothing re-parsed
    del backend._read_record
    await backend.append_record("s", {"ts": 9})
    await backend.append_record("s", {"ts": 4})
    read = _spy_reads(backend)
    assert await backend.derive_max("s", "ts") == 9
    assert len(read) == 2  # only the two new records, never the old three


async def test_derive_max_survives_prune_of_the_max_record(fs_backend):
    # derived cursors are MONOTONIC maxima (see StateBackend.append_record):
    # a bounded prune deletes only old records, and deleting a record whose
    # value is already folded into the memo must never lower the cursor.
    backend = fs_backend
    for ts in (9, 1, 2, 3):
        await backend.append_record("s", {"ts": ts})
    assert await backend.derive_max("s", "ts") == 9
    assert await backend.prune_records("s", keep=2) == 2  # 9 and 1 deleted
    assert await backend.derive_max("s", "ts") == 9


async def test_derive_max_watermark_record_pruned_after_newer_appends(
    fs_backend,
):
    # a later prune may delete the memo's watermark record itself once newer
    # records exist (prune keeps the newest ``keep``): that must read as a
    # prune (fold only the newer names), not as a stream wipe.
    backend = fs_backend
    await backend.append_record("s", {"ts": 5})
    assert await backend.derive_max("s", "ts") == 5  # watermark = the 5
    await backend.append_record("s", {"ts": 1})
    await backend.append_record("s", {"ts": 2})
    await backend.prune_records("s", keep=2)  # deletes the watermark record
    assert await backend.derive_max("s", "ts") == 5


async def test_derive_max_wiped_stream_resets_to_none(fs_backend):
    # prune keep<=0 deletes the WHOLE stream: the cursor must read as empty
    # again (and then track only the recreated records), never echo the
    # pre-wipe max out of the memo.
    backend = fs_backend
    for ts in (5, 8):
        await backend.append_record("s", {"ts": ts})
    assert await backend.derive_max("s", "ts") == 8
    await backend.prune_records("s", keep=0)
    assert await backend.derive_max("s", "ts") is None
    await backend.append_record("s", {"ts": 3})
    assert await backend.derive_max("s", "ts") == 3


async def test_derive_max_wipe_then_append_before_next_derive(fs_backend):
    # a keep<=0 wipe followed by appends BEFORE the next derive looks exactly
    # like a prune from the listing alone (the new filenames sort above the
    # old watermark): only the explicit memo invalidation on the wipe path
    # keeps the deleted records' values out of the recreated stream's cursor.
    backend = fs_backend
    await backend.append_record("s", {"ts": 8})
    assert await backend.derive_max("s", "ts") == 8
    await backend.prune_records("s", keep=0)
    await backend.append_record("s", {"ts": 3})
    assert await backend.derive_max("s", "ts") == 3


async def test_derive_max_invalidated_by_gc_stream_removal(
    fs_backend, monkeypatch
):
    # collect_garbage removes whole streams without going through
    # prune_records: it must invalidate the memo the same way, or a stream
    # recreated after gc (again: new filenames above the old watermark)
    # would inherit the collected records' max.
    backend = fs_backend
    old = state._now() - 7200.0
    monkeypatch.setattr(state, "_now", lambda: old)
    await backend.append_record("runs/gone", {"ts": 8})
    monkeypatch.undo()
    assert await backend.derive_max("runs/gone", "ts") == 8
    result = await backend.collect_garbage(keep={"runs/": set()}, grace=3600.0)
    assert "runs%2Fgone" in result["removed"]
    await backend.append_record("runs/gone", {"ts": 3})
    assert await backend.derive_max("runs/gone", "ts") == 3


async def test_derive_max_externally_wiped_stream_yields_none(fs_backend):
    # an out-of-band wipe (an operator's rm) never crosses the backend's own
    # delete paths, so it is detected structurally: the watermark filename is
    # gone AND nothing newer exists, a shape a bounded prune can never
    # produce.  The memo is discarded and the empty stream reads None.
    backend = fs_backend
    for ts in (5, 8):
        await backend.append_record("s", {"ts": ts})
    assert await backend.derive_max("s", "ts") == 8
    stream_dir = backend._stream_dir("s")
    for name in os.listdir(stream_dir):
        os.unlink(os.path.join(stream_dir, name))
    assert await backend.derive_max("s", "ts") is None


async def test_derive_max_newest_record_deleted_out_of_band_rescans(
    fs_backend,
):
    # deleting just the NEWEST record out of band drops the watermark with
    # survivors below it: the memo is discarded and a full rescan recomputes
    # the max from what actually remains.
    backend = fs_backend
    for ts in (2, 9):
        await backend.append_record("s", {"ts": ts})
    assert await backend.derive_max("s", "ts") == 9
    stream_dir = backend._stream_dir("s")
    names = sorted(n for n in os.listdir(stream_dir) if n.endswith(".json"))
    os.unlink(os.path.join(stream_dir, names[-1]))
    assert await backend.derive_max("s", "ts") == 2


async def test_derive_max_strict_error_on_new_record_after_memo(fs_backend):
    # the incremental path parses only new records but with the SAME strict
    # semantics: an environmental error on a new record fails the whole
    # derive AND leaves the memo unadvanced, so the next derive retries the
    # same record instead of skipping past it (a skipped record would let
    # the cursor settle below the true max, the exact bug strict=True is
    # there to prevent).
    backend = fs_backend
    await backend.append_record("s", {"ts": 1})
    assert await backend.derive_max("s", "ts") == 1
    await backend.append_record("s", {"ts": 9})
    stream_dir = backend._stream_dir("s")
    names = sorted(n for n in os.listdir(stream_dir) if n.endswith(".json"))
    # make the NEW record raise OSError on open: swap the file for a
    # directory of the same name (open() on a dir raises OSError everywhere).
    victim = os.path.join(stream_dir, names[-1])
    os.remove(victim)
    os.mkdir(victim)
    with pytest.raises(OSError):
        await backend.derive_max("s", "ts")
    with pytest.raises(OSError):  # memo did not advance past the bad record
        await backend.derive_max("s", "ts")


async def test_derive_max_new_poison_record_skipped_incrementally(fs_backend):
    # a content-bad NEW record keeps the first-scan behaviour on the
    # incremental path too: quarantined and skipped, never wedging or
    # regressing the cursor.  (The name sorts above any real record id.)
    backend = fs_backend
    await backend.append_record("s", {"ts": 5})
    assert await backend.derive_max("s", "ts") == 5
    stream_dir = backend._stream_dir("s")
    with open(os.path.join(stream_dir, "99999-bad.json"), "w") as fobj:
        fobj.write("{not json")
    assert await backend.derive_max("s", "ts") == 5
    assert "99999-bad.json" not in os.listdir(stream_dir)  # quarantined


async def test_derive_max_wipe_racing_a_scan_is_not_cached(fs_backend):
    # a keep<=0 wipe that lands while a derive is mid-scan on another worker
    # thread must fence that scan's memo write-back (the wipe-generation
    # gate), or the finished scan would resurrect a fold of records that no
    # longer exist and the recreated stream would inherit it.
    backend = fs_backend
    await backend.append_record("s", {"ts": 8})
    real = FilesystemStateBackend._read_record

    def wiping_read(stream_dir, name, **kwargs):
        data = real(backend, stream_dir, name, **kwargs)
        # the concurrent wipe, landing after the record was read but before
        # the scan finishes and writes the memo.
        backend._prune_sync("s", 0)
        return data

    backend._read_record = wiping_read
    assert await backend.derive_max("s", "ts") == 8  # this scan's own answer
    del backend._read_record
    await backend.append_record("s", {"ts": 3})
    # without the fence the raced scan would have cached best=8 and the new
    # record (a newer filename) would merely fold onto it.
    assert await backend.derive_max("s", "ts") == 3


# --- worker lanes: lease isolation + wedge observability -----------------


async def test_lease_lane_isolated_from_saturated_bulk_pool(fs_backend):
    # H2/M27: lease/coordination ops run in a DEDICATED worker lane, so a bulk
    # pool fully saturated by slow or wedged record writes cannot starve a
    # lease renew below its TTL -- which would expire a live holder's lease and
    # hand its fenced work to a standby (split-brain / double-fire).  Saturate
    # every bulk slot with a wedged op and prove a lease op still gets through
    # while a further bulk op does not.
    backend = fs_backend
    gate = threading.Event()

    def _wedge():
        gate.wait(timeout=30.0)  # hold the worker (and its bulk slot) hostage

    bulk = [
        asyncio.create_task(backend._call("bulk-wedge", _wedge))
        for _ in range(state.BULK_CALL_SLOTS)
    ]
    try:
        # every wedged op acquires its bulk slot: the bulk lane is now full.
        assert await _wait_until(
            lambda: (
                backend.stats()["workers"]["bulk_inflight"]
                == state.BULK_CALL_SLOTS
            ),
            raise_on_timeout=False,
        )
        assert backend.stats()["workers"]["lease_inflight"] == 0
        # a LEASE op still completes promptly on its own lane...
        got = await asyncio.wait_for(
            backend._call("lease-probe", lambda: "ok"), timeout=2.0
        )
        assert got == "ok"
        # ...while a further BULK op is blocked (the bulk lane is exhausted).
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(
                backend._call("bulk-extra", lambda: "nope"), timeout=0.3
            )
    finally:
        gate.set()
        await asyncio.gather(*bulk)


async def test_stats_reports_worker_lane_occupancy(fs_backend):
    # M27: a wedged store must be VISIBLE.  The op counters only tick when an
    # op FINISHES, so a hung mount reads as idle; the worker gauge shows the
    # live occupancy, so a lane pinned at capacity is the "wedged" signal.
    backend = fs_backend
    w = backend.stats()["workers"]
    assert w["bulk_capacity"] == state.BULK_CALL_SLOTS
    assert w["lease_capacity"] == state.LEASE_CALL_SLOTS
    assert w["bulk_inflight"] == 0 and w["lease_inflight"] == 0
    assert w["bulk_peak"] >= 1  # start() itself ran a bulk op

    gate = threading.Event()
    task = asyncio.create_task(
        backend._call("bulk-wedge", lambda: gate.wait(30.0))
    )
    try:
        # the wedged op is observable as one in-flight bulk worker.
        assert await _wait_until(
            lambda: backend.stats()["workers"]["bulk_inflight"] == 1,
            raise_on_timeout=False,
        )
    finally:
        gate.set()
        await task
    # and it returns to zero once the op drains.
    assert await _wait_until(
        lambda: backend.stats()["workers"]["bulk_inflight"] == 0,
        raise_on_timeout=False,
    )


# --- directory-entry durability -------------------------------------------


async def test_append_to_fresh_stream_fsyncs_new_directory_chain(
    fs_backend_factory, monkeypatch
):
    # the very first append into a stream that never existed before must
    # makedirs it durably: without flushing each newly-created level's
    # PARENT, a power loss right after could drop the whole new subtree
    # (parent and all), silently taking the just-fsynced record with it.
    flushed = []
    monkeypatch.setattr(
        state, "fsync_directory", lambda p: flushed.append(p)
    )
    backend = await fs_backend_factory()
    flushed.clear()
    await backend.append_record("brand-new-stream", {"x": 1})
    stream_dir = backend._stream_dir("brand-new-stream")
    # the stream dir's own PARENT (records/) must have been flushed, so the
    # newly-created stream directory's entry is durable.
    assert os.path.dirname(stream_dir) in flushed
    # and a second append into the now-existing stream does not re-walk/
    # re-flush the directory chain (it already exists).
    flushed.clear()
    await backend.append_record("brand-new-stream", {"x": 2})
    assert os.path.dirname(stream_dir) not in flushed


async def test_document_delete_fsyncs_namespace_directory(
    fs_backend, monkeypatch
):
    # without this, an unlinked idempotency/KV document can RESURRECT after
    # a power loss (the unlink itself was never made durable), silently
    # undoing the delete and letting guarded once-only work run again.
    backend = fs_backend
    await backend.mutate_document("ns", "k", lambda c: ({"v": 1}, None))
    flushed = []
    monkeypatch.setattr(
        state, "fsync_directory", lambda p: flushed.append(p)
    )
    await backend.mutate_document(
        "ns", "k", lambda c: (state.DOC_DELETE, None)
    )
    _lock_path, doc_path = backend._doc_paths("ns", "k")
    assert os.path.dirname(doc_path) in flushed
    assert await backend.read_document("ns", "k") is None


@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize("held_reads", [1, 4, 5])
async def test_document_read_retries_windows_sharing_violations(
    fs_backend, monkeypatch, strict, held_reads
):
    await fs_backend.mutate_document("ns", "k", lambda c: ({"v": 1}, None))
    _, path = fs_backend._doc_paths("ns", "k")
    real_open = open
    attempts = 0

    def held_open(filename, *args, **kwargs):
        nonlocal attempts
        if filename == path:
            attempts += 1
            if attempts <= held_reads:
                raise PermissionError("sharing violation")
        return real_open(filename, *args, **kwargs)

    monkeypatch.setattr(state, "IS_WINDOWS", True)
    monkeypatch.setattr(state, "open", held_open, raising=False)
    monkeypatch.setattr(state.time, "sleep", lambda _: None)
    if held_reads == 5 and strict:
        with pytest.raises(state._DocumentUnreadable):
            fs_backend._read_doc_file(path, strict=True)
    else:
        result = fs_backend._read_doc_file(path, strict=strict)
        assert result == (None if held_reads == 5 else {"v": 1})
    assert attempts == min(held_reads + 1, 5)
    assert fs_backend._read_doc_file(path, strict=True) == {"v": 1}


async def test_strict_document_reads_tell_unreadable_from_absent(fs_backend):
    # A strict read answers None for a document that is not there and
    # raises, naming the document, for one that it cannot read.  The
    # best-effort read takes both for absent.
    backend = fs_backend
    await backend.mutate_document("ns", "good", lambda c: ({"v": 1}, None))
    await backend.mutate_document("ns", "newer", lambda c: ({"v": 2}, None))
    assert await backend.read_document("ns", "good", strict=True) == {"v": 1}
    assert await backend.read_document("ns", "absent", strict=True) is None
    assert await backend.list_documents("absent-ns", strict=True) == []
    both = await backend.list_documents("ns", strict=True)
    assert sorted(doc["v"] for doc in both) == [1, 2]
    _lock, doc_path = backend._doc_paths("ns", "newer")
    with open(doc_path, "w") as fobj:
        json.dump({"schemaVersion": "v99", "data": {"v": 2}}, fobj)
    assert await backend.read_document("ns", "newer") is None
    assert await backend.list_documents("ns") == [{"v": 1}]
    with pytest.raises(state._DocumentUnreadable, match="'newer' in 'ns'"):
        await backend.read_document("ns", "newer", strict=True)
    with pytest.raises(state._DocumentUnreadable, match="in 'ns'"):
        await backend.list_documents("ns", strict=True)
    # a strict read takes no lock, so the lock file's idle clock runs on
    lock_path, _doc = backend._doc_paths("ns", "good")
    before = os.stat(lock_path).st_mtime_ns
    os.utime(lock_path, ns=(before - 10**9, before - 10**9))
    await backend.read_document("ns", "good", strict=True)
    assert os.stat(lock_path).st_mtime_ns == before - 10**9


# --- corrupt-record quarantine -------------------------------------------


async def test_corrupt_json_is_quarantined(fs_backend):
    backend = fs_backend
    await backend.append_record("s", {"good": True})
    stream_dir = backend._stream_dir("s")
    # a truncated/garbage record (as a crash mid-write on a non-atomic store
    # could leave) lands under the stream's final name.
    with open(os.path.join(stream_dir, "00000-bad.json"), "w") as fobj:
        fobj.write("{not json")
    got = await backend.list_records("s")
    assert got == [{"good": True}]  # bad one skipped
    # and moved out of the stream into quarantine.
    assert "00000-bad.json" not in os.listdir(stream_dir)
    quarantine = os.path.join(backend.base, "quarantine")
    assert any(n.startswith("00000-bad.json") for n in os.listdir(quarantine))


async def test_unrecognised_schema_version_is_left_in_place(fs_backend):
    # A well-formed record with a schemaVersion this build doesn't recognise
    # is most likely written by a newer peer mid rolling-upgrade: it must be
    # skipped, never destructively quarantined (deleting it would erase that
    # peer's record fleet-wide the moment an old node reads the shared store).
    backend = fs_backend
    stream_dir = backend._stream_dir("s")
    os.makedirs(stream_dir, exist_ok=True)
    with open(os.path.join(stream_dir, "00001-new.json"), "w") as fobj:
        json.dump({"schemaVersion": "v99", "data": {"x": 1}}, fobj)
    assert await backend.list_records("s") == []
    assert "00001-new.json" in os.listdir(stream_dir)
    quarantine = os.path.join(backend.base, "quarantine")
    assert not os.path.isdir(quarantine) or os.listdir(quarantine) == []


async def test_unrecognised_schema_version_fails_closed_when_strict(
    fs_backend,
):
    from cronstable.state import _DocumentUnreadable

    backend = fs_backend
    stream_dir = backend._stream_dir("s")
    os.makedirs(stream_dir, exist_ok=True)
    with open(os.path.join(stream_dir, "00001-new.json"), "w") as fobj:
        json.dump({"schemaVersion": "v99", "data": {"finished_at": "x"}}, fobj)
    with pytest.raises(_DocumentUnreadable):
        await backend.derive_max("s", "finished_at")


async def test_malformed_record_shape_is_still_quarantined(fs_backend):
    # Distinct from an unrecognised-but-well-formed schemaVersion: a record
    # whose "data" isn't even a dict is genuinely unreadable content, not a
    # forward-compat gap, so destructive quarantine is still correct here.
    backend = fs_backend
    stream_dir = backend._stream_dir("s")
    os.makedirs(stream_dir, exist_ok=True)
    with open(os.path.join(stream_dir, "00001-bad.json"), "w") as fobj:
        json.dump(
            {"schemaVersion": state.SCHEMA_VERSION, "data": "not-a-dict"}, fobj
        )
    assert await backend.list_records("s") == []
    assert "00001-bad.json" not in os.listdir(stream_dir)
    quarantine = os.path.join(backend.base, "quarantine")
    assert any(n.startswith("00001-bad.json") for n in os.listdir(quarantine))


# --- record content cache -------------------------------------------------


async def test_record_content_cache_serves_repeat_reads(
    fs_backend, monkeypatch
):
    # A record file is immutable and its name unique forever, so a second
    # read of the same record must not open the file again.  Each read still
    # hands back its OWN parsed body: callers mutate what they get back, and
    # a shared dict would let one caller's edit rewrite history for the next.
    backend = fs_backend
    await backend.append_record("s", {"i": 1})
    first = await backend.list_records("s")
    assert first == [{"i": 1}]

    opened = []
    real_open = open

    def counting_open(path, *args, **kwargs):
        opened.append(str(path))
        return real_open(path, *args, **kwargs)

    # shadow the module's open, the seam the other read tests patch too.
    monkeypatch.setattr(state, "open", counting_open, raising=False)
    second = await backend.list_records("s")
    monkeypatch.undo()
    assert second == [{"i": 1}]
    assert opened == []  # served from memory, no second open
    assert second[0] is not first[0]
    second[0]["i"] = 99
    assert (await backend.list_records("s")) == [{"i": 1}]


async def test_record_content_cache_is_bounded(
    fs_backend_factory, monkeypatch
):
    # Both bounds hold: an oversized body is never cached at all (one
    # archived-output record must not evict a thousand useful small ones),
    # and the cache evicts least-recently-read once it is full.
    monkeypatch.setattr(state, "_RECORD_CACHE_MAX_ITEM_BYTES", 200)
    monkeypatch.setattr(state, "_RECORD_CACHE_MAX_ENTRIES", 3)
    backend = await fs_backend_factory()
    await backend.append_record("big", {"blob": "x" * 400})
    await backend.list_records("big")
    assert backend._record_cache == {}

    for i in range(5):
        await backend.append_record("small", {"i": i})
    await backend.list_records("small")
    assert len(backend._record_cache) == 3
    assert backend._record_cache_bytes == sum(
        len(v) for v in backend._record_cache.values()
    )
    # the surviving entries are the newest read (the scan runs oldest first)
    assert await backend.list_records("small") == [
        {"i": i} for i in range(5)
    ]


async def test_record_content_cache_is_bypassed_by_strict_reads(
    fs_backend, monkeypatch
):
    # strict is the fail-closed reader (derived watermarks, the mapped
    # fan-out): a record it cannot read RIGHT NOW must fail the caller
    # closed, never be resolved from a body this process happens to
    # remember, so it reads the store in both directions.
    backend = fs_backend
    await backend.append_record("s", {"ts": 5})
    assert await backend.derive_max("s", "ts") == 5
    assert backend._record_cache == {}  # a strict read caches nothing

    assert await backend.list_records("s") == [{"ts": 5}]  # this one does
    assert backend._record_cache

    def boom_open(path, *args, **kwargs):
        raise PermissionError(13, "transient hold", str(path))

    monkeypatch.setattr(state, "open", boom_open, raising=False)
    assert await backend.list_records("s") == [{"ts": 5}]  # cache, no I/O
    with pytest.raises(PermissionError):
        await backend.list_records("s", strict=True)


async def test_record_content_cache_never_holds_an_invalid_record(fs_backend):
    # Only a body that read back VALID is cached, so a record this build
    # cannot interpret keeps failing closed on every later read instead of
    # being remembered as readable.
    from cronstable.state import _DocumentUnreadable

    backend = fs_backend
    stream_dir = backend._stream_dir("s")
    os.makedirs(stream_dir, exist_ok=True)
    with open(os.path.join(stream_dir, "00001-new.json"), "w") as fobj:
        json.dump({"schemaVersion": "v99", "data": {"finished_at": "x"}}, fobj)
    assert await backend.list_records("s") == []
    assert backend._record_cache == {}
    with pytest.raises(_DocumentUnreadable):
        await backend.derive_max("s", "finished_at")


# --- lease primitive ------------------------------------------------------


async def test_lease_acquire_read_release(fs_backend):
    backend = fs_backend
    lease = await backend.acquire_lease("job-x", "node-a", ttl=30)
    assert lease is not None
    assert lease.holder == "node-a"
    assert lease.fence == 1
    observed = await backend.read_lease("job-x")
    assert observed is not None and observed.holder == "node-a"
    await backend.release_lease(lease)
    assert await backend.read_lease("job-x") is None


async def test_lease_denies_second_holder_while_valid(fs_backend):
    backend = fs_backend
    a = await backend.acquire_lease("L", "A", ttl=30)
    assert a is not None
    # B cannot take a validly-held lease.
    assert await backend.acquire_lease("L", "B", ttl=30) is None


async def test_lease_same_holder_renews_keeps_fence(fs_backend):
    backend = fs_backend
    a1 = await backend.acquire_lease("L", "A", ttl=30)
    a2 = await backend.acquire_lease("L", "A", ttl=30)
    assert a1 is not None and a2 is not None
    assert a2.fence == a1.fence == 1


async def test_lease_takeover_after_expiry_bumps_fence(
    fs_backend, monkeypatch
):
    backend = fs_backend
    clock = {"t": 1000.0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])

    a = await backend.acquire_lease("L", "A", ttl=10)  # expires at 1010
    assert a is not None and a.fence == 1
    clock["t"] = 1020.0  # past expiry
    b = await backend.acquire_lease("L", "B", ttl=10)
    assert b is not None
    assert b.holder == "B"
    assert b.fence == 2  # takeover bumps the fence

    # A's stale renew is fenced off (someone took over).
    assert await backend.renew_lease(a, ttl=10) is None
    # B can still renew.
    b2 = await backend.renew_lease(b, ttl=10)
    assert b2 is not None and b2.fence == 2


async def test_lease_release_only_by_current_holder(fs_backend, monkeypatch):
    backend = fs_backend
    clock = {"t": 1000.0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    a = await backend.acquire_lease("L", "A", ttl=10)
    assert a is not None
    clock["t"] = 1020.0
    b = await backend.acquire_lease("L", "B", ttl=10)
    assert b is not None
    # A trying to release does not remove B's lease.
    await backend.release_lease(a)
    still = await backend.read_lease("L")
    assert still is not None and still.holder == "B"


async def test_failed_renewals_come_closer_together_around_the_expiry(
    monkeypatch,
):
    now, tries = [0.0], []

    async def sleep(delay):
        now[0] += delay
        tries.append(now[0])

    clock = types.SimpleNamespace(
        time=lambda: now[0], monotonic=lambda: now[0]
    )
    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(state, "time", clock)
    lease = Lease(name="L", holder="A", fence=1, expires_at=30.0)
    pace = RenewalPace()
    while now[0] < 60:
        await pace.wait(lease, 30.0)
    # before a failure, and long after the expiry, each third of the TTL
    assert tries[0] == tries[-1] - tries[-2] == 10
    assert any(29 <= at < 30 for at in tries)
    assert sum(30 <= at < 33 for at in tries) > 1
    # a slow store isn't asked more often than it can answer
    for took, delay in ((4, 4), (40, 10)):
        lease.expires_at = now[0] = now[0] + took
        await pace.wait(lease, 30.0)
        assert now[0] == lease.expires_at + delay


async def test_renew_missing_lease_returns_none(fs_backend):
    backend = fs_backend
    ghost = Lease(name="L", holder="A", fence=1, expires_at=0.0)
    assert await backend.renew_lease(ghost, ttl=10) is None


async def test_release_missing_lease_is_noop(fs_backend):
    backend = fs_backend
    ghost = Lease(name="L", holder="A", fence=1, expires_at=0.0)
    await backend.release_lease(ghost)  # must not raise


async def test_read_corrupt_lease_is_none(fs_backend):
    backend = fs_backend
    lock, lease_path = backend._lease_paths("L")
    os.makedirs(os.path.dirname(lease_path), exist_ok=True)
    with open(lease_path, "w") as fobj:
        fobj.write("garbage")
    assert await backend.read_lease("L") is None


# --- topology probe -------------------------------------------------------


async def test_topology_explicit_shared(fs_backend_factory, monkeypatch):
    # explicit shared overrides even when the probe disagrees (and warns).
    monkeypatch.setattr(state, "IS_WINDOWS", False)
    monkeypatch.setattr(state, "_mount_fstype", lambda p: "ext4")
    backend = await fs_backend_factory(topology="shared")
    assert backend.topology == "shared"
    assert backend.supports_shared_locking() is True


async def test_topology_explicit_single_node(fs_backend_factory):
    backend = await fs_backend_factory(topology="single-node")
    assert backend.topology == "single-node"
    assert backend.supports_shared_locking() is False


async def test_topology_auto_detects_shared(fs_backend_factory, monkeypatch):
    monkeypatch.setattr(state, "IS_WINDOWS", False)
    monkeypatch.setattr(state, "_mount_fstype", lambda p: "nfs4")
    backend = await fs_backend_factory(topology="auto")
    assert backend.topology == "shared"


async def test_topology_auto_detects_single_node(
    fs_backend_factory, monkeypatch
):
    monkeypatch.setattr(state, "IS_WINDOWS", False)
    monkeypatch.setattr(state, "_mount_fstype", lambda p: "xfs")
    backend = await fs_backend_factory(topology="auto")
    assert backend.topology == "single-node"


async def test_topology_auto_unknown_falls_back(
    fs_backend_factory, monkeypatch
):
    monkeypatch.setattr(state, "IS_WINDOWS", False)
    monkeypatch.setattr(state, "_mount_fstype", lambda p: None)
    backend = await fs_backend_factory(topology="auto")
    assert backend.topology == "single-node"


def test_detect_topology_uses_fstype(monkeypatch):
    monkeypatch.setattr(state, "IS_WINDOWS", False)
    monkeypatch.setattr(state, "_mount_fstype", lambda p: "nfs")
    assert detect_topology("/x") == "shared"
    monkeypatch.setattr(state, "_mount_fstype", lambda p: "btrfs")
    assert detect_topology("/x") == "single-node"
    monkeypatch.setattr(state, "_mount_fstype", lambda p: None)
    assert detect_topology("/x") is None


def test_detect_topology_windows_returns_none(monkeypatch):
    # on Windows there is no cross-host lock story and no /proc to probe.
    monkeypatch.setattr(state, "IS_WINDOWS", True)
    assert detect_topology("/x") is None


def test_mount_fstype_longest_prefix(tmp_path, monkeypatch):
    mounts = (
        "rootfs / rootfs rw 0 0\n"
        "srv /srv ext4 rw 0 0\n"
        "efs /srv/data\\040dir nfs4 rw 0 0\n"
    )
    real = os.path.realpath

    def fake_open(path, *a, **k):
        assert path == "/proc/mounts"
        import io

        return io.StringIO(mounts)

    monkeypatch.setattr(state, "open", fake_open, raising=False)
    monkeypatch.setattr(os.path, "realpath", lambda p: p)
    # deepest matching mountpoint wins; the escaped space is decoded.
    assert state._mount_fstype("/srv/data dir/x") == "nfs4"
    assert state._mount_fstype("/srv/other") == "ext4"
    assert state._mount_fstype("/elsewhere") == "rootfs"
    monkeypatch.setattr(os.path, "realpath", real)


def test_mount_fstype_no_proc(monkeypatch):
    def boom(path, *a, **k):
        raise OSError("no /proc")

    monkeypatch.setattr(state, "open", boom, raising=False)
    assert state._mount_fstype("/x") is None


# --- small helpers --------------------------------------------------------


def test_fs_safe_is_injective_and_portable():
    assert _fs_safe("plain-name_1") == "plain-name_1"
    # path separators / spaces / unicode are percent-encoded, not dropped.
    assert "/" not in _fs_safe("a/b c")
    assert _fs_safe("a/b") != _fs_safe("a-b")  # no collision
    assert _fs_safe("") == "_"


def test_decode_fs_token_inverts_fs_safe_including_every_escape_hatch():
    # _decode_fs_token has a fast path that hands an all-_FS_SAFE token back
    # unchanged, which is only sound because _fs_safe would re-emit such a
    # name verbatim. _fs_safe has three escape hatches that break that, and
    # the fast path spends one guard on each; with no coverage a guard can be
    # deleted with the whole suite green, and the function then returns names
    # the encoder cannot have produced. state_admin's GC keep-set re-encodes
    # every decoded name, so such a name reads an absent directory and the
    # live state behind it is collected as garbage.
    #
    # One case per hatch, asserted against _fs_safe rather than a literal, so
    # the test follows the encoder if its spelling ever changes.
    for hatch, name in [
        ("empty name", ""),
        ("reserved device", "con"),
        ("over length", "a" * (state._FS_SAFE_MAX + 1)),
    ]:
        assert _fs_safe(name) != name, hatch  # the hatch really did rewrite it
        # the RAW name is not a token the encoder can emit, so decoding it
        # must refuse rather than hand it straight back.
        assert state._decode_fs_token(name) is None, hatch

    # a truncated token is unrecoverable by design (its tail became a digest),
    # so even the encoder's own output is refused for the over-length case.
    assert (
        state._decode_fs_token(_fs_safe("a" * (state._FS_SAFE_MAX + 1)))
        is None
    )

    # everything else round-trips exactly, escaped or not.
    for name in [
        "plain-name_1",
        "manual-9f2c1ab4",
        "runs/nightly-backup",
        "2026-08-07T12:00:00+00:00",
        "Backup",
        "a/b c",
        chr(0xDCFF),  # lone surrogate, as os.fsdecode can produce
        "n" + chr(0x00EF) + "code",
        "con-x",
        "a" * state._FS_SAFE_MAX,
    ]:
        assert state._decode_fs_token(_fs_safe(name)) == name, name

    # a token the encoder cannot have produced is refused, never mangled:
    # lowercase-hex aliases and foreign filenames re-encode differently.
    assert state._decode_fs_token("%2f") is None  # the encoder emits %2F
    assert state._decode_fs_token("Backup") is None  # uppercase is escaped


def test_fs_safe_case_insensitive_injectivity():
    # NTFS/APFS resolve names case-insensitively: two jobs differing only by
    # case must not share one on-disk stream (merged ledgers -> wrong
    # watermark/gate decisions), so uppercase is encoded, not passed through.
    assert _fs_safe("Backup").lower() != _fs_safe("backup").lower()
    assert _fs_safe("JOB").lower() != _fs_safe("job").lower()


def test_fs_safe_neutralizes_traversal_and_windows_hazards():
    # "." is encoded, so no name can yield a "." / ".." path component (a
    # deploymentId of ".." would otherwise escape the state root) or the
    # trailing-dot aliases Windows strips.
    assert _fs_safe("..") != ".."
    assert "." not in _fs_safe("..")
    assert not _fs_safe("job.").endswith(".")
    # reserved Windows device names are re-encoded to something openable.
    for name in ("con", "nul", "com1", "lpt9"):
        assert _fs_safe(name) not in {name, name.upper()}
    # ...without breaking injectivity against a literal "%63on"-style name.
    assert _fs_safe("con") != _fs_safe("%63on")


def test_fs_safe_caps_component_length():
    # percent-encoding expands 3x per non-safe byte (9x per CJK char):
    # without a cap a long job name exceeds NAME_MAX=255 and every append
    # for its stream fails with ENAMETOOLONG forever. Long names truncate to
    # a digest-uniqued token that still tells inputs apart.
    long_a = "測試" * 60
    long_b = "測試" * 60 + "x"
    token_a, token_b = _fs_safe(long_a), _fs_safe(long_b)
    assert len(token_a.encode()) <= 150
    assert len(token_b.encode()) <= 150
    assert token_a != token_b


def test_unescape_mount():
    assert _unescape_mount("/plain/path") == "/plain/path"
    assert _unescape_mount("/a\\040b") == "/a b"  # \040 == space
    assert _unescape_mount("/a\\011b") == "/a\tb"  # \011 == tab


def test_view_dict(tmp_path):
    backend = _backend(tmp_path, deploymentId="dep")
    backend._topology = "shared"
    view = backend.view_dict()
    assert view["backend"] == "filesystem"
    assert view["namespace"] == "dep"
    assert view["topology"] == "shared"
    assert view["shared_locking"] is True
    assert view["job_set_id"] == "jobset-abc"


# --- Cron lifecycle wiring ------------------------------------------------


async def test_cron_start_stop_state(tmp_path):
    cron = Cron(None)
    assert cron.state_backend is None
    cfg = _state_cfg("state:\n  path: " + str(tmp_path) + "\n")
    await start_state(cron, cfg)
    assert cron.state_backend is not None
    # unchanged config -> the same backend instance is kept (no churn).
    same = cron.state_backend
    await start_state(cron, cfg)
    assert cron.state_backend is same
    # removing the section tears it down.
    await cron.start_stop_state(None)
    assert cron.state_backend is None


async def test_cron_state_rebuilds_on_change(tmp_path):
    cron = Cron(None)
    a = tmp_path / "a"
    b = tmp_path / "b"
    a.mkdir()
    b.mkdir()
    await start_state(cron, _state_cfg("state:\n  path: " + str(a) + "\n"))
    first = cron.state_backend
    await start_state(cron, _state_cfg("state:\n  path: " + str(b) + "\n"))
    assert cron.state_backend is not None
    assert cron.state_backend is not first


async def test_cron_state_start_failure_is_swallowed(tmp_path, caplog):
    cron = Cron(None)
    afile = tmp_path / "afile"
    afile.write_text("x")
    cfg = _state_cfg("state:\n  path: " + str(afile) + "\n")
    await start_state(cron, cfg)
    # a bad path is logged and swallowed; jobs keep running in memory.
    assert cron.state_backend is None
    assert any(
        "state: failed to start" in r.getMessage() for r in caplog.records
    )


# --- retention / pruning ----------------------------------------


async def test_prune_keeps_newest(fs_backend):
    backend = fs_backend
    for i in range(5):
        await backend.append_record("s", {"i": i})
    removed = await backend.prune_records("s", keep=2)
    assert removed == 3
    assert [r["i"] for r in await backend.list_records("s")] == [3, 4]


async def test_prune_keep_zero_deletes_all(fs_backend):
    backend = fs_backend
    for i in range(3):
        await backend.append_record("s", {"i": i})
    assert await backend.prune_records("s", keep=0) == 3
    assert await backend.list_records("s") == []


async def test_prune_fewer_than_keep_is_noop(fs_backend):
    backend = fs_backend
    await backend.append_record("s", {"i": 0})
    assert await backend.prune_records("s", keep=10) == 0
    assert len(await backend.list_records("s")) == 1


async def test_prune_missing_stream(fs_backend):
    backend = fs_backend
    assert await backend.prune_records("nope", keep=5) == 0


# --- config retention knob --------------------------------------


def test_state_max_runs_default():
    assert _state_cfg("state:\n  path: /x\n")["maxRunsPerJob"] == 1000


def test_state_max_runs_custom():
    cfg = _state_cfg("state:\n  path: /x\n  maxRunsPerJob: 5\n")
    assert cfg["maxRunsPerJob"] == 5


_ARCHIVING_JOB = (
    "jobs:\n  - name: j\n    command: 'true'\n    schedule: '* * * * *'\n"
    "    captureStdout: true\n    archiveOutput: true\n"
)


async def test_max_runs_of_one_is_floored_to_two_and_logged(tmp_path, caplog):
    # the prune keeps the newest records by WRITE order, so a retention of 1
    # leaves no room for a pair that landed inverted and the newer run is
    # the one deleted, which is unrecoverable rather than merely misread.
    # The floor prevents it; the log keeps the adjustment from being silent.
    # archiveOutput is on so the SECOND stream the floor bounds is driven
    # too, and the reconcile below drives the third call site.
    from cronstable.state import _PRUNE_EVERY_APPENDS

    cron = Cron(None, config_yaml=_ARCHIVING_JOB)
    cfg = _state_cfg(
        "state:\n  path: " + str(tmp_path) + "\n  maxRunsPerJob: 1\n"
    )
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await start_state(cron, cfg)
        for i in range(_PRUNE_EVERY_APPENDS + 1):
            cron._record_run("j", _info(i))
            await _drain_state_writes(cron)
        # _persist_reconciled_record, the third prune_keep call site and the
        # one the plan for this item missed.  On its own stream, seeded with
        # prune_keep=None appends: those do not tick the amortisation
        # countdown, so the reconcile's append is the first prune-carrying
        # one for runs/k and prunes immediately.
        for i in range(3):
            await cron.state_backend.append_record(
                cron._run_stream("k"), {"outcome": "success", "i": i}
            )
        cron._reconcile_open_record(
            "k",
            None,
            {
                "startedAt": "2026-07-01T00:00:30+00:00",
                "host": cron._state_host,
            },
            "reconciled-crash",
        )
        await _drain_state_writes(cron)
    backend = cron.state_backend
    assert len(await backend.list_records(cron._run_stream("j"))) == 2
    # _archive_output prunes to the same bound, so a maxRunsPerJob: 1
    # deployment retains two archived outputs as well
    assert len(await backend.list_records(cron._log_stream("j"))) == 2
    assert len(await backend.list_records(cron._run_stream("k"))) == 2
    # ONCE at backend start, not once per append: an exact count, because
    # `any` would stay green if the log moved into _run_prune_keep(), which
    # is where the floor is applied and so the obvious place to put it.
    floored = [
        r for r in caplog.records if "maxRunsPerJob is 1" in r.getMessage()
    ]
    assert len(floored) == 1
    # the configured value is left alone; only the prune floor moves
    assert cron._state_max_runs == 1
    assert cron._run_prune_keep() == 2


async def test_max_runs_above_one_is_neither_floored_nor_logged(
    tmp_path, caplog
):
    # the negative arm (green before and after, by design): a retention the
    # floor does not touch is retained exactly and logs nothing
    from cronstable.state import _PRUNE_EVERY_APPENDS

    cron = Cron(None, config_yaml=_ONE_JOB)
    cfg = _state_cfg(
        "state:\n  path: " + str(tmp_path) + "\n  maxRunsPerJob: 5\n"
    )
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await start_state(cron, cfg)
    for i in range(_PRUNE_EVERY_APPENDS + 1):
        cron._record_run("j", _info(i))
        await _drain_state_writes(cron)
    recs = await cron.state_backend.list_records(cron._run_stream("j"))
    assert len(recs) == 5
    assert not any("maxRunsPerJob" in r.getMessage() for r in caplog.records)


async def test_max_runs_of_zero_leaves_the_ledger_unbounded(tmp_path, caplog):
    # the other negative arm: <= 0 still means unbounded, so the floor
    # applies to a retention bound and never imposes one
    from cronstable.state import _PRUNE_EVERY_APPENDS

    cron = Cron(None, config_yaml=_ONE_JOB)
    cfg = _state_cfg(
        "state:\n  path: " + str(tmp_path) + "\n  maxRunsPerJob: 0\n"
    )
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await start_state(cron, cfg)
    for i in range(_PRUNE_EVERY_APPENDS + 1):
        cron._record_run("j", _info(i))
        await _drain_state_writes(cron)
    recs = await cron.state_backend.list_records(cron._run_stream("j"))
    assert len(recs) == _PRUNE_EVERY_APPENDS + 1
    assert not any("maxRunsPerJob" in r.getMessage() for r in caplog.records)


# --- JobRunInfo reconstruction ----------------------------------


def test_job_run_info_from_dict_roundtrip():
    dt = datetime.datetime(2026, 7, 3, 12, 0, 0, tzinfo=_UTC)
    orig = JobRunInfo(
        outcome="failure",
        exit_code=2,
        started_at=dt,
        finished_at=dt,
        fail_reason="boom",
        output=JobOutputStream(),
    )
    restored = _job_run_info_from_dict(orig.to_dict())
    assert restored is not None
    assert restored.outcome == "failure"
    assert restored.exit_code == 2
    assert restored.fail_reason == "boom"
    assert restored.finished_at == dt
    assert restored.started_at == dt
    # output is not persisted: a rehydrated run gets an empty, closed stream.
    assert restored.output.closed is True


def test_job_run_info_from_dict_no_started_at():
    dt = datetime.datetime(2026, 7, 3, 12, 0, 0, tzinfo=_UTC)
    rec = {
        "outcome": "success",
        "exit_code": None,
        "started_at": None,
        "finished_at": dt.isoformat(),
        "fail_reason": None,
    }
    restored = _job_run_info_from_dict(rec)
    assert restored is not None
    assert restored.started_at is None
    assert restored.duration is None


def test_job_run_info_from_dict_bad_record_returns_none():
    assert _job_run_info_from_dict({}) is None
    assert _job_run_info_from_dict({"finished_at": "not-a-date"}) is None
    assert _job_run_info_from_dict({"finished_at": 123}) is None


# --- Cron durable run ledger ------------------------------------


async def test_record_run_persists_to_ledger(tmp_path):
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    cron._record_run("j", _info(1, outcome="success"))
    await _drain_state_writes(cron)
    recs = await cron.state_backend.list_records(cron._run_stream("j"))
    assert len(recs) == 1
    assert recs[0]["outcome"] == "success"


async def test_record_run_noop_without_backend():
    cron = Cron(None, config_yaml=_ONE_JOB)
    cron._record_run("j", _info(0))
    # no backend -> no durable write scheduled, classic in-memory path only.
    assert not cron._pending_state_writes
    assert len(cron.run_history["j"]) == 1


async def test_prune_on_append_bounds_ledger(tmp_path):
    from cronstable.state import _PRUNE_EVERY_APPENDS

    cron = Cron(None, config_yaml=_ONE_JOB)
    cfg = _state_cfg(
        "state:\n  path: " + str(tmp_path) + "\n  maxRunsPerJob: 3\n"
    )
    await start_state(cron, cfg)
    # the prune folded into the append is amortised: it actually runs on the
    # first append of a stream and then every K-th, so the stream may briefly
    # exceed the bound by up to K-1 records but never more.
    for i in range(_PRUNE_EVERY_APPENDS + 1):
        cron._record_run("j", _info(i))
        await _drain_state_writes(cron)  # sequential -> deterministic bound
        recs = await cron.state_backend.list_records(cron._run_stream("j"))
        assert len(recs) <= 3 + _PRUNE_EVERY_APPENDS - 1
    # the last append crossed the amortisation cadence: the bound is enforced
    recs = await cron.state_backend.list_records(cron._run_stream("j"))
    assert len(recs) == 3


async def test_persist_error_is_swallowed(tmp_path, caplog):
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))

    async def boom(*a, **k):
        raise OSError("disk full")

    cron.state_backend.append_record = boom  # type: ignore[method-assign]
    cron._record_run("j", _info(0))
    await _drain_state_writes(cron)
    assert any(
        "failed to persist run record" in r.getMessage()
        for r in caplog.records
    )


# --- warm-dashboard rehydration + watermark ---------------------


async def _prepopulate_ledger(backend, finished_isos):
    # seed a run ledger through a caller-provided started backend (the
    # fs_backend fixture); the Cron under test then opens its own backend
    # over the same store.
    for iso in finished_isos:
        await backend.append_record(
            "runs/j",
            {
                "outcome": "success",
                "exit_code": 0,
                "started_at": None,
                "finished_at": iso,
                "duration": None,
                "fail_reason": None,
            },
        )


async def test_cron_rehydrates_history_on_restart(fs_backend, tmp_path):
    await _prepopulate_ledger(
        fs_backend,
        [
            "2026-07-01T00:00:00+00:00",
            "2026-07-02T00:00:00+00:00",
            "2026-07-03T00:00:00+00:00",
        ],
    )
    # a fresh process: same store, same job -> history warmed from the ledger.
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    assert len(cron.run_history["j"]) == 3
    assert cron.last_run["j"].outcome == "success"
    assert (
        cron.last_run["j"].finished_at.isoformat()
        == "2026-07-03T00:00:00+00:00"
    )


async def test_rehydration_runs_once(fs_backend, tmp_path):
    await _prepopulate_ledger(fs_backend, ["2026-07-01T00:00:00+00:00"])
    cron = Cron(None, config_yaml=_ONE_JOB)
    cfg = _state_cfg("state:\n  path: " + str(tmp_path))
    await start_state(cron, cfg)
    assert cron._state_rehydrated is True
    before = len(cron.run_history["j"])
    # a second housekeeping pass with the unchanged config keeps the same
    # backend and must NOT rehydrate again (which would duplicate history).
    await start_state(cron, cfg)
    assert len(cron.run_history["j"]) == before


async def test_durable_last_run_at_watermark(fs_backend, tmp_path):
    await _prepopulate_ledger(
        fs_backend,
        ["2026-07-01T00:00:00+00:00", "2026-07-03T00:00:00+00:00"],
    )
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    assert await cron.durable_last_run_at("j") == "2026-07-03T00:00:00+00:00"


async def test_durable_last_run_at_no_backend():
    cron = Cron(None, config_yaml=_ONE_JOB)
    assert await cron.durable_last_run_at("j") is None


# --- missed-run catch-up ----------------------------------------

_NOW = datetime.datetime(2026, 7, 1, 10, 10, 30, tzinfo=_UTC)


def _catchup_yaml(
    onmissed="run-all", deadline=None, jitter=0, sched="* * * * *"
):
    lines = [
        "jobs:",
        "  - name: j",
        "    command: 'true'",
        "    schedule: '" + sched + "'",
        "    onMissed: " + onmissed,
        "    catchupJitterSeconds: " + str(jitter),
    ]
    if deadline is not None:
        lines.append("    startingDeadlineSeconds: " + str(deadline))
    return "\n".join(lines) + "\n"


async def _cron_with_watermark(tmp_path, watermark_iso, **jobkw):
    cron = Cron(None, config_yaml=_catchup_yaml(**jobkw))
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    if watermark_iso is not None:
        await cron.state_backend.append_record(
            cron._run_stream("j"),
            {
                "outcome": "success",
                "exit_code": 0,
                "started_at": None,
                "finished_at": watermark_iso,
                "duration": None,
                "fail_reason": None,
            },
        )
    return cron


def _count_launcher():
    calls = []

    async def fake(job, *, with_retries=True):
        calls.append(job.name)
        return True

    return calls, fake


# --- config surface ---


def test_onmissed_defaults():
    cfg = parse_config_string(_ONE_JOB, "")
    j = cfg.jobs[0]
    assert j.onMissed == "skip"
    assert j.startingDeadlineSeconds is None
    assert j.catchupJitterSeconds == 0


def test_onmissed_custom_fields():
    cfg = parse_config_string(
        _catchup_yaml(onmissed="run-all", deadline=60, jitter=5), ""
    )
    j = cfg.jobs[0]
    assert j.onMissed == "run-all"
    assert j.startingDeadlineSeconds == 60
    assert j.catchupJitterSeconds == 5


def test_onmissed_invalid_rejected():
    with pytest.raises(ConfigError):
        parse_config_string(_catchup_yaml(onmissed="bogus"), "")


def test_starting_deadline_must_be_positive():
    with pytest.raises(ConfigError, match="startingDeadlineSeconds"):
        parse_config_string(_catchup_yaml(deadline=0), "")


def test_catchup_jitter_must_be_nonnegative():
    with pytest.raises(ConfigError, match="catchupJitterSeconds"):
        parse_config_string(_catchup_yaml(jitter=-1), "")


# --- _catchup_offset (pure) ---


def test_catchup_offset_zero_when_disabled():
    assert Cron._catchup_offset("j", 0) == 0.0


def test_catchup_offset_deterministic_and_in_range():
    off = Cron._catchup_offset("job-name", 10)
    assert 0.0 <= off < 10.0
    assert Cron._catchup_offset("job-name", 10) == off  # stable across calls


# --- _missed_occurrences ---


async def test_missed_zero_when_never_ran(tmp_path):
    cron = await _cron_with_watermark(tmp_path, None, onmissed="run-all")
    count, watermark, _ = await cron._missed_occurrences(
        cron.cron_jobs["j"], _NOW
    )
    assert (count, watermark) == (0, None)


async def test_missed_zero_when_current(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:10:00+00:00", onmissed="run-all"
    )
    count, watermark, _ = await cron._missed_occurrences(
        cron.cron_jobs["j"], _NOW
    )
    assert count == 0
    assert watermark == "2026-07-01T10:10:00+00:00"


@pytest.mark.parametrize(
    "onmissed, older, began, first, expected",
    [
        ("run-all", "10:00", "10:09", "10:09", (10, "10:00")),
        ("run-all", None, "10:09", "10:09", (0, None)),
        ("run-once", "10:00", "10:09", "10:09", (0, "10:12")),
        # runs of a peer, also after the start of this daemon
        ("run-all", "10:00", "10:09", None, (0, "10:12")),
        ("run-all", "10:00", "10:09", "10:10", (0, "10:12")),
    ],
)
async def test_missed_beside_a_run_that_ends_after_the_start(
    tmp_path, onmissed, older, began, first, expected
):
    def at(minute):
        return minute and "2026-07-01T{}:00+00:00".format(minute)

    cron = await _cron_with_watermark(tmp_path, at(older), onmissed=onmissed)
    cron._process_start = _NOW - datetime.timedelta(minutes=2)
    if first:
        began_here = datetime.datetime.fromisoformat(at(first))
        cron._sla_last_start["j"] = cron._first_start["j"] = began_here
    for row in (
        # an interrupted run stays owed
        {"started_at": at("10:05"), "interruptedAt": at("10:06")},
        {"started_at": at(began), "finished_at": at("10:12")},
        # recorded while the clock was behind
        {"finished_at": older and at("09:00")},
    ):
        await cron.state_backend.append_record(cron._run_stream("j"), row)
    count, watermark, _ = await cron._missed_occurrences(
        cron.cron_jobs["j"], _NOW
    )
    assert (count, watermark) == (expected[0], at(expected[1]))


@pytest.mark.parametrize(
    "policy, first, checkpoints, expected",
    [
        ("Leader", None, {}, (10, "10:00")),
        ("Leader", "10:12", {}, (10, "10:00")),
        # a backfill before this daemon started
        ("Leader", "10:12", {"close": "10:05"}, (10, "10:00")),
        # the peer made the missed runs, too
        ("Leader", "10:12", {"close": "10:12"}, (0, "10:11")),
        # and then a pause of the job began here
        ("Leader", "10:12", {"close": "10:12", "open": "10:13"}, (0, "10:11")),
        # it hasn't, because the job is paused
        ("Leader", "10:12", {"open": "10:12"}, (10, "10:00")),
        # it made only its own
        ("EveryNode", "10:12", {"close": "10:12"}, (10, "10:00")),
    ],
)
async def test_missed_beside_a_peers_run_of_a_later_slot(
    tmp_path, policy, first, checkpoints, expected
):
    def at(minute):
        return "2026-07-01T{}:00+00:00".format(minute)

    cron = await _cron_with_watermark(
        tmp_path, at("10:00"), onmissed="run-all"
    )
    cron._elect_leader_configured, cron._process_start = True, _NOW
    job = cron.cron_jobs["j"]
    job.clusterPolicy = policy
    if first:
        cron._first_start["j"] = datetime.datetime.fromisoformat(at(first))
    run = {"started_at": at("10:11"), "finished_at": at("10:11")}
    await cron.state_backend.append_record(cron._run_stream("j"), run)
    for kind, minute in checkpoints.items():
        record = {"kind": kind, "watermark": at("10:11"), "at": at(minute)}
        await cron.state_backend.append_record(
            cron._catchup_stream("j"), record
        )
    count, watermark, _ = await cron._missed_occurrences(job, _NOW)
    assert (count, watermark) == (expected[0], at(expected[1]))


async def test_missed_reads_few_records_of_a_long_history(
    tmp_path, monkeypatch
):
    # on a slow store, all of them take longer than one try has
    last = "2026-07-01T10:00:00+00:00"
    cron = await _cron_with_watermark(tmp_path, None)
    stream, read = cron._run_stream("j"), []
    for day in range(1, 32):
        row = {"finished_at": "2026-05-{:02}T10:00:00+00:00".format(day)}
        await cron.state_backend.append_record(stream, row)
    await cron.state_backend.append_record(stream, {"finished_at": last})
    await cron.durable_last_run_at("j")
    real = FilesystemStateBackend._read_record

    def read_record(self, *args, **kwargs):
        read.append(args)
        return real(self, *args, **kwargs)

    monkeypatch.setattr(FilesystemStateBackend, "_read_record", read_record)
    cron._first_start["j"] = _NOW
    count, watermark, _ = await cron._missed_occurrences(
        cron.cron_jobs["j"], _NOW
    )
    assert (count, watermark) == (10, last)
    assert len(read) < 20


async def test_missed_beside_two_runs_of_this_daemon(tmp_path):
    now = datetime.datetime.now(_UTC)  # both runs begin before the next slot
    began = (now - datetime.timedelta(minutes=10)).isoformat()
    cron = await _cron_with_watermark(tmp_path, began)
    job = cron.cron_jobs["j"]
    for _ in range(2):
        await cron.maybe_launch_job(job)
        await _reap_running(cron)
    await _drain_state_writes(cron)
    count, watermark, _ = await cron._missed_occurrences(job, now)
    assert (count, watermark) == (10, began)


@pytest.mark.parametrize(
    "onmissed, ran_since, host, owed",
    [
        ("run-all", False, "this", 5),
        ("run-all", True, "this", 5),
        ("run-once", False, "this", 1),
        ("run-all", False, "another", 5),
    ],
)
async def test_missed_beside_a_retry_whose_run_is_not_on_record(
    tmp_path, onmissed, ran_since, host, owed
):
    # a stop on a slow store can save the retry and lose that run
    older, ran = "2026-07-01T10:00:00+00:00", "2026-07-01T10:05:10+00:00"
    cron = await _cron_with_watermark(tmp_path, older, onmissed=onmissed)
    job, here = cron.cron_jobs["j"], cron._state_host
    # the next daemon, which knows only the older run, can save it again
    for last in ran, older:
        ended = datetime.datetime.fromisoformat(last)
        cron._last_real_outcome["j"] = (ended, "failure")
        cron._state_host = here if host == "this" else host
        await cron._persist_retry_pending(job, 1, _NOW)
        cron._state_host = here
        cron._retried_run_end.clear()
        await cron._rearm_pending_retry("j", job)
    if ran_since:
        cron._first_start["j"] = _NOW
    count, watermark, _ = await cron._missed_occurrences(job, _NOW)
    assert (count, watermark) == (owed, ran)
    # what the backfill of a paused job goes by
    held = await cron.durable_last_completed_at("j", include_supplied=True)
    assert held == ran


async def test_missed_beside_a_peers_retry_since_the_start(tmp_path):
    # that run had failed before the store appeared here
    older = "2026-07-01T10:00:00+00:00"
    cron = await _cron_with_watermark(tmp_path, older, onmissed="run-all")
    job, here = cron.cron_jobs["j"], cron._state_host
    began = _NOW - datetime.timedelta(minutes=2)
    cron._process_start = cron._first_start["j"] = began
    failed = _NOW - datetime.timedelta(minutes=1)
    cron._last_real_outcome["j"] = (failed, "failure")
    cron._state_host = "another"
    await cron._persist_retry_pending(job, 1, _NOW)
    cron._state_host = here
    await cron._rearm_pending_retry("j", job)
    count, watermark, _ = await cron._missed_occurrences(job, _NOW)
    assert (count, watermark) == (10, older)


async def test_missed_run_once_beside_a_running_retry(tmp_path):
    # any run of this daemon is the one late run
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    cron._sla_last_start["j"] = datetime.datetime.now(datetime.UTC)
    count, _, _ = await cron._missed_occurrences(cron.cron_jobs["j"], _NOW)
    assert count == 0


async def test_missed_run_once_coalesces_to_one(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    count, watermark, _ = await cron._missed_occurrences(
        cron.cron_jobs["j"], _NOW
    )
    assert count == 1
    assert watermark == "2026-07-01T10:00:00+00:00"


async def test_missed_run_all_counts_each(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all"
    )
    # per-minute job, 10:01..10:10 missed by 10:10:30 -> 10 occurrences.
    count, _, _ = await cron._missed_occurrences(cron.cron_jobs["j"], _NOW)
    assert count == 10


async def test_missed_deadline_bounds_window(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all", deadline=180
    )
    # only the last 180s (10:08, 10:09, 10:10) count.
    count, _, _ = await cron._missed_occurrences(cron.cron_jobs["j"], _NOW)
    assert count == 3


async def test_missed_hard_capped(tmp_path, caplog):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all"
    )
    far = datetime.datetime(2026, 7, 1, 12, 30, 0, tzinfo=_UTC)  # 150 min
    count, _, _ = await cron._missed_occurrences(cron.cron_jobs["j"], far)
    assert count == 100
    assert any("dropping the rest" in r.getMessage() for r in caplog.records)


async def test_missed_naive_watermark_is_pinned_to_utc(tmp_path):
    # a foreign/hand-written record with a NAIVE finished_at must not raise
    # TypeError out of the schedule arithmetic (which would crash the
    # scheduler at every boot): it is pinned to UTC instead.
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00", onmissed="run-once"
    )
    count, _, _ = await cron._missed_occurrences(cron.cron_jobs["j"], _NOW)
    assert count == 1


# --- _catch_up orchestration ---


async def test_catch_up_run_once_launches_once(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    await cron._catch_up(_NOW)
    await asyncio.gather(*list(cron._catchup_tasks))
    assert calls == ["j"]
    assert cron._caught_up is True


async def test_catch_up_run_all_launches_each(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all"
    )
    now = datetime.datetime(2026, 7, 1, 10, 3, 30, tzinfo=_UTC)  # 3 missed
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    await cron._catch_up(now)
    await asyncio.gather(*list(cron._catchup_tasks))
    assert calls == ["j", "j", "j"]


async def test_catch_up_runs_only_once(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    await cron._catch_up(_NOW)
    await asyncio.gather(*list(cron._catchup_tasks))
    await cron._catch_up(_NOW)  # second call is a no-op
    assert calls == ["j"]


async def test_catch_up_skip_schedules_nothing(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="skip"
    )
    await cron._catch_up(_NOW)
    assert cron._catchup_tasks == set()


async def test_catch_up_without_backend_warns(tmp_path, caplog):
    cron = Cron(None, config_yaml=_catchup_yaml(onmissed="run-all"))
    await cron._catch_up(_NOW)  # no state backend configured
    assert cron._catchup_tasks == set()
    assert any(
        "needs a" in r.getMessage() and "state" in r.getMessage()
        for r in caplog.records
    )


async def test_catch_up_respects_cluster_gate(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    cron._cluster_allows = lambda job: False  # type: ignore[method-assign]
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    await cron._catch_up(_NOW)
    await asyncio.gather(*list(cron._catchup_tasks))
    assert calls == []  # non-owner leaves the backfill to the owner


async def test_run_catch_up_bails_when_stopping(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-all"
    )
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    cron._stop_event.set()
    await cron._run_catch_up(cron.cron_jobs["j"], 5, 0.0, _NOW)
    assert calls == []


async def test_run_catch_up_waits_out_jitter(tmp_path):
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    # a small non-zero offset exercises the interruptible jitter sleep before
    # the launch (the cross-job stagger path).
    await cron._run_catch_up(cron.cron_jobs["j"], 1, 0.02, _NOW)
    assert calls == ["j"]


async def test_run_catch_up_revalidates_after_jitter(tmp_path):
    # ownership moving (or the job being disabled/removed) during the jitter
    # sleep must abort the backfill: launching anyway would double-run it
    # alongside the new owner's own catch-up.
    cron = await _cron_with_watermark(
        tmp_path, "2026-07-01T10:00:00+00:00", onmissed="run-once"
    )
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    cron._cluster_allows = lambda job: False  # type: ignore[method-assign]
    await cron._run_catch_up(cron.cron_jobs["j"], 1, 0.0, _NOW)
    assert calls == []
    del cron.cron_jobs["j"]  # removed by a reload during the jitter
    cron._cluster_allows = lambda job: True  # type: ignore[method-assign]
    await cron._run_catch_up(
        parse_config_string(_catchup_yaml(onmissed="run-once"), "").jobs[0],
        1,
        0.0,
        _NOW,
    )
    assert calls == []


# --- depends_on_past (onlyIfLastSucceeded) -----------------------


async def _dep_cron(tmp_path):
    cron = Cron(None, config_yaml=_DEP_JOB)
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    return cron


async def _put_outcome(cron, outcome, ts):
    await cron.state_backend.append_record(
        cron._run_stream("j"), {"outcome": outcome, "finished_at": ts}
    )


def test_phase3_config_defaults():
    j = parse_config_string(_ONE_JOB, "").jobs[0]
    assert j.onlyIfLastSucceeded is False
    assert j.archiveOutput is False
    assert j.redactArchivedSecrets is True


def test_phase3_config_custom():
    j = parse_config_string(
        _archive_yaml(archive=True, redact=False), ""
    ).jobs[0]
    assert j.archiveOutput is True
    assert j.redactArchivedSecrets is False
    assert parse_config_string(_DEP_JOB, "").jobs[0].onlyIfLastSucceeded


async def test_depends_on_past_allows_without_flag(tmp_path):
    cron = Cron(None, config_yaml=_ONE_JOB)  # flag defaults off
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True


async def test_depends_on_past_allows_without_backend():
    cron = Cron(None, config_yaml=_DEP_JOB)  # flag on, no state backend
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True


async def test_depends_on_past_allows_first_run(tmp_path):
    cron = await _dep_cron(tmp_path)  # empty ledger
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True


async def test_depends_on_past_blocks_after_failure(tmp_path):
    cron = await _dep_cron(tmp_path)
    await _put_outcome(cron, "failure", "2026-07-01T10:00:00+00:00")
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False


async def test_depends_on_past_allows_after_success(tmp_path):
    cron = await _dep_cron(tmp_path)
    await _put_outcome(cron, "failure", "2026-07-01T10:00:00+00:00")
    await _put_outcome(cron, "success", "2026-07-01T10:05:00+00:00")
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is True


async def test_depends_on_past_ignores_cancelled(tmp_path):
    # a cancelled run after a failure does not itself re-open the gate.
    cron = await _dep_cron(tmp_path)
    await _put_outcome(cron, "failure", "2026-07-01T10:00:00+00:00")
    await _put_outcome(cron, "cancelled", "2026-07-01T10:05:00+00:00")
    assert await cron._depends_on_past_ok(cron.cron_jobs["j"]) is False


async def test_launch_scheduled_job_skips_on_depends_on_past(tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="cronstable")
    cron = await _dep_cron(tmp_path)
    await _put_outcome(cron, "failure", "2026-07-01T10:00:00+00:00")
    calls, cron.maybe_launch_job = _count_launcher()  # type: ignore[method-assign]
    await cron.launch_scheduled_job(cron.cron_jobs["j"])
    assert calls == []
    assert any(
        "skipped: onlyIfLastSucceeded" in r.getMessage()
        for r in caplog.records
    )


# --- output/log archival with redaction -------------------------


def _archive_yaml(archive=True, redact=True):
    return (
        "jobs:\n  - name: j\n    command: 'true'\n    schedule: '* * * * *'\n"
        "    archiveOutput: " + ("true" if archive else "false") + "\n"
        "    redactArchivedSecrets: " + ("true" if redact else "false") + "\n"
    )


def _info_with_output(pairs):
    out = JobOutputStream()
    for stream_name, line in pairs:
        out.publish(stream_name, line)
    dt = datetime.datetime(2026, 7, 1, 10, 0, 0, tzinfo=_UTC)
    return JobRunInfo(
        outcome="success",
        exit_code=0,
        started_at=dt,
        finished_at=dt,
        fail_reason=None,
        output=out,
    )


async def test_archive_output_writes_redacted(tmp_path):
    cron = Cron(None, config_yaml=_archive_yaml(archive=True, redact=True))
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    cron._record_run(
        "j",
        _info_with_output(
            [("stdout", "password=hunter2"), ("stderr", "normal line")]
        ),
    )
    await _drain_state_writes(cron)
    logs = await cron.state_backend.list_records(cron._log_stream("j"))
    assert len(logs) == 1
    assert logs[0]["redacted"] is True
    lines = logs[0]["lines"]
    assert lines[0]["line"] == "password=***REDACTED***"
    assert lines[1]["line"] == "normal line"


async def test_archive_output_without_redaction(tmp_path):
    cron = Cron(None, config_yaml=_archive_yaml(archive=True, redact=False))
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    cron._record_run("j", _info_with_output([("stdout", "password=hunter2")]))
    await _drain_state_writes(cron)
    logs = await cron.state_backend.list_records(cron._log_stream("j"))
    assert logs[0]["redacted"] is False
    assert logs[0]["lines"][0]["line"] == "password=hunter2"


async def test_no_archive_without_flag(tmp_path):
    cron = Cron(None, config_yaml=_ONE_JOB)  # archiveOutput defaults off
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    cron._record_run("j", _info_with_output([("stdout", "x")]))
    await _drain_state_writes(cron)
    assert await cron.state_backend.list_records(cron._log_stream("j")) == []


async def test_archive_output_pruned_to_max(tmp_path):
    from cronstable.state import _PRUNE_EVERY_APPENDS

    cron = Cron(None, config_yaml=_archive_yaml(archive=True))
    cfg = _state_cfg(
        "state:\n  path: " + str(tmp_path) + "\n  maxRunsPerJob: 2\n"
    )
    await start_state(cron, cfg)
    # one past the amortisation cadence, so the folded prune has run again
    # on the archive stream (see test_prune_on_append_bounds_ledger).
    for i in range(_PRUNE_EVERY_APPENDS + 1):
        cron._record_run("j", _info_with_output([("stdout", "run %d" % i)]))
        await _drain_state_writes(cron)
    logs = await cron.state_backend.list_records(cron._log_stream("j"))
    assert len(logs) == 2


# =====================================================================
# document / stream / blob / lease sync helpers
# =====================================================================
# Drives the sync helpers of FilesystemStateBackend straight against a
# real temp directory: the document/stream/blob stores and the
# lease-lifecycle read paths, plus the small durability/quarantine/rename
# helpers they rest on.

# a name long enough that _fs_safe truncates it to a digest-uniqued token
# (the token then carries _FS_TRUNCATION_MARKER == "%.").
_LONG = "x" * 400


# --- _record_epoch (pure) -------------------------------------------------


def test_record_epoch_parses_numeric_prefix():
    # a real record filename sorts by its zero-padded write epoch.
    assert _record_epoch("00000000000001.500000-inst-000000000001") == 1.5


def test_record_epoch_unclassifiable_names_are_infinite():
    # foreign/non-numeric names and the NaN/Inf spellings all map to +inf so
    # an age sweep treats them as brand new and never collects them.
    assert _record_epoch("not-a-number-xyz") == float("inf")
    assert _record_epoch("nan-inst-seq") == float("inf")
    assert _record_epoch("inf-inst-seq") == float("inf")


# --- stream-name sidecar + truncated-token enumeration --------------------


async def test_truncated_stream_roundtrips_via_sidecar(fs_backend):
    backend = fs_backend
    # the first append into a truncated-token stream lands the name sidecar
    # (_ensure_stream_name_sidecar), and a second append early-returns because
    # the sidecar already records the exact logical name.
    await backend.append_record(_LONG, {"n": 1})
    await backend.append_record(_LONG, {"n": 2})
    stream_dir = backend._stream_dir(_LONG)
    assert os.path.isfile(os.path.join(stream_dir, state._STREAM_NAME_SIDECAR))
    # enumeration recovers the exact name from the sidecar (audit complete).
    names, complete = await backend.list_stream_names_audit("")
    assert _LONG in names
    assert complete is True


async def test_stream_sidecar_rejects_non_roundtripping_name(fs_backend):
    backend = fs_backend
    await backend.append_record(_LONG, {"n": 1})
    stream_dir = backend._stream_dir(_LONG)
    token = os.path.basename(stream_dir)
    # a sidecar whose contents do NOT re-encode to this token is corrupt/
    # foreign: it must read back as None rather than a name that would
    # protect the wrong token in a GC keep-set.
    with open(
        os.path.join(stream_dir, state._STREAM_NAME_SIDECAR), "wb"
    ) as fobj:
        fobj.write(b"totally-different-name")
    assert backend._read_stream_name_sidecar(stream_dir, token) is None
    # and enumeration then reports the listing incomplete (the stream is
    # hidden rather than returned garbled).
    _names, complete = backend._list_stream_names_audit_sync("")
    assert complete is False


async def test_list_stream_names_skips_prefix_and_stray_files(fs_backend):
    backend = fs_backend
    await backend.append_record("runs/job-a", {"n": 1})
    await backend.append_record("logs/job-b", {"n": 2})
    records_root = os.path.join(backend.base, RECORDS_DIR)
    # a stray non-directory entry in the records root is skipped, not listed.
    with open(os.path.join(records_root, "stray-file"), "wb") as fobj:
        fobj.write(b"junk")
    names, complete = await backend.list_stream_names_audit("runs/")
    assert names == ["runs/job-a"]  # the logs/ prefix is filtered out
    assert complete is True
    # with the empty prefix every token matches, so the stray file reaches --
    # and is dropped by -- the "is this token a directory?" guard.
    names_all, complete_all = await backend.list_stream_names_audit("")
    assert {"logs/job-b", "runs/job-a"} <= set(names_all)
    assert "stray-file" not in names_all  # the non-directory entry was skipped
    assert complete_all is True


async def test_list_stream_names_missing_root_is_empty_not_unreadable(
    fs_backend,
):
    backend = fs_backend
    records_root = os.path.join(backend.base, RECORDS_DIR)
    shutil.rmtree(records_root)
    # no records root at all: exhaustively empty and COMPLETE (a never-written
    # store, not an unreadable one).
    names, complete = backend._list_stream_names_audit_sync("")
    assert names == []
    assert complete is True


async def test_list_stream_names_unreadable_root_reports_incomplete(
    fs_backend,
):
    backend = fs_backend
    records_root = os.path.join(backend.base, RECORDS_DIR)
    shutil.rmtree(records_root)
    # replace the records dir with a plain file: listdir raises a non-
    # FileNotFound OSError, which reads as "unreadable right now" (incomplete).
    with open(records_root, "wb") as fobj:
        fobj.write(b"not a directory")
    names, complete = backend._list_stream_names_audit_sync("")
    assert names == []
    assert complete is False


# --- prune-latest-by (name-keyed supersession) ----------------------------


async def test_prune_latest_by_keeps_newest_per_value(fs_backend):
    backend = fs_backend
    await backend.append_record("s", {"name": "a", "v": 1})
    await backend.append_record("s", {"name": "a", "v": 2})
    await backend.append_record("s", {"name": "b", "v": 3})
    # a record whose keyed field is NOT a string is unclassifiable and always
    # kept -- the prune cannot judge whether it supersedes anything.
    await backend.append_record("s", {"name": 999, "v": 4})
    await backend.append_record("s", {"name": "a", "v": 5})
    # a corrupt record reads back as None during the prune: never superseded
    # on its account, and left in place (it is quarantined on read instead).
    stream_dir = backend._stream_dir("s")
    with open(os.path.join(stream_dir, "00000-bad.json"), "w") as fobj:
        fobj.write("{not json")
    deleted = backend._prune_latest_by_sync("s", "name")
    assert deleted == 2  # the two superseded "a" records (v1, v2)
    survivors = await backend.list_records("s")
    by_name = {}
    for rec in survivors:
        by_name[rec["name"]] = rec["v"]
    assert by_name == {"a": 5, "b": 3, 999: 4}  # newest "a" and non-str kept


async def test_prune_latest_by_missing_stream_is_zero(fs_backend):
    backend = fs_backend
    assert backend._prune_latest_by_sync("never-written", "name") == 0


async def test_prune_latest_by_swallows_unlink_race(fs_backend, monkeypatch):
    backend = fs_backend
    await backend.append_record("s", {"name": "a", "v": 1})
    await backend.append_record("s", {"name": "a", "v": 2})

    real_unlink = os.unlink

    def _raced_unlink(path):
        if str(path).endswith(".json"):
            raise OSError("already gone (raced another prune/node)")
        return real_unlink(path)

    # a superseded record that vanishes out from under the prune (another
    # pass/node deleted it) must not raise: it just is not counted.
    monkeypatch.setattr(state.os, "unlink", _raced_unlink)
    assert backend._prune_latest_by_sync("s", "name") == 0


def _prune_pass_sizes(monkeypatch, backend):
    """Record the stream's size at every name-keyed prune pass."""
    sizes = []
    real = backend._prune_latest_by_sync

    def _sized(stream, field, **kwargs):
        sizes.append(len(os.listdir(backend._stream_dir(stream))))
        return real(stream, field, **kwargs)

    monkeypatch.setattr(backend, "_prune_latest_by_sync", _sized)
    return sizes


async def test_name_keyed_prune_waits_for_the_stream_to_double(
    fs_backend, monkeypatch
):
    # Every name is distinct, so no pass can delete anything.  Each one runs
    # once the stream has grown by what the pass before it kept, which
    # keeps the record reads per append constant however many names exist.
    backend = fs_backend
    sizes = _prune_pass_sizes(monkeypatch, backend)
    for i in range(200):
        await backend.append_record(
            "s", {"name": "n%d" % i}, prune_latest_by="name"
        )
    assert sizes == [1, 9, 18, 36, 72, 144]


async def test_name_keyed_prune_keeps_its_cadence_on_a_small_stream(
    fs_backend, monkeypatch
):
    from cronstable.state import _PRUNE_EVERY_APPENDS

    backend = fs_backend
    sizes = _prune_pass_sizes(monkeypatch, backend)
    appends = 5 * _PRUNE_EVERY_APPENDS
    for i in range(appends):
        await backend.append_record(
            "s", {"name": "n%d" % (i % 3), "v": i}, prune_latest_by="name"
        )
    # three names never outgrow the cadence: a pass every eighth append
    assert len(sizes) == 5
    recs = await backend.list_records("s")
    assert len(recs) <= 3 + _PRUNE_EVERY_APPENDS - 1
    # paired with a newest-N bound, the cadence stays the bound's own
    del sizes[:]
    for i in range(appends):
        await backend.append_record(
            "t",
            {"name": "n%d" % i},
            prune_keep=1000,
            prune_latest_by="name",
        )
    assert len(sizes) == 5


def _record_files(backend, stream):
    names = os.listdir(backend._stream_dir(stream))
    return [n for n in names if n.endswith(".json")]


async def _versions(backend, stream):
    """The ``v`` of every record that the stream holds, oldest first, by
    name."""
    held = {}
    for rec in await backend.list_records(stream):
        held.setdefault(rec["name"], []).append(rec["v"])
    return held


async def test_name_keyed_append_unlinks_the_record_two_versions_behind(
    fs_backend,
):
    # Republishing every name of a stream: each append keeps the version
    # it replaces and removes the one before that, so the stream holds at
    # most two records per name, however far off its next prune pass is.
    backend = fs_backend
    names = 40
    for version in range(3):
        for i in range(names):
            await backend.append_record(
                "s", {"name": "n%d" % i, "v": version}, prune_latest_by="name"
            )
            held = await _versions(backend, "s")
            both = [version - 1, version]
            assert held["n%d" % i] == (both if version else [0])
            assert len(_record_files(backend, "s")) <= 2 * names
    held = await _versions(backend, "s")
    assert sorted(held) == sorted("n%d" % i for i in range(names))
    assert {versions[-1] for versions in held.values()} == {2}
    # a value that is not a string names no version to supersede
    for _ in range(2):
        await backend.append_record(
            "s", {"name": 7, "v": 0}, prune_latest_by="name"
        )
    assert (await _versions(backend, "s"))[7] == [0, 0]


async def test_a_listing_from_before_one_republish_still_holds_a_version(
    fs_backend, monkeypatch
):
    # A directory listing that overlaps a publish can lack the new record.
    # The record that it holds for the name outlasts that publish and the
    # prune pass that the publish carries.
    backend = fs_backend
    stream_dir = backend._stream_dir("s")
    sizes = _prune_pass_sizes(monkeypatch, backend)
    for version in range(2 * state._PRUNE_EVERY_APPENDS + 2):
        listed = set(_record_files(backend, "s")) if version else set()
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )
        assert not version or listed & set(os.listdir(stream_dir))
    assert len(sizes) == 3
    assert (await _versions(backend, "s"))["a"] == [version - 1, version]


async def test_a_reader_that_lists_before_one_republish_reads_its_record(
    fs_backend_factory, monkeypatch
):
    # A previous release's lookup lists the stream once and skips a record
    # that is gone at its read.  The peer republishes between the listing
    # and the read, and the lookup returns the version that it listed.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()

    def publish(version):
        theirs._append_sync("s", {"name": "a", "v": version}, None, "name")

    publish(1)
    publish(2)
    real = ours._read_record
    raced = []

    def racing(stream_dir, name, **kwargs):
        if not raced:
            raced.append(name)
            publish(3)
        return real(stream_dir, name, **kwargs)

    monkeypatch.setattr(ours, "_read_record", racing)
    got = await state.StateBackend.newest_record_with(ours, "s", "name", "a")
    assert got == {"name": "a", "v": 2}
    assert len(raced) == 1


async def test_name_keyed_prune_pass_keeps_what_its_append_superseded(
    fs_backend, monkeypatch
):
    # The pass that an append carries keeps the newest record of each name
    # and, for the name just appended, the record that the append
    # superseded.  A pass that no append carries keeps the newest only.
    backend = fs_backend
    sizes = _prune_pass_sizes(monkeypatch, backend)

    async def put(name, version):
        await backend.append_record(
            "s", {"name": name, "v": version}, prune_latest_by="name"
        )

    for version in range(4):
        await put("a", version)
        await put("b", version)
    assert len(sizes) == 1
    assert await _versions(backend, "s") == {"a": [2, 3], "b": [2, 3]}
    await put("a", 4)
    assert len(sizes) == 2
    assert await _versions(backend, "s") == {"a": [3, 4], "b": [3]}
    # the facts follow the pass: the next publishes remove what they know
    facts = backend._field_index[state._fs_safe("s"), "name"]
    assert len(facts.values) == 3 and list(facts.prior) == ["a"]
    await put("b", 4)
    await put("b", 5)
    assert await _versions(backend, "s") == {"a": [3, 4], "b": [4, 5]}
    assert backend._prune_latest_by_sync("s", "name") == 2
    assert await _versions(backend, "s") == {"a": [4], "b": [5]}


async def test_name_keyed_prune_pass_keeps_one_record_its_append_superseded(
    fs_backend_factory,
):
    # The stream holds three versions of a name that the backend has no
    # facts about, as it does after another node's publishes.  The pass
    # that the backend's first publish carries keeps the new version and
    # the one before it.
    theirs = await fs_backend_factory()
    for version in (1, 2, 3):
        await theirs.append_record("s", {"name": "a", "v": version})
    ours = await fs_backend_factory()
    await ours.append_record(
        "s", {"name": "a", "v": 4}, prune_latest_by="name"
    )
    assert (await _versions(ours, "s"))["a"] == [3, 4]


async def test_name_keyed_append_supersedes_what_the_first_pass_kept(
    fs_backend_factory,
):
    # A backend that starts on a stream another one filled, as a daemon
    # does after a restart: the pass its first append carries reads the
    # stream, and every later append keeps the version it replaces and
    # removes the one before that.
    names = 20
    before = await fs_backend_factory()
    for i in range(names):
        await before.append_record(
            "s", {"name": "n%d" % i, "v": 0}, prune_latest_by="name"
        )
    after = await fs_backend_factory()
    for version in (1, 2):
        for i in range(names):
            await after.append_record(
                "s", {"name": "n%d" % i, "v": version}, prune_latest_by="name"
            )
            held = await _versions(after, "s")
            assert held["n%d" % i] == [version - 1, version]
            assert len(_record_files(after, "s")) <= 2 * names
    held = await _versions(after, "s")
    assert {versions[-1] for versions in held.values()} == {2}


async def test_name_keyed_append_leaves_a_record_it_has_not_seen(
    fs_backend_factory,
):
    # Two backends on one directory: two nodes sharing a mount.  A version
    # that the peer published since this backend's last pass is unknown
    # here, so it waits for the next pass.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()

    async def put(backend, version):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    await put(ours, 1)
    await put(ours, 2)
    await put(theirs, 3)  # its first append: the pass removes version 1
    await put(ours, 4)
    await put(ours, 5)
    # sorted: the two backends name their records from the wall clock
    assert sorted((await _versions(ours, "s"))["a"]) == [3, 4, 5]
    assert ours._prune_latest_by_sync("s", "name") == 2
    assert len(_record_files(ours, "s")) == 1


async def test_name_keyed_append_supersedes_a_record_that_a_lookup_read(
    fs_backend_factory,
):
    # Two backends on one directory.  A lookup reads the version that the
    # peer published, so the next publish here removes the version before
    # it without waiting for a pass.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()

    async def put(backend, version):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    await put(ours, 1)
    await put(theirs, 2)  # its first append: the pass keeps both versions
    got = await ours.newest_record_with("s", "name", "a")
    assert got == {"name": "a", "v": 2}
    await put(ours, 3)
    assert (await _versions(ours, "s"))["a"] == [2, 3]


async def test_lookup_between_write_and_unlink_strands_no_record(
    fs_backend, monkeypatch
):
    # A lookup on another worker thread reads the new record before the
    # append has learned it.  The append still removes the record two
    # versions behind its own.
    backend = fs_backend
    real = backend._unlink_superseded
    looked_up = []

    def looked_up_first(*args):
        got = backend._newest_record_with_sync("s", "name", "a", False)
        looked_up.append(got["v"])
        real(*args)

    async def put(version):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    await put(1)
    await put(2)
    monkeypatch.setattr(backend, "_unlink_superseded", looked_up_first)
    await put(3)
    await put(4)
    assert looked_up == [3, 4]
    assert (await _versions(backend, "s"))["a"] == [3, 4]


async def test_name_keyed_append_keeps_a_record_that_became_the_previous_one(
    fs_backend_factory, monkeypatch
):
    # The append reads the record two versions behind its own before its
    # write.  During the write the newest known record leaves the stream
    # and a lookup sweeps its fact.  The record that was read is then the
    # previous version, so the append keeps it.
    monkeypatch.setattr(state, "_FIELD_INDEX_STALE_SLACK", 0)
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    stream_dir = ours._stream_dir("s")

    async def put(version):
        await ours.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    await put(1)
    await put(2)
    v2 = max(_record_files(ours, "s"))
    await theirs.append_record("s", {"name": "c", "v": 0})
    real = ours._atomic_write
    raced = []

    def racing(dest, payload, **kwargs):
        if not raced:
            raced.append(dest)
            os.unlink(os.path.join(stream_dir, v2))
            got = ours._newest_record_with_sync("s", "name", "c", False)
            assert got == {"name": "c", "v": 0}
        real(dest, payload, **kwargs)

    monkeypatch.setattr(ours, "_atomic_write", racing)
    await put(3)
    assert len(raced) == 1
    assert (await _versions(ours, "s"))["a"] == [1, 3]


async def test_name_keyed_append_keeps_its_previous_record_when_one_has_left(
    fs_backend,
):
    # The backend remembers two records of the name, and the newer one
    # has left the stream with no successor, as a quarantined record
    # does.  The next publish confirms that record in the store before it
    # unlinks the older one.  It finds the record gone, so it keeps the
    # version that it supersedes and drops the fact.
    backend = fs_backend

    async def put(version):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    await put(1)
    await put(2)
    v2 = max(_record_files(backend, "s"))
    os.unlink(os.path.join(backend._stream_dir("s"), v2))
    await put(3)
    assert (await _versions(backend, "s"))["a"] == [1, 3]
    facts = backend._field_index[state._fs_safe("s"), "name"]
    assert len(facts.values) == 1 and not facts.prior
    assert backend._field_index_entries == 1
    # the version that stayed has no fact, so it waits for the next pass
    await put(4)
    await put(5)
    assert (await _versions(backend, "s"))["a"] == [1, 4, 5]
    assert backend._prune_latest_by_sync("s", "name") == 2


async def test_name_keyed_append_confirms_a_remembered_record_above_its_own(
    fs_backend_factory, monkeypatch
):
    # A node whose clock runs ahead publishes the name, and this backend
    # looks it up before its first append to the stream, so its own
    # records sort below the one that it remembers.  That record has left
    # the stream with no successor.  The second publish confirms it in
    # the store, finds it gone, and keeps the version that it supersedes.
    ours = await fs_backend_factory()
    fast = await fs_backend_factory()
    real_now = state._now
    monkeypatch.setattr(state, "_now", lambda: real_now() + 60.0)
    await fast.append_record(
        "s", {"name": "a", "v": 1}, prune_latest_by="name"
    )
    monkeypatch.setattr(state, "_now", real_now)
    assert await ours.newest_record_with("s", "name", "a") == {
        "name": "a",
        "v": 1,
    }
    (v1,) = _record_files(ours, "s")
    os.unlink(os.path.join(ours._stream_dir("s"), v1))
    for version in (2, 3):
        await ours.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )
    assert v1 > max(_record_files(ours, "s"))
    assert (await _versions(ours, "s"))["a"] == [2, 3]
    facts = ours._field_index[state._fs_safe("s"), "name"]
    assert v1 not in facts.values
    assert ours._field_index_entries == len(facts.values) == 1


async def test_name_keyed_append_unlinks_nothing_once_its_facts_are_lost(
    fs_backend, monkeypatch
):
    # The append reads the record two versions behind its own before its
    # write.  During the write, publishes to other streams evict the
    # stream's facts.  The append then remembers no second newer record
    # to confirm in the store, so it unlinks nothing.
    monkeypatch.setattr(state, "_FIELD_INDEX_MAX_ENTRIES", 2)
    backend = fs_backend
    key = (state._fs_safe("s"), "name")

    async def put(version):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    await put(1)
    await put(2)
    real = backend._atomic_write
    raced = []

    def racing(dest, payload, **kwargs):
        if not raced:
            raced.append(dest)
            for other in ("t", "u"):
                backend._append_sync(other, {"name": "x"}, None, "name")
            assert key not in backend._field_index
        real(dest, payload, **kwargs)

    monkeypatch.setattr(backend, "_atomic_write", racing)
    await put(3)
    assert len(raced) == 1
    assert (await _versions(backend, "s"))["a"] == [1, 2, 3]
    assert backend._prune_latest_by_sync("s", "name") == 2


async def test_publish_sorts_above_a_peer_record_that_a_lookup_read(
    fs_backend_factory, monkeypatch
):
    # Two nodes share a store, and the peer's clock runs a minute ahead.
    # This node reads the peer's version, so its next publish of the name
    # takes a record name above the peer's and is the version read back.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()

    async def put(backend, version):
        return await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    async def newest(backend):
        return await backend.newest_record_with("s", "name", "a", strict=True)

    await put(ours, 1)
    real_now = state._now
    with monkeypatch.context() as ahead:
        ahead.setattr(state, "_now", lambda: real_now() + 60.0)
        peer = await put(theirs, 2)
    assert (await newest(ours))["v"] == 2
    assert await put(ours, 3) > peer
    assert (await newest(ours))["v"] == 3
    assert (await newest(theirs))["v"] == 3
    # the node's later publishes of other names leave the version in place
    for i in range(2 * state._PRUNE_EVERY_APPENDS):
        await ours.append_record(
            "s", {"name": "other%d" % i, "v": 0}, prune_latest_by="name"
        )
    assert (await newest(theirs))["v"] == 3


async def _publish_under_a_fast_peer(monkeypatch, ours, theirs, name="a"):
    """Publish ``name`` on ``ours``, then on ``theirs`` with its clock a
    minute ahead.  Return the id of the peer's record."""
    await ours.append_record(
        "s", {"name": name, "v": 1}, prune_latest_by="name"
    )
    real_now = state._now
    with monkeypatch.context() as ahead:
        ahead.setattr(state, "_now", lambda: real_now() + 60.0)
        return await theirs.append_record(
            "s", {"name": name, "v": 2}, prune_latest_by="name"
        )


async def _publish_over(ours, theirs, peer, name="a"):
    """Publish ``name`` on ``ours`` and check that the record sorts above
    ``peer`` and is the version that both nodes read back."""
    mine = await ours.append_record(
        "s", {"name": name, "v": 3}, prune_latest_by="name"
    )
    assert mine > peer
    for backend in (ours, theirs):
        got = await backend.newest_record_with("s", "name", name, strict=True)
        assert got == {"name": name, "v": 3}
        listed = await backend.newest_records_by("s", "name", strict=True)
        assert [rec["v"] for rec in listed if rec["name"] == name] == [3]


async def _publish_until_a_pass(monkeypatch, backend):
    """Publish other names on ``backend`` until a publish carries a prune
    pass.  Return the ids of those records."""
    sizes = _prune_pass_sizes(monkeypatch, backend)
    ids = []
    while not sizes:
        ids.append(
            await backend.append_record(
                "s",
                {"name": "other%d" % len(ids), "v": 0},
                prune_latest_by="name",
            )
        )
    return ids


@pytest.mark.parametrize("read", ["store", "cache", "capped"])
async def test_publish_sorts_above_a_peer_record_that_a_listing_read(
    fs_backend_factory, monkeypatch, read
):
    # Two nodes share a store, and the peer's clock runs a minute ahead.
    # This node reads the peer's version in a listing alone (from the store
    # or the record cache), so its next publish of the name takes a record
    # name above the peer's and is the version read back.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    peer = await _publish_under_a_fast_peer(monkeypatch, ours, theirs)
    if read == "cache":
        # an unkeyed read leaves the peer's record in the record cache
        assert len(await ours.list_records("s")) == 2
        path = ours._stream_dir("s") + os.sep + peer + ".json"
        assert path in ours._record_cache
    listed = await ours.newest_records_by(
        "s",
        "name",
        strict=read == "store",
        max_values=1 if read == "capped" else None,
    )
    assert listed == [{"name": "a", "v": 2}]
    await _publish_over(ours, theirs, peer)


async def test_publish_sorts_above_a_peer_record_that_a_cleanup_kept(
    fs_backend_factory, monkeypatch
):
    # Two nodes share a store, and the peer's clock runs a minute ahead.
    # This node meets the peer's version only in the cleanup pass that its
    # publish of another name carries, and its next publish of the name
    # takes a record name above it.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    peer = await _publish_under_a_fast_peer(monkeypatch, ours, theirs)
    others = await _publish_until_a_pass(monkeypatch, ours)
    # the clock alone names this node's records below the peer's
    assert max(others) < peer
    await _publish_over(ours, theirs, peer)


@pytest.mark.parametrize("read", ["lookup", "listing", "cleanup"])
async def test_publish_sorts_above_a_peer_record_with_a_long_name(
    fs_backend_factory, monkeypatch, read
):
    # The peer's version carries a name over the field index's length
    # limit, so this node keeps no fact about the record.  Each way of
    # reading it raises the stream's name floor.
    limit = state._FIELD_INDEX_MAX_VALUE_CHARS
    name = "n" * (limit + 1)
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    peer = await _publish_under_a_fast_peer(monkeypatch, ours, theirs, name)
    if read == "lookup":
        got = await ours.newest_record_with("s", "name", name)
        assert got == {"name": name, "v": 2}
    elif read == "listing":
        listed = await ours.newest_records_by("s", "name")
        assert listed == [{"name": name, "v": 2}]
    else:
        await _publish_until_a_pass(monkeypatch, ours)
    await _publish_over(ours, theirs, peer, name)
    assert max(map(len, _field_index_strings(ours)), default=0) <= limit


async def test_name_keyed_append_teaches_the_lookup_its_record(
    fs_backend, monkeypatch
):
    # The backend knows the name in a record that it published, so a
    # lookup of another name does not read that record.
    backend = fs_backend
    for name in ("a", "b", "c"):
        await backend.append_record(
            "s", {"name": name}, prune_latest_by="name"
        )
    reads = _count_record_reads(monkeypatch, backend)
    assert await backend.newest_record_with("s", "name", "zz") is None
    assert reads == []
    # the match itself still comes from the store
    got = await backend.newest_record_with("s", "name", "b")
    assert got == {"name": "b"}
    assert len(reads) == 1


def test_field_facts_track_the_two_newest_records_of_each_value():
    facts = state._FieldFacts()
    assert facts.learn("0002.json", "a") is None
    # a record older than the one known is the one that it supersedes
    assert facts.learn("0001.json", "a") is None
    assert facts.newest == {"a": "0002.json"}
    assert facts.prior == {"a": "0001.json"}
    # a third record pushes out the oldest of the three
    assert facts.learn("0003.json", "a") == "0001.json"
    assert facts.prior == {"a": "0002.json"}
    assert facts.learn("0004.json", "b") is None
    # a fact that is known already changes nothing
    assert facts.learn("0003.json", "a") is None
    assert facts.learn("0002.json", "a") is None
    # and neither does a record older than the two newest
    assert facts.learn("0000.json", "a") is None
    assert facts.newest == {"a": "0003.json", "b": "0004.json"}
    assert facts.prior == {"a": "0002.json"}
    # a record between the two newest pushes out the older one
    assert facts.learn("0002x.json", "a") == "0002.json"
    assert facts.prior == {"a": "0002x.json"}
    # the oldest records go first, whatever order they were learned in
    assert facts.shed(3) == 3
    assert list(facts.values) == ["0002x.json", "0003.json", "0004.json"]
    assert facts.prior == {"a": "0002x.json"}
    # a value whose newest record is forgotten falls back to the one that
    # it superseded, and then has no newest record
    facts.forget("0003.json")
    assert facts.newest == {"a": "0002x.json", "b": "0004.json"}
    assert not facts.prior
    facts.forget("0002x.json")
    assert facts.newest == {"b": "0004.json"}
    assert facts.learn("0005.json", "b") is None
    facts.forget("0004.json")
    assert facts.newest == {"b": "0005.json"} and not facts.prior
    assert facts.shed(0) == 0
    assert facts.shed(5) == 1
    assert not facts.values and not facts.newest and not facts.prior


def _field_facts(backend):
    """How many facts the field index holds per stream token."""
    return {
        token: len(facts.values)
        for (token, _field), facts in backend._field_index.items()
    }


def _field_index_strings(backend):
    """Every string that the field index holds as a field value, one for
    each object."""
    held = {}
    for facts in backend._field_index.values():
        for text in (*facts.values.values(), *facts.newest, *facts.prior):
            held[id(text)] = text
    return list(held.values())


async def test_name_keyed_append_facts_stay_within_the_budget(
    fs_backend, monkeypatch
):
    monkeypatch.setattr(state, "_FIELD_INDEX_MAX_ENTRIES", 4)
    backend = fs_backend

    async def put(stream, name, version):
        await backend.append_record(
            stream, {"name": name, "v": version}, prune_latest_by="name"
        )

    for i in range(4):
        await put("s", "n%d" % i, 0)
    assert backend._field_index_entries == 4
    # the fifth fact is one over the budget: the oldest one makes room
    await put("s", "n4", 0)
    assert backend._field_index_entries == 4
    # a version whose fact the index has lost stays for the next pass
    await put("s", "n0", 1)
    assert len(_record_files(backend, "s")) == 6
    # a version whose fact it still holds stays while it is the previous
    # one, and is removed by the publish after
    await put("s", "n4", 1)
    assert len(_record_files(backend, "s")) == 7
    await put("s", "n4", 2)
    assert len(_record_files(backend, "s")) == 7
    assert (await _versions(backend, "s"))["n4"] == [1, 2]
    assert _field_facts(backend) == {"s": 4}
    # another stream takes its room from the one used least recently,
    # whose newest record outlasts the others
    for i in range(3):
        await put("t", "m%d" % i, 0)
    assert _field_facts(backend) == {"s": 1, "t": 3}
    held = backend._field_index[state._fs_safe("s"), "name"]
    assert list(held.newest) == ["n4"] and not held.prior
    # the stream in use keeps its share of the budget beside another one
    await put("t", "m3", 0)
    assert _field_facts(backend) == {"s": 1, "t": 3}
    assert backend._field_index_entries == 4
    # a wiped stream leaves no facts behind
    await backend.prune_records("t", keep=0)
    assert _field_facts(backend) == {"s": 1}
    assert backend._field_index_entries == 1


async def test_name_keyed_append_facts_follow_the_streams_in_use(
    fs_backend, monkeypatch
):
    # A stream that is published to again keeps its facts while a stream
    # that nobody appends to gives its own up.  The budget of six holds
    # the two newest records of the busy stream's two names.
    monkeypatch.setattr(state, "_FIELD_INDEX_MAX_ENTRIES", 6)
    backend = fs_backend

    async def put(stream, name, version):
        await backend.append_record(
            stream, {"name": name, "v": version}, prune_latest_by="name"
        )

    for name in ("a", "b"):
        await put("idle", name, 0)
        await put("busy", name, 0)
    for version in range(1, 4):
        await put("fresh%d" % version, "x", 0)
        for name in ("a", "b"):
            await put("busy", name, version)
            held = await _versions(backend, "busy")
            assert held[name] == [version - 1, version]
    held = _field_facts(backend)
    assert "idle" not in held
    assert held["busy"] == 4


def test_field_facts_learn_no_value_over_the_length_limit():
    limit = state._FIELD_INDEX_MAX_VALUE_CHARS
    facts = state._FieldFacts()
    assert facts.learn("0001.json", "a" * limit) is None
    for name in ("0002.json", "0003.json", "0004.json"):
        assert facts.learn(name, "b" * (limit + 1)) is None
    assert list(facts.values) == ["0001.json"] and facts.added == 1
    assert facts.newest == {"a" * limit: "0001.json"} and not facts.prior


@pytest.mark.parametrize("strict", [False, True])
async def test_name_over_the_length_limit_is_read_with_no_fact(
    fs_backend, monkeypatch, strict
):
    # The field index learns no name over its length limit.  A lookup
    # reads a record that carries one every time it reaches it, and a
    # lookup of the name and a listing answer with its newest record.
    backend = fs_backend
    limit = state._FIELD_INDEX_MAX_VALUE_CHARS
    long_a, long_b = "a" * (limit + 1), "\U0001f600" * (limit + 1)

    async def put(name, version):
        await backend.append_record(
            "s", {"name": name, "v": version}, prune_latest_by="name"
        )

    await put(long_a, 1)
    await put("short", 1)
    await put(long_b, 1)
    await put(long_a, 2)
    reads = _count_record_reads(monkeypatch, backend)

    async def lookup(name):
        del reads[:]
        return await backend.newest_record_with(
            "s", "name", name, strict=strict
        )

    for _ in range(2):  # the first round taught the index nothing
        assert await lookup(long_a) == {"name": long_a, "v": 2}
        assert len(reads) == 1
        assert await lookup(long_b) == {"name": long_b, "v": 1}
        assert len(reads) == 2
        # the two records above the match hold names with no fact
        assert await lookup("short") == {"name": "short", "v": 1}
        assert len(reads) == 3
        assert await lookup("missing") is None
        assert len(reads) == 3
        listed = await backend.newest_records_by("s", "name", strict=strict)
        assert listed == [
            {"name": long_a, "v": 2},
            {"name": long_b, "v": 1},
            {"name": "short", "v": 1},
        ]
    assert set(_field_index_strings(backend)) == {"short"}
    assert backend._field_index_entries == 1


async def test_name_over_the_length_limit_waits_for_the_prune_pass(
    fs_backend, monkeypatch
):
    # A publish finds the record two versions behind its own in the field
    # index, which learns no name over its length limit.  The superseded
    # versions of such a name stay until the pass that a later publish
    # carries, and that pass keeps the two newest.
    backend = fs_backend
    name = "n" * (state._FIELD_INDEX_MAX_VALUE_CHARS + 1)
    cadence = state._PRUNE_EVERY_APPENDS
    sizes = _prune_pass_sizes(monkeypatch, backend)
    for version in range(2 * cadence + 1):
        await backend.append_record(
            "s", {"name": name, "v": version}, prune_latest_by="name"
        )
    # the first pass kept one record and the second kept two, and each
    # later pass met those and the publishes since
    assert sizes == [1, cadence + 1, cadence + 2]
    assert await _versions(backend, "s") == {name: [version - 1, version]}
    got = await backend.newest_record_with("s", "name", name, strict=True)
    assert got == {"name": name, "v": version}
    # a pass that no publish carries keeps the newest version alone
    assert backend._prune_latest_by_sync("s", "name") == 1
    assert await _versions(backend, "s") == {name: [version]}
    assert not backend._field_index and backend._field_index_entries == 0


async def test_name_keyed_prune_spaces_its_next_pass_by_the_records_left(
    fs_backend_factory, monkeypatch
):
    # Two backends on one directory.  The peer's pass removes the
    # superseded records while ours reads its first one, so ours finds
    # them gone.  Only a pass removes the old versions of a name over the
    # length limit, and the next one comes after as many publishes as
    # records were left.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    name = "n" * (state._FIELD_INDEX_MAX_VALUE_CHARS + 1)
    cadence = state._PRUNE_EVERY_APPENDS
    piled = 3 * cadence
    for version in range(piled):
        await theirs.append_record("s", {"name": name, "v": version})
    sizes = _prune_pass_sizes(monkeypatch, ours)
    real = ours._read_record
    raced = []

    def racing(stream_dir, record, **kwargs):
        if not raced:
            raced.append(theirs._prune_latest_by_sync("s", "name"))
        return real(stream_dir, record, **kwargs)

    monkeypatch.setattr(ours, "_read_record", racing)

    async def put(version):
        await ours.append_record(
            "s", {"name": name, "v": version}, prune_latest_by="name"
        )

    await put(piled)
    assert raced == [piled]
    assert len(_record_files(ours, "s")) == 1
    for version in range(piled + 1, piled + 1 + cadence):
        await put(version)
        assert len(_record_files(ours, "s")) <= cadence
    assert sizes == [piled + 1, cadence + 1]
    assert await _versions(ours, "s") == {name: [version - 1, version]}


async def test_name_keyed_prune_spacing_counts_the_records_it_cannot_judge(
    fs_backend, monkeypatch
):
    # A record of another schema version and one whose name is not a
    # string stay in the stream, and every pass reads them again.  They
    # count toward the spacing like the records that the pass kept.
    backend = fs_backend
    cadence = state._PRUNE_EVERY_APPENDS
    stream_dir = backend._stream_dir("s")
    os.makedirs(stream_dir, exist_ok=True)
    for i in range(cadence):
        with open(os.path.join(stream_dir, "00000-%d.json" % i), "w") as fobj:
            json.dump({"schemaVersion": "v99", "data": {"name": "a"}}, fobj)
        await backend.append_record("s", {"name": i})
    sizes = _prune_pass_sizes(monkeypatch, backend)

    async def put(version):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    # the first pass leaves the 2 * cadence records above and the publish
    await put(0)
    for version in range(1, 2 * cadence + 1):
        await put(version)
    assert sizes == [2 * cadence + 1]
    await put(version + 1)
    assert sizes == [2 * cadence + 1, 2 * cadence + 2]


async def test_field_index_holds_no_bytes_of_a_long_name(fs_backend):
    # A job chooses its artifact names, and each fact holds a name.  The
    # index learns no name over its length limit from a publish, a
    # lookup, a listing or a prune pass, so the bytes that it retains do
    # not grow with the length of the names in the stream.
    backend = fs_backend
    limit = state._FIELD_INDEX_MAX_VALUE_CHARS
    # one character outside the BMP: CPython then stores four bytes for
    # each character of the name
    longs = ["\U0001f600%d " % i + "x" * 8000 for i in range(12)]
    shorts = ["s%d" % i for i in range(3)] + ["y" * limit]
    for version in (1, 2, 3):
        for name in longs + shorts:
            await backend.append_record(
                "s", {"name": name, "v": version}, prune_latest_by="name"
            )
    for strict in (False, True):
        for name in (longs[0], shorts[0], "missing"):
            await backend.newest_record_with("s", "name", name, strict=strict)
        listed = await backend.newest_records_by("s", "name", strict=strict)
        assert {rec["name"] for rec in listed} == set(longs + shorts)
    backend._prune_latest_by_sync("s", "name")
    held = _field_index_strings(backend)
    assert set(held) == set(shorts)
    assert sum(map(sys.getsizeof, held)) < sys.getsizeof(longs[0])


async def test_lookup_scan_keeps_no_name_over_the_length_limit(
    fs_backend, monkeypatch
):
    # A lookup of a name that the stream lacks reads every record with no
    # fact.  It keeps the names that the index learns and none over the
    # limit, so its memory does not grow with the long names that it reads.
    backend = fs_backend
    limit = state._FIELD_INDEX_MAX_VALUE_CHARS
    kept = "s" * limit  # the longest name that the index learns
    for name in ("a" * (limit + 1), kept, "b" * (limit + 1)):
        await backend.append_record("s", {"name": name})
    handed = []
    real = backend._field_index_learn

    def learning(key, learned, *args):
        handed.append(dict(learned))
        real(key, learned, *args)

    monkeypatch.setattr(backend, "_field_index_learn", learning)
    for strict in (False, True):
        got = await backend.newest_record_with(
            "s", "name", "missing", strict=strict
        )
        assert got is None
    # the second lookup read the two long names again and learned nothing
    (learned,) = handed
    assert list(learned.values()) == [kept]


async def test_superseded_record_unlink_rides_out_a_sharing_violation(
    fs_backend, monkeypatch
):
    # On Windows a reader that has the superseded record open makes the
    # first unlink fail.  The append retries, as every other delete does.
    backend = fs_backend

    async def put(version):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )

    await put(1)
    await put(2)
    monkeypatch.setattr(state, "IS_WINDOWS", True)
    monkeypatch.setattr(state.time, "sleep", lambda _seconds: None)
    real_unlink = os.unlink
    failures = []

    def held_once(path):
        if not failures:
            failures.append(path)
            raise PermissionError("sharing violation")
        real_unlink(path)

    monkeypatch.setattr(state.os, "unlink", held_once)
    await put(3)
    monkeypatch.undo()
    assert len(failures) == 1
    assert [r["v"] for r in await backend.list_records("s")] == [2, 3]


# --- newest record by field (the artifact store's lookup) ------------------


def _count_record_reads(monkeypatch, backend):
    """Record the name of every record file ``backend`` reads."""
    reads = []
    real = backend._read_record

    def _counted(stream_dir, name, **kwargs):
        reads.append(name)
        return real(stream_dir, name, **kwargs)

    monkeypatch.setattr(backend, "_read_record", _counted)
    return reads


def _hold_records(monkeypatch, paths):
    """Make the record files in ``paths`` transiently unreadable."""
    held = {os.path.normpath(p) for p in paths}
    real_open = open

    def _flaky_open(path, *args, **kwargs):
        if os.path.normpath(str(path)) in held:
            raise PermissionError(13, "transient hold", str(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(state, "open", _flaky_open, raising=False)


def _tear_listing(monkeypatch, backend, stream, during, listed):
    """Make the next listing of ``stream`` overlap ``during()``.

    A directory read is not a snapshot.  It returns each entry that
    exists throughout, and an entry that is created or removed meanwhile
    may be missing.  The torn listing lacks the entries created meanwhile
    and holds the ``listed`` oldest of the entries removed.  Return the
    list that collects what each listing of the stream returned.
    """
    stream_dir = os.path.normpath(backend._stream_dir(stream))
    real = os.listdir
    listings = []
    busy = []

    def tearing(path="."):
        if busy or os.path.normpath(str(path)) != stream_dir:
            return real(path)
        if listings:
            listings.append(real(path))
            return listings[-1]
        before = sorted(real(path))
        busy.append(path)
        during()
        del busy[:]
        after = set(real(path))
        stayed = [n for n in before if n in after]
        left = [n for n in before if n not in after]
        listings.append(stayed + left[:listed])
        return listings[0]

    monkeypatch.setattr(state.os, "listdir", tearing)
    return listings


def _count_confirmed(monkeypatch, backend):
    """Record the name of every record that ``backend`` looks for in the
    store without reading it."""
    confirmed = []
    real = backend._record_superseded

    def _counted(stream_dir, name):
        confirmed.append(name)
        return real(stream_dir, name)

    monkeypatch.setattr(backend, "_record_superseded", _counted)
    return confirmed


def _serve_listing(monkeypatch, backend, stream, entries):
    """Make every listing of ``stream`` return ``entries``, as a mount
    that caches directory listings does.  Return the list that collects
    what each listing returned."""
    stream_dir = os.path.normpath(backend._stream_dir(stream))
    real = os.listdir
    listings = []

    def cached(path="."):
        if os.path.normpath(str(path)) != stream_dir:
            return real(path)
        listings.append(list(entries))
        return listings[-1]

    monkeypatch.setattr(state.os, "listdir", cached)
    return listings


def _keep_republishing(monkeypatch, reader, peer, stream, name):
    """Make ``peer`` publish ``name`` twice before each record that
    ``reader`` reads.

    Each publish removes the record two versions behind it.  The records
    of ``name`` that a listing of the reader holds have therefore left
    the stream by the reader's first read, and its next listing holds
    the two that replaced them.  Return the list that collects what each
    of the reader's listings of the stream returned.
    """
    stream_dir = os.path.normpath(reader._stream_dir(stream))
    real_listdir = os.listdir
    real_read = reader._read_record
    versions = iter(range(1, 1000))
    listings = []
    busy = []

    def counted(path="."):
        entries = real_listdir(path)
        if not busy and os.path.normpath(str(path)) == stream_dir:
            listings.append(entries)
        return entries

    def racing(record_dir, record, **kwargs):
        busy.append(record)
        for _ in range(2):
            peer._append_sync(
                stream, {"name": name, "v": next(versions)}, None, "name"
            )
        del busy[:]
        return real_read(record_dir, record, **kwargs)

    monkeypatch.setattr(state.os, "listdir", counted)
    monkeypatch.setattr(reader, "_read_record", racing)
    return listings


@pytest.mark.parametrize("strict", [False, True])
async def test_newest_record_with_returns_the_newest_match(fs_backend, strict):
    backend = fs_backend
    # a stream nobody wrote holds no match
    assert await backend.newest_record_with("s", "name", "a") is None
    await backend.append_record("s", {"name": "a", "v": 1})
    await backend.append_record("s", {"name": "b", "v": 2})
    await backend.append_record("s", {"name": "a", "v": 3})
    await backend.append_record("s", {"name": 7, "v": 4})
    await backend.append_record("s", {"v": 5})
    for _ in range(2):  # the second round answers from what the first read
        got = await backend.newest_record_with("s", "name", "a", strict=strict)
        assert got == {"name": "a", "v": 3}
        got = await backend.newest_record_with("s", "name", "b", strict=strict)
        assert got == {"name": "b", "v": 2}
        assert (
            await backend.newest_record_with("s", "name", "zz", strict=strict)
            is None
        )
    # another field of the same stream is its own lookup
    got = await backend.newest_record_with("s", "v", "x", strict=strict)
    assert got is None


@pytest.mark.parametrize("strict", [False, True])
async def test_newest_record_with_reads_each_record_once(
    fs_backend, monkeypatch, strict
):
    backend = fs_backend
    for i in range(40):
        await backend.append_record("s", {"name": "n%d" % i})
    reads = _count_record_reads(monkeypatch, backend)

    async def lookup(value):
        del reads[:]
        return await backend.newest_record_with(
            "s", "name", value, strict=strict
        )

    # the first lookup of the oldest name reads every record
    assert (await lookup("n0")) == {"name": "n0"}
    assert len(reads) == 40
    # from then on a lookup reads its match and nothing else
    assert (await lookup("n0")) == {"name": "n0"}
    assert len(reads) == 1
    assert (await lookup("n17")) == {"name": "n17"}
    assert len(reads) == 1
    assert await lookup("missing") is None
    assert reads == []
    # a record appended since is read once, then known
    await backend.append_record("s", {"name": "n40"})
    assert (await lookup("n0")) == {"name": "n0"}
    assert len(reads) == 2
    assert (await lookup("n0")) == {"name": "n0"}
    assert len(reads) == 1


@pytest.mark.parametrize("strict", [False, True])
async def test_newest_record_with_follows_another_nodes_writes(
    fs_backend_factory, strict
):
    # Two backends on one directory: two nodes sharing a mount.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()

    async def newest():
        return await ours.newest_record_with("s", "name", "a", strict=strict)

    await ours.append_record("s", {"name": "a", "v": 1})
    await ours.append_record("s", {"name": "b", "v": 1})
    assert (await newest())["v"] == 1
    # the peer republishes the name: the next lookup returns its record
    await theirs.append_record("s", {"name": "a", "v": 2})
    assert (await newest())["v"] == 2
    # the peer prunes the superseded record
    assert theirs._prune_latest_by_sync("s", "name") == 1
    assert (await newest())["v"] == 2
    # the peer deletes the stream: nothing is answered from memory
    await theirs.prune_records("s", keep=0)
    assert await newest() is None
    # and a stream written afresh under the same name starts clean
    await theirs.append_record("s", {"name": "a", "v": 3})
    assert (await newest())["v"] == 3


async def test_newest_record_with_strict_fails_closed_on_an_unread_record(
    fs_backend, monkeypatch
):
    backend = fs_backend
    await backend.append_record("s", {"name": "a"})
    await backend.append_record("s", {"name": "b"})
    stream_dir = backend._stream_dir("s")
    older, newer = sorted(os.listdir(stream_dir))
    _hold_records(monkeypatch, [os.path.join(stream_dir, newer)])
    # The newer record has never been read, so it could be a publish of
    # "a": strict raises, best-effort skips it.
    with pytest.raises(OSError):
        await backend.newest_record_with("s", "name", "a", strict=True)
    got = await backend.newest_record_with("s", "name", "a")
    assert got == {"name": "a"}
    monkeypatch.undo()
    # Once read, it is known to hold another name, and being unreadable
    # later cannot hide a publish of "a".
    got = await backend.newest_record_with("s", "name", "b", strict=True)
    assert got == {"name": "b"}
    _hold_records(monkeypatch, [os.path.join(stream_dir, newer)])
    got = await backend.newest_record_with("s", "name", "a", strict=True)
    assert got == {"name": "a"}
    # The match itself always comes from the store.
    with pytest.raises(OSError):
        await backend.newest_record_with("s", "name", "b", strict=True)
    assert await backend.newest_record_with("s", "name", "b") is None
    monkeypatch.undo()
    _hold_records(monkeypatch, [os.path.join(stream_dir, older)])
    with pytest.raises(OSError):
        await backend.newest_record_with("s", "name", "a", strict=True)


async def test_newest_record_index_stays_within_its_budget(
    fs_backend, monkeypatch
):
    monkeypatch.setattr(state, "_FIELD_INDEX_MAX_ENTRIES", 6)
    backend = fs_backend
    streams = ["s1", "s2", "s3"]
    for stream in streams:
        for i in range(4):
            await backend.append_record(stream, {"name": "n%d" % i})
        got = await backend.newest_record_with(stream, "name", "n0")
        assert got == {"name": "n0"}
    # the least recently used stream made room for the others
    held = backend._field_index
    assert sum(len(facts.values) for facts in held.values()) <= 6
    assert backend._field_index_entries == sum(
        len(facts.values) for facts in held.values()
    )
    assert (state._fs_safe("s3"), "name") in held
    assert (state._fs_safe("s1"), "name") not in held
    # dropped or kept, every stream still answers
    for stream in streams:
        got = await backend.newest_record_with(stream, "name", "n3")
        assert got == {"name": "n3"}
    # beside other streams, a stream with more records than its share of
    # the budget holds the facts about its newest records, so a lookup of
    # a recent name reads its match and nothing else
    for i in range(8):
        await backend.append_record("big", {"name": "b%d" % i})
    for _ in range(2):
        got = await backend.newest_record_with("big", "name", "b0")
        assert got == {"name": "b0"}
    big = backend._field_index[state._fs_safe("big"), "name"]
    assert sorted(big.values.values()) == ["b%d" % i for i in range(4, 8)]
    assert backend._field_index_entries == 6
    reads = _count_record_reads(monkeypatch, backend)
    got = await backend.newest_record_with("big", "name", "b7")
    assert got == {"name": "b7"}
    assert len(reads) == 1


async def test_newest_record_index_sheds_the_oldest_facts_first(
    fs_backend, monkeypatch
):
    # Two streams that together need more facts than the budget holds:
    # the one used less recently gives up the facts about its oldest
    # records, and its recent names still cost one read.  The stream in
    # use holds its nine newest records, its share of a budget of twelve.
    monkeypatch.setattr(state, "_FIELD_INDEX_MAX_ENTRIES", 12)
    backend = fs_backend
    for stream in ("a", "b"):
        for i in range(10):
            await backend.append_record(stream, {"name": "n%d" % i})
        await backend.newest_record_with(stream, "name", "n0")
    held = backend._field_index
    assert len(held[state._fs_safe("b"), "name"].values) == 9
    assert sorted(held[state._fs_safe("a"), "name"].values.values()) == [
        "n7",
        "n8",
        "n9",
    ]
    reads = _count_record_reads(monkeypatch, backend)

    async def lookup(stream, name):
        del reads[:]
        got = await backend.newest_record_with(stream, "name", name)
        assert got == {"name": name}
        return len(reads)

    assert await lookup("a", "n9") == 1
    assert await lookup("b", "n0") == 1
    # an old name of the shed stream reads the records with no fact
    assert await lookup("a", "n0") == 7
    assert backend._field_index_entries == 12


async def test_newest_record_index_leaves_room_beside_a_large_stream(
    fs_backend, monkeypatch
):
    # Beside another stream, a stream with more records than its share of
    # the budget holds the facts about its newest records.  A lookup of an
    # older name in it reads the rest again and leaves the other stream
    # its facts.
    monkeypatch.setattr(state, "_FIELD_INDEX_MAX_ENTRIES", 16)
    backend = fs_backend
    for i in range(20):
        await backend.append_record("large", {"name": "g%d" % i})
    for i in range(4):
        await backend.append_record("small", {"name": "s%d" % i})
    got = await backend.newest_record_with("small", "name", "s0")
    assert got == {"name": "s0"}
    reads = _count_record_reads(monkeypatch, backend)
    for expected in (20, 8):
        del reads[:]
        assert await backend.newest_record_with("large", "name", "x") is None
        assert len(reads) == expected
    held = backend._field_index
    large = held[state._fs_safe("large"), "name"]
    assert set(large.values.values()) == {"g%d" % i for i in range(8, 20)}
    assert len(held[state._fs_safe("small"), "name"].values) == 4
    assert backend._field_index_entries == 16
    del reads[:]
    got = await backend.newest_record_with("small", "name", "s0")
    assert got == {"name": "s0"}
    assert len(reads) == 1


async def test_newest_record_index_lets_one_stream_fill_the_budget(
    fs_backend, monkeypatch
):
    # No other stream holds facts, so the stream keeps one for each of its
    # records, past its share and up to the whole budget.  A lookup of a
    # name that it lacks then reads nothing.
    monkeypatch.setattr(state, "_FIELD_INDEX_MAX_ENTRIES", 16)
    backend = fs_backend
    for i in range(14):  # the share of this budget is 12
        await backend.append_record("only", {"name": "n%d" % i})
    reads = _count_record_reads(monkeypatch, backend)

    async def missing():
        del reads[:]
        assert await backend.newest_record_with("only", "name", "x") is None
        return len(reads)

    assert await missing() == 14
    assert await missing() == 0
    assert backend._field_index_entries == 14
    # past the budget it holds the facts about its newest records
    for i in range(14, 20):
        await backend.append_record("only", {"name": "n%d" % i})
    assert await missing() == 6
    assert backend._field_index_entries == 16
    assert await missing() == 4


@pytest.mark.parametrize("strict", [False, True])
async def test_newest_record_with_follows_a_republish_during_the_lookup(
    fs_backend_factory, monkeypatch, strict
):
    # Two backends on one directory: two nodes sharing a mount.  The peer
    # republishes twice between the lookup's listing and its read, which
    # removes the record that the lookup listed.  The lookup lists the
    # stream again and returns the version that replaced it.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    versions = iter(range(1, 10))

    def publish():
        theirs._append_sync(
            "s", {"name": "a", "v": next(versions)}, None, "name"
        )

    publish()
    real = ours._read_record
    raced = []

    def racing(stream_dir, name, **kwargs):
        if not raced:
            raced.append(name)
            publish()
            publish()
        return real(stream_dir, name, **kwargs)

    monkeypatch.setattr(ours, "_read_record", racing)
    got = await ours.newest_record_with("s", "name", "a", strict=strict)
    assert got == {"name": "a", "v": 3}
    # The name-keyed listing meets the same race.  A best-effort read
    # holds the bodies of the records it listed, the versions current
    # then.
    assert await ours.newest_records_by("s", "name") == [got]
    del raced[:]
    listed = await ours.newest_records_by("s", "name", strict=strict)
    assert listed == [{"name": "a", "v": 5 if strict else 3}]
    assert len(raced) == 1


@pytest.mark.parametrize("strict", [False, True])
async def test_newest_record_with_rescans_past_an_older_record_of_the_name(
    fs_backend_factory, monkeypatch, strict
):
    # The stream holds two records of the name, as it does after two nodes
    # publish it.  A third publish removes the newer of the two between
    # the lookup's listing and its read.  The older record was superseded
    # before the lookup began, so the lookup lists the stream again and
    # returns the new version.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    await theirs.append_record("s", {"name": "a", "v": 1})
    await theirs.append_record("s", {"name": "a", "v": 2})
    _v1, v2 = sorted(os.listdir(ours._stream_dir("s")))
    real = ours._read_record
    raced = []

    def racing(stream_dir, name, **kwargs):
        if not raced:
            raced.append(name)
            theirs._append_sync("s", {"name": "a", "v": 3}, None, None)
            os.unlink(os.path.join(stream_dir, v2))
        return real(stream_dir, name, **kwargs)

    monkeypatch.setattr(ours, "_read_record", racing)
    got = await ours.newest_record_with("s", "name", "a", strict=strict)
    assert got == {"name": "a", "v": 3}
    assert raced == [v2]


@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize("listed", [0, 1])
async def test_lookup_answers_from_a_listing_torn_by_two_republishes(
    fs_backend, monkeypatch, strict, listed
):
    # The name is published twice while the lookup reads the directory.
    # The listing lacks both new records.  It holds the record of the
    # name that the first publish removed, or no record of it.  The
    # backend remembers the newest record of the name, finds it in the
    # store, and answers with it.
    backend = fs_backend

    def put(version):
        backend._append_sync("s", {"name": "a", "v": version}, None, "name")

    for version in (1, 2):
        put(version)
        # the record cache then holds the version
        got = await backend.newest_record_with("s", "name", "a")
        assert got == {"name": "a", "v": version}
    listings = _tear_listing(
        monkeypatch, backend, "s", lambda: (put(3), put(4)), listed
    )
    got = await backend.newest_record_with("s", "name", "a", strict=strict)
    assert got == {"name": "a", "v": 4}
    assert len(listings[0]) == listed
    # a strict lookup reads the record that it listed from the store,
    # finds it gone, and lists the stream again
    assert len(listings) == (2 if strict and listed else 1)


@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize("listed", [0, 1])
async def test_listing_torn_by_two_republishes_holds_the_remembered_record(
    fs_backend, monkeypatch, strict, listed
):
    # The oldest name is published twice while the listing reads the
    # directory.  The walk meets the version that the first publish
    # removed, or no version of the name.  It takes the record that the
    # backend remembers as the name's newest, and the names come back
    # newest first.
    backend = fs_backend

    def put(name, version):
        backend._append_sync("s", {"name": name, "v": version}, None, "name")

    for version in (1, 2):
        put("a", version)
        # the record cache then holds the version
        got = await backend.newest_records_by("s", "name")
        assert got == [{"name": "a", "v": version}]
    put("b", 1)
    put("c", 1)
    listings = _tear_listing(
        monkeypatch, backend, "s", lambda: (put("a", 3), put("a", 4)), listed
    )
    got = await backend.newest_records_by("s", "name", strict=strict)
    assert got == [
        {"name": "a", "v": 4},
        {"name": "c", "v": 1},
        {"name": "b", "v": 1},
    ]
    assert len(listings[0]) == 2 + listed
    assert len(listings) == (2 if strict and listed else 1)


async def test_capped_listing_recalls_only_the_records_above_its_cut(
    fs_backend, monkeypatch
):
    # ``max_values`` stops the walk at the newest name that the torn
    # listing holds.  The name republished meanwhile is newer than the
    # cut, so the walk takes its remembered record.  The walk leaves the
    # remembered record below the cut alone.
    backend = fs_backend

    def put(name, version):
        backend._append_sync("s", {"name": name, "v": version}, None, "name")

    for name in ("a", "b", "c"):
        put(name, 1)
    put("a", 2)
    confirmed = _count_confirmed(monkeypatch, backend)

    def republish():
        put("a", 3)
        put("a", 4)
        # each publish looked for the record that its unlink rests on
        del confirmed[:]

    listings = _tear_listing(monkeypatch, backend, "s", republish, 0)
    got = await backend.newest_records_by("s", "name", max_values=1)
    assert got == [{"name": "a", "v": 4}]
    assert len(listings) == 1
    assert confirmed == [max(_record_files(backend, "s"))]


@pytest.mark.parametrize("strict", [False, True])
async def test_lookup_answers_nothing_from_a_stream_that_a_peer_wiped(
    fs_backend_factory, strict
):
    # The backend remembers the two newest records of each name and holds
    # their bodies in the record cache.  A peer wipes the stream.  The
    # lookup and the listing look for each remembered record in the
    # store, answer with none of them, and drop their facts.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    for version in (1, 2):
        for name in ("a", "b"):
            await ours.append_record(
                "s", {"name": name, "v": version}, prune_latest_by="name"
            )
            got = await ours.newest_record_with("s", "name", name)
            assert got == {"name": name, "v": version}
    assert ours._field_index_entries == 4
    await theirs.prune_records("s", keep=0)
    got = await ours.newest_record_with("s", "name", "a", strict=strict)
    assert got is None
    assert ours._field_index_entries == 2
    assert await ours.newest_records_by("s", "name", strict=strict) == []
    assert ours._field_index_entries == 0
    assert not ours._field_index


async def test_lookup_forgets_a_remembered_record_that_left_the_stream(
    fs_backend, monkeypatch
):
    # The newest record that the backend remembers for the name has left
    # the stream with no successor, as a quarantined record does.  The
    # lookup looks for it in the store, drops its fact, and lists the
    # stream again.  The index then counts the one fact that it holds.
    backend = fs_backend
    for version in (1, 2):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )
    v1, v2 = sorted(_record_files(backend, "s"))
    os.unlink(os.path.join(backend._stream_dir("s"), v2))
    confirmed = _count_confirmed(monkeypatch, backend)
    got = await backend.newest_record_with("s", "name", "a")
    assert got == {"name": "a", "v": 1}
    assert confirmed == [v2]
    facts = backend._field_index[state._fs_safe("s"), "name"]
    assert list(facts.values) == [v1]
    assert facts.newest == {"a": v1} and not facts.prior
    assert backend._field_index_entries == 1
    # the next lookup has nothing to look for
    assert await backend.newest_record_with("s", "name", "a") == got
    assert confirmed == [v2]


async def test_read_opens_an_unreadable_remembered_record_once(
    fs_backend, monkeypatch, caplog
):
    # The newest record that the backend remembers for the name is in the
    # listing and cannot be read.  A best-effort read opens it once and
    # logs it once: it finds the record in the store and reads it no
    # second time.
    backend = fs_backend
    for version in (1, 2):
        await backend.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )
    held = os.path.normpath(
        os.path.join(
            backend._stream_dir("s"), max(_record_files(backend, "s"))
        )
    )
    opened = []
    real_open = open

    def _denied(filename, *args, **kwargs):
        if os.path.normpath(str(filename)) == held:
            opened.append(filename)
            raise OSError(5, "input/output error", str(filename))
        return real_open(filename, *args, **kwargs)

    monkeypatch.setattr(state, "open", _denied, raising=False)
    got = await backend.newest_record_with("s", "name", "a")
    assert got == {"name": "a", "v": 1}
    assert len(opened) == 1
    assert await backend.newest_records_by("s", "name") == [got]
    assert len(opened) == 2
    assert caplog.text.count("cannot read record") == 2


@pytest.mark.parametrize("strict", [False, True])
async def test_lookup_recalls_a_record_that_its_own_sweep_forgets(
    fs_backend_factory, monkeypatch, strict
):
    # The reader remembers the peer's newest record of the name.  The
    # peer publishes the name twice while the reader lists the stream, so
    # the listing holds no record of it.  The scan reads a record of
    # another name, and the sweep that follows forgets the remembered
    # record.  The lookup still looks for that record in the store, finds
    # it gone, and lists the stream again.
    monkeypatch.setattr(state, "_FIELD_INDEX_STALE_SLACK", 0)
    reader = await fs_backend_factory()
    peer = await fs_backend_factory()

    def put(name, version):
        peer._append_sync("s", {"name": name, "v": version}, None, "name")

    for version in (1, 2):
        put("a", version)
        got = await reader.newest_record_with("s", "name", "a")
        assert got == {"name": "a", "v": version}
    put("b", 1)
    listings = _tear_listing(
        monkeypatch, reader, "s", lambda: (put("a", 3), put("a", 4)), 0
    )
    got = await reader.newest_record_with("s", "name", "a", strict=strict)
    assert got == {"name": "a", "v": 4}
    assert len(listings[0]) == 1 and len(listings) == 2


@pytest.mark.parametrize("strict", [False, True])
async def test_read_settles_on_a_directory_view_that_stays_behind(
    fs_backend_factory, monkeypatch, strict
):
    # Two backends on one directory: two nodes sharing a mount whose
    # client caches directory listings.  The peer publishes a name a
    # third time, which removes the name's first record, and the reader's
    # listings keep naming that record.  The second listing has the
    # entries of the first, so a third would show the same, and the read
    # answers with the records that it read.
    reader = await fs_backend_factory()
    peer = await fs_backend_factory()

    def put(name, version):
        peer._append_sync("s", {"name": name, "v": version}, None, "name")

    put("a", 1)
    put("b", 1)
    put("b", 2)
    cached = os.listdir(reader._stream_dir("s"))
    put("b", 3)
    assert len(_record_files(peer, "s")) == 3
    listings = _serve_listing(monkeypatch, reader, "s", cached)
    got = await reader.newest_record_with("s", "name", "a", strict=strict)
    assert got == {"name": "a", "v": 1}
    assert len(listings) == 2
    del listings[:]
    listed = await reader.newest_records_by("s", "name", strict=strict)
    assert listed == [{"name": "b", "v": 2}, {"name": "a", "v": 1}]
    assert len(listings) == 2
    # a current listing holds the record that the cached one lacks
    monkeypatch.undo()
    listed = await reader.newest_records_by("s", "name", strict=strict)
    assert listed == [{"name": "b", "v": 3}, {"name": "a", "v": 1}]


@pytest.mark.parametrize("strict", [False, True])
async def test_view_that_stays_behind_lacks_a_name_republished_twice(
    fs_backend_factory, monkeypatch, strict
):
    # The cached listing holds the first record of the name and lacks the
    # two that replaced it.  The lookup answers not found and the listing
    # leaves the name out, as for a name that is published twice during
    # one directory read.
    reader = await fs_backend_factory()
    peer = await fs_backend_factory()

    def put(name, version):
        peer._append_sync("s", {"name": name, "v": version}, None, "name")

    put("a", 1)
    put("b", 1)
    cached = os.listdir(reader._stream_dir("s"))
    put("b", 2)
    put("b", 3)
    listings = _serve_listing(monkeypatch, reader, "s", cached)
    got = await reader.newest_record_with("s", "name", "b", strict=strict)
    assert got is None
    listed = await reader.newest_records_by("s", "name", strict=strict)
    assert listed == [{"name": "a", "v": 1}]
    assert len(listings) == 4
    monkeypatch.undo()
    got = await reader.newest_record_with("s", "name", "b", strict=strict)
    assert got == {"name": "b", "v": 3}


@pytest.mark.parametrize("strict", [False, True])
async def test_view_that_stays_behind_stops_a_read_after_it_forgets_a_record(
    fs_backend_factory, monkeypatch, strict
):
    # The reader remembers the record of the name that the cached listing
    # holds, and the name is republished twice.  The first pass finds the
    # remembered record gone and drops its fact, which calls for a second
    # pass.  That pass meets the record only as a listed one.  The third
    # listing has the same entries, and the read answers there.
    reader = await fs_backend_factory()
    peer = await fs_backend_factory()

    def put(name, version):
        peer._append_sync("s", {"name": name, "v": version}, None, "name")

    put("a", 1)
    put("b", 1)
    got = await reader.newest_record_with("s", "name", "b", strict=True)
    assert got == {"name": "b", "v": 1}
    cached = os.listdir(reader._stream_dir("s"))
    put("b", 2)
    put("b", 3)
    listings = _serve_listing(monkeypatch, reader, "s", cached)
    got = await reader.newest_record_with("s", "name", "b", strict=strict)
    assert got is None
    assert len(listings) == 3
    monkeypatch.undo()
    got = await reader.newest_record_with("s", "name", "b", strict=strict)
    assert got == {"name": "b", "v": 3}


@pytest.mark.parametrize("strict", [False, True])
async def test_view_that_stays_behind_and_gains_a_record_is_read_again(
    fs_backend_factory, monkeypatch, strict
):
    # The second listing still names the record that has left the store,
    # and it holds a record that the first one lacked.  Its entries
    # differ from the first listing's, so the read scans it and answers
    # with the record that it gained.
    reader = await fs_backend_factory()
    peer = await fs_backend_factory()

    def put(name, version):
        peer._append_sync("s", {"name": name, "v": version}, None, "name")

    put("a", 1)
    put("b", 1)
    cached = os.listdir(reader._stream_dir("s"))
    put("b", 2)
    put("b", 3)
    current = max(_record_files(peer, "s"))
    listings = _serve_listing(monkeypatch, reader, "s", cached)
    real = reader._read_record

    def gaining(stream_dir, name, **kwargs):
        # every listing after the first read holds the current version
        if current not in cached:
            cached.append(current)
        return real(stream_dir, name, **kwargs)

    monkeypatch.setattr(reader, "_read_record", gaining)
    got = await reader.newest_record_with("s", "name", "b", strict=strict)
    assert got == {"name": "b", "v": 3}
    assert len(listings) == 2


async def test_view_that_stays_behind_keeps_a_strict_read_strict(
    fs_backend, monkeypatch
):
    # The cached listing names a record that has left the store and,
    # below it, a record that cannot be read.  The unreadable record
    # could hold the name, so a strict read raises for it, and a
    # best-effort one skips it.
    backend = fs_backend
    for name in ("a", "b", "c"):
        await backend.append_record("s", {"name": name})
    stream_dir = backend._stream_dir("s")
    entries = sorted(os.listdir(stream_dir))
    held = os.path.normpath(os.path.join(stream_dir, entries[1]))
    os.unlink(os.path.join(stream_dir, entries[2]))
    real_open = open

    def unreadable(path, *args, **kwargs):
        if os.path.normpath(str(path)) == held:
            raise OSError(5, "input/output error", str(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(state, "open", unreadable, raising=False)
    listings = _serve_listing(monkeypatch, backend, "s", entries)
    with pytest.raises(OSError):
        await backend.newest_record_with("s", "name", "a", strict=True)
    with pytest.raises(OSError):
        await backend.newest_records_by("s", "name", strict=True)
    assert len(listings) == 2
    got = await backend.newest_record_with("s", "name", "a")
    assert got == {"name": "a"}
    assert len(listings) == 4


async def test_strict_read_fails_closed_on_stale_handles_that_stay(
    fs_backend, monkeypatch
):
    # The read and the lstat of a record both fail on a stale handle, in
    # every pass, and every listing has the same entries.  A stale handle
    # does not show that the record has left the store, so a strict read
    # uses every pass and raises.
    import errno

    backend = fs_backend
    await backend.append_record("s", {"name": "a"})
    await backend.append_record("s", {"name": "b"})
    stream_dir = backend._stream_dir("s")
    entries = os.listdir(stream_dir)
    held = os.path.normpath(os.path.join(stream_dir, max(entries)))
    real_open = open
    real_lstat = os.lstat

    def stale_open(path, *args, **kwargs):
        if os.path.normpath(str(path)) == held:
            raise OSError(errno.ESTALE, "stale file handle", str(path))
        return real_open(path, *args, **kwargs)

    def stale_lstat(path, *args, **kwargs):
        if os.path.normpath(str(path)) == held:
            raise OSError(errno.ESTALE, "stale file handle", str(path))
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(state, "open", stale_open, raising=False)
    monkeypatch.setattr(state.os, "lstat", stale_lstat)
    listings = _serve_listing(monkeypatch, backend, "s", entries)
    with pytest.raises(state._DocumentUnreadable):
        await backend.newest_record_with("s", "name", "a", strict=True)
    assert len(listings) == state._SUPERSEDED_RESCANS + 1
    del listings[:]
    with pytest.raises(state._DocumentUnreadable):
        await backend.newest_records_by("s", "name", strict=True)
    assert len(listings) == state._SUPERSEDED_RESCANS + 1


async def test_newest_record_with_gives_up_on_a_stream_that_keeps_moving(
    fs_backend_factory, monkeypatch
):
    # A peer republishes the name during every scan, so each scan meets
    # a record that left the stream and each listing differs from the
    # one before it.  A strict lookup cannot tell "never published" from
    # "republished again", so it raises, and a best-effort one answers
    # with no match.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    theirs._append_sync("s", {"name": "a", "v": 0}, None, "name")
    listings = _keep_republishing(monkeypatch, ours, theirs, "s", "a")
    assert await ours.newest_record_with("s", "name", "a") is None
    assert len(listings) == state._SUPERSEDED_RESCANS + 1
    with pytest.raises(state._DocumentUnreadable):
        await ours.newest_record_with("s", "name", "a", strict=True)
    with pytest.raises(state._DocumentUnreadable):
        await ours.newest_records_by("s", "name", strict=True)
    assert await ours.newest_records_by("s", "name") == []


async def test_newest_record_with_best_effort_keeps_its_last_match(
    fs_backend_factory, monkeypatch
):
    # A peer republishes another name during every scan, so each scan
    # meets a record that left the stream ahead of a match.  A strict
    # lookup raises, and a best-effort one answers with the match.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    await theirs.append_record("s", {"name": "a"})
    theirs._append_sync("s", {"name": "b", "v": 0}, None, "name")
    listings = _keep_republishing(monkeypatch, ours, theirs, "s", "b")
    got = await ours.newest_record_with("s", "name", "a")
    assert got == {"name": "a"}
    assert len(listings) == state._SUPERSEDED_RESCANS + 1
    with pytest.raises(state._DocumentUnreadable):
        await ours.newest_record_with("s", "name", "a", strict=True)


async def test_newest_record_with_best_effort_answers_from_every_pass(
    fs_backend_factory, monkeypatch
):
    # A peer republishes another name during every pass, so each pass
    # meets a record that left the stream, and the version that the
    # first pass read leaves before the second.  A best-effort read
    # answers with it, the newest version that any pass read.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    await theirs.append_record("s", {"name": "a", "v": 1})
    first = os.path.join(ours._stream_dir("s"), _record_files(ours, "s")[0])
    theirs._append_sync("s", {"name": "b", "v": 0}, None, "name")
    listings = _keep_republishing(monkeypatch, ours, theirs, "s", "b")
    racing = ours._read_record

    def leaving(stream_dir, name, **kwargs):
        data = racing(stream_dir, name, **kwargs)
        if data is not None and data["name"] == "a":
            os.unlink(os.path.join(stream_dir, name))
        return data

    monkeypatch.setattr(ours, "_read_record", leaving)
    got = await ours.newest_record_with("s", "name", "a")
    assert got == {"name": "a", "v": 1}
    assert len(listings) == state._SUPERSEDED_RESCANS + 1
    assert not os.path.exists(first)
    await theirs.append_record("s", {"name": "a", "v": 2})
    listed = await ours.newest_records_by("s", "name")
    assert listed == [{"name": "a", "v": 2}]
    with pytest.raises(state._DocumentUnreadable):
        await ours.newest_record_with("s", "name", "a", strict=True)


async def test_newest_record_with_counts_an_unexaminable_record_as_present(
    fs_backend, monkeypatch
):
    # A record that fails its read and its lstat with an I/O error has not
    # left the stream.  The lookup skips it and reads the stream once.
    import errno

    backend = fs_backend
    await backend.append_record("s", {"name": "a"})
    await backend.append_record("s", {"name": "b"})
    stream_dir = backend._stream_dir("s")
    newer = sorted(os.listdir(stream_dir))[-1]
    held = os.path.normpath(os.path.join(stream_dir, newer))
    _hold_records(monkeypatch, [held])
    real_lstat = os.lstat

    def failing_lstat(path, *args, **kwargs):
        if os.path.normpath(str(path)) == held:
            raise OSError(errno.EIO, "transient I/O error", str(path))
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(state.os, "lstat", failing_lstat)
    superseded = state.FilesystemStateBackend._record_superseded
    assert superseded(stream_dir, newer) is False
    assert superseded(stream_dir, "gone.json") is True
    reads = _count_record_reads(monkeypatch, backend)
    got = await backend.newest_record_with("s", "name", "a")
    assert got == {"name": "a"}
    assert len(reads) == 2


async def test_newest_record_with_counts_a_stale_handle_as_a_record_gone(
    fs_backend, monkeypatch
):
    # A shared mount reports a record that a peer unlinked as a stale
    # handle.  The lookup lists the stream again, as it does for a record
    # that is missing.  The second listing still names the record, so the
    # lookup answers with its match.
    import errno

    backend = fs_backend
    await backend.append_record("s", {"name": "a"})
    await backend.append_record("s", {"name": "b"})
    stream_dir = backend._stream_dir("s")
    entries = os.listdir(stream_dir)
    newer = sorted(entries)[-1]
    held = os.path.normpath(os.path.join(stream_dir, newer))
    _hold_records(monkeypatch, [held])
    real_lstat = os.lstat

    def stale_lstat(path, *args, **kwargs):
        if os.path.normpath(str(path)) == held:
            raise OSError(errno.ESTALE, "stale file handle", str(path))
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(state.os, "lstat", stale_lstat)
    assert backend._record_superseded(stream_dir, newer) is True
    reads = _count_record_reads(monkeypatch, backend)
    listings = _serve_listing(monkeypatch, backend, "s", entries)
    got = await backend.newest_record_with("s", "name", "a")
    assert got == {"name": "a"}
    assert len(listings) == 2
    assert reads.count(newer) == 1


@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize("held_reads", [1, 4, 5])
async def test_record_read_retries_windows_sharing_violations(
    fs_backend, monkeypatch, caplog, strict, held_reads
):
    # On Windows an open that overlaps the rename that lands a record is a
    # sharing violation.  The read retries, as a document read does, and
    # a record that stays unreadable is reported with the same-user hint.
    backend = fs_backend
    await backend.append_record("s", {"name": "a"})
    stream_dir = backend._stream_dir("s")
    path = os.path.join(stream_dir, os.listdir(stream_dir)[0])
    real_open = open
    attempts = 0

    def held_open(filename, *args, **kwargs):
        nonlocal attempts
        if filename == path:
            attempts += 1
            if attempts <= held_reads:
                raise PermissionError(13, "sharing violation", filename)
        return real_open(filename, *args, **kwargs)

    monkeypatch.setattr(state, "IS_WINDOWS", True)
    monkeypatch.setattr(state, "open", held_open, raising=False)
    monkeypatch.setattr(state.time, "sleep", lambda _: None)
    if held_reads == 5 and strict:
        with pytest.raises(PermissionError):
            await backend.newest_record_with("s", "name", "a", strict=True)
    else:
        got = await backend.newest_record_with(
            "s", "name", "a", strict=strict
        )
        assert got == (None if held_reads == 5 else {"name": "a"})
    assert attempts == min(held_reads + 1, 5)
    assert ("run as the same user" in caplog.text) == (held_reads == 5)


class _SteppedClock:
    """``time`` for the ``state`` module: a monotonic clock that only a
    sleep or the test moves."""

    def __init__(self):
        self.now = 1000.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds

    def __getattr__(self, name):
        return getattr(time, name)


async def test_record_reads_wait_once_for_records_that_stay_denied(
    fs_backend, monkeypatch
):
    # On Windows a record that the account cannot open fails like a
    # sharing violation.  The first such record uses up its retries.  For
    # the next second each record gets a single attempt, so a scan over
    # many of them waits once.  After that second a read retries again.
    backend = fs_backend
    for i in range(3):
        await backend.append_record("s", {"name": "n%d" % i})
    stream_dir = os.path.normpath(backend._stream_dir("s"))
    real_open = open
    attempts = []

    def denied(filename, *args, **kwargs):
        if os.path.dirname(os.path.normpath(str(filename))) == stream_dir:
            attempts.append(filename)
            raise PermissionError(13, "access denied", filename)
        return real_open(filename, *args, **kwargs)

    clock = _SteppedClock()
    monkeypatch.setattr(state, "IS_WINDOWS", True)
    monkeypatch.setattr(state, "open", denied, raising=False)
    monkeypatch.setattr(state, "time", clock)
    assert await backend.newest_records_by("s", "name") == []
    assert len(attempts) == 5 + 1 + 1
    assert clock.sleeps == pytest.approx([0.02, 0.04, 0.06, 0.08])
    # a lookup inside that second waits for nothing, strict or best-effort
    assert await backend.newest_record_with("s", "name", "n0") is None
    with pytest.raises(PermissionError):
        await backend.newest_record_with("s", "name", "n0", strict=True)
    assert len(attempts) == 7 + 3 + 1
    assert len(clock.sleeps) == 4
    clock.now += state._RECORD_DENIED_HOLD
    assert await backend.newest_records_by("s", "name") == []
    assert len(attempts) == 11 + 5 + 1 + 1
    assert len(clock.sleeps) == 8


@pytest.mark.parametrize("strict", [False, True])
async def test_lookup_follows_a_record_held_mid_unlink_on_windows(
    fs_backend_factory, monkeypatch, strict
):
    # On Windows an open that overlaps the unlink of a record is a sharing
    # violation while the record is still listed.  The retry finds it
    # gone, so the lookup lists the stream again and returns the version
    # that replaced it.
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    await theirs.append_record("s", {"name": "a", "v": 1})
    stream_dir = ours._stream_dir("s")
    path = os.path.join(stream_dir, os.listdir(stream_dir)[0])
    real_open = open
    opens = []

    def held_open(filename, *args, **kwargs):
        if filename == path:
            opens.append(filename)
            if len(opens) == 1:
                theirs._append_sync("s", {"name": "a", "v": 2}, None, None)
                raise PermissionError(13, "sharing violation", filename)
            if len(opens) == 2:
                os.unlink(path)
        return real_open(filename, *args, **kwargs)

    monkeypatch.setattr(state, "IS_WINDOWS", True)
    monkeypatch.setattr(state, "open", held_open, raising=False)
    monkeypatch.setattr(state.time, "sleep", lambda _: None)
    got = await ours.newest_record_with("s", "name", "a", strict=strict)
    assert got == {"name": "a", "v": 2}
    assert len(opens) == 2


async def test_strict_lookup_follows_a_stale_handle_to_the_republish(
    fs_backend_factory, monkeypatch
):
    # Two nodes share a mount.  The peer republishes the name and unlinks
    # the record that a strict lookup has listed, and the mount reports
    # the unlink as a stale handle at the read.  The lookup lists the
    # stream again and returns the new version.
    import errno

    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    await theirs.append_record("s", {"name": "a", "v": 1})
    stream_dir = ours._stream_dir("s")

    def listed():
        return {
            os.path.normpath(os.path.join(stream_dir, n))
            for n in os.listdir(stream_dir)
        }

    stale = listed()
    real_open = open
    raced = []

    def stale_open(path, *args, **kwargs):
        if os.path.normpath(str(path)) in stale:
            if not raced:
                raced.append(path)
                theirs._append_sync("s", {"name": "a", "v": 2}, None, None)
                os.unlink(path)
            raise OSError(errno.ESTALE, "stale file handle", str(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(state, "open", stale_open, raising=False)
    got = await ours.newest_record_with("s", "name", "a", strict=True)
    assert got == {"name": "a", "v": 2}
    assert await ours.newest_records_by("s", "name", strict=True) == [got]
    # A stale handle on a record that is still in the stream is not an
    # unlink, so a strict read fails closed on it.
    stale.update(listed())
    with pytest.raises(OSError) as raised:
        await ours.newest_record_with("s", "name", "a", strict=True)
    assert raised.value.errno == errno.ESTALE
    with pytest.raises(OSError):
        await ours.newest_records_by("s", "name", strict=True)
    assert await ours.newest_record_with("s", "name", "a") is None


async def test_field_index_sweep_keeps_a_record_appended_during_the_scan(
    fs_backend_factory, monkeypatch
):
    # A lookup sweeps the facts about records that have left against the
    # listing from its start.  A record that this backend appends during
    # the scan is missing from that listing.  Its fact stays, so the
    # second publish of the name after it removes the record.
    monkeypatch.setattr(state, "_FIELD_INDEX_STALE_SLACK", 0)
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    stream_dir = ours._stream_dir("s")

    def records():
        return sorted(n for n in os.listdir(stream_dir) if n.endswith(".json"))

    async def publish(data):
        await ours.append_record("s", data, prune_latest_by="name")

    await publish({"name": "x", "v": 1})
    await publish({"name": "a"})
    x1, a1 = records()
    # a peer publishes a name that this backend holds no fact about, and
    # removes a record that it does hold one about
    await theirs.append_record("s", {"name": "c"})
    os.unlink(os.path.join(stream_dir, a1))
    real = ours._read_record
    raced = []

    def racing(stream_dir, name, **kwargs):
        if not raced:
            raced.append(name)
            ours._append_sync("s", {"name": "x", "v": 2}, None, "name")
        return real(stream_dir, name, **kwargs)

    monkeypatch.setattr(ours, "_read_record", racing)
    assert await ours.newest_record_with("s", "name", "c") == {"name": "c"}
    assert len(raced) == 1
    facts = ours._field_index[state._fs_safe("s"), "name"]
    assert a1 not in facts.values
    x2 = facts.newest["x"]
    assert x2 != x1 and x2 in records()
    assert facts.prior["x"] == x1
    await publish({"name": "x", "v": 3})
    assert x1 not in records() and x2 in records()
    await publish({"name": "x", "v": 4})
    assert x2 not in records()
    got = await ours.newest_record_with("s", "name", "x")
    assert got == {"name": "x", "v": 4}


async def test_field_index_sweep_skips_facts_that_started_over(
    fs_backend_factory, monkeypatch
):
    # Publishes to other streams evict a stream's facts during a lookup
    # of it, and publishes to the stream then start its facts over.  The
    # lookup's mark describes the facts that were evicted, so its sweep
    # stands down and the new facts stay.
    monkeypatch.setattr(state, "_FIELD_INDEX_MAX_ENTRIES", 4)
    ours = await fs_backend_factory()
    theirs = await fs_backend_factory()
    key = (state._fs_safe("s"), "name")
    for version in range(5):
        await ours.append_record(
            "s", {"name": "a", "v": version}, prune_latest_by="name"
        )
    before = ours._field_index[key]
    # a peer publishes a name that this backend holds no fact about
    await theirs.append_record("s", {"name": "c"})
    real = ours._read_record
    raced = []

    def racing(stream_dir, name, **kwargs):
        if not raced:
            raced.append(name)
            for i in range(3):
                ours._append_sync("t", {"name": "t%d" % i}, None, "name")
            ours._append_sync("u", {"name": "u0"}, None, "name")
            assert key not in ours._field_index
            for fresh in ("x", "y", "z"):
                ours._append_sync("s", {"name": fresh}, None, "name")
        return real(stream_dir, name, **kwargs)

    monkeypatch.setattr(ours, "_read_record", racing)
    assert await ours.newest_record_with("s", "name", "c") == {"name": "c"}
    assert len(raced) == 1
    facts = ours._field_index[key]
    assert facts is not before
    assert sorted(facts.values.values()) == ["x", "y", "z"]
    assert ours._field_index_entries == sum(
        len(held.values) for held in ours._field_index.values()
    )


@pytest.mark.parametrize("strict", [False, True])
async def test_newest_records_by_keeps_one_record_per_value(
    fs_backend, strict
):
    backend = fs_backend
    assert await backend.newest_records_by("s", "name") == []
    for name, version in (("a", 1), ("b", 2), ("a", 3), (7, 4), ("c", 5)):
        await backend.append_record("s", {"name": name, "v": version})
    got = await backend.newest_records_by("s", "name", strict=strict)
    # newest first, and a value that is not a string names no record
    assert got == [
        {"name": "c", "v": 5},
        {"name": "a", "v": 3},
        {"name": "b", "v": 2},
    ]
    capped = await backend.newest_records_by(
        "s", "name", strict=strict, max_values=2
    )
    assert capped == got[:2]


async def test_newest_records_by_strict_fails_closed_on_an_unread_record(
    fs_backend, monkeypatch
):
    backend = fs_backend
    await backend.append_record("s", {"name": "a"})
    await backend.append_record("s", {"name": "b"})
    stream_dir = backend._stream_dir("s")
    newer = sorted(os.listdir(stream_dir))[-1]
    _hold_records(monkeypatch, [os.path.join(stream_dir, newer)])
    with pytest.raises(OSError):
        await backend.newest_records_by("s", "name", strict=True)
    assert await backend.newest_records_by("s", "name") == [{"name": "a"}]


async def test_newest_records_by_base_default_scans_list_records():
    class _Scanning(_MinimalBackend):
        async def list_records(
            self, stream, *, limit=None, newest_first=False, strict=False
        ):
            self.asked = (stream, newest_first, strict)
            return [
                {"name": "a", "v": 3},
                {"name": "b", "v": 2},
                {"name": "a", "v": 1},
                {"v": 0},
            ]

    backend = _Scanning()
    got = await backend.newest_records_by("s", "name", strict=True)
    assert got == [{"name": "a", "v": 3}, {"name": "b", "v": 2}]
    assert backend.asked == ("s", True, True)
    capped = await backend.newest_records_by("s", "name", max_values=1)
    assert capped == [{"name": "a", "v": 3}]


async def test_newest_record_index_drops_records_that_left_the_stream(
    fs_backend,
):
    backend = fs_backend
    for i in range(100):
        await backend.append_record("s", {"name": "n%d" % i})
    await backend.newest_record_with("s", "name", "n0")
    key = (state._fs_safe("s"), "name")
    assert len(backend._field_index[key].values) == 100
    await backend.prune_records("s", keep=10)
    await backend.append_record("s", {"name": "fresh"})
    assert await backend.newest_record_with("s", "name", "n0") is None
    got = await backend.newest_record_with("s", "name", "fresh")
    assert got == {"name": "fresh"}
    # the facts about the pruned records went with them
    assert len(backend._field_index[key].values) == 11
    assert backend._field_index_entries == 11


async def test_newest_record_index_forgets_a_wiped_stream(
    fs_backend, monkeypatch
):
    # A wiped or collected stream leaves no facts behind: they describe
    # records that are gone and would use up the budget of live streams.
    backend = fs_backend
    old = state._now() - 7200.0
    monkeypatch.setattr(state, "_now", lambda: old)
    for i in range(5):
        await backend.append_record("runs/collected", {"name": "n%d" % i})
    monkeypatch.undo()
    for stream in ("runs/wiped", "runs/live"):
        for i in range(5):
            await backend.append_record(stream, {"name": "n%d" % i})
    for stream in ("runs/collected", "runs/wiped", "runs/live"):
        await backend.newest_record_with(stream, "name", "n0")
    assert backend._field_index_entries == 15
    await backend.prune_records("runs/wiped", keep=0)
    assert backend._field_index_entries == 10
    result = await backend.collect_garbage(keep={"runs/": set()}, grace=3600.0)
    assert result["removed"] == [state._fs_safe("runs/collected")]
    live = (state._fs_safe("runs/live"), "name")
    assert list(backend._field_index) == [live]
    assert backend._field_index_entries == 5
    got = await backend.newest_record_with("runs/live", "name", "n4")
    assert got == {"name": "n4"}


async def test_newest_record_with_base_default_scans_list_records():
    class _Scanning(_MinimalBackend):
        async def list_records(
            self,
            stream,
            *,
            limit=None,
            newest_first=False,
            strict=False,
            predicate=None,
            max_matches=None,
        ):
            self.asked = (stream, newest_first, strict, max_matches)
            rows = [{"name": "a", "v": 2}, {"name": "b", "v": 1}]
            return [row for row in rows if predicate(row)][:max_matches]

    backend = _Scanning()
    got = await backend.newest_record_with("s", "name", "b", strict=True)
    assert got == {"name": "b", "v": 1}
    assert backend.asked == ("s", True, True, 1)
    assert await backend.newest_record_with("s", "name", "zz") is None


async def test_list_documents_keyed_base_default_reads_matching_keys():
    class _Keyed(_MinimalBackend):
        keys = ["recovery-a", "run-1", "recovery-b"]

        def __init__(self):
            super().__init__()
            self.read = []
            self.listed = []

        async def list_document_keys(self, namespace):
            return self.keys

        async def read_document(self, namespace, key, *, strict=False):
            self.read.append((key, strict))
            return None if key == "recovery-b" else {"key": key}

        async def list_documents(self, namespace, *, strict=False):
            self.listed.append(strict)
            return [{"key": "every"}]

    backend = _Keyed()
    got = await backend.list_documents_keyed(
        "ns", "recovery-", strict=True, unreadable_ttl=1.0
    )
    assert got == [{"key": "recovery-a"}]
    assert backend.read == [("recovery-a", True), ("recovery-b", True)]
    # without a keys-only listing the answer is every document, a superset
    backend.keys = None
    got = await backend.list_documents_keyed("ns", "recovery-", strict=True)
    assert got == [{"key": "every"}]
    assert backend.listed == [True]


# --- append-side prune failure is swallowed -------------------------------


async def test_append_swallows_prune_failure(fs_backend, caplog):
    backend = fs_backend

    def _boom(stream, keep):
        raise OSError("prune blew up")

    backend._prune_sync = _boom  # type: ignore[method-assign]
    # the first append of a stream is prune-due, so the folded prune runs and
    # raises: the append has already landed, so the failure is logged and the
    # record id is still returned.
    rid = await backend.append_record("s", {"n": 1}, prune_keep=1)
    assert rid  # append succeeded despite the prune error
    assert (await backend.list_records("s")) == [{"n": 1}]
    assert any(
        "could not prune stream" in r.getMessage() for r in caplog.records
    )


# --- quarantine helper ----------------------------------------------------


async def test_quarantine_moves_corrupt_record_out_of_stream(fs_backend):
    backend = fs_backend
    await backend.append_record("s", {"good": True})
    stream_dir = backend._stream_dir("s")
    with open(os.path.join(stream_dir, "00000-bad.json"), "w") as fobj:
        fobj.write("{not json")
    # the corrupt record is skipped on read AND relocated to quarantine.
    assert await backend.list_records("s") == [{"good": True}]
    assert "00000-bad.json" not in os.listdir(stream_dir)
    quarantine = os.path.join(backend.base, "quarantine")
    assert any(n.startswith("00000-bad.json") for n in os.listdir(quarantine))


async def test_quarantine_of_absent_path_is_swallowed(fs_backend):
    backend = fs_backend
    ghost = os.path.join(backend._stream_dir("s"), "does-not-exist.json")
    # relocating a record that already raced away must never raise into a read.
    backend._quarantine(ghost, "does-not-exist.json", "gone")


# --- meta stamp: unreadable stamp is skipped ------------------------------


async def test_stamp_meta_skips_unreadable_stamp(fs_backend):
    backend = fs_backend  # its start() wrote the real meta stamp
    meta_dir = backend._stream_dir("meta")
    # a garbage stamp that sorts newest: _stamp_meta_sync reads it first, fails
    # to parse it, and keeps looking (never raises) -- the real stamp behind it
    # still satisfies the version check.
    with open(os.path.join(meta_dir, "99999-bad.json"), "w") as fobj:
        fobj.write("{not json")
    backend._stamp_meta_sync()  # must not raise


# --- mutable documents ----------------------------------------------------


async def test_mutate_document_rejects_non_dict_body(fs_backend):
    backend = fs_backend
    # a transform returning something that is neither a dict body nor a
    # DOC_KEEP/DOC_DELETE sentinel is a programming error, refused loudly.
    with pytest.raises(TypeError, match="must return a dict body"):
        await backend.mutate_document("ns", "k", lambda c: (12345, None))


async def test_read_doc_strict_raises_on_unknown_schema(fs_backend):
    backend = fs_backend
    _lock, doc_path = backend._doc_paths("ns", "k")
    os.makedirs(os.path.dirname(doc_path), exist_ok=True)
    # a well-formed JSON object with a foreign schemaVersion: best-effort read
    # returns None, but the strict locked RMW fails closed.
    with open(doc_path, "wb") as fobj:
        fobj.write(b'{"schemaVersion": "v99", "data": {"x": 1}}')
    assert backend._read_doc_file(doc_path) is None  # non-strict
    with pytest.raises(state._DocumentUnreadable):
        backend._read_doc_file(doc_path, strict=True)


async def test_list_document_keys_returns_sorted_keys(fs_backend):
    backend = fs_backend
    for key in ("charlie", "alpha", "bravo"):
        await backend.mutate_document(
            "ns", key, lambda c, k=key: ({"key": k}, None)
        )
    assert await backend.list_document_keys("ns") == [
        "alpha",
        "bravo",
        "charlie",
    ]
    # a namespace with no document ever written is exhaustively empty.
    assert await backend.list_document_keys("empty-ns") == []


async def test_list_document_keys_unreadable_namespace_dir(fs_backend):
    backend = fs_backend
    ns_dir = backend._doc_dir("ns")
    os.makedirs(os.path.dirname(ns_dir), exist_ok=True)
    # the namespace path is a file, not a directory: listdir raises a non-
    # FileNotFound OSError, which reads as "unreadable right now" (None).
    with open(ns_dir, "wb") as fobj:
        fobj.write(b"not a directory")
    assert await backend.list_document_keys("ns") is None


async def test_list_document_keys_truncated_key_reports_unable(fs_backend):
    backend = fs_backend
    # a key long enough to truncate has no name sidecar to decode it back, so
    # the WHOLE listing reports unable (None) rather than hiding this key.
    await backend.mutate_document(_LONG, "k", lambda c: ({"v": 1}, None))
    assert await backend.mutate_document(
        "docns", _LONG, lambda c: ({"v": 1}, None)
    )
    assert await backend.list_document_keys("docns") is None


async def test_list_document_keys_foreign_filename_reports_unable(fs_backend):
    backend = fs_backend
    ns_dir = backend._doc_dir("ns")
    os.makedirs(ns_dir, exist_ok=True)
    # a .doc filename our encoder could never emit (an invalid percent-escape
    # decoding to a non-utf8 byte): the listing falls back to None rather than
    # returning a key that cannot address the document.
    with open(os.path.join(ns_dir, "%FF.doc"), "wb") as fobj:
        fobj.write(b"{}")
    assert await backend.list_document_keys("ns") is None


async def test_list_document_keys_round_trip_guard(fs_backend):
    backend = fs_backend
    await backend.mutate_document("ns", "real", lambda c: ({"v": 1}, None))
    ns_dir = backend._doc_dir("ns")
    # tokens that DECODE cleanly but that the encoder can never have
    # produced: uppercase letters (which _fs_safe escapes) and a
    # lowercase-hex alias of an escape.  A bare unquote once returned "KEY"
    # and "/" for these, keys that address a different (or no) document;
    # the _decode_fs_token round-trip check reports the listing unable
    # instead, the same contract as the truncated-token branch.
    for foreign in ("KEY.doc", "%2f.doc"):
        with open(os.path.join(ns_dir, foreign), "wb") as fobj:
            fobj.write(b"{}")
        assert await backend.list_document_keys("ns") is None
        os.unlink(os.path.join(ns_dir, foreign))
    assert await backend.list_document_keys("ns") == ["real"]


async def test_list_document_keys_surrogate_key_round_trips(fs_backend):
    backend = fs_backend
    # a key carrying a lone surrogate (names come from os.fsdecode'd
    # sources elsewhere in the store) encodes via surrogatepass; the
    # listing must hand back the SAME key, not report unable (the old
    # strict-utf-8 unquote could not decode it) and never a U+FFFD-mangled
    # spelling that addresses a nonexistent document.
    key = "job-\udcff"
    assert await backend.mutate_document(
        "ns", key, lambda c: ({"v": 1}, None)
    )
    assert await backend.list_document_keys("ns") == [key]


async def test_list_documents_keyed_reads_the_keys_under_a_prefix(
    fs_backend, monkeypatch
):
    backend = fs_backend
    # "con" is a reserved device name, stored under an escaped first
    # character
    for key in ("recovery-a", "recovery-b", "run-1", "con"):
        await backend.mutate_document(
            "ns", key, lambda c, k=key: ({"key": k}, None)
        )
    read = []
    real = backend._read_doc_file

    def counting(doc_path, **kwargs):
        read.append(os.path.basename(doc_path))
        return real(doc_path, **kwargs)

    monkeypatch.setattr(backend, "_read_doc_file", counting)

    async def keyed(prefix):
        del read[:]
        docs = await backend.list_documents_keyed("ns", prefix)
        return sorted(doc["key"] for doc in docs)

    assert await keyed("recovery-") == ["recovery-a", "recovery-b"]
    assert len(read) == 2  # the other documents are not read
    assert await keyed("co") == ["con"]
    assert await keyed("") == ["con", "recovery-a", "recovery-b", "run-1"]
    assert await keyed("zz") == []
    assert read == []
    assert await backend.list_documents_keyed("absent-ns", "x") == []
    # a file whose key cannot be recovered is read under any prefix
    await backend.mutate_document("ns", _LONG, lambda c: ({"key": "x"}, None))
    with open(os.path.join(backend._doc_dir("ns"), "KEY.doc"), "wb") as fobj:
        fobj.write(b"{}")
    assert await keyed("recovery-") == ["recovery-a", "recovery-b", "x"]
    assert len(read) == 4

    # a file name is decoded once: the next listings know its answer
    def decoding(token):
        raise AssertionError("decoded " + token)

    monkeypatch.setattr(state, "_decode_fs_token", decoding)
    assert await keyed("recovery-") == ["recovery-a", "recovery-b", "x"]
    assert await keyed("co") == ["con", "x"]


# Every character of these is one that a token has, so only the rules of
# the encoder tell them from a whole token.
_UNWRITTEN_TOKENS = [
    "recovery%2Dx",  # an escape of a safe character
    "%61",
    "%2f",  # lowercase hex
    "FACE",  # uppercase outside an escape
    "con",  # a reserved device name, not escaped
    "",
    "%4",  # half an escape
    "%E9",  # no UTF-8 sequence
    "a" * (state._FS_SAFE_MAX + 1),  # longer than a whole token
]


@pytest.mark.parametrize("token", _UNWRITTEN_TOKENS)
def test_fs_token_whole_refuses_a_token_the_encoder_never_writes(token):
    assert state._decode_fs_token(token) is None
    assert not state._fs_token_whole(token)


def test_fs_token_whole_accepts_the_tokens_the_encoder_writes():
    for name in (
        "run-1",
        "2026-08-07T12:00:00+00:00",
        "con",
        "a b/c",
        "caf" + chr(0xE9),
        "job-" + chr(0xDCFF),  # a lone surrogate
        "a" * state._FS_SAFE_MAX,
    ):
        token = state._fs_safe(name)
        assert state._decode_fs_token(token) == name
        assert state._fs_token_whole(token)
    # a truncated token does not hold its whole name
    assert not state._fs_token_whole(state._fs_safe(_LONG))


async def test_list_documents_keyed_reads_a_name_the_encoder_never_writes(
    fs_backend, monkeypatch
):
    # Such a file holds a key that cannot be recovered, so a listing reads
    # it under any prefix.
    backend = fs_backend
    await backend.mutate_document("ns", "run-1", lambda c: ({"v": 1}, None))
    foreign = ["recovery%2Dx.doc", "%2f.doc", "FACE.doc", "%4.doc", "%E9.doc"]
    for name in foreign:
        with open(os.path.join(backend._doc_dir("ns"), name), "wb") as fobj:
            fobj.write(b"{}")
    read = []
    real = backend._read_doc_file

    def counting(doc_path, **kwargs):
        read.append(os.path.basename(doc_path))
        return real(doc_path, **kwargs)

    monkeypatch.setattr(backend, "_read_doc_file", counting)
    assert await backend.list_documents_keyed("ns", "recovery-") == []
    assert sorted(read) == sorted(foreign)


async def test_list_documents_keyed_strict_waits_out_an_unreadable_document(
    fs_backend,
):
    # A strict listing raises for a document that it cannot read.  With
    # ``unreadable_ttl`` it skips one whose file has gone that long
    # without a write.
    backend = fs_backend
    await backend.mutate_document("ns", "good", lambda c: ({"v": 1}, None))
    await backend.mutate_document("ns", "bad", lambda c: ({"v": 2}, None))
    _lock, doc_path = backend._doc_paths("ns", "bad")
    with open(doc_path, "w") as fobj:
        fobj.write("{not json")

    async def strict(prefix="", **kwargs):
        return await backend.list_documents_keyed(
            "ns", prefix, strict=True, **kwargs
        )

    assert await backend.list_documents_keyed("ns", "") == [{"v": 1}]
    for kwargs in ({}, {"unreadable_ttl": 3600.0}):
        with pytest.raises(state._DocumentUnreadable, match="in 'ns'"):
            await strict(**kwargs)
    # a document outside the prefix fails nothing
    assert await strict("g") == [{"v": 1}]
    written = state._now() - 7200.0
    os.utime(doc_path, (written, written))
    assert await strict(unreadable_ttl=3600.0) == [{"v": 1}]
    with pytest.raises(state._DocumentUnreadable):
        await strict(unreadable_ttl=86400.0)
    with pytest.raises(state._DocumentUnreadable):
        await strict()


async def test_list_document_namespaces_lists_and_filters(fs_backend):
    backend = fs_backend
    await backend.mutate_document("runs/a", "k", lambda c: ({"v": 1}, None))
    await backend.mutate_document("runs/b", "k", lambda c: ({"v": 2}, None))
    await backend.mutate_document("other/c", "k", lambda c: ({"v": 3}, None))
    docs_root = os.path.join(backend.base, DOCS_DIR)
    # a stray non-directory entry in the docs root is skipped, not listed.
    with open(os.path.join(docs_root, "stray"), "wb") as fobj:
        fobj.write(b"junk")
    names, complete = await backend.list_document_namespaces("runs/")
    assert names == ["runs/a", "runs/b"]  # the other/ prefix is filtered out
    assert complete is True
    # the empty prefix matches every token, so the stray file reaches -- and
    # is dropped by -- the "is this token a directory?" guard.
    names_all, complete_all = await backend.list_document_namespaces("")
    assert sorted(names_all) == ["other/c", "runs/a", "runs/b"]
    assert complete_all is True


async def test_list_document_namespaces_missing_root_is_empty(fs_backend):
    backend = fs_backend
    # remove the docs root entirely (a never-written store): the listing is
    # exhaustively empty and complete.
    shutil.rmtree(os.path.join(backend.base, DOCS_DIR))
    names, complete = await backend.list_document_namespaces("")
    assert names == []
    assert complete is True


async def test_list_document_namespaces_unreadable_root_incomplete(fs_backend):
    backend = fs_backend
    docs_root = os.path.join(backend.base, DOCS_DIR)
    shutil.rmtree(docs_root)
    # a file where the docs root should be: listdir raises a non-FileNotFound
    # OSError, which reads as unreadable (incomplete).
    with open(docs_root, "wb") as fobj:
        fobj.write(b"not a directory")
    names, complete = await backend.list_document_namespaces("")
    assert names == []
    assert complete is False


# --- content-addressed blobs ----------------------------------------------


async def test_get_blob_transient_read_error_is_raised(fs_backend):
    backend = fs_backend
    digest = await backend.put_blob(b"payload")
    blob_path = backend._blob_path(digest)
    # swap the blob file for a directory of the same name: open() on a dir
    # raises a non-FileNotFound OSError, which is the ENVIRONMENT failing, so
    # get_blob surfaces it (the awaiter can retry) rather than reporting
    # absence.
    os.remove(blob_path)
    os.mkdir(blob_path)
    with pytest.raises(OSError):
        await backend.get_blob(digest)


# --- lease lifecycle: unreadable lease fails closed -----------------------


async def test_renew_denied_when_lease_file_unreadable(fs_backend):
    backend = fs_backend
    lease = await backend.acquire_lease("L", "A", ttl=30)
    assert lease is not None
    _lock, lease_path = backend._lease_paths("L")
    # corrupt the lease file: the strict locked read cannot prove we still
    # hold it, so renew fails closed (deny) rather than resurrecting it.
    with open(lease_path, "wb") as fobj:
        fobj.write(b"garbage-not-json")
    assert await backend.renew_lease(lease, ttl=30) is None


async def test_release_of_unreadable_lease_is_noop(fs_backend):
    backend = fs_backend
    lease = await backend.acquire_lease("L", "A", ttl=30)
    assert lease is not None
    _lock, lease_path = backend._lease_paths("L")
    with open(lease_path, "wb") as fobj:
        fobj.write(b"garbage-not-json")
    # cannot prove ownership: release leaves the file to expire by TTL and
    # must not raise.
    await backend.release_lease(lease)


# --- lock-fidelity probe --------------------------------------------------


async def test_verify_locking_passes_on_a_real_lock(fs_backend):
    backend = fs_backend
    # a real filesystem's advisory locks genuinely exclude, so the probe
    # returns None (no reason to distrust them).
    assert await backend.verify_locking() is None


async def test_each_lock_probe_has_a_file_of_its_own(fs_backend, monkeypatch):
    # simultaneous probes must not delete each other's file
    probes = set()
    both_run = threading.Barrier(2)
    real_open = os.open

    def open_together(path, flags, *args):
        if "lock-probe-" in str(path) and flags & os.O_CREAT:
            probes.add(path)
            both_run.wait(10)
        return real_open(path, flags, *args)

    monkeypatch.setattr(os, "open", open_together)
    verdicts = await asyncio.gather(
        fs_backend.verify_locking(), fs_backend.verify_locking()
    )
    assert verdicts == [None, None]
    assert len(probes) == 2


async def test_verify_locking_inconclusive_on_io_error(
    fs_backend, monkeypatch
):
    backend = fs_backend

    def _boom(*a, **k):
        raise OSError("probe I/O error")

    # a probe that cannot even take its first lock is inconclusive, not a
    # failure: it reports None rather than condemning a healthy store on a blip.
    monkeypatch.setattr(state, "exclusive_file_lock", _boom)
    assert backend._verify_locking_sync() is None


# --- rename/unlink retry helpers ------------------------------------------


def test_replace_retries_then_raises_on_persistent_sharing_violation(
    monkeypatch,
):
    if not state.IS_WINDOWS:
        pytest.skip("the retry loop only runs on Windows")
    calls = []

    def _always_denied(src, dest):
        calls.append((src, dest))
        raise PermissionError("sharing violation")

    monkeypatch.setattr(state.os, "replace", _always_denied)
    monkeypatch.setattr(state.time, "sleep", lambda _s: None)
    with pytest.raises(PermissionError):
        FilesystemStateBackend._replace("a-src", "a-dest")
    assert len(calls) == 5  # all five attempts were made before giving up


def test_unlink_removes_a_plain_file(tmp_path):
    victim = tmp_path / "gone.txt"
    victim.write_text("bye")
    FilesystemStateBackend._unlink(str(victim))
    assert not victim.exists()


def test_unlink_retries_then_raises_on_persistent_sharing_violation(
    monkeypatch,
):
    if not state.IS_WINDOWS:
        pytest.skip("the retry loop only runs on Windows")
    calls = []

    def _always_denied(path):
        calls.append(path)
        raise PermissionError("sharing violation")

    monkeypatch.setattr(state.os, "unlink", _always_denied)
    monkeypatch.setattr(state.time, "sleep", lambda _s: None)
    with pytest.raises(PermissionError):
        FilesystemStateBackend._unlink("a-path")
    assert len(calls) == 5


# --- durable makedirs walk-to-root guard ----------------------------------


def test_makedirs_durable_walk_stops_at_self_referential_root(tmp_path):
    backend = _backend(tmp_path)
    if not state.IS_WINDOWS:
        pytest.skip("nonexistent-drive-root probe is Windows-specific")
    free = None
    for letter in "QRSTUVWXYZ":
        if not os.path.exists(letter + ":\\"):
            free = letter
            break
    if free is None:
        pytest.skip("no free drive letter to exercise the root-walk guard")
    # a path whose every ancestor -- up to and including a self-referential,
    # nonexistent drive root -- does not exist forces the walk-up loop to
    # break at ``parent == cur`` before makedirs raises for the missing drive.
    with pytest.raises(OSError):
        backend._makedirs_durable(free + ":\\cronstable_nope\\x\\y")


# =====================================================================
# garbage-collection / migration / inventory / lock-reclaim mechanics
# =====================================================================
# Exercises the sync GC halves through their public async wrappers
# (collect_garbage / migrate_schema / inventory / sweep_orphan_blobs)
# against a real temp directory, seeding streams, leases, locks, blobs,
# documents and crash debris on disk and asserting the on-disk effects.
# Time is driven by monkeypatching cronstable.state._now (the one clock
# source) plus os.utime on the seeded files.


# --- empty-store fast paths: every root missing -> the OSError branches -----


async def test_maintenance_tolerates_missing_roots(fs_backend, monkeypatch):
    # ``start()`` pre-creates the directory skeleton, so to exercise the
    # "root absent" os.listdir(...) -> OSError branches (an operator-wiped or
    # not-yet-populated store) we remove the roots and drive the sync halves
    # directly.  Each op must return its empty-result shape, not raise.
    backend = fs_backend
    # No clock patch here on purpose. Every op under test returns from its
    # root-missing OSError branch before any aging arithmetic runs, so
    # patching state._now cannot influence a single assertion below; the
    # original `lambda: time.time()` patch was _now's own body, and pinning it
    # to a constant instead was no less inert.
    for sub in (
        state.RECORDS_DIR,
        state.LEASES_DIR,
        state.QUARANTINE_DIR,
        state.TMP_DIR,
        state.DOCS_DIR,
        state.BLOBS_DIR,
    ):
        shutil.rmtree(os.path.join(backend.base, sub), ignore_errors=True)

    # _gc_sync: records_root gone -> entries=[]; its nested sweeps see the
    # leases/docs/tmp/quarantine roots gone too and each returns 0.
    gc = backend._gc_sync(
        {"runs/": set()}, 3600.0, (DAG_LEASE_PREFIX,), False
    )
    assert gc["streams_removed"] == 0
    assert gc["streams_kept"] == 0
    assert gc["leases_removed"] == 0
    assert gc["locks_removed"] == 0
    assert gc["tmp_removed"] == 0
    assert gc["quarantine_removed"] == 0

    # _migrate_sync: records_root gone.
    mig = backend._migrate_sync(False)
    assert mig["converted"] == 0 and mig["current"] == 0

    # _sweep_orphan_blobs_sync: blobs_root gone.
    assert backend._sweep_orphan_blobs_sync(set(), 3600.0, False) == 0

    # _inventory_sync: records/docs/leases/quarantine roots all gone.
    inv = backend._inventory_sync()
    assert inv == {
        "records": {},
        "documents": {},
        "leases": [],
        "quarantine": 0,
    }


# --- _gc_sync stream reclamation + classification --------------------------


async def test_gc_removes_aged_stream_and_keeps_unmatched(
    fs_backend, monkeypatch
):
    # A managed, unreferenced, aged stream is deleted (records unlinked, dir
    # rmdir'd); a stream whose prefix nothing in `keep` names is unclassified
    # and kept; a stray non-dir entry under records/ is skipped.
    backend = fs_backend
    clock = {"t": time.time()}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])

    t0 = clock["t"]
    await backend.append_record("runs/dead", {"x": 1})
    await backend.append_record("custom/live", {"y": 2})
    dead_dir = backend._stream_dir("runs/dead")
    kept_dir = backend._stream_dir("custom/live")
    assert os.path.isdir(dead_dir)

    # a young managed stream (matches "runs/" but written far later than the
    # aged one) is kept by the age guard, not the keep-set.  The record epoch
    # comes from the write clock, so appending it after the jump dates it new.
    clock["t"] = t0 + 30 * 86400.0
    await backend.append_record("runs/fresh", {"z": 3})
    young_dir = backend._stream_dir("runs/fresh")

    # a stray file directly under records/ must be skipped, not crash.
    records_root = os.path.join(backend.base, state.RECORDS_DIR)
    with open(os.path.join(records_root, "stray-file"), "wb") as fobj:
        fobj.write(b"junk")

    grace = 7 * 86400.0
    # GC "now" is t0 + 30d, so cutoff is t0 + 23d: "runs/dead" (epoch ~t0)
    # is past it, "runs/fresh" (epoch ~t0+30d) is not.
    # a dry run reports the removal but leaves the stream on disk.
    dry = await backend.collect_garbage(
        keep={"runs/": set()}, grace=grace, dry_run=True
    )
    assert dry["streams_removed"] == 1
    assert os.path.isdir(dead_dir)

    result = await backend.collect_garbage(
        keep={"runs/": set()}, grace=grace
    )
    assert result["streams_removed"] == 1
    assert result["removed"] == [state._fs_safe("runs/dead")]
    assert result["records_removed"] == 1
    assert not os.path.isdir(dead_dir)
    # "custom/" is not a managed prefix in keep: unclassifiable -> kept.
    assert os.path.isdir(kept_dir)
    # "runs/fresh" is managed but too young: kept by the age guard.
    assert os.path.isdir(young_dir)
    assert result["streams_kept"] >= 2


async def test_gc_keeps_referenced_and_empty_dir_ages_against_grace(
    fs_backend, monkeypatch
):
    # A stream whose suffix IS in the keep set survives however old; an empty
    # managed dir (a writer's half-born stream) is aged against the grace via
    # its own mtime and reclaimed only once idle past it.
    backend = fs_backend
    clock = {"t": time.time()}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])

    await backend.append_record("runs/keepme", {"x": 1})
    kept_dir = backend._stream_dir("runs/keepme")

    # an empty managed dir with an ancient mtime: deletable debris.
    empty_dir = backend._stream_dir("runs/empty")
    os.makedirs(empty_dir, exist_ok=True)
    old = clock["t"] - 30 * 86400.0
    os.utime(empty_dir, (old, old))

    grace = 7 * 86400.0
    clock["t"] = clock["t"] + 30 * 86400.0
    result = await backend.collect_garbage(
        keep={"runs/": {"keepme"}}, grace=grace
    )
    # keepme is explicitly kept; empty is aged-out debris.
    assert os.path.isdir(kept_dir)
    assert not os.path.isdir(empty_dir)
    assert state._fs_safe("runs/empty") in result["removed"]


async def test_gc_keeps_truncated_stream_without_name_sidecar(
    fs_backend, monkeypatch
):
    # A length-truncated stream directory with no verifiable name sidecar was
    # invisible to the keep-set builder, so its absence from `keep` proves
    # nothing: it must be KEPT no matter how aged/unreferenced.
    backend = fs_backend
    clock = {"t": time.time()}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])

    long_stream = "runs/" + "Z" * 220
    await backend.append_record(long_stream, {"x": 1})
    stream_dir = backend._stream_dir(long_stream)
    assert state._FS_TRUNCATION_MARKER in os.path.basename(stream_dir)
    # strip the sidecar to simulate a legacy pre-sidecar directory.
    os.unlink(os.path.join(stream_dir, state._STREAM_NAME_SIDECAR))

    grace = 7 * 86400.0
    clock["t"] = clock["t"] + 30 * 86400.0
    result = await backend.collect_garbage(
        keep={"runs/": set()}, grace=grace
    )
    assert result["streams_removed"] == 0
    assert os.path.isdir(stream_dir)


# --- lease reclamation + the dead-past-grace judge -------------------------


async def test_gc_reclaims_ephemeral_lease_dead_past_grace(
    fs_backend, monkeypatch
):
    # The happy path of _gc_leases_sync / _lease_dead_past_grace: an ephemeral
    # dagadvance lease provably dead for the whole grace window is reclaimed
    # (dry-run counts but keeps; the real pass unlinks the .lease).
    backend = fs_backend
    t0 = time.time()
    clock = {"t": t0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])

    lease = await backend.acquire_lease("dagadvance/d/r1", "A", ttl=10.0)
    assert lease is not None
    _lock_path, lease_path = backend._lease_paths("dagadvance/d/r1")
    # a non-ephemeral lease (its token does not start with the dagadvance
    # prefix) must be skipped by the reclaim loop whatever its age.
    slot = await backend.acquire_lease("slots/j", "A", ttl=10.0)
    assert slot is not None
    _sl_lock, slot_lease = backend._lease_paths("slots/j")
    grace = 3600.0

    # within grace: never touched.
    clock["t"] = t0 + 60.0
    r = await backend.collect_garbage(
        keep={}, grace=grace, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert r["leases_removed"] == 0
    assert os.path.exists(lease_path)

    # dead past the whole window: dry run counts, deletes nothing.
    clock["t"] = t0 + grace + 120.0
    dry = await backend.collect_garbage(
        keep={},
        grace=grace,
        ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,),
        dry_run=True,
    )
    assert dry["leases_removed"] == 1
    assert os.path.exists(lease_path)

    # real pass reclaims it.
    r = await backend.collect_garbage(
        keep={}, grace=grace, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert r["leases_removed"] == 1
    assert not os.path.exists(lease_path)
    # the non-ephemeral slot lease was never eligible: still on disk.
    assert os.path.exists(slot_lease)


async def test_gc_empty_ephemeral_prefixes_reclaims_nothing(
    fs_backend, monkeypatch
):
    # ephemeral_lease_prefixes that collapse to nothing after the blank-string
    # filter (`("",)`) short-circuit to a no-op, as does the default `()`.
    backend = fs_backend
    t0 = time.time()
    clock = {"t": t0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])

    lease = await backend.acquire_lease("dagadvance/d/r1", "A", ttl=10.0)
    assert lease is not None
    _lock_path, lease_path = backend._lease_paths("dagadvance/d/r1")
    clock["t"] = t0 + 3600.0 + 120.0

    # a prefix tuple that filters to empty -> no reclaim.
    r = await backend.collect_garbage(
        keep={}, grace=3600.0, ephemeral_lease_prefixes=("",)
    )
    assert r["leases_removed"] == 0
    # the default (no ephemeral classes) -> no reclaim.
    r = await backend.collect_garbage(keep={}, grace=3600.0)
    assert r["leases_removed"] == 0
    assert os.path.exists(lease_path)


async def test_gc_never_reclaims_unreadable_ephemeral_lease(
    fs_backend, monkeypatch
):
    # An unreadable/corrupt lease under an ephemeral prefix must fail the
    # dead-past-grace judge (strict read raises _LeaseUnreadable) and survive:
    # never delete what cannot be classified.
    backend = fs_backend
    t0 = time.time()
    clock = {"t": t0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])

    lease_root = os.path.join(backend.base, state.LEASES_DIR)
    os.makedirs(lease_root, exist_ok=True)
    old = t0 - 10 * 86400.0
    # invalid JSON bytes: the strict read raises on the outer parse.
    corrupt = os.path.join(lease_root, "dagadvance%2Fd%2Fbad.lease")
    with open(corrupt, "wb") as fobj:
        fobj.write(b"{ this is not json")
    os.utime(corrupt, (old, old))
    # valid JSON object but missing the lease fields: the strict read raises
    # on the inner field-decode path instead.
    badfields = os.path.join(lease_root, "dagadvance%2Fd%2Fpartial.lease")
    with open(badfields, "wb") as fobj:
        fobj.write(b'{"name": "x"}')
    os.utime(badfields, (old, old))

    clock["t"] = t0 + 3600.0 + 120.0
    r = await backend.collect_garbage(
        keep={}, grace=3600.0, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert r["leases_removed"] == 0
    assert os.path.exists(corrupt)
    assert os.path.exists(badfields)


# --- orphan .lock sweeps ---------------------------------------------------


async def test_gc_sweeps_orphan_document_lock_only_when_doc_absent(fs_backend):
    # A document .lock is reclaimed only when BOTH the .doc is absent AND the
    # lock sat idle past the grace; a present doc keeps its lock forever, and
    # a young orphan lock survives.
    backend = fs_backend
    grace = 3600.0
    old = time.time() - grace - 300.0

    # present doc, ancient lock -> kept (sibling exists).
    await backend.mutate_document("kv/a", "k", lambda _c: ({"v": 1}, None))
    kept_lock, _kept_doc = backend._doc_paths("kv/a", "k")
    os.utime(kept_lock, (old, old))

    # deleted doc, young lock -> kept (idle clock not past grace).
    await backend.mutate_document("kv/b", "k", lambda _c: ({"v": 1}, None))
    await backend.delete_document("kv/b", "k")
    young_lock, _yb = backend._doc_paths("kv/b", "k")

    # deleted doc, ancient lock -> the reclaimable orphan.
    await backend.mutate_document("kv/c", "k", lambda _c: ({"v": 1}, None))
    await backend.delete_document("kv/c", "k")
    dead_lock, _dc = backend._doc_paths("kv/c", "k")
    os.utime(dead_lock, (old, old))

    # a stray non-dir entry directly under docs/ must be skipped by the sweep.
    docs_root = os.path.join(backend.base, state.DOCS_DIR)
    with open(os.path.join(docs_root, "stray"), "wb") as fobj:
        fobj.write(b"junk")

    dry = await backend.collect_garbage(keep={}, grace=grace, dry_run=True)
    assert dry["locks_removed"] == 1
    assert os.path.exists(dead_lock)

    r = await backend.collect_garbage(keep={}, grace=grace)
    assert r["locks_removed"] == 1
    assert os.path.exists(kept_lock)
    assert os.path.exists(young_lock)
    assert not os.path.exists(dead_lock)


async def test_gc_sweeps_expired_idempotency_docs(fs_backend, monkeypatch):
    # A ttl>0 idempotency claim used to leave its .doc behind forever after
    # expiry (the documented per-event key pattern mints one per event, so
    # a busy dedupe scope grew its flat namespace without bound). The GC
    # must sweep exactly the claims whose expiry lapsed a whole grace ago:
    # permanent claims (no expiresAt), still-live TTLs, and every other
    # docs/ namespace stay untouched.
    from cronstable import jobstate

    backend = fs_backend
    try:
        await jobstate.idempotency_claim(backend, "scope", "permanent")
        await jobstate.idempotency_claim(backend, "scope", "lapsed", ttl=5.0)
        await jobstate.idempotency_claim(
            backend, "scope", "alive", ttl=999999.0
        )
        # a KV doc in a non-idem namespace, as the never-swept control
        await jobstate.kv_set(backend, "scope", "keep", {"v": 1})

        grace = 3600.0
        future = time.time() + 4000.0  # "lapsed" expired ~4000s ago > grace
        monkeypatch.setattr(state, "_now", lambda: future)

        dry = backend._gc_sync({"runs/": set()}, grace, (), True)
        assert dry["idem_docs_removed"] == 1
        ns_dir = backend._doc_dir("idem/scope")
        assert (
            len([n for n in os.listdir(ns_dir) if n.endswith(".doc")]) == 3
        )  # dry run deleted nothing

        gc = backend._gc_sync({"runs/": set()}, grace, (), False)
        assert gc["idem_docs_removed"] == 1
        docs = sorted(
            n for n in os.listdir(ns_dir) if n.endswith(".doc")
        )
        assert docs == ["alive.doc", "permanent.doc"]
        # the survivors still dedupe, and the KV control is untouched
        again = await jobstate.idempotency_claim(
            backend, "scope", "permanent"
        )
        assert again["fresh"] is False
        kept = await jobstate.kv_get(backend, "scope", "keep")
        assert kept is not None and kept["value"] == {"v": 1}
        # a second pass finds nothing left to sweep
        assert (
            backend._gc_sync({"runs/": set()}, grace, (), False)[
                "idem_docs_removed"
            ]
            == 0
        )
    finally:
        await backend.stop()


async def test_gc_idem_sweep_does_not_read_young_docs(fs_backend, monkeypatch):
    # The sweep used to open, read and JSON-parse EVERY idempotency doc on
    # every pass before testing its age, so a namespace of permanent
    # claims and live TTLs (the shapes it can never delete) cost a full
    # read each, on the same lane and budget the rest of the gc shares.
    # A claim's expiry is its write time plus its ttl, so an mtime at or
    # after the cutoff is proof it cannot have lapsed a whole grace ago.
    from cronstable import jobstate

    backend = fs_backend
    try:
        await jobstate.idempotency_claim(backend, "scope", "permanent")
        await jobstate.idempotency_claim(
            backend, "scope", "alive", ttl=999999.0
        )
        reads = []
        real_read = backend._read_doc_file

        def counting_read(path):
            reads.append(path)
            return real_read(path)

        monkeypatch.setattr(backend, "_read_doc_file", counting_read)
        # cutoff is in the past, so every doc's mtime is at or after it
        grace = 3600.0
        monkeypatch.setattr(state, "_now", lambda: time.time() - 10.0)
        assert (
            backend._gc_sync({"runs/": set()}, grace, (), False)[
                "idem_docs_removed"
            ]
            == 0
        )
        idem_reads = [p for p in reads if "idem" in p]
        assert idem_reads == [], (
            "the sweep still opens docs it cannot possibly delete: {}".format(
                idem_reads
            )
        )
    finally:
        await backend.stop()


def test_idem_doc_expired_boundary_and_unclassifiable(fs_backend):
    # The sweep rests on "expiry lapsed a WHOLE grace ago", so the
    # boundary belongs to the survivor: expiresAt == cutoff is expired
    # (dead for exactly the window), one tick later is not. And a doc this
    # build cannot classify is never expired: bool is an int subclass, so
    # a JSON `true` would otherwise compare as expiresAt == 1 and read as
    # long dead.
    backend = fs_backend
    cutoff = 1_000_000.0
    assert backend._idem_doc_expired({"expiresAt": cutoff - 1}, cutoff)
    assert backend._idem_doc_expired({"expiresAt": cutoff}, cutoff)
    assert not backend._idem_doc_expired({"expiresAt": cutoff + 1}, cutoff)
    for unclassifiable in (
        {},  # a permanent claim carries no expiresAt
        {"expiresAt": None},
        {"expiresAt": True},  # not 1
        {"expiresAt": False},  # not 0
        {"expiresAt": "1"},
        {"expiresAt": [1]},
    ):
        assert not backend._idem_doc_expired(unclassifiable, cutoff), (
            unclassifiable
        )
    assert not backend._idem_doc_expired(None, cutoff)


async def test_gc_idem_sweep_skips_doc_whose_lock_is_held(fs_backend):
    # REGRESSION: the idem-doc sweep used to take each candidate's flock
    # with the blocking _locked, so on a shared store one peer wedged
    # mid-claim stalled the entire gc() call (and its worker slot) behind
    # that single doc. The sweep now try-locks: a held lock skips the doc
    # for this pass and a later pass collects it once released. Both
    # platforms' lock primitives conflict across two descriptors of one
    # file inside a single process (POSIX flock is per-open-file-
    # description, Windows byte-range locks are per-handle; pinned by
    # test_platform.test_nonblocking_lock_raises_on_contention), so a
    # plain second fd stands in for the wedged peer and no subprocess or
    # platform gate is needed.
    from cronstable import jobstate
    from cronstable.platform import exclusive_file_lock

    backend = fs_backend
    try:
        await jobstate.idempotency_claim(backend, "scope", "held", ttl=5.0)
        await jobstate.idempotency_claim(backend, "scope", "free", ttl=5.0)
        cutoff = time.time() + 4000.0  # both claims lapsed vs this cutoff

        held_lock, held_doc = backend._doc_paths("idem/scope", "held")
        _free_lock, free_doc = backend._doc_paths("idem/scope", "free")

        result = {}

        def _sweep():
            result["removed"] = backend._gc_idem_docs_sync(cutoff, False)

        stats_before = (backend._lock_acquisitions, backend._lock_wait_seconds)
        fd = os.open(held_lock, os.O_RDWR)
        try:
            with exclusive_file_lock(fd, blocking=False):
                # daemon so a regression (the sweep blocking forever on
                # the held flock) fails the join assert instead of
                # hanging the whole run.
                worker = threading.Thread(target=_sweep, daemon=True)
                worker.start()
                worker.join(timeout=30.0)
                assert not worker.is_alive(), (
                    "gc stalled behind a held idempotency-doc lock"
                )
        finally:
            os.close(fd)

        assert result["removed"] == 1  # the uncontended doc only
        # the try-lock lane skips the wait stats: neither the contended
        # attempt nor the won one counts as an acquisition.
        assert (
            backend._lock_acquisitions,
            backend._lock_wait_seconds,
        ) == stats_before
        assert os.path.exists(held_doc)
        assert not os.path.exists(free_doc)

        # lock released: the next pass collects the skipped doc.
        assert backend._gc_idem_docs_sync(cutoff, False) == 1
        assert not os.path.exists(held_doc)
    finally:
        await backend.stop()


def test_idem_prefix_mirror_stays_in_sync():
    # state cannot import jobstate (layering), so the GC recognises the
    # idempotency namespaces by a mirrored prefix constant; this pin is
    # what makes the mirror safe.
    from cronstable import jobstate

    assert state._IDEM_DOC_NS_PREFIX == jobstate.IDEM_NS_PREFIX


async def test_gc_sweeps_bare_lease_lock_idle_past_grace(fs_backend):
    # A bare lease .lock with no .lease sibling (a lost post-release unlink)
    # is reclaimed once idle past the grace; a fresh bare lock and a lock with
    # a live .lease sibling both survive.
    backend = fs_backend
    grace = 3600.0
    old = time.time() - grace - 300.0
    lease_root = os.path.join(backend.base, state.LEASES_DIR)

    lease = await backend.acquire_lease("slots/j", "A", ttl=30.0)
    assert lease is not None
    live_lock, live_lease = backend._lease_paths("slots/j")
    os.utime(live_lock, (old, old))  # ancient, but .lease present -> kept

    dead_lock = os.path.join(lease_root, "dagadvance%2Fd%2Fgone.lock")
    with open(dead_lock, "wb") as fobj:
        fobj.write(b"\0")
    os.utime(dead_lock, (old, old))

    young_lock = os.path.join(lease_root, "dagadvance%2Fd%2Fnew.lock")
    with open(young_lock, "wb") as fobj:
        fobj.write(b"\0")

    r = await backend.collect_garbage(keep={}, grace=grace)
    assert r["locks_removed"] == 1
    assert not os.path.exists(dead_lock)
    assert os.path.exists(live_lock) and os.path.exists(live_lease)
    assert os.path.exists(young_lock)


# --- tmp / quarantine crash-debris sweeps ----------------------------------


async def test_gc_sweeps_tmp_and_quarantine_debris(fs_backend, monkeypatch):
    # _sweep_dir_sync: aged write-temp files (> TMP_MAX_AGE) and aged
    # quarantined records (> grace) are unlinked; a young file, and a
    # sub-directory (not a plain file), are left alone.
    backend = fs_backend
    now = time.time()
    clock = {"t": now}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])

    tmp_dir = os.path.join(backend.base, state.TMP_DIR)
    quar_dir = os.path.join(backend.base, state.QUARANTINE_DIR)
    os.makedirs(tmp_dir, exist_ok=True)
    os.makedirs(quar_dir, exist_ok=True)

    old = now - state.TMP_MAX_AGE - 3600.0
    old_tmp = os.path.join(tmp_dir, "abandoned.tmp")
    with open(old_tmp, "wb") as fobj:
        fobj.write(b"partial")
    os.utime(old_tmp, (old, old))

    young_tmp = os.path.join(tmp_dir, "recent.tmp")
    with open(young_tmp, "wb") as fobj:
        fobj.write(b"fresh")

    # a directory under tmp/ must be skipped (isfile guard).
    os.makedirs(os.path.join(tmp_dir, "a-subdir"), exist_ok=True)

    old_quar = os.path.join(quar_dir, "poison.json")
    with open(old_quar, "wb") as fobj:
        fobj.write(b"{bad}")
    quar_old = now - 30 * 86400.0
    os.utime(old_quar, (quar_old, quar_old))

    grace = 7 * 86400.0
    # a dry run counts the aged debris but unlinks nothing.
    dry = await backend.collect_garbage(keep={}, grace=grace, dry_run=True)
    assert dry["tmp_removed"] == 1
    assert dry["quarantine_removed"] == 1
    assert os.path.exists(old_tmp)
    assert os.path.exists(old_quar)

    result = await backend.collect_garbage(keep={}, grace=grace)
    assert result["tmp_removed"] == 1
    assert result["quarantine_removed"] == 1
    assert not os.path.exists(old_tmp)
    assert os.path.exists(young_tmp)
    assert os.path.isdir(os.path.join(tmp_dir, "a-subdir"))
    assert not os.path.exists(old_quar)


# --- migrate_schema converter walk -----------------------------------------


async def test_migrate_schema_counts_every_class(fs_backend, monkeypatch):
    # Drive _migrate_sync through all its record classes: current, converted,
    # unknown (no converter / converter returns None / non-dict data),
    # unreadable (corrupt bytes), failed (converter raises), plus non-.json
    # and non-dir entries under records/ that the walk must skip.
    backend = fs_backend
    await backend.append_record("runs/j", {"outcome": "ok"})  # current v1

    monkeypatch.setitem(
        state.RECORD_MIGRATIONS,
        "v0",
        lambda data: {"outcome": data.get("result")},
    )
    monkeypatch.setitem(state.RECORD_MIGRATIONS, "vNull", lambda data: None)

    def _bad(_data):
        raise ValueError("converter bug")

    monkeypatch.setitem(state.RECORD_MIGRATIONS, "vBad", _bad)

    _write_raw_record(
        backend,
        "runs/j",
        "00000000000000000001-old-000000000001.json",
        {"schemaVersion": "v0", "data": {"result": "converted!"}},
    )
    _write_raw_record(
        backend,
        "runs/j",
        "00000000000000000002-old-000000000002.json",
        {"schemaVersion": "vX", "data": {"a": 1}},  # no converter -> unknown
    )
    _write_raw_record(
        backend,
        "runs/j",
        "00000000000000000003-old-000000000003.json",
        {"schemaVersion": "vNull", "data": {"a": 1}},  # None -> unknown
    )
    _write_raw_record(
        backend,
        "runs/j",
        "00000000000000000004-old-000000000004.json",
        {"schemaVersion": "vBad", "data": {"a": 1}},  # raises -> failed
    )
    # corrupt bytes -> unreadable
    stream_dir = backend._stream_dir("runs/j")
    with open(
        os.path.join(stream_dir, "00000000000000000005-x-000000000005.json"),
        "wb",
    ) as fobj:
        fobj.write(b"{ not valid json")
    # a non-.json file in the stream dir is ignored by the walk.
    with open(os.path.join(stream_dir, "notes.txt"), "wb") as fobj:
        fobj.write(b"ignore me")
    # a stray non-dir entry directly under records/ must be skipped.
    records_root = os.path.join(backend.base, state.RECORDS_DIR)
    with open(os.path.join(records_root, "loose"), "wb") as fobj:
        fobj.write(b"x")

    dry = await backend.migrate_schema(dry_run=True)
    assert dry["converted"] == 1
    assert dry["unknown"] == 2
    assert dry["failed"] == 1
    assert dry["unreadable"] == 1
    assert dry["current"] >= 1  # the fresh v1 record (+ meta stamp)

    result = await backend.migrate_schema()
    assert result["converted"] == 1
    # the v0 record is now rewritten to v1 and reads back converted.
    recs = await backend.list_records("runs/j")
    assert {"outcome": "converted!"} in recs
    # a second migrate finds nothing left to convert.
    again = await backend.migrate_schema(dry_run=True)
    assert again["converted"] == 0


async def test_migrate_schema_rolls_back_a_failed_atomic_write(
    fs_backend, monkeypatch
):
    # If the in-place re-encode write itself fails (a disk error, a
    # sharing hold), the record is NOT counted as converted: the tentative
    # ``converted`` is rolled back and the record is booked as failed.
    backend = fs_backend
    monkeypatch.setitem(
        state.RECORD_MIGRATIONS, "v0", lambda data: {"outcome": "x"}
    )
    _write_raw_record(
        backend,
        "runs/j",
        "00000000000000000001-old-000000000001.json",
        {"schemaVersion": "v0", "data": {"result": "ok"}},
    )

    def _boom(_path, _payload):
        raise OSError("disk full")

    # simulate the write failing only for the real (non-dry) pass; the
    # convert itself succeeds, so the failure is purely the durable write.
    monkeypatch.setattr(backend, "_atomic_write", _boom)
    result = await backend.migrate_schema()
    assert result["converted"] == 0
    assert result["failed"] == 1


# --- orphan blob sweep -----------------------------------------------------


async def test_sweep_orphan_blobs_removes_aged_unreferenced(
    fs_backend, monkeypatch
):
    # _sweep_orphan_blobs_sync: an aged, unreferenced blob is unlinked (and
    # its now-empty shard rmdir'd); a referenced blob and a young blob both
    # survive; a stray file directly under blobs/ is skipped.
    backend = fs_backend
    now = time.time()
    monkeypatch.setattr(state, "_now", lambda: now)

    referenced = await backend.put_blob(b"still-referenced")
    orphan = await backend.put_blob(b"nobody-points-here")
    young = await backend.put_blob(b"just-landed-orphan")
    assert referenced != orphan != young

    old = now - 7200.0
    os.utime(backend._blob_path(orphan), (old, old))
    # `referenced` also aged, but its digest is in the keep set -> survives.
    os.utime(backend._blob_path(referenced), (old, old))

    # a stray file directly under blobs/ (not a shard dir) is skipped.
    blobs_root = os.path.join(backend.base, state.BLOBS_DIR)
    with open(os.path.join(blobs_root, "stray"), "wb") as fobj:
        fobj.write(b"junk")
    # a non-.blob file inside the orphan's shard dir is skipped by the sweep.
    orphan_shard = os.path.dirname(backend._blob_path(orphan))
    with open(os.path.join(orphan_shard, "README"), "wb") as fobj:
        fobj.write(b"not a blob")

    grace = 3600.0
    # dry run counts the one aged orphan but deletes nothing.
    assert (
        await backend.sweep_orphan_blobs(
            {referenced}, grace, dry_run=True
        )
        == 1
    )
    assert await backend.get_blob(orphan) is not None

    removed = await backend.sweep_orphan_blobs({referenced}, grace)
    assert removed == 1
    assert await backend.get_blob(orphan) is None
    assert await backend.get_blob(referenced) == b"still-referenced"
    assert await backend.get_blob(young) == b"just-landed-orphan"


# --- inventory snapshot ----------------------------------------------------


async def test_inventory_reports_counts_leases_and_quarantine(
    fs_backend, monkeypatch
):
    # _inventory_sync walks records + documents into per-prefix groups, lists
    # live leases (skipping released/absent and corrupt ones), and counts the
    # quarantine dir.  A non-dir entry under records/ is skipped by the walk.
    backend = fs_backend
    t0 = time.time()
    monkeypatch.setattr(state, "_now", lambda: t0)

    await backend.append_record("runs/j1", {"x": 1})
    await backend.append_record("runs/j1", {"x": 2})
    await backend.append_record("runs/j2", {"x": 3})
    await backend.mutate_document("kv/ns", "k", lambda _c: ({"v": 1}, None))

    # a live lease shows up; a released one (expiry 0) does not.
    live = await backend.acquire_lease("leader", "node-a", ttl=30.0)
    assert live is not None
    gone = await backend.acquire_lease("gone", "node-b", ttl=30.0)
    assert gone is not None
    await backend.release_lease(gone)

    # corrupt lease files are observed best-effort (None) and skipped: one
    # valid-JSON-but-not-an-object, one with invalid JSON bytes.
    lease_root = os.path.join(backend.base, state.LEASES_DIR)
    with open(os.path.join(lease_root, "broken.lease"), "wb") as fobj:
        fobj.write(b"[1, 2, 3]")  # JSON, but not a lease object
    with open(os.path.join(lease_root, "garbled.lease"), "wb") as fobj:
        fobj.write(b"{not: valid json")  # unparseable

    # a stray file under records/ that the walk must skip.
    records_root = os.path.join(backend.base, state.RECORDS_DIR)
    with open(os.path.join(records_root, "loose"), "wb") as fobj:
        fobj.write(b"x")

    # seed the quarantine dir so its count is non-zero.
    quar_dir = os.path.join(backend.base, state.QUARANTINE_DIR)
    os.makedirs(quar_dir, exist_ok=True)
    with open(os.path.join(quar_dir, "poison.json"), "wb") as fobj:
        fobj.write(b"{bad}")

    inv = await backend.inventory()

    assert inv["enumerable"] is True
    assert "view" in inv and "stats" in inv
    runs = inv["records"]["runs"]
    assert runs["streams"] == 2
    assert runs["count"] == 3
    scopes = {s["scope"]: s["count"] for s in runs["scopes"]}
    assert scopes == {"j1": 2, "j2": 1}
    assert inv["documents"]["kv"]["streams"] == 1

    lease_names = {ent["name"] for ent in inv["leases"]}
    assert "leader" in lease_names
    assert "gone" not in lease_names  # released
    assert "broken" not in lease_names  # corrupt (not an object)
    assert "garbled" not in lease_names  # corrupt (bad JSON)
    leader = next(e for e in inv["leases"] if e["name"] == "leader")
    assert leader["holder"] == "node-a"
    assert leader["fence"] == live.fence
    assert leader["expired"] is False

    assert inv["quarantine"] == 1


# =====================================================================
# Base-backend defaults, platform-gated retry
# loops, and the best-effort OSError branches of the maintenance sweeps
# =====================================================================


def _os_raiser(monkeypatch, attr, target_paths, exc=OSError):
    # Make ``os.<attr>`` raise for a fixed set of exact paths and delegate
    # to the real function for every other path, so a single sweep step can
    # be pushed down its OSError branch without disturbing the rest.
    real = getattr(os, attr)
    wanted = {os.path.abspath(str(p)) for p in target_paths}

    def _w(path, *a, **k):
        if os.path.abspath(str(path)) in wanted:
            raise exc("injected failure")
        return real(path, *a, **k)

    monkeypatch.setattr(os, attr, _w)


def _os_one_shot(monkeypatch, attr, target, exc=OSError):
    # Like _os_raiser but only for the FIRST call against ``target``; every
    # later call (including the retry that the caller makes) delegates.
    real = getattr(os, attr)
    tgt = os.path.abspath(str(target))
    seen = {"fired": False}

    def _w(path, *a, **k):
        if not seen["fired"] and os.path.abspath(str(path)) == tgt:
            seen["fired"] = True
            raise exc("one-shot failure")
        return real(path, *a, **k)

    monkeypatch.setattr(os, attr, _w)
    return seen


class _DummyLock:
    # A stand-in for FilesystemStateBackend._locked that runs a mutation on
    # the lock path at acquire time, so a test can simulate a concurrent
    # actor winning the race between the pre-check and the re-judge.
    def __init__(self, path, mutation):
        self._path = path
        self._mutation = mutation

    def __enter__(self):
        self._mutation(self._path)
        return None

    def __exit__(self, *exc):
        return False


class _MinimalBackend(state.StateBackend):
    # The smallest concrete StateBackend: every abstract op is a trivial
    # stub, so the base class's non-abstract DEFAULTS (the ones a future
    # native-S3 backend inherits unchanged) can be exercised directly.
    async def start(self):
        pass

    async def stop(self):
        pass

    async def append_record(
        self, stream, data, *, prune_keep=None, prune_latest_by=None
    ):
        return "r"

    async def list_records(
        self, stream, *, limit=None, newest_first=False, strict=False
    ):
        return []

    async def list_stream_names(self, prefix):
        return []

    async def derive_max(self, stream, field):
        return None

    async def prune_records(self, stream, *, keep):
        return 0

    async def read_document(self, namespace, key, *, strict=False):
        return None

    async def mutate_document(self, namespace, key, transform):
        return (None, None)

    async def delete_document(self, namespace, key):
        return False

    async def list_documents(self, namespace, *, strict=False):
        return []

    async def put_blob(self, data):
        return ""

    async def get_blob(self, digest):
        return None

    async def acquire_lease(self, name, holder, ttl):
        return None

    async def renew_lease(self, lease, ttl):
        return None

    async def release_lease(self, lease):
        return None

    async def read_lease(self, name):
        return None

    @property
    def topology(self):
        return "unknown"


async def test_base_backend_defaults_are_inert():
    # The base StateBackend cannot enumerate or coordinate, so every
    # optional surface reports its empty/incomplete shape rather than
    # pretending to have done work.
    backend = _MinimalBackend()
    assert await backend.list_stream_names_audit("x") == ([], False)
    assert await backend.list_document_keys("ns") is None
    assert await backend.list_document_namespaces("p") == ([], False)
    assert await backend.collect_garbage(keep={}, grace=1.0) == {}
    assert await backend.migrate_schema() == {}
    assert await backend.sweep_orphan_blobs(set(), 1.0) == 0
    assert await backend.verify_locking() is None
    assert backend.stats() == {}
    assert backend.view_dict() == {
        "backend": "state",
        "topology": "unknown",
    }
    assert backend.supports_shared_locking() is False
    inv = await backend.inventory()
    assert inv["enumerable"] is False
    assert inv["records"] == {}
    assert inv["documents"] == {}
    assert inv["leases"] == []
    assert inv["quarantine"] == 0


def test_mount_entry_skips_malformed_short_lines(monkeypatch):
    # A /proc/mounts line with fewer than four space-separated fields (a
    # truncated/garbled entry) is skipped, not indexed out of bounds.
    mounts = (
        "short-junk-line\n"  # only one field: skipped by the len guard
        "rootfs / rootfs rw 0 0\n"
    )

    def fake_open(path, *a, **k):
        assert path == "/proc/mounts"
        import io

        return io.StringIO(mounts)

    monkeypatch.setattr(state, "open", fake_open, raising=False)
    monkeypatch.setattr(os.path, "realpath", lambda p: p)
    # the malformed line is ignored; the valid rootfs line still resolves.
    assert state._mount_entry("/anything") == ("rootfs", "rw")


async def test_call_never_reuses_a_worker_still_stuck_in_an_op(fs_backend):
    # What thread-per-call used to buy, the pool must keep: a worker wedged
    # in an uninterruptible syscall on a dead mount is never handed another
    # op.  A worker rejoins the idle pool only once its op RETURNS, so the
    # next op runs on a different thread instead of queueing behind the
    # wedged one forever.
    backend = fs_backend
    gate = threading.Event()
    idents = []

    def wedge():
        idents.append(threading.get_ident())
        gate.wait(timeout=30.0)

    wedged = asyncio.create_task(backend._call("wedge", wedge))
    try:
        assert await _wait_until(
            lambda: len(idents) == 1, raise_on_timeout=False
        )
        got = await asyncio.wait_for(
            backend._call("after", threading.get_ident), timeout=5.0
        )
        assert got != idents[0]
    finally:
        gate.set()
        await wedged


async def test_call_releases_slot_when_thread_spawn_fails(
    fs_backend, monkeypatch
):
    # If the per-call worker thread cannot even be started, the worker slot
    # it reserved is released (never leaked) and the failure propagates.
    backend = fs_backend

    class _BoomThread:
        def __init__(self, *a, **k):
            pass

        def start(self):
            raise RuntimeError("cannot spawn a thread")

    original = state.threading.Thread
    state.threading.Thread = _BoomThread
    # Empty the idle worker pool for the duration: with a parked worker
    # available _call hands the op straight to it and never reaches a thread
    # spawn at all, which is the whole point of the pool -- the failure this
    # test is about is the one on the path that DOES have to spawn.  The
    # parked workers are put back afterwards (they are still parked, waiting
    # on their queue, so nothing else can be holding them).  One that is still
    # busy ends instead of parking.
    monkeypatch.setattr(state, "_MAX_IDLE_WORKERS", 0)
    with state._IDLE_WORKERS_LOCK:
        parked = list(state._IDLE_WORKERS)
        state._IDLE_WORKERS.clear()
    try:
        for _ in range(state.BULK_CALL_SLOTS):
            with pytest.raises(RuntimeError, match="cannot spawn"):
                await backend.list_records("runs/j")
    finally:
        state.threading.Thread = original
        with state._IDLE_WORKERS_LOCK:
            state._IDLE_WORKERS.extend(parked)

    assert not backend._busy
    # the slots were returned: a normal op still completes afterwards.
    async with asyncio.timeout(5):
        assert await backend.derive_max("runs/j", "ts") is None


async def test_a_read_that_waits_for_a_worker_is_not_reading(fs_backend):
    answers = threading.Event()
    others = [
        asyncio.create_task(fs_backend._call("other", answers.wait, 30))
        for _ in range(state.BULK_CALL_SLOTS)
    ]
    try:
        await asyncio.sleep(0)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(fs_backend.list_records("runs/j"), 0.05)
        assert not fs_backend.is_busy("list", "runs/j")
    finally:
        answers.set()
        await asyncio.gather(*others)


def test_replace_windows_retry_loop_forced(tmp_path, monkeypatch):
    # Drive the Windows sharing-violation retry loop of _replace on a
    # non-Windows host by forcing IS_WINDOWS: a transient PermissionError is
    # retried and then succeeds; a persistent one exhausts and re-raises.
    monkeypatch.setattr(state, "IS_WINDOWS", True)
    monkeypatch.setattr(state.time, "sleep", lambda _s: None)

    src = tmp_path / "src"
    src.write_text("payload")
    dest = tmp_path / "dest"
    real_replace = os.replace
    calls = {"n": 0}

    def flaky(a, b):
        calls["n"] += 1
        if calls["n"] < 3:
            raise PermissionError("sharing violation")
        return real_replace(a, b)

    monkeypatch.setattr(state.os, "replace", flaky)
    FilesystemStateBackend._replace(str(src), str(dest))
    assert dest.read_text() == "payload"
    assert calls["n"] == 3

    def always(a, b):
        raise PermissionError("held forever")

    monkeypatch.setattr(state.os, "replace", always)
    with pytest.raises(PermissionError):
        FilesystemStateBackend._replace("a", "b")


def test_unlink_windows_retry_loop_forced(tmp_path, monkeypatch):
    # The delete-side twin: _unlink's Windows retry loop, forced on Linux.
    monkeypatch.setattr(state, "IS_WINDOWS", True)
    monkeypatch.setattr(state.time, "sleep", lambda _s: None)

    victim = tmp_path / "victim"
    victim.write_text("bye")
    real_unlink = os.unlink
    calls = {"n": 0}

    def flaky(p):
        calls["n"] += 1
        if calls["n"] < 2:
            raise PermissionError("sharing violation")
        return real_unlink(p)

    monkeypatch.setattr(state.os, "unlink", flaky)
    FilesystemStateBackend._unlink(str(victim))
    assert not victim.exists()

    def always(p):
        raise PermissionError("held forever")

    monkeypatch.setattr(state.os, "unlink", always)
    with pytest.raises(PermissionError):
        FilesystemStateBackend._unlink("nope")


def test_makedirs_durable_walk_breaks_at_self_referential_root(
    tmp_path, monkeypatch
):
    # Force the walk-up loop to reach a self-referential root (dirname(cur) ==
    # cur) so its ``break`` fires before makedirs raises for the unreachable
    # ancestor.  The whole ancestor chain, up to and including the filesystem
    # root the walk converges on, is reported absent; makedirs then raises.
    # The root is derived from the path itself, so this resolves identically
    # on POSIX ("/") and Windows (a drive root such as "C:\\").
    backend = _backend(tmp_path)
    target = os.path.join(str(tmp_path), "no_such_root", "a", "b")

    chain = set()
    cur = os.path.abspath(target)
    while True:
        chain.add(cur)
        parent = os.path.dirname(cur)
        if parent == cur:
            break
        cur = parent

    real_isdir = os.path.isdir

    def isdir(p):
        return False if os.path.abspath(str(p)) in chain else real_isdir(p)

    def boom(*a, **k):
        raise OSError("unreachable ancestor")

    monkeypatch.setattr(os.path, "isdir", isdir)
    monkeypatch.setattr(os, "makedirs", boom)
    with pytest.raises(OSError):
        backend._makedirs_durable(target)


async def test_prune_tolerates_unlink_oserror(fs_backend, monkeypatch):
    # A prune whose individual unlink races another node (or a Windows
    # sharing hold) swallows the OSError and simply reports fewer deletes.
    backend = fs_backend
    for i in range(3):
        await backend.append_record("runs/p", {"n": i})
    stream_dir = backend._stream_dir("runs/p")
    names = [
        os.path.join(stream_dir, n)
        for n in os.listdir(stream_dir)
        if n.endswith(".json")
    ]
    _os_raiser(monkeypatch, "unlink", names)
    # keep=1 would delete two records, but every unlink raises: none counted.
    assert await backend.prune_records("runs/p", keep=1) == 0


async def test_locked_reopens_on_ghost_inode(fs_backend, monkeypatch):
    # After winning the flock, _locked re-verifies the path still names the
    # locked inode; when the identity stat cannot be taken (a ghost inode
    # reclaimed underneath a waiter) it re-opens and contends afresh.
    backend = fs_backend
    lock_path = os.path.join(backend.base, state.LEASES_DIR, "ghost.lock")
    _os_one_shot(monkeypatch, "stat", lock_path)
    # the first samestat's os.stat raises -> loop retries and then acquires.
    with backend._locked(lock_path):
        pass
    assert os.path.exists(lock_path)


async def test_locked_touch_without_fd_utime_support(fs_backend, monkeypatch):
    # On a platform whose os.utime cannot take a file descriptor, the
    # touch=True path refreshes the lock's mtime by PATH instead.
    backend = fs_backend
    lock_path = os.path.join(backend.base, state.LEASES_DIR, "touch.lock")
    monkeypatch.setattr(os, "supports_fd", set())
    with backend._locked(lock_path, touch=True):
        pass
    assert os.path.exists(lock_path)


async def test_locked_bootstrap_write_loss_is_not_an_error(
    fs_backend, monkeypatch
):
    # Two contenders can both open a FRESH lock file and observe size 0;
    # the first writes the bootstrap byte and takes the byte-range lock,
    # and on Windows the loser's own write then lands on the locked range
    # and fails with EACCES (PermissionError).  The loser must fall
    # through and contend on the lock like any other second-comer, not
    # blow PermissionError out of the state op (it escaped acquire_lease
    # and killed a whole retry-claim pass).  Simulated on every platform:
    # the fake write installs the rival's byte and raises what the
    # Windows kernel would.
    backend = fs_backend
    lock_path = os.path.join(backend.base, state.LEASES_DIR, "race.lock")
    real_write = os.write

    def _rival_won(fdesc, data):
        try:
            ours = os.path.samestat(os.fstat(fdesc), os.stat(lock_path))
        except OSError:
            ours = False
        if not ours:
            return real_write(fdesc, data)
        real_write(fdesc, b"\0")  # the rival's byte, already on disk
        raise PermissionError(13, "byte range held by the rival")

    monkeypatch.setattr(os, "write", _rival_won)
    entered = False
    with backend._locked(lock_path):
        entered = True
    assert entered


async def test_locked_bootstrap_write_race_real_byte_lock(
    fs_backend_factory, monkeypatch
):
    if not state.IS_WINDOWS:
        pytest.skip("msvcrt byte-range lock semantics are Windows-only")
    import msvcrt

    # The same race against the real kernel: a rival holds the locked
    # bootstrap byte while our first fstat still reports the empty file
    # the loser saw before the rival won (the stale observation that
    # makes it attempt the write).  The write fails with the genuine
    # EACCES; _locked must wait the rival out and acquire, not raise.
    backend = await fs_backend_factory()
    lock_path = os.path.join(backend.base, state.LEASES_DIR, "kernel.lock")
    os.makedirs(os.path.dirname(lock_path), exist_ok=True)
    rival = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    os.write(rival, b"\0")
    os.lseek(rival, 0, os.SEEK_SET)
    msvcrt.locking(rival, msvcrt.LK_NBLCK, 1)
    real_fstat = os.fstat
    lied = {"done": False}

    def _stale_fstat(fdesc):
        result = real_fstat(fdesc)
        if not lied["done"]:
            try:
                ours = os.path.samestat(result, os.stat(lock_path))
            except OSError:
                ours = False
            if ours:
                lied["done"] = True
                values = list(result)
                values[6] = 0  # st_size as the loser saw it pre-race
                return os.stat_result(tuple(values))
        return result

    monkeypatch.setattr(os, "fstat", _stale_fstat)

    def _release():
        time.sleep(0.3)
        os.lseek(rival, 0, os.SEEK_SET)
        msvcrt.locking(rival, msvcrt.LK_UNLCK, 1)
        os.close(rival)

    releaser = threading.Thread(target=_release)
    releaser.start()
    entered = False
    try:
        with backend._locked(lock_path):
            entered = True
    finally:
        releaser.join()
    assert entered


async def test_gc_keeps_stream_when_listdir_fails(fs_backend, monkeypatch):
    # A managed candidate stream whose directory cannot be listed (a
    # transient I/O error mid-sweep) is kept, never partially collected.
    backend = fs_backend
    now = time.time()
    monkeypatch.setattr(state, "_now", lambda: now + 30 * 86400.0)
    await backend.append_record("runs/unreadable", {"x": 1})
    stream_dir = backend._stream_dir("runs/unreadable")
    _os_raiser(monkeypatch, "listdir", [stream_dir])
    result = await backend.collect_garbage(
        keep={"runs/": set()}, grace=7 * 86400.0
    )
    assert result["streams_removed"] == 0
    assert os.path.isdir(stream_dir)


async def test_gc_empty_stream_dir_vanishing_mid_scan_is_kept(
    fs_backend, monkeypatch
):
    # An empty managed dir whose stat fails (it was rmdir'd between the
    # listing and the age check) is treated as brand new (newest == +inf)
    # and kept, not deleted on sight.
    backend = fs_backend
    now = time.time()
    monkeypatch.setattr(state, "_now", lambda: now + 30 * 86400.0)
    stream_dir = backend._stream_dir("runs/ghost")
    os.makedirs(stream_dir, exist_ok=True)
    target = os.path.abspath(stream_dir)
    real_listdir = os.listdir

    def vanishing_listdir(path, *a, **k):
        if os.path.abspath(str(path)) == target:
            result = real_listdir(path, *a, **k)
            # empty listing, then the dir disappears before its stat.
            try:
                os.rmdir(path)
            except OSError:
                pass
            return result
        return real_listdir(path, *a, **k)

    monkeypatch.setattr(os, "listdir", vanishing_listdir)
    result = await backend.collect_garbage(
        keep={"runs/": set()}, grace=7 * 86400.0
    )
    assert result["streams_removed"] == 0


async def test_lease_dead_past_grace_false_when_read_returns_none(
    fs_backend, monkeypatch
):
    # The dead-past-grace judge returns False (never reclaim) when the lease
    # stats fine but reads back positively absent -- an ambiguous state that
    # must not be classified as safely dead.
    backend = fs_backend
    lease_path = os.path.join(backend.base, state.LEASES_DIR, "x.lease")
    with open(lease_path, "wb") as fobj:
        fobj.write(b"{}")
    monkeypatch.setattr(backend, "_read_lease_file", lambda *a, **k: None)
    assert (
        backend._lease_dead_past_grace(lease_path, time.time() + 100) is False
    )


async def test_gc_leases_rejudge_keeps_revived_lease(fs_backend, monkeypatch):
    # An ephemeral lease that passes the cheap pre-check but is re-judged
    # NOT-dead under the lock (a concurrent re-acquire revived it) is left
    # untouched.
    backend = fs_backend
    lease = await backend.acquire_lease("dagadvance/d/r", "A", ttl=10.0)
    assert lease is not None
    _lock, lease_path = backend._lease_paths("dagadvance/d/r")

    verdicts = iter([True, False])
    monkeypatch.setattr(
        backend,
        "_lease_dead_past_grace",
        lambda *a, **k: next(verdicts, False),
    )
    r = await backend.collect_garbage(
        keep={}, grace=3600.0, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert r["leases_removed"] == 0
    assert os.path.exists(lease_path)


async def test_gc_leases_windows_post_release_unlink(fs_backend, monkeypatch):
    # On Windows the dead ephemeral lease's .lock sibling is unlinked AFTER
    # releasing the flock (own handle closed), best-effort.
    backend = fs_backend
    t0 = time.time()
    clock = {"t": t0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    lease = await backend.acquire_lease("dagadvance/d/w", "A", ttl=10.0)
    assert lease is not None
    lock_path, lease_path = backend._lease_paths("dagadvance/d/w")

    monkeypatch.setattr(state, "IS_WINDOWS", True)
    clock["t"] = t0 + 3600.0 + 120.0
    r = await backend.collect_garbage(
        keep={}, grace=3600.0, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert r["leases_removed"] == 1
    assert not os.path.exists(lease_path)
    assert not os.path.exists(lock_path)


async def test_gc_orphan_locks_skips_unreadable_namespace(
    fs_backend, monkeypatch
):
    # The orphan-lock sweep skips a document namespace directory it cannot
    # list rather than crashing the whole pass.
    backend = fs_backend
    await backend.mutate_document("kv/ns", "k", lambda _c: ({"v": 1}, None))
    ns_dir = os.path.dirname(backend._doc_paths("kv/ns", "k")[0])
    _os_raiser(monkeypatch, "listdir", [ns_dir])
    # must not raise; the (unlistable) namespace simply contributes nothing.
    r = await backend.collect_garbage(keep={}, grace=3600.0)
    assert r["locks_removed"] == 0


async def test_reclaim_idle_lock_absent_lock_is_noop(fs_backend):
    # A .lock whose stat fails (already gone / unreadable) cannot be
    # classified, so it is not reclaimed.
    backend = fs_backend
    missing = os.path.join(backend.base, state.LEASES_DIR, "vanished.lock")
    sibling = os.path.join(backend.base, state.LEASES_DIR, "vanished.lease")
    assert (
        backend._reclaim_idle_lock_sync(
            missing, sibling, time.time(), False
        )
        is False
    )


async def test_reclaim_idle_lock_rejudge_touched_under_lock(
    fs_backend, monkeypatch
):
    # Under the flock the lock's mtime is re-read; a concurrent acquire that
    # just touched it (mtime now past the cutoff) aborts the reclaim.
    backend = fs_backend
    now = time.time()
    lock_path = os.path.join(backend.base, state.LEASES_DIR, "touched.lock")
    sibling = os.path.join(backend.base, state.LEASES_DIR, "touched.lease")
    with open(lock_path, "wb") as fobj:
        fobj.write(b"\0")
    os.utime(lock_path, (now - 1000.0, now - 1000.0))

    def touch(path):
        os.utime(path, (now + 1000.0, now + 1000.0))

    monkeypatch.setattr(
        backend, "_locked", lambda p, **k: _DummyLock(p, touch)
    )
    assert (
        backend._reclaim_idle_lock_sync(lock_path, sibling, now, False)
        is False
    )
    assert os.path.exists(lock_path)


async def test_reclaim_idle_lock_vanishes_under_lock(fs_backend, monkeypatch):
    # Under the flock the lock's re-stat can fail (it vanished): abort.
    backend = fs_backend
    now = time.time()
    lock_path = os.path.join(backend.base, state.LEASES_DIR, "gone.lock")
    sibling = os.path.join(backend.base, state.LEASES_DIR, "gone.lease")
    with open(lock_path, "wb") as fobj:
        fobj.write(b"\0")
    os.utime(lock_path, (now - 1000.0, now - 1000.0))

    def remove(path):
        os.unlink(path)

    monkeypatch.setattr(
        backend, "_locked", lambda p, **k: _DummyLock(p, remove)
    )
    assert (
        backend._reclaim_idle_lock_sync(lock_path, sibling, now, False)
        is False
    )


async def test_reclaim_idle_lock_sibling_reappears_under_lock(
    fs_backend, monkeypatch
):
    # Under the flock the sibling data file is re-checked; if a concurrent
    # actor re-created it, the lock is no longer orphaned: abort.
    backend = fs_backend
    now = time.time()
    lock_path = os.path.join(backend.base, state.LEASES_DIR, "resurrect.lock")
    sibling = os.path.join(backend.base, state.LEASES_DIR, "resurrect.lease")
    with open(lock_path, "wb") as fobj:
        fobj.write(b"\0")
    os.utime(lock_path, (now - 1000.0, now - 1000.0))

    def recreate_sibling(_path):
        with open(sibling, "wb") as fobj:
            fobj.write(b"\0")

    monkeypatch.setattr(
        backend, "_locked", lambda p, **k: _DummyLock(p, recreate_sibling)
    )
    assert (
        backend._reclaim_idle_lock_sync(lock_path, sibling, now, False)
        is False
    )
    assert os.path.exists(lock_path)


async def test_reclaim_idle_lock_windows_post_release_unlink(
    fs_backend, monkeypatch
):
    # On Windows the reclaim's unlink happens AFTER the flock is released,
    # best-effort, and still reports the lock reclaimed.
    backend = fs_backend
    now = time.time()
    lock_path = os.path.join(backend.base, state.LEASES_DIR, "winlock.lock")
    sibling = os.path.join(backend.base, state.LEASES_DIR, "winlock.lease")
    with open(lock_path, "wb") as fobj:
        fobj.write(b"\0")
    os.utime(lock_path, (now - 1000.0, now - 1000.0))
    monkeypatch.setattr(state, "IS_WINDOWS", True)
    assert (
        backend._reclaim_idle_lock_sync(lock_path, sibling, now, False)
        is True
    )
    assert not os.path.exists(lock_path)


async def test_sweep_dir_tolerates_unlink_oserror(fs_backend, monkeypatch):
    # _sweep_dir_sync swallows a per-file OSError (a racing delete / hold)
    # and moves on rather than aborting the whole sweep.
    backend = fs_backend
    sweep_dir = os.path.join(backend.base, state.TMP_DIR)
    os.makedirs(sweep_dir, exist_ok=True)
    aged = os.path.join(sweep_dir, "aged.tmp")
    with open(aged, "wb") as fobj:
        fobj.write(b"x")
    old = time.time() - 10000.0
    os.utime(aged, (old, old))
    _os_raiser(monkeypatch, "unlink", [aged])
    # the unlink raises and is swallowed: nothing counted, file survives.
    assert backend._sweep_dir_sync(sweep_dir, time.time(), False) == 0
    assert os.path.exists(aged)


async def test_migrate_skips_unreadable_stream_dir(fs_backend, monkeypatch):
    # migrate_schema skips a stream directory it cannot list rather than
    # failing the whole migration pass.  A convertible legacy record sits in
    # the unlistable stream: because the stream is skipped it is never read,
    # so nothing is converted (proving the skip, not a silent read).
    backend = fs_backend
    monkeypatch.setitem(
        state.RECORD_MIGRATIONS, "v0", lambda data: {"outcome": "x"}
    )
    _write_raw_record(
        backend,
        "runs/m",
        "00000000000000000001-old-000000000001.json",
        {"schemaVersion": "v0", "data": {"result": "ok"}},
    )
    stream_dir = backend._stream_dir("runs/m")
    _os_raiser(monkeypatch, "listdir", [stream_dir])
    result = await backend.migrate_schema()
    # the unlistable stream is skipped: its convertible record is untouched.
    assert result["converted"] == 0
    assert result["unreadable"] == 0


async def test_blob_sweep_tolerates_unlink_oserror(fs_backend, monkeypatch):
    # An aged, unreferenced blob whose unlink raises is left in place and
    # not counted; the sweep does not abort.
    backend = fs_backend
    digest = await backend.put_blob(b"orphaned-artifact")
    blob_path = backend._blob_path(digest)
    old = time.time() - 10000.0
    os.utime(blob_path, (old, old))
    _os_raiser(monkeypatch, "unlink", [blob_path])
    assert await backend.sweep_orphan_blobs(set(), 3600.0) == 0
    assert await backend.get_blob(digest) == b"orphaned-artifact"


async def test_inventory_skips_unreadable_stream_node(fs_backend, monkeypatch):
    # The inventory walk skips a stream directory it cannot list rather than
    # failing the whole snapshot.
    backend = fs_backend
    await backend.append_record("runs/inv", {"x": 1})
    stream_dir = backend._stream_dir("runs/inv")
    _os_raiser(monkeypatch, "listdir", [stream_dir])
    inv = await backend.inventory()
    # the unreadable node drops out of the grouping; the snapshot returns.
    assert inv["enumerable"] is True
    assert "runs" not in inv["records"]


async def test_inventory_tolerates_lease_read_exception(
    fs_backend, monkeypatch
):
    # A lease file that raises on read during the inventory walk is observed
    # best-effort (None) and skipped, never crashing the snapshot.
    backend = fs_backend
    lease = await backend.acquire_lease("leader", "node-a", ttl=30.0)
    assert lease is not None

    def _boom(*_a, **_k):
        raise RuntimeError("lease read blew up")

    monkeypatch.setattr(backend, "_read_lease_file", _boom)
    inv = await backend.inventory()
    assert inv["leases"] == []


# =====================================================================
# Adversarial-review hardening of cronstable.state
# (formerly tests/test_state_hardening.py; merged per finding B18,
# rationale below kept verbatim from that module's docstring)
# =====================================================================
# Regression tests for the adversarial-review hardening of cronstable.state.
#
# Each test pins a CONFIRMED bug fixed in the hardening pass; if a fix
# regresses, the matching test fails.  Covered invariants:
#
# * record ids stay unique when several worker threads append at once (the
#   ``_seq`` counter is now behind a lock);
# * lease fences are monotonic for the life of the store, across release and
#   expiry (release marks the lease expired in place, never deletes it);
# * an unreadable lease file fails CLOSED on the locked paths and stays
#   best-effort on the unlocked observer;
# * poison record CONTENT is quarantined while transient I/O errors are not;
# * a failed atomic write never leaks its temp file;
# * two backend instances over one mount (the shared-mount deployment) keep a
#   coherent, non-colliding ledger;
# * ``~`` in ``state.path`` means the home directory, not a literal ``~``
#   directory under the daemon's CWD;
# * length-truncated stream tokens round-trip through ``list_stream_names``
#   via the logical-name sidecar, and a legacy truncated dir without one is
#   skipped/kept -- never returned garbled or collected;
# * garbage collection reclaims ONLY the ephemeral per-run lease classes
#   (``dagadvance/``) once provably dead past the whole grace window --
#   never slot/retry-claim/election leases, whose fences persist in durable
#   slot cancel records -- and sweeps orphaned ``.lock`` side-files (a
#   deleted document's, a bare lease lock's) only once idle past the grace,
#   while ``delete_document`` itself never unlinks the ``.lock`` (an eager
#   unlink split the document mutex across nodes on NFS);
# * stream/document-namespace enumeration reports hidden (unnameable)
#   entries, the orphan-blob sweep's age guard keeps young payloads, and a
#   dedupe re-put re-arms that guard -- the KEEP biases the blob sweep
#   builds on;
# * the document delete path rides out Windows sharing violations like the
#   replace-write path does;
# * stream/document-namespace enumeration decodes a lone-surrogate name
#   exactly (the surrogatepass inverse of ``_fs_safe``), and a token that
#   cannot round-trip is reported through ``complete``, never returned
#   garbled;
# * record filenames stay monotonic per stream across a backward wall-clock
#   step, so the amortised prune never deletes the just-written record and
#   the derive_max watermark never hides it.
#
# No tight wall-clock timing anywhere: lease expiry is driven by
# monkeypatching ``cronstable.state._now`` (the one time source), so
# nothing here depends on the coarse Windows clock.


# --- 1: record-id uniqueness under thread concurrency ----------------------


async def test_append_sync_ids_unique_under_thread_contention(
    fs_backend, monkeypatch
):
    # The sync halves run on daemon worker threads, several of which can be
    # in flight at once (two jobs finishing together each schedule an
    # append).  Before the fix `self._seq += 1` was an unlocked read-modify-
    # write; two threads could interleave it, and a duplicated seq plus the
    # coarse Windows clock meant a duplicated record id -- one record
    # silently clobbering another via the atomic rename.
    backend = fs_backend
    # Freeze the clock: the record id is "<epoch>-<instance>-<seq>", so with
    # a frozen epoch (and a single instance) uniqueness rests ENTIRELY on
    # the locked counter, making a seq race a deterministic id collision
    # instead of a needs-the-right-millisecond one.
    monkeypatch.setattr(state, "_now", lambda: 1000.0)
    n_threads, per_thread = 8, 50
    buckets = [[] for _ in range(n_threads)]
    errors = []

    def worker(bucket):
        try:
            for i in range(per_thread):
                bucket.append(backend._append_sync("s", {"i": i}))
        except BaseException as ex:  # noqa: BLE001 - relayed to the test
            errors.append(ex)

    threads = [
        threading.Thread(target=worker, args=(buckets[t],))
        for t in range(n_threads)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    ids = [rid for bucket in buckets for rid in bucket]
    assert len(ids) == n_threads * per_thread
    # every id unique: a duplicate means one record overwrote another.
    assert len(set(ids)) == n_threads * per_thread
    got = await backend.list_records("s")
    assert len(got) == n_threads * per_thread


# --- 2: lease fence monotonicity ------------------------------------------


async def test_fence_monotonic_across_release(fs_backend):
    # Release used to unlink the lease file -- the fence counter's only home
    # -- so the next acquire restarted at fence=1, re-issuing a fence value
    # already handed out and defeating stale-writer detection.  Release now
    # marks the lease expired IN PLACE, so the counter survives.
    backend = fs_backend
    a = await backend.acquire_lease("L", "A", ttl=30)
    assert a is not None and a.fence == 1
    await backend.release_lease(a)
    b = await backend.acquire_lease("L", "B", ttl=30)
    assert b is not None and b.holder == "B"
    assert b.fence > a.fence  # regression: reset to 1 after release
    assert b.fence == 2


async def test_fence_bumps_on_expiry_and_stale_renew_denied(
    fs_backend, monkeypatch
):
    backend = fs_backend
    # drive expiry through the module's one time source instead of real
    # sleeps: deterministic on the coarse Windows clock.
    clock = {"t": 1000.0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    a = await backend.acquire_lease("L", "A", ttl=5)  # expires at 1005
    assert a is not None and a.fence == 1
    clock["t"] = 1010.0  # past expiry
    b = await backend.acquire_lease("L", "B", ttl=5)
    assert b is not None and b.holder == "B"
    assert b.fence == a.fence + 1  # takeover must bump the fence
    # A's renew with its stale lease is fenced off, not honoured.
    assert await backend.renew_lease(a, ttl=5) is None


# --- 3: unreadable lease fails closed --------------------------------------


async def test_corrupt_lease_fails_closed_on_acquire(fs_backend):
    # An unreadable lease is not a FREE lease.  Before the fix a corrupt (or
    # transiently unreadable) lease file read as "no lease", letting an
    # acquirer steal a possibly-valid lease from its live holder with a
    # reset fence=1.  The locked paths must deny instead.
    backend = fs_backend
    _lock_path, lease_path = backend._lease_paths("L")
    os.makedirs(os.path.dirname(lease_path), exist_ok=True)
    with open(lease_path, "w") as fobj:
        fobj.write("{definitely not json")
    assert await backend.acquire_lease("L", "H", ttl=30) is None
    # the unlocked observer stays best-effort: None, never an exception.
    assert await backend.read_lease("L") is None


# --- 4: release keeps the file, observers see it as free -------------------


async def test_release_marks_expired_in_place_keeps_file(fs_backend):
    backend = fs_backend
    lease = await backend.acquire_lease("L", "A", ttl=30)
    assert lease is not None
    await backend.release_lease(lease)
    # observers must see "nobody holds it" after a release...
    assert await backend.read_lease("L") is None
    # ...but the file must still exist: it is what preserves the fence
    # counter across release/re-acquire cycles (see the monotonicity test).
    _lock_path, lease_path = backend._lease_paths("L")
    assert os.path.exists(lease_path)
    with open(lease_path, "rb") as fobj:
        on_disk = json.loads(fobj.read())
    assert on_disk["expiresAt"] == 0.0


# --- 5: _read_record error taxonomy ----------------------------------------


async def test_invalid_json_record_is_quarantined(fs_backend):
    # Bad CONTENT (truncated JSON from a crash mid-write on a store without
    # atomic rename) is the record's fault: quarantine it so one poison
    # object can never brick every later read of the stream.
    backend = fs_backend
    await backend.append_record("s", {"good": True})
    stream_dir = backend._stream_dir("s")
    with open(os.path.join(stream_dir, "00000-bad.json"), "w") as fobj:
        fobj.write("{not json")
    assert await backend.list_records("s") == [{"good": True}]
    assert "00000-bad.json" not in os.listdir(stream_dir)
    quarantine = os.path.join(backend.base, "quarantine")
    assert any(n.startswith("00000-bad.json") for n in os.listdir(quarantine))


async def test_deeply_nested_json_record_is_quarantined(fs_backend):
    # A hostile >1000-deep nesting makes json.loads raise RecursionError,
    # which is NOT an OSError or ValueError: before the fix it escaped the
    # except clauses and crashed whichever caller was reading the stream.
    # Content poison must be caught and quarantined like any bad record.
    backend = fs_backend
    await backend.append_record("s", {"ok": 1})
    stream_dir = backend._stream_dir("s")
    bomb = "[" * 1300 + "]" * 1300
    with open(os.path.join(stream_dir, "00000-deep.json"), "w") as fobj:
        fobj.write(bomb)
    got = await backend.list_records("s")  # must not raise
    assert got == [{"ok": 1}]
    assert "00000-deep.json" not in os.listdir(stream_dir)
    quarantine = os.path.join(backend.base, "quarantine")
    assert any(n.startswith("00000-deep.json") for n in os.listdir(quarantine))


async def test_transient_read_error_skips_but_never_quarantines(
    fs_backend, monkeypatch
):
    # A transient I/O error (an NFS blip, an AV scanner's momentary hold) is
    # the ENVIRONMENT's fault, not the record's.  Quarantining on it would
    # eject perfectly valid history -- and regress the derived watermark --
    # on every store hiccup.  The read must skip the record for this pass
    # and leave the file in place.
    backend = fs_backend
    await backend.append_record("s", {"i": 0})
    await backend.append_record("s", {"i": 1})
    stream_dir = backend._stream_dir("s")
    names = sorted(n for n in os.listdir(stream_dir) if n.endswith(".json"))
    victim = os.path.normpath(os.path.join(stream_dir, names[0]))
    real_open = open
    failing = {"on": True}

    def flaky_open(path, *args, **kwargs):
        if failing["on"] and os.path.normpath(str(path)) == victim:
            raise PermissionError(13, "transient hold", str(path))
        return real_open(path, *args, **kwargs)

    # shadow the module's open, the same seam tests/test_state.py patches.
    monkeypatch.setattr(state, "open", flaky_open, raising=False)
    got = await backend.list_records("s")
    assert [r["i"] for r in got] == [1]  # unreadable one skipped
    # still in the stream (NOT quarantined), and quarantine stays empty.
    assert names[0] in os.listdir(stream_dir)
    assert os.listdir(os.path.join(backend.base, "quarantine")) == []
    # once the blip clears the record is readable again, proving the file
    # was left fully intact.
    failing["on"] = False
    assert [r["i"] for r in await backend.list_records("s")] == [0, 1]


# --- 6: atomic-write temp-file hygiene --------------------------------------


async def test_failed_replace_leaves_no_tmp_files(fs_backend, monkeypatch):
    # A failed rename must not strand its temp file: on a long-lived store
    # leaked w-*.tmp files accumulate forever (and on a shared mount every
    # node's leaks pile into the same directory).
    backend = fs_backend

    def boom(*args):
        raise OSError("simulated rename failure")

    monkeypatch.setattr(
        state.FilesystemStateBackend, "_replace", staticmethod(boom)
    )
    with pytest.raises(OSError, match="simulated rename failure"):
        await backend.append_record("s", {"i": 0})
    tmp_dir = os.path.join(backend.base, "tmp")
    assert [n for n in os.listdir(tmp_dir) if n.endswith(".tmp")] == []
    # and the half-written record never became visible either.
    monkeypatch.undo()
    assert await backend.list_records("s") == []


# --- 7: two instances over one mount (shared-mount simulation) --------------


async def test_two_instances_share_one_ledger(fs_backend_factory):
    # The shared-mount deployment: two processes (here: two backend
    # instances) over the SAME store and namespace.  Ids must never collide
    # (each instance mixes its own random `_instance` token into every
    # filename), reads must see the union, and the derived cursor must be
    # the true max regardless of which node wrote it.
    b1 = await fs_backend_factory()
    b2 = await fs_backend_factory()
    assert b1._instance != b2._instance
    stream = "runs/shared-job"
    ids = []
    for i in range(5):  # interleaved appends, as two live nodes produce
        ids.append(
            await b1.append_record(stream, {"finished_at": 2 * i, "n": 1})
        )
        ids.append(
            await b2.append_record(stream, {"finished_at": 2 * i + 1, "n": 2})
        )
    assert len(set(ids)) == 10  # no cross-instance id collision
    seen1 = await b1.list_records(stream)
    seen2 = await b2.list_records(stream)
    assert len(seen1) == len(seen2) == 10
    union = {(r["n"], r["finished_at"]) for r in seen1}
    assert union == {(r["n"], r["finished_at"]) for r in seen2}
    assert {r["n"] for r in seen1} == {1, 2}  # both writers visible
    # the max (9) was written by node 2 but must be derived identically
    # from either node -- order-independent, never last-writer-wins.
    assert await b1.derive_max(stream, "finished_at") == 9
    assert await b2.derive_max(stream, "finished_at") == 9
    # one node prunes while the other lists: neither may raise.  The racing
    # list may observe any prefix of the deletes; only convergence matters.
    removed, racing = await asyncio.gather(
        b1.prune_records(stream, keep=3),
        b2.list_records(stream),
    )
    assert 3 <= len(racing) <= 10
    # a Windows lister can transiently hold a record open, making prune's
    # unlink of that one file fail (silently skipped by design); a second
    # pass after the reader finished sweeps any such straggler.
    swept = await b1.prune_records(stream, keep=3)
    assert removed + swept == 7
    assert len(await b1.list_records(stream)) == 3
    assert len(await b2.list_records(stream)) == 3


# --- 8: ~ expansion ----------------------------------------------------------


def test_tilde_path_expands_to_home():
    # `path: ~/state` must mean the home directory: before the fix the raw
    # "~" went through abspath, creating a literal "~" directory under
    # whatever CWD the daemon started in.  Construction only -- no start(),
    # so nothing is created under the real home.
    backend = _backend("~/some-cronstable-test-path")
    home = os.path.expanduser("~")
    expected = os.path.abspath(os.path.join(home, "some-cronstable-test-path"))
    assert backend.root == expected
    assert backend.root.startswith(home)


# --- 9: renew cannot resurrect a released lease -----------------------------


async def test_renew_after_release_is_denied(fs_backend):
    # Release marks the lease expired in place with the SAME holder+fence
    # (that is what keeps the fence monotonic), so a renew that checks only
    # holder+fence would still match and silently un-release it -- an
    # in-flight renew loop racing shutdown would resurrect the lease and
    # block other nodes for a full TTL after a clean release.
    backend = fs_backend
    lease = await backend.acquire_lease("leader", "node-a", 30.0)
    assert lease is not None
    await backend.release_lease(lease)
    assert await backend.read_lease("leader") is None
    assert await backend.renew_lease(lease, 30.0) is None
    # ...and the lease is genuinely still free for the next holder, with a
    # bumped fence.
    lease2 = await backend.acquire_lease("leader", "node-b", 30.0)
    assert lease2 is not None
    assert lease2.fence > lease.fence


# --- 10: a failed lease write denies instead of raising ----------------------


async def test_lease_write_failure_denies_instead_of_raising(
    fs_backend, monkeypatch
):
    # On Windows a reader/AV holding the .lease file open past the replace
    # retries surfaces PermissionError from the write; the lease API must
    # translate that into a clean denial (fail closed), never an exception
    # escaping acquire/renew to its caller.
    backend = fs_backend
    lease = await backend.acquire_lease("leader", "node-a", 30.0)
    assert lease is not None

    def boom(path, obj, *, durable=True):
        raise PermissionError(5, "sharing violation", path)

    monkeypatch.setattr(backend, "_write_lease_file", boom)
    assert await backend.renew_lease(lease, 30.0) is None
    monkeypatch.setattr(
        state, "_now", lambda: lease.expires_at + 1.0
    )  # expire it
    assert await backend.acquire_lease("leader", "node-b", 30.0) is None


# --- 11: truncated stream tokens round-trip through list_stream_names -------


async def test_list_stream_names_roundtrips_truncated_tokens(fs_backend):
    # _fs_safe truncates a >_FS_SAFE_MAX token to head + "%." + digest, and
    # unquote()ing that token back produced a GARBLED name that re-encoded
    # to a DIFFERENT token: a host with a long (or multibyte -- 9 encoded
    # chars per CJK char) hostname had its manifest stream invisible to
    # every GC keep-set builder, and its jobs' durable state was collected
    # as garbage.  The name sidecar written on append must make every
    # returned name round-trip exactly to its on-disk token.
    backend = fs_backend
    long_ascii = "manifests/" + "H" * 140  # uppercase: 3 encoded chars each
    multibyte = "manifests/" + "主机" * 20  # a CJK hostname
    plain = "manifests/plain-host"
    for stream in (long_ascii, multibyte, plain):
        await backend.append_record(stream, {"x": 1})
    names = await backend.list_stream_names("manifests/")
    assert set(names) == {long_ascii, multibyte, plain}
    # the property under test: _fs_safe over every returned name reproduces
    # exactly the set of on-disk stream tokens (nothing garbled, nothing
    # skipped), so keep-sets built from these names protect the real dirs.
    records_root = os.path.join(backend.base, "records")
    prefix_token = state._fs_safe_fragment("manifests/")
    on_disk = {
        t for t in os.listdir(records_root) if t.startswith(prefix_token)
    }
    assert {state._fs_safe(n) for n in names} == on_disk
    # and each name feeds straight back into a record read, the exact call
    # the GC keep-set builders make.
    for name in names:
        assert await backend.list_records(name) == [{"x": 1}]


async def test_gc_keeps_legacy_truncated_stream_and_skips_its_name(
    fs_backend, monkeypatch
):
    # A store written BEFORE the sidecar existed: a truncated dir's logical
    # name is unrecoverable, so enumeration must SKIP it (never return a
    # garbled, non-round-tripping name) and GC must treat it as
    # unclassifiable (keep) -- until an append lands the sidecar and makes
    # it classifiable again.
    backend = fs_backend
    clock = {"t": 1000.0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    long_job = "runs/" + "J" * 200
    await backend.append_record(long_job, {"x": 1})
    stream_dir = backend._stream_dir(long_job)
    # simulate the legacy dir by removing the sidecar the append wrote.
    os.unlink(os.path.join(stream_dir, state._STREAM_NAME_SIDECAR))
    assert await backend.list_stream_names("runs/") == []
    # aged far past the grace and unreferenced: still KEPT, because its
    # absence from the keep map proves nothing (the builder never saw it).
    clock["t"] = 1000.0 + 8 * 86400.0
    result = await backend.collect_garbage(
        keep={"runs/": set()}, grace=7 * 86400.0
    )
    assert result["streams_removed"] == 0
    assert await backend.list_records(long_job) == [{"x": 1}]
    # the next append self-heals the sidecar: enumerable again...
    await backend.append_record(long_job, {"x": 2})
    assert await backend.list_stream_names("runs/") == [long_job]
    # ...and therefore classifiable: aged and unreferenced now really goes.
    clock["t"] = 1000.0 + 16 * 86400.0
    result = await backend.collect_garbage(
        keep={"runs/": set()}, grace=7 * 86400.0
    )
    assert result["streams_removed"] == 1
    assert not os.path.isdir(stream_dir)


async def test_list_stream_names_audit_reports_hidden_streams(fs_backend):
    # The orphan-blob sweep builds its referenced-digest set from the stream
    # listing, so it must be able to tell "these are ALL the artifact
    # streams" from "a legacy truncated dir is hiding one": a hidden
    # stream's records still reference blobs, and a sweep that could not
    # see them would delete live payloads.
    backend = fs_backend
    long_scope = "artifacts/" + "S" * 200
    await backend.append_record("artifacts/plain", {"sha256": "a" * 64})
    await backend.append_record(long_scope, {"sha256": "b" * 64})
    names, complete = await backend.list_stream_names_audit("artifacts/")
    assert complete is True
    assert set(names) == {"artifacts/plain", long_scope}
    # a legacy dir (pre-sidecar store): the stream becomes unnameable and
    # the audit must say so instead of silently shrinking the listing.
    stream_dir = backend._stream_dir(long_scope)
    os.unlink(os.path.join(stream_dir, state._STREAM_NAME_SIDECAR))
    names, complete = await backend.list_stream_names_audit("artifacts/")
    assert complete is False
    assert names == ["artifacts/plain"]
    # the plain (non-audit) listing keeps its established best-effort shape.
    assert await backend.list_stream_names("artifacts/") == [
        "artifacts/plain"
    ]
    # a prefix with nothing hidden under it stays complete.
    names, complete = await backend.list_stream_names_audit("manifests/")
    assert (names, complete) == ([], True)


async def test_list_document_namespaces_skips_truncated_namespace(fs_backend):
    # The GC discovers dag-run namespaces (dagrun/<dag>) through this
    # listing; a length-truncated namespace has no name sidecar to recover
    # its logical name from, so it must be reported as an INCOMPLETE
    # listing -- never returned garbled (a garbled name would be treated as
    # a removed dag and its runs' XCom scopes left unprotected).
    backend = fs_backend

    def put(body):
        return lambda _cur: (body, None)

    await backend.mutate_document("dagrun/a", "r1", put({"runId": "1"}))
    await backend.mutate_document("dagrun/b", "r1", put({"runId": "2"}))
    await backend.mutate_document("kv/x", "k", put({"value": 1}))
    names, complete = await backend.list_document_namespaces("dagrun/")
    assert (names, complete) == (["dagrun/a", "dagrun/b"], True)
    await backend.mutate_document(
        "dagrun/" + "D" * 200, "r1", put({"runId": "3"})
    )
    names, complete = await backend.list_document_namespaces("dagrun/")
    assert names == ["dagrun/a", "dagrun/b"]
    assert complete is False
    # unrelated prefixes are unaffected by the truncated dagrun namespace.
    assert await backend.list_document_namespaces("kv/") == (["kv/x"], True)


async def test_sweep_orphan_blobs_keeps_young_unreferenced_blobs(fs_backend):
    # The put-blob-then-append-record window: a payload that has just
    # landed has no record yet, so an unreferenced-but-young blob must
    # survive the sweep (the grace is the age guard) and only a blob both
    # unreferenced AND older than the grace may go.
    backend = fs_backend
    digest = await backend.put_blob(b"just-landed")
    assert await backend.sweep_orphan_blobs(set(), 3600.0) == 0
    assert await backend.get_blob(digest) is not None
    old = time.time() - 7200.0
    os.utime(backend._blob_path(digest), (old, old))
    # dry run counts it but must not delete...
    assert await backend.sweep_orphan_blobs(set(), 3600.0, dry_run=True) == 1
    assert await backend.get_blob(digest) is not None
    # ...the real pass reclaims it.
    assert await backend.sweep_orphan_blobs(set(), 3600.0) == 1
    assert await backend.get_blob(digest) is None


async def test_put_blob_dedupe_rearms_the_sweep_age_guard(fs_backend):
    # a re-put of identical content dedupes to the EXISTING blob file; if
    # that file kept its old mtime, a sweep racing the re-putter's
    # record append would read the blob as an aged orphan (its previous
    # references may be mid-deletion) and delete a payload about to be
    # referenced again.  The dedupe hit must refresh the mtime, re-arming
    # the age guard.
    backend = fs_backend
    digest = await backend.put_blob(b"republished-content")
    old = time.time() - 7200.0
    os.utime(backend._blob_path(digest), (old, old))
    assert await backend.put_blob(b"republished-content") == digest
    assert await backend.sweep_orphan_blobs(set(), 3600.0) == 0
    assert await backend.get_blob(digest) == b"republished-content"


def test_blob_path_rejects_a_non_sha256_digest(tmp_path):
    # A digest is a content-addressed lowercase sha256 hex string.  A crafted
    # value (e.g. a "sha256" field from a malicious restore archive) must be
    # rejected before it builds a path, so it can never traverse out of the
    # blob directory via ".." or a path separator.
    backend = _backend(tmp_path)
    for bad in ("../../etc/passwd", "0" * 63, "0" * 65, "g" * 64, "AB" * 32):
        with pytest.raises(ValueError, match="invalid blob digest"):
            backend._blob_path(bad)
    # a well-formed digest still yields a normal sharded path.
    good = "a" * 64
    assert backend._blob_path(good).endswith(good + ".blob")


# --- 12: GC reclaims ONLY ephemeral leases, only once dead past grace -------


async def test_gc_reclaims_ephemeral_leases_dead_past_grace_only(
    fs_backend, monkeypatch
):
    # dagrun takes one uniquely-named advance lease per DAG run, and nothing
    # ever deleted the files: ~210k permanent files/year for a 5-minute DAG.
    # GC must reclaim a lease (and its .lock sibling) matching an EPHEMERAL
    # prefix once dead past the whole grace window -- and never sooner.
    backend = fs_backend
    t0 = time.time()
    clock = {"t": t0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    lease = await backend.acquire_lease("dagadvance/d/r1", "A", ttl=10.0)
    assert lease is not None
    lock_path, lease_path = backend._lease_paths("dagadvance/d/r1")
    grace = 3600.0
    # expired, but within the grace window: never touched (the fence home).
    clock["t"] = t0 + 60.0
    result = await backend.collect_garbage(
        keep={}, grace=grace, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert result["leases_removed"] == 0
    assert os.path.exists(lease_path)
    # dead past the whole window: dry run counts it but deletes nothing...
    clock["t"] = t0 + grace + 60.0
    dry = await backend.collect_garbage(
        keep={},
        grace=grace,
        ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,),
        dry_run=True,
    )
    assert dry["leases_removed"] == 1
    assert os.path.exists(lease_path) and os.path.exists(lock_path)
    # ...and the real pass reclaims BOTH files.
    result = await backend.collect_garbage(
        keep={}, grace=grace, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert result["leases_removed"] == 1
    assert not os.path.exists(lease_path)
    assert not os.path.exists(lock_path)
    # without the prefix (a caller that names no ephemeral classes) the
    # same dead-past-grace lease would never have been touched.
    revived = await backend.acquire_lease("dagadvance/d/r2", "A", ttl=10.0)
    assert revived is not None
    clock["t"] = t0 + 2 * (grace + 60.0)
    result = await backend.collect_garbage(keep={}, grace=grace)
    assert result["leases_removed"] == 0
    assert os.path.exists(backend._lease_paths("dagadvance/d/r2")[1])


async def test_gc_never_reclaims_non_ephemeral_leases(fs_backend, monkeypatch):
    # REGRESSION of the previous fix round: reclaiming ANY dead lease reset
    # slot fences that persisted Replace-cancel records still reference
    # ({kind: cancel, fence: N} in slots/<job> stays newest until the next
    # cancel), so a reborn fence could re-collide and a healthy future run
    # be silently cancelled.  A slot lease dead past ANY grace window must
    # survive GC and the next acquire must CONTINUE its fence line.
    backend = fs_backend
    t0 = time.time()
    clock = {"t": t0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    first = await backend.acquire_lease("slots/j", "A", ttl=10.0)
    assert first is not None and first.fence == 1
    # the durable cancel record a Replace takeover leaves behind: it names
    # fence 1 and nothing will ever prune it until another cancel lands.
    await backend.append_record("slots/j", {"kind": "cancel", "fence": 1})
    await backend.release_lease(first)
    grace = 3600.0
    clock["t"] = t0 + grace + 60.0  # dead past the whole grace window
    result = await backend.collect_garbage(
        keep={"slots/": {"j"}},
        grace=grace,
        ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,),
    )
    assert result["leases_removed"] == 0
    lock_path, lease_path = backend._lease_paths("slots/j")
    assert os.path.exists(lease_path)  # the fence counter's only home
    assert os.path.exists(lock_path)
    # the fence line CONTINUES: the reborn holder is at fence 2, so the
    # stale fence-1 cancel record can never match it again.
    nxt = await backend.acquire_lease("slots/j", "B", ttl=10.0)
    assert nxt is not None and nxt.fence == first.fence + 1
    records = await backend.list_records("slots/j")
    assert records == [{"kind": "cancel", "fence": 1}]
    assert all(rec["fence"] != nxt.fence for rec in records)


async def test_gc_dates_released_lease_by_mtime_not_expiry(
    fs_backend, monkeypatch
):
    # release marks expiresAt 0.0 IN PLACE -- ancient by expiry alone.  An
    # ephemeral lease released moments ago must survive the full grace
    # window (a stale fence from just before the release could still be
    # live), so the sweep dates a release by the file's mtime and the
    # fence counter survives.
    backend = fs_backend
    t0 = time.time()
    clock = {"t": t0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    lease = await backend.acquire_lease("dagadvance/d/r1", "A", ttl=30.0)
    assert lease is not None
    await backend.release_lease(lease)
    clock["t"] = t0 + 120.0  # well within the grace window
    result = await backend.collect_garbage(
        keep={}, grace=3600.0, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert result["leases_removed"] == 0
    _lock_path, lease_path = backend._lease_paths("dagadvance/d/r1")
    assert os.path.exists(lease_path)  # the fence counter's only home
    nxt = await backend.acquire_lease("dagadvance/d/r1", "B", ttl=30.0)
    assert nxt is not None and nxt.fence == lease.fence + 1


async def test_lease_gc_fence_reset_cannot_enable_stale_ops(
    fs_backend, monkeypatch
):
    # The safety argument for deleting an ephemeral lease file at all, as a
    # test: a lease GC reclaims has every fence it ever issued expired >=
    # grace ago, so the post-reclaim fence reset to 1 must be unobservable
    # -- a stale Lease from before the reclaim (same holder, higher fence)
    # can neither renew nor release the reborn lease.
    backend = fs_backend
    t0 = time.time()
    clock = {"t": t0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    name = "dagadvance/d/rX"
    first = await backend.acquire_lease(name, "A", ttl=10.0)
    assert first is not None and first.fence == 1
    clock["t"] = t0 + 60.0
    stale = await backend.acquire_lease(name, "A", ttl=10.0)  # takeover
    assert stale is not None and stale.fence == 2
    grace = 3600.0
    clock["t"] = t0 + 60.0 + grace + 60.0  # both fences dead past grace
    result = await backend.collect_garbage(
        keep={}, grace=grace, ephemeral_lease_prefixes=(DAG_LEASE_PREFIX,)
    )
    assert result["leases_removed"] == 1
    lock_path, lease_path = backend._lease_paths(name)
    assert not os.path.exists(lease_path)
    assert not os.path.exists(lock_path)
    reborn = await backend.acquire_lease(name, "A", ttl=30.0)
    assert reborn is not None and reborn.fence == 1
    # fence EQUALITY (never >=) is what keeps the reset safe: the stale
    # renew and the stale release must both miss the reborn lease.
    assert await backend.renew_lease(stale, ttl=30.0) is None
    await backend.release_lease(stale)
    current = await backend.read_lease(name)
    assert current is not None
    assert current.holder == "A" and current.fence == 1  # untouched


# --- 13: delete_document leaves the .lock for the GC orphan sweep -----------


async def test_delete_document_leaves_lock_sibling_alone(fs_backend):
    # REGRESSION of the previous fix round: delete_document unlinked the
    # .lock side-file eagerly, which splits the document mutex across nodes
    # on a shared NFS/EFS store (a waiter that wins the flock on the ghost
    # inode can pass the post-acquire stat re-verify through a stale
    # dentry/attribute cache while another node locks a fresh file).  The
    # hot path must never unlink a doc .lock; reclamation belongs to the
    # GC orphan sweep, gated on idle-past-grace.
    backend = fs_backend

    def put(value):
        def transform(_current):
            return {"v": value}, None

        return transform

    await backend.mutate_document("dagrun/d", "r1", put(1))
    lock_path, doc_path = backend._doc_paths("dagrun/d", "r1")
    assert os.path.exists(doc_path) and os.path.exists(lock_path)
    assert await backend.delete_document("dagrun/d", "r1") is True
    assert not os.path.exists(doc_path)
    assert os.path.exists(lock_path)  # left for the GC sweep, never eager
    # the key stays fully usable: a fresh mutation recreates the doc under
    # the SAME lock file and reads back.
    body, _ = await backend.mutate_document("dagrun/d", "r1", put(2))
    assert body == {"v": 2}
    assert await backend.read_document("dagrun/d", "r1") == {"v": 2}
    assert os.path.exists(lock_path)


# --- 13b: the GC orphan-lock sweep ------------------------------------------


async def test_gc_sweeps_orphaned_doc_lock_only_when_doc_absent_and_idle(
    fs_backend,
):
    # a doc .lock is swept only when BOTH hold: the document is absent AND
    # the lock sat idle (mtime) past the whole grace window.  A present
    # document keeps its lock whatever the mtime says.
    backend = fs_backend
    grace = 3600.0
    old = time.time() - grace - 120.0

    await backend.mutate_document("kv/a", "k", lambda _c: ({"v": 1}, None))
    kept_lock, kept_doc = backend._doc_paths("kv/a", "k")
    os.utime(kept_lock, (old, old))  # ancient, but the doc is PRESENT

    await backend.mutate_document("kv/b", "k", lambda _c: ({"v": 1}, None))
    await backend.delete_document("kv/b", "k")
    young_lock, _young_doc = backend._doc_paths("kv/b", "k")
    # doc absent but the lock was just touched: still within the grace.

    await backend.mutate_document("kv/c", "k", lambda _c: ({"v": 1}, None))
    await backend.delete_document("kv/c", "k")
    dead_lock, dead_doc = backend._doc_paths("kv/c", "k")
    os.utime(dead_lock, (old, old))  # doc absent AND idle past grace

    dry = await backend.collect_garbage(keep={}, grace=grace, dry_run=True)
    assert dry["locks_removed"] == 1
    assert os.path.exists(dead_lock)  # dry run deletes nothing
    result = await backend.collect_garbage(keep={}, grace=grace)
    assert result["locks_removed"] == 1
    assert os.path.exists(kept_lock)  # doc present: never swept
    assert os.path.exists(young_lock)  # idle clock not yet past grace
    assert not os.path.exists(dead_lock)
    assert not os.path.exists(dead_doc)


async def test_mutate_touch_refreshes_the_doc_lock_idle_clock(fs_backend):
    # a flock never updates mtime, so every mutate must utime the lock:
    # a doc-absent .lock that was CONTENDED recently (an idempotency key
    # between claims) must read as active and survive the sweep.
    backend = fs_backend
    grace = 3600.0
    old = time.time() - grace - 120.0
    await backend.mutate_document("kv/t", "k", lambda _c: ({"v": 1}, None))
    await backend.delete_document("kv/t", "k")
    lock_path, _doc_path = backend._doc_paths("kv/t", "k")
    os.utime(lock_path, (old, old))
    # a doc-keeping probe of the absent key: acquires (and touches) the
    # lock without recreating the document.
    body, _ = await backend.mutate_document(
        "kv/t", "k", lambda _c: (state.DOC_KEEP, None)
    )
    assert body is None
    assert os.stat(lock_path).st_mtime > old  # the touch really landed
    result = await backend.collect_garbage(keep={}, grace=grace)
    assert result["locks_removed"] == 0
    assert os.path.exists(lock_path)


async def test_gc_sweeps_bare_lease_lock_only_once_idle_past_grace(fs_backend):
    # REGRESSION of the previous fix round: _gc_leases_sync keys off .lease
    # names, so a .lock orphaned by a lost post-release unlink (Windows AV
    # scanner handle) was never revisited -- it leaked forever.  The orphan
    # sweep must reclaim a BARE .lock (no .lease sibling) once idle past
    # the grace, and keep both a fresh bare lock and a lock whose .lease
    # still exists.
    backend = fs_backend
    grace = 3600.0
    old = time.time() - grace - 120.0
    lease_root = os.path.join(backend.base, state.LEASES_DIR)

    # a live lease: .lock has its .lease sibling, whatever the mtime.
    lease = await backend.acquire_lease("slots/j", "A", ttl=30.0)
    assert lease is not None
    live_lock, live_lease = backend._lease_paths("slots/j")
    os.utime(live_lock, (old, old))

    # the orphan: a bare .lock aged past the grace window.
    dead_lock = os.path.join(lease_root, "dagadvance%2Fd%2Fgone.lock")
    with open(dead_lock, "wb") as fobj:
        fobj.write(b"\0")
    os.utime(dead_lock, (old, old))

    # a fresh bare .lock (an acquire between open and lease write).
    young_lock = os.path.join(lease_root, "dagadvance%2Fd%2Fnew.lock")
    with open(young_lock, "wb") as fobj:
        fobj.write(b"\0")

    dry = await backend.collect_garbage(keep={}, grace=grace, dry_run=True)
    assert dry["locks_removed"] == 1
    assert os.path.exists(dead_lock)
    result = await backend.collect_garbage(keep={}, grace=grace)
    assert result["locks_removed"] == 1
    assert not os.path.exists(dead_lock)
    assert os.path.exists(live_lock) and os.path.exists(live_lease)
    assert os.path.exists(young_lock)


# --- 14: document delete rides out Windows sharing violations ---------------


async def test_document_delete_retries_sharing_violation(
    fs_backend, monkeypatch
):
    # On Windows a concurrent reader/AV scan holding a .doc open makes
    # os.unlink raise PermissionError; the write path always retried this
    # (see _replace) but the delete path surfaced it as a spurious error
    # from a healthy store.  The unlink must retry the transient hold away.
    backend = fs_backend
    await backend.mutate_document("ns", "k", lambda _c: ({"v": 1}, None))
    _lock_path, doc_path = backend._doc_paths("ns", "k")
    monkeypatch.setattr(state, "IS_WINDOWS", True)  # force the retry path
    calls = {"n": 0}
    real_unlink = os.unlink

    def flaky_unlink(path, *args, **kwargs):
        if (
            os.path.normpath(str(path)) == os.path.normpath(doc_path)
            and calls["n"] < 2
        ):
            calls["n"] += 1
            raise PermissionError(5, "sharing violation", str(path))
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(state.os, "unlink", flaky_unlink)
    assert await backend.delete_document("ns", "k") is True
    assert calls["n"] == 2  # the transient hold really was retried away
    assert not os.path.exists(doc_path)
    assert await backend.read_document("ns", "k") is None


# --- 15: lone-surrogate names round-trip through enumeration -----------------


async def test_stream_audit_roundtrips_lone_surrogate_names(fs_backend):
    # Job names come from os.fsdecode'd crontab filenames, so a stream name
    # can carry a lone surrogate; _fs_safe encodes it via surrogatepass.
    # Decoding the token back with errors="replace" returned a DIFFERENT
    # name (U+FFFD in place of the surrogate) while still reporting the
    # listing complete: the orphan-blob sweep re-encoded the garbled name,
    # read a stream that does not exist (silently empty), dropped the real
    # stream's digests from its referenced set, and deleted still-referenced
    # payload blobs.
    backend = fs_backend
    surrogate = "artifacts/caf\udce9"
    plain = "artifacts/plain"
    for stream in (surrogate, plain):
        await backend.append_record(stream, {"sha256": "a" * 64})
    names, complete = await backend.list_stream_names_audit("artifacts/")
    assert complete is True
    assert set(names) == {surrogate, plain}
    # _fs_safe over every returned name reproduces exactly the on-disk
    # tokens, so keep-sets built from these names protect the real dirs.
    records_root = os.path.join(backend.base, "records")
    prefix_token = state._fs_safe_fragment("artifacts/")
    on_disk = {
        t for t in os.listdir(records_root) if t.startswith(prefix_token)
    }
    assert {state._fs_safe(n) for n in names} == on_disk
    # each returned name feeds straight back into a record read, the exact
    # call the sweep's referenced-digest builder makes.
    for name in names:
        assert await backend.list_records(name) == [{"sha256": "a" * 64}]


async def test_stream_audit_never_returns_foreign_tokens_garbled(fs_backend):
    # A records-root entry _fs_safe cannot have produced (undecodable bytes,
    # or an alias that decodes but re-encodes to a DIFFERENT token) must be
    # reported through ``complete``, never returned as a mangled name a
    # destructive caller could act on.
    backend = fs_backend
    await backend.append_record("artifacts/plain", {"n": 1})
    records_root = os.path.join(backend.base, "records")
    os.mkdir(os.path.join(records_root, "artifacts%2Fbad%FF"))
    os.mkdir(os.path.join(records_root, "artifacts%2fx"))
    names, complete = await backend.list_stream_names_audit("")
    assert complete is False
    assert "artifacts/plain" in names
    assert "artifacts/bad\ufffd" not in names
    assert "artifacts/x" not in names  # the %2f alias must not decode
    # every returned name still round-trips to a real on-disk token.
    for name in names:
        assert os.path.isdir(
            os.path.join(records_root, state._fs_safe(name))
        )


async def test_document_namespaces_roundtrip_lone_surrogate_names(fs_backend):
    # The docs-side twin: a dag-run namespace named after an os.fsdecode'd
    # dag name can carry a lone surrogate.  A replace-decoded (garbled)
    # namespace reads as a REMOVED dag to the GC, whose runs' XCom scopes
    # then lose their keep-set protection.
    backend = fs_backend

    def put(body):
        return lambda _cur: (body, None)

    surrogate_ns = "dagrun/caf\udce9"
    await backend.mutate_document(surrogate_ns, "r1", put({"runId": "1"}))
    await backend.mutate_document("dagrun/plain", "r1", put({"runId": "2"}))
    names, complete = await backend.list_document_namespaces("dagrun/")
    assert complete is True
    assert set(names) == {surrogate_ns, "dagrun/plain"}
    # the returned namespace addresses the real documents.
    assert await backend.list_documents(surrogate_ns) == [{"runId": "1"}]
    # a foreign token that cannot round-trip is reported, never garbled.
    docs_root = os.path.join(backend.base, "docs")
    os.mkdir(os.path.join(docs_root, "dagrun%2Fbad%FF"))
    names, complete = await backend.list_document_namespaces("dagrun/")
    assert complete is False
    assert "dagrun/bad\ufffd" not in names


# --- 16: record names stay monotonic across a backward clock step ------------


async def test_backward_clock_step_never_prunes_the_fresh_record(
    fs_backend, monkeypatch
):
    # Record filenames embed the wall clock, and both the amortised prune
    # (keep the lexicographic tail) and the derive_max memo (scan only names
    # above the watermark) assume they only ever grow.  A backward step (NTP
    # correcting a fast host clock) minted names BELOW retained history: at
    # the prune cap, the very next amortised prune deleted the just-written,
    # acknowledged record while keeping stale future-dated ones, and
    # derive_max kept answering from the pre-step fold.
    backend = fs_backend
    clock = {"t": 2000.0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    keep = 3
    total = state._PRUNE_EVERY_APPENDS
    ids = []
    for i in range(total):
        clock["t"] += 1.0
        ids.append(
            await backend.append_record(
                "runs/j", {"seq": i}, prune_keep=keep
            )
        )
    # arm the derive_max memo: its watermark is the newest pre-step name.
    assert await backend.derive_max("runs/j", "seq") == total - 1
    clock["t"] = 1000.0  # the wall clock steps backwards
    # append number _PRUNE_EVERY_APPENDS + 1 carries the due prune itself.
    ids.append(
        await backend.append_record("runs/j", {"seq": total}, prune_keep=keep)
    )
    recs = await backend.list_records("runs/j")
    assert {"seq": total} in recs  # survived the prune it carried
    assert len(recs) == keep  # and the prune still bounded the stream
    assert recs[-1] == {"seq": total}  # newest by name, like by ack order
    assert await backend.derive_max("runs/j", "seq") == total
    # ids stay strictly increasing and parseable by the epoch reader.
    assert ids == sorted(ids)
    assert len(set(ids)) == len(ids)
    assert state._record_epoch(ids[-1]) != float("inf")


async def test_backward_clock_step_survives_a_process_restart(
    fs_backend, fs_backend_factory, monkeypatch
):
    # The name floor is in-process state, so a restart must re-learn it from
    # the stream directory itself: the first append of a fresh backend
    # (which always carries an immediately-due prune) must land above the
    # retained future-dated history, not below it.
    backend = fs_backend
    clock = {"t": 2000.0}
    monkeypatch.setattr(state, "_now", lambda: clock["t"])
    keep = 3
    for i in range(keep):
        clock["t"] += 1.0
        await backend.append_record("runs/j", {"seq": i}, prune_keep=keep)
    clock["t"] = 1000.0  # steps back, and then the daemon restarts
    backend2 = await fs_backend_factory()
    await backend2.append_record("runs/j", {"seq": keep}, prune_keep=keep)
    recs = await backend2.list_records("runs/j")
    assert {"seq": keep} in recs
    assert recs[-1] == {"seq": keep}
    assert len(recs) == keep
    assert await backend2.derive_max("runs/j", "seq") == keep


# =====================================================================
# Lifecycle hardening of the durable state layer
# (formerly tests/test_state_lifecycle_hardening.py; merged per finding
# B18, rationale below kept verbatim from that module's docstring; its
# local _info helper collapsed onto this module's _info, which has the
# same body with a wider signature)
# =====================================================================
# Lifecycle hardening of the durable state layer.
#
# Adversarial-review follow-ups not covered elsewhere: the platform file
# lock must BLOCK (never raise) under contention, the backend's
# daemon-thread ``_call`` helper must keep a hung store abandonable, and
# the shutdown flush in :meth:`cronstable.cron.Cron.run` must persist
# in-flight run records without ever letting a wedged store hang exit.
#
# Timing discipline (Windows CI has coarse ~15.6ms timers and slow
# spawns): every wait here is an event or a generous bound, and nothing
# asserts a duration or a tight window -- only ordering and completion.


# --- exclusive_file_lock: block-then-succeed under contention -------------


def test_exclusive_lock_blocks_then_succeeds_under_contention(tmp_path):
    # The semantic guarantee both platforms must give: a second locker
    # BLOCKS while the first holds, then SUCCEEDS once it releases --
    # it never raises.  (msvcrt's LK_LOCK raised OSError after ~10
    # one-second retries; the Windows path is now a non-blocking retry
    # loop, and this is its contract test.  On POSIX flock blocks
    # natively.)  Ordering is asserted with events only, never times.
    lock_file = tmp_path / "contended.lock"
    lock_file.write_bytes(b"\0")  # msvcrt needs a byte present to lock

    a_holding = threading.Event()  # A is inside the locked section
    a_release = threading.Event()  # main tells A to let go
    b_attempting = threading.Event()  # B is about to block on the lock
    b_acquired = threading.Event()  # B made it inside
    b_saw_release_order = []  # was A told to release before B got in?
    errors = []

    def hold_a():
        fd = os.open(str(lock_file), os.O_RDWR)
        try:
            with exclusive_file_lock(fd):
                a_holding.set()
                a_release.wait(timeout=30)
        except OSError as ex:  # pragma: no cover - the failure under test
            errors.append(ex)
        finally:
            os.close(fd)

    def contend_b():
        fd = os.open(str(lock_file), os.O_RDWR)
        try:
            b_attempting.set()
            with exclusive_file_lock(fd):
                # a_release is set by the main thread strictly before A
                # can exit its locked section, so if mutual exclusion
                # holds B can only ever observe it already set.
                b_saw_release_order.append(a_release.is_set())
                b_acquired.set()
        except OSError as ex:  # pragma: no cover - the failure under test
            errors.append(ex)
        finally:
            os.close(fd)

    thread_a = threading.Thread(target=hold_a, daemon=True)
    thread_a.start()
    assert a_holding.wait(timeout=10)
    thread_b = threading.Thread(target=contend_b, daemon=True)
    thread_b.start()
    assert b_attempting.wait(timeout=10)
    # hold the lock a while with B contending.  B staying out is a
    # mutual-exclusion check, not a timing one: b_acquired can only be
    # set by actually acquiring, impossible while A holds the lock.
    time.sleep(0.5)
    assert not b_acquired.is_set()
    assert errors == []  # above all, B must not have RAISED while blocked
    a_release.set()
    assert b_acquired.wait(timeout=10)  # B succeeds once A releases
    thread_a.join(timeout=10)
    thread_b.join(timeout=10)
    assert not thread_a.is_alive()
    assert not thread_b.is_alive()
    assert errors == []
    assert b_saw_release_order == [True]


# --- FilesystemStateBackend._call: the daemon-thread seam -----------------


async def test_call_runs_sync_half_on_daemon_thread(fs_backend):
    # _call must run the blocking half on a DAEMON thread named
    # "cronstable-state", never the default executor: non-daemonic workers
    # are joined at interpreter exit, so one wedged in a dead NFS hard
    # mount would hang process shutdown forever.
    backend = fs_backend
    seen = {}
    real_append = backend._append_sync

    def spy(stream, data, prune_keep=None, prune_latest_by=None):
        thread = threading.current_thread()
        seen["daemon"] = thread.daemon
        seen["name"] = thread.name
        return real_append(stream, data, prune_keep)

    backend._append_sync = spy  # type: ignore[method-assign]
    rec_id = await backend.append_record("s", {"i": 1})
    assert rec_id
    assert seen["daemon"] is True
    assert seen["name"].startswith("cronstable-state")


class _StoreBoom(Exception):
    pass


async def test_call_propagates_sync_half_exception(fs_backend):
    # an exception raised on the worker thread must surface, as itself,
    # to the awaiter -- not vanish and not wedge the await.
    backend = fs_backend

    def boom(stream, data, prune_keep=None, prune_latest_by=None):
        raise _StoreBoom("sync half exploded")

    backend._append_sync = boom  # type: ignore[method-assign]
    with pytest.raises(_StoreBoom, match="sync half exploded"):
        await backend.append_record("s", {"i": 1})


async def test_call_survives_abandoned_await(fs_backend):
    # An awaiter that times out (asyncio.wait_for) abandons _call's
    # future; when the daemon thread later finishes, _resolve must see
    # the cancelled future and drop the result silently -- no
    # InvalidStateError thrown into the loop, no unhandled-exception
    # noise.  This is the "hung store, caller moved on" path shutdown
    # relies on.
    backend = fs_backend
    entered = threading.Event()
    release = threading.Event()

    def blocked(stream, data, prune_keep=None, prune_latest_by=None):
        entered.set()
        release.wait(timeout=30)  # released below; bound is a safety net
        return "late-result"

    backend._append_sync = blocked  # type: ignore[method-assign]

    loop = asyncio.get_running_loop()
    captured = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda lp, ctx: captured.append(ctx))
    try:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(
                backend.append_record("s", {"i": 1}), timeout=0.1
            )
        # the worker really is in-flight (tries=1000 keeps this file's
        # original ~10s bound for slow CI)
        await _wait_until(entered.is_set, tries=1000)
        release.set()  # let the daemon thread finish into the dead future
        await asyncio.sleep(0.3)  # a generous beat for _resolve to run
    finally:
        loop.set_exception_handler(previous)
    assert captured == []


async def test_inventory_runs_via_call_daemon_thread(fs_backend):
    # inventory() used to submit its full listdir walk to the DEFAULT
    # executor (loop.run_in_executor(None, ...)), bypassing _call's
    # abandonable daemon threads, lane cap and throttle: a dashboard
    # polling GET /state against a hung mount wedged the non-daemon
    # default workers one by one, after which config reload -- and the
    # interpreter-exit join of those workers -- hung behind them.  The
    # walk must ride the same "cronstable-state" daemon lane as every other
    # op, and be accounted in the per-op stats like one.
    backend = fs_backend
    seen = {}
    real_inventory = backend._inventory_sync

    def spy():
        thread = threading.current_thread()
        seen["daemon"] = thread.daemon
        seen["name"] = thread.name
        return real_inventory()

    backend._inventory_sync = spy  # type: ignore[method-assign]
    inv = await backend.inventory()
    assert inv["enumerable"] is True
    assert seen["daemon"] is True
    assert seen["name"].startswith("cronstable-state")
    assert "inventory" in backend.stats()["ops"]


# --- Cron.run(): the shutdown flush ----------------------------------------


_FLUSH_CFG = """\
jobs:
  - name: j
    command: echo hi
    schedule: "0 0 29 2 *"
state:
  path: {path}
"""


async def test_shutdown_flushes_pending_run_record(tmp_path):
    # The exact data loss the flush exists to prevent: a run record
    # scheduled fire-and-forget moments before shutdown must still be
    # durable after run() returns.  Drives the REAL run() loop (the
    # test_cron.py pattern): start -> backend up -> record ->
    # signal_shutdown -> clean exit -> read the store back cold.
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    cfg = tmp_path / "cfg.yaml"
    cfg.write_text(_FLUSH_CFG.format(path=state_dir))

    cron = Cron(str(cfg))
    task = asyncio.create_task(cron.run())
    try:
        await _wait_until(
            lambda: cron.state_backend is not None, tries=1000
        )
        # schedule the persist and shut down in the SAME loop step: the
        # write task has not run even once yet, so without the shutdown
        # flush it would be abandoned mid-air.
        cron._record_run("j", _info(second=1))
        # at least the run-record write is pending and un-run (the backend
        # start may also have queued chore writes, e.g. the manifest)
        assert len(cron._pending_state_writes) >= 1
    finally:
        cron.signal_shutdown()
        await asyncio.wait_for(task, timeout=30)

    assert cron.state_backend is None  # run() tore the backend down
    reader = _backend(state_dir)
    recs = await reader.list_records("runs/j")
    assert any(
        r["finished_at"] == "2026-07-01T00:00:01+00:00"
        and r["outcome"] == "success"
        for r in recs
    )


async def test_shutdown_completes_despite_hung_state_write(
    tmp_path, monkeypatch
):
    # A wedged store (the classic dead-NFS-server hard mount) must not
    # hang exit: the flush is BOUNDED, the hung write is abandoned, and
    # run() still returns.  Never asserts how fast -- only that it
    # completes at all, within a x10-generous outer bound.
    cron = Cron(None, config_yaml=_ONE_JOB)
    await start_state(cron, _state_cfg("state:\n  path: " + str(tmp_path)))
    assert cron.state_backend is not None

    hang = asyncio.get_running_loop().create_future()

    async def hung_append(stream, data, *, prune_keep=None):
        await hang  # never resolves

    monkeypatch.setattr(cron.state_backend, "append_record", hung_append)

    # Shrink run()'s hardcoded flush bound (asyncio.timeout(5)) so the test
    # proves "bounded" without idling out the real 5s.
    real_timeout = asyncio.timeout
    monkeypatch.setattr(
        asyncio,
        "timeout",
        lambda delay: real_timeout(0.2 if delay == 5 else delay),
    )

    cron._record_run("j", _info())
    assert len(cron._pending_state_writes) == 1
    pending = next(iter(cron._pending_state_writes))

    # Straight to the shutdown sequence (the pattern of test_cron.py's
    # test_shutdown_stops_cluster_manager_before_job_drain): the loop
    # body never runs, so housekeeping cannot replace the rigged
    # backend, and run() goes directly to the flush block.
    cron.signal_shutdown()
    await asyncio.wait_for(cron.run(), timeout=30)

    assert cron.state_backend is None  # shutdown ran to completion
    assert not pending.done()  # the hung write was abandoned, not awaited
    pending.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await pending


async def test_atomic_write_opens_its_temp_file_in_binary_mode(
    fs_backend, monkeypatch
):
    # On Windows a descriptor from os.open is in text mode unless O_BINARY
    # is in its flags, and text mode rewrites LF as CRLF on write.  POSIX
    # has no text mode, so the byte check passes there whatever the flags;
    # the flag check gates every platform by asserting that the platform's
    # mask (0 on POSIX) is in every _atomic_write open.
    backend = fs_backend
    binary = getattr(os, "O_BINARY", 0)
    opens = []
    real_open = os.open

    def recording_open(path, flags, *args, **kwargs):
        opens.append((os.fspath(path), flags))
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", recording_open)
    dest = os.path.join(backend._records_root, "probe.bin")
    payload = b"a,b\n\r\nc\n"
    backend._atomic_write(dest, payload)
    with open(dest, "rb") as fobj:
        assert fobj.read() == payload
    tmp_flags = [flags for path, flags in opens if path.endswith(".tmp")]
    assert tmp_flags, "the write did not go through a temp file"
    assert all(flags & binary == binary for flags in tmp_flags)


def _plant_dir_link(link, target):
    """A directory link at ``link``: a junction on Windows, else a symlink."""
    if state.IS_WINDOWS:
        import _winapi

        _winapi.CreateJunction(target, link)
    else:
        os.symlink(target, link, target_is_directory=True)


async def test_directory_test_skips_links_with_unreachable_targets(
    fs_backend,
):
    # The directory test of every scandir walk answers like os.path.isdir:
    # a link is followed, and a link whose target cannot be reached (gone,
    # a symlink loop, or behind a mode-000 directory) reads as a
    # non-directory rather than raising.  DirEntry.is_dir swallows only
    # FileNotFoundError, and on Windows it answers a junction from the
    # listing's own attribute without following it.
    from cronstable import jobstate

    backend = fs_backend
    await backend.append_record("runs/job-a", {"n": 1})
    await jobstate.idempotency_claim(backend, "scope", "k", ttl=5.0)
    records_root = backend._records_root
    docs_root = backend._docs_root
    cutoff = time.time() - 3600.0
    keep = {"runs/": {"job-a", "linked"}}

    # a real directory reached through a readable link is listed: the
    # walks follow links.
    target = os.path.join(backend.base, "link-target")
    os.mkdir(target)
    _plant_dir_link(
        os.path.join(records_root, _fs_safe("runs/linked")), target
    )
    _plant_dir_link(os.path.join(docs_root, _fs_safe("idem/linked")), target)

    def sweeps():
        return (
            backend._gc_sync(keep, 3600.0, (), False),
            backend._gc_idem_docs_sync(cutoff, False),
            backend._gc_orphan_locks_sync(cutoff, False),
            backend._migrate_sync(False),
        )

    streams, complete = backend._list_stream_names_audit_sync("")
    assert complete is True
    assert {"runs/job-a", "runs/linked"} <= set(streams)
    namespaces, complete = backend._list_document_namespaces_sync("")
    assert complete is True
    assert {"idem/scope", "idem/linked"} <= set(namespaces)
    clean = sweeps()
    assert clean[0]["removed"] == []

    restore = []
    try:
        planted = []
        for root, prefix in ((records_root, "runs/"), (docs_root, "idem/")):
            gone = os.path.join(backend.base, "gone-" + prefix[:-1])
            os.mkdir(gone)
            _plant_dir_link(
                os.path.join(root, _fs_safe(prefix + "gone")), gone
            )
            os.rmdir(gone)
            planted.append(prefix + "gone")
            if state.IS_WINDOWS:
                continue
            loop = os.path.join(root, _fs_safe(prefix + "loop"))
            os.symlink(os.path.basename(loop), loop, target_is_directory=True)
            planted.append(prefix + "loop")
            if os.geteuid() == 0:
                continue  # root reads through any mode
            denied = os.path.join(backend.base, "denied-" + prefix[:-1])
            os.makedirs(os.path.join(denied, "inner"))
            os.symlink(
                os.path.join(denied, "inner"),
                os.path.join(root, _fs_safe(prefix + "denied")),
                target_is_directory=True,
            )
            os.chmod(denied, 0)
            restore.append(denied)
            planted.append(prefix + "denied")

        streams, complete = backend._list_stream_names_audit_sync("")
        assert complete is True
        assert "runs/linked" in streams
        assert not [n for n in streams if n in planted], streams
        namespaces, complete = backend._list_document_namespaces_sync("")
        assert complete is True
        assert "idem/linked" in namespaces
        assert not [n for n in namespaces if n in planted], namespaces
        assert sweeps() == clean
    finally:
        for path in restore:
            os.chmod(path, 0o700)

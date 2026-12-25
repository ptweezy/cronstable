import asyncio
import copy
import time

import pytest

import cronstable.cron
from cronstable.job import JobRetryState
from cronstable.state import Lease
from tests._configs import job_yaml
from tests._cron_helpers import (
    fixed_current_time,  # noqa: F401
)
from tests._helpers import (
    _slow_first_renewal,
    _state_cfg,
    start_state,
)

# ---------------------------------------------------------------------------
# Cluster concurrency slot leasing.
#   _log_cluster_role error swallow, maybe_launch_job cluster start-failure
#   cleanup, _prepare_job_api_run secret staging, _slot_fidelity_reason,
#   _acquire_slot_lease, _claim_cluster_slot, _spawn_slot_pursuit,
#   _pursue_replace_slot, _slot_renewer, and the release paths.
# ---------------------------------------------------------------------------


_SLOTLEASE_REAL_SLEEP = asyncio.sleep


async def _slotlease_fast_sleep(_delay=0, *args, **kwargs):
    # collapse the slot renewer / pursuit poll waits (floored at 1.0s) so the
    # loops iterate instantly; loop.time() still advances a hair each pass.
    await _SLOTLEASE_REAL_SLEEP(0)


async def _slotlease_cancel(*tasks):
    for task in tasks:
        if task is None:
            continue
        task.cancel()
        try:
            await task
        except BaseException:
            pass


@pytest.fixture
async def slotlease_reaper():
    """Teardown for the tasks a test leaves running (finding B1): the
    replacement for the four try/finally _slotlease_cancel sites.

    Register an asyncio task directly, or a zero-arg callable resolved at
    teardown for a task the claim under test creates later (for example
    ``lambda: cron._slot_renewers.get("s")``).  Everything registered is
    cancelled and awaited after the test body, pass or fail.
    """
    deferred = []
    yield deferred.append
    await _slotlease_cancel(
        *(item() if callable(item) else item for item in deferred)
    )


def _slotlease_lease(name="slots/s", holder="peer#1", fence=1, expires_at=1e12):
    return Lease(
        name=name, holder=holder, fence=fence, expires_at=expires_at
    )


_SLOTLEASE_CLUSTER_FORBID = job_yaml(
    "s",
    "echo hi",
    extra="    concurrencyScope: cluster\n    concurrencyPolicy: Forbid\n",
)

_SLOTLEASE_CLUSTER_REPLACE = job_yaml(
    "s",
    "echo hi",
    extra="    concurrencyScope: cluster\n    concurrencyPolicy: Replace\n",
)


class _SlotleaseBackend:
    """A single-shot fake state backend for the slot-leasing paths."""

    def __init__(
        self,
        *,
        acquire=None,
        read=None,
        renew=None,
        acquire_exc=None,
        read_exc=None,
        renew_exc=None,
        release_exc=None,
        append_exc=None,
        records=None,
    ):
        self._acquire = acquire
        self._read = read
        self._renew = renew
        self.acquire_exc = acquire_exc
        self.read_exc = read_exc
        self.renew_exc = renew_exc
        self.release_exc = release_exc
        self.append_exc = append_exc
        self.records = records if records is not None else []
        self.released = []
        self.appended = []

    async def acquire_lease(self, name, holder, ttl):
        if self.acquire_exc is not None:
            raise self.acquire_exc
        return self._acquire

    async def read_lease(self, name):
        if self.read_exc is not None:
            raise self.read_exc
        return self._read

    async def renew_lease(self, lease, ttl):
        if self.renew_exc is not None:
            raise self.renew_exc
        return self._renew

    async def release_lease(self, lease):
        if self.release_exc is not None:
            raise self.release_exc
        self.released.append(lease)

    async def append_record(
        self, stream, data, *, prune_keep=None, prune_latest_by=None
    ):
        if self.append_exc is not None:
            raise self.append_exc
        self.appended.append((stream, data))
        return "rid"

    async def list_records(self, stream, *, limit=None, newest_first=False):
        return list(self.records)


# --- _log_cluster_role: swallow a backend read error (7441-7442) -----------


def test_slotlease_log_cluster_role_swallows_backend_error(caplog):
    import logging

    cron = cronstable.cron.Cron(None)
    cron._elect_leader_configured = True

    class _Boom:
        def conflict_names(self):
            raise RuntimeError("store unreachable")

    cron.cluster_manager = _Boom()
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        cron._log_cluster_role()  # must not raise
    assert any(
        "error while logging cluster role" in r.message for r in caplog.records
    )


# --- _prepare_job_api_run: stage secrets, skip an unresolvable one ----------


async def test_slotlease_prepare_job_api_run_skips_unresolvable_secret(
    monkeypatch, caplog
):
    import logging
    import types

    cron = cronstable.cron.Cron(None)
    registered = []

    class _Api:
        base_url = "http://127.0.0.1:65500"
        cacert = None

        def register_run(self, ctx):
            registered.append(ctx)

    cron._job_api = _Api()
    monkeypatch.delenv("SLOTLEASE_UNSET_SECRET", raising=False)
    job = types.SimpleNamespace(
        name="s",
        secrets=[
            {"name": "good", "value": "v1"},
            {"name": "bad", "fromEnvVar": "SLOTLEASE_UNSET_SECRET"},
        ],
        stateAllowedScopes=[],
    )
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        token, env = await cron._prepare_job_api_run(job, None)
    assert token is not None
    assert registered and registered[0].secrets == {"good": "v1"}
    assert any(
        "could not stage secret" in r.message for r in caplog.records
    )
    assert "CRONSTABLE_STATE_URL" in env or env  # env was built


async def test_prepare_job_api_run_stages_fromfile_secrets_off_loop(
    tmp_path, monkeypatch
):
    # A fromFile secret is a blocking open()/read() inside the awaited
    # launch chain: on a slow or hung secret mount it must stall a worker
    # thread, never the event loop. Value/env secrets stay inline, where
    # the thread hop would cost more than the dict it builds.
    import threading
    import types

    cron = cronstable.cron.Cron(None)
    registered = []

    class _Api:
        base_url = "http://127.0.0.1:65500"
        cacert = None

        def register_run(self, ctx):
            registered.append(ctx)

    cron._job_api = _Api()

    from cronstable import jobapi

    staged_on_loop_thread = []
    real_stage = jobapi._stage_secrets_sync

    def spying_stage(specs, owner):
        staged_on_loop_thread.append(
            threading.current_thread() is threading.main_thread()
        )
        return real_stage(specs, owner)

    monkeypatch.setattr(jobapi, "_stage_secrets_sync", spying_stage)

    secret_file = tmp_path / "token.txt"
    secret_file.write_text("filed-value\n")
    filed = types.SimpleNamespace(
        name="s",
        secrets=[
            {"name": "v", "value": "plain"},
            {"name": "f", "fromFile": str(secret_file)},
        ],
        stateAllowedScopes=[],
    )
    token, _env = await cron._prepare_job_api_run(filed, None)
    assert token is not None
    assert registered[-1].secrets == {"v": "plain", "f": "filed-value"}
    assert staged_on_loop_thread == [False]  # the file read left the loop

    inline = types.SimpleNamespace(
        name="s2",
        secrets=[{"name": "v", "value": "plain"}],
        stateAllowedScopes=[],
    )
    token2, _env2 = await cron._prepare_job_api_run(inline, None)
    assert token2 is not None
    assert registered[-1].secrets == {"v": "plain"}
    assert staged_on_loop_thread[-1] is True  # no hop for memory-only specs


async def test_same_slot_spawn_burst_is_gated(monkeypatch):
    # A slot that launches many jobs at once must not execute every spawn's
    # synchronous fork/exec setup in one contiguous ready-queue burst; the
    # daemon-wide gate caps how many run at a time so web/SSE/gossip
    # callbacks interleave. The cap is a hard semaphore bound, so the
    # green assertion is timing-independent.
    yaml = "jobs:\n" + "".join(
        "  - name: b%02d\n    command: x\n    schedule: '* * * * *'\n" % i
        for i in range(40)
    )
    cron = cronstable.cron.Cron(None, config_yaml=yaml)
    state = {"in_flight": 0, "high": 0, "started": 0}

    async def fake_start(self):
        state["in_flight"] += 1
        state["high"] = max(state["high"], state["in_flight"])
        state["started"] += 1
        await asyncio.sleep(0.01)
        state["in_flight"] -= 1

    monkeypatch.setattr(cronstable.cron.RunningJob, "start", fake_start)
    await cron._launch_concurrently(list(cron.cron_jobs.values()))
    assert state["started"] == 40  # every job still launched
    assert state["high"] <= cronstable.cron._SPAWN_BURST_LIMIT


# --- _slot_fidelity_reason -------------------------------------------------


async def test_slotlease_slot_fidelity_reason_no_backend():
    cron = cronstable.cron.Cron(None)
    cron.state_backend = None
    assert await cron._slot_fidelity_reason() is None


async def test_slotlease_slot_fidelity_reason_probe_error_is_inconclusive():
    cron = cronstable.cron.Cron(None)

    class _B:
        async def verify_locking(self):
            raise RuntimeError("probe blip")

    cron.state_backend = _B()
    cron._slot_fidelity = None
    assert await cron._slot_fidelity_reason() is None
    assert cron._slot_fidelity is None  # nothing latched; retried next claim


async def test_slotlease_slot_fidelity_reason_cancelled_propagates():
    cron = cronstable.cron.Cron(None)

    class _B:
        async def verify_locking(self):
            raise asyncio.CancelledError

    cron.state_backend = _B()
    cron._slot_fidelity = None
    with pytest.raises(asyncio.CancelledError):
        await cron._slot_fidelity_reason()


async def test_slotlease_slot_fidelity_reason_latches_and_logs(caplog):
    import logging

    cron = cronstable.cron.Cron(None)

    class _B:
        async def verify_locking(self):
            return "locks are advisory only"

    cron.state_backend = _B()
    cron._slot_fidelity = None
    with caplog.at_level(logging.ERROR, logger="cronstable"):
        assert await cron._slot_fidelity_reason() == "locks are advisory only"
    assert cron._slot_fidelity == "locks are advisory only"
    assert any(
        "file locks cannot be trusted" in r.message for r in caplog.records
    )


# --- _acquire_slot_lease: map timeout/error to None, re-raise cancel --------


async def test_slotlease_acquire_slot_lease_maps_failures_to_none():
    cron = cronstable.cron.Cron(None)
    timed_out = _SlotleaseBackend(acquire_exc=TimeoutError())
    errored = _SlotleaseBackend(acquire_exc=RuntimeError("flock ENOLCK"))
    assert await cron._acquire_slot_lease(timed_out, "s") is None
    assert await cron._acquire_slot_lease(errored, "s") is None


async def test_slotlease_acquire_slot_lease_cancel_propagates():
    cron = cronstable.cron.Cron(None)
    cancelling = _SlotleaseBackend(acquire_exc=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await cron._acquire_slot_lease(cancelling, "s")


# --- _claim_cluster_slot ---------------------------------------------------


def _slotlease_cluster_cron(policy_yaml=_SLOTLEASE_CLUSTER_FORBID, monkeypatch=None):
    cron = cronstable.cron.Cron(None, config_yaml=policy_yaml)
    cron._state_configured = True
    cron._slot_fidelity = ""  # verified: locks fence, skip the probe
    if monkeypatch is not None:

        async def _noop_reconcile(job):
            return None

        monkeypatch.setattr(
            cron, "_reconcile_takeover_inflight", _noop_reconcile
        )
    return cron


async def test_slotlease_claim_returns_true_when_state_not_configured():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._state_configured = False
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is True


async def test_slotlease_claim_degrades_when_backend_is_none():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._state_configured = True
    cron.state_backend = None
    cron._state_on_unavailable = "degrade"
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is True
    assert cron._slot_refs["s"] == 1  # node-local enforcement refcount


async def test_slotlease_claim_fails_closed_when_backend_is_none():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._state_configured = True
    cron.state_backend = None
    cron._state_on_unavailable = "fail-closed"
    refusals = []
    claimed = await cron._claim_cluster_slot(
        cron.cron_jobs["s"], refusals=refusals
    )
    assert claimed is None
    assert "s" not in cron._slot_refs
    # a manual start answers 503 with the reason
    assert refusals == [
        (
            503,
            "job 's' cannot claim its cluster concurrency slot (the state "
            "store is unavailable), and onStoreUnavailable is fail-closed",
        )
    ]


class _HungBackend(_SlotleaseBackend):
    """A store whose lock probe and lease calls never return."""

    def __init__(self):
        super().__init__()
        self.calls = []

    async def _hang(self, call):
        self.calls.append(call)
        await asyncio.Event().wait()

    async def verify_locking(self):
        await self._hang("verify_locking")

    async def acquire_lease(self, name, holder, ttl):
        await self._hang("acquire_lease")

    async def read_lease(self, name):
        await self._hang("read_lease")


@pytest.mark.parametrize("probed", [True, False], ids=["probed", "unprobed"])
async def test_slotlease_manual_start_answers_503_within_its_budget(
    monkeypatch, probed
):
    # a manual start's store waits share one budget, so a hung store gives
    # the 503 well inside STATE_OP_TIMEOUT, let alone three of them
    from aiohttp import web

    from tests.conftest import Req

    monkeypatch.setattr(cronstable.cron, "MANUAL_START_STORE_BUDGET", 0.2)
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron.web_config = {}
    cron._state_on_unavailable = "fail-closed"
    if not probed:
        cron._slot_fidelity = None
    cron.state_backend = _HungBackend()
    with pytest.raises(web.HTTPServiceUnavailable) as caught:
        await asyncio.wait_for(
            cron._web_start_job(Req(match={"name": "s"})), timeout=5
        )
    assert "the store did not answer" in caught.value.text
    assert "s" not in cron.running_jobs or not cron.running_jobs["s"]


async def test_slotlease_scheduled_claim_waits_out_each_operation(
    monkeypatch,
):
    # the budget is a manual start's: a scheduled claim gives the acquire
    # and the read-back STATE_OP_TIMEOUT each
    monkeypatch.setattr(cronstable.cron, "MANUAL_START_STORE_BUDGET", 0.05)
    monkeypatch.setattr(cronstable.cron, "STATE_OP_TIMEOUT", 0.3)
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron._state_on_unavailable = "fail-closed"
    cron.state_backend = _HungBackend()
    loop = asyncio.get_running_loop()
    began = loop.time()
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is None
    assert loop.time() - began >= 0.5
    assert cron.state_backend.calls == ["acquire_lease", "read_lease"]


async def test_slotlease_claim_degrades_when_locks_cannot_fence(monkeypatch):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron.state_backend = _SlotleaseBackend()

    async def _bad_fidelity():
        return "locks are advisory only"

    monkeypatch.setattr(cron, "_slot_fidelity_reason", _bad_fidelity)
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is True
    assert cron._slot_refs["s"] == 1


async def test_slotlease_claim_adopts_live_local_lease(
    monkeypatch, slotlease_reaper
):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron.state_backend = _SlotleaseBackend()
    live = asyncio.create_task(_SLOTLEASE_REAL_SLEEP(30))
    slotlease_reaper(live)
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder())
    cron._slot_renewers["s"] = live
    cron._slot_refs["s"] = 1
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is True
    assert cron._slot_refs["s"] == 2  # adopted the live lease


async def test_slotlease_claim_forbid_when_peer_holds_slot(monkeypatch):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron.state_backend = _SlotleaseBackend(acquire=None, read=_slotlease_lease())
    seen = []
    monkeypatch.setattr(cron, "_sla_peer_owns_slot", lambda name: seen.append(name))
    refusals = []
    claimed = await cron._claim_cluster_slot(
        cron.cron_jobs["s"], refusals=refusals
    )
    assert claimed is False
    assert seen == ["s"]
    # a manual start answers 409 naming the node that holds the slot
    assert refusals == [
        (
            409,
            "job 's' is running on peer (concurrencyPolicy: Forbid, "
            "concurrencyScope: cluster)",
        )
    ]


async def test_slotlease_claim_replace_spawns_pursuit(monkeypatch):
    cron = _slotlease_cluster_cron(_SLOTLEASE_CLUSTER_REPLACE, monkeypatch=monkeypatch)
    cron.state_backend = _SlotleaseBackend(acquire=None, read=_slotlease_lease())
    spawned = []

    async def _fake_pursue(job, observed):
        spawned.append((job.name, observed))

    monkeypatch.setattr(cron, "_pursue_replace_slot", _fake_pursue)
    monkeypatch.setattr(cron, "_sla_peer_owns_slot", lambda name: None)
    refusals = []
    claimed = await cron._claim_cluster_slot(
        cron.cron_jobs["s"], refusals=refusals
    )
    assert claimed is False
    pursuit = cron._slot_pursuits.get("s")
    if pursuit is not None:
        await pursuit
    assert spawned and spawned[0][0] == "s"
    # the pursuit launches the run later, so a manual start is no refusal
    assert refusals == []


def _slotlease_retry_job(policy):
    return job_yaml(
        "s",
        "echo hi",
        extra=(
            "    concurrencyScope: cluster\n"
            "    concurrencyPolicy: %s\n"
            "    onFailure:\n      retry:\n        maximumRetries: 2\n"
            "        initialDelay: 60\n        maximumDelay: 60\n"
            "        backoffMultiplier: 1\n" % policy
        ),
    )


@pytest.mark.parametrize("policy", ["Forbid", "Replace"])
async def test_slotlease_fire_that_a_peer_holds_back_leaves_its_ladder(
    monkeypatch, slotlease_reaper, policy
):
    # A scheduled fire ends the job's retry sequence and installs its own
    # ladder before the cluster slot rules on it.  A peer holds the slot,
    # so the fire starts no run and no launch carries its ladder.  Under
    # Replace the ladder waits for the launch of the pursuit.
    cron = _slotlease_cluster_cron(
        _slotlease_retry_job(policy), monkeypatch=monkeypatch
    )
    cron.state_backend = _SlotleaseBackend(
        acquire=None, read=_slotlease_lease()
    )
    job = cron.cron_jobs["s"]
    earlier = JobRetryState(60, 1, 60)
    cron.retry_state["s"] = earlier

    async def _pursuing(job, observed):
        await asyncio.Event().wait()

    monkeypatch.setattr(cron, "_pursue_replace_slot", _pursuing)
    slotlease_reaper(lambda: cron._slot_pursuits.get("s"))
    await cron.launch_scheduled_job(job)
    assert not cron.running_jobs.get("s")
    ladder = cron.retry_state["s"]
    assert earlier.cancelled
    assert ladder is not earlier and ladder.unclaimed
    pursued = policy == "Replace"
    assert ("s" in cron._slot_pursuits) is pursued
    assert cron._unclaimed_ladder("s") is not pursued


async def test_slotlease_claim_adopts_own_late_acquire(
    monkeypatch, slotlease_reaper
):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    # acquire timed out (None) but the read shows OUR holder landed the write.
    cron.state_backend = _SlotleaseBackend(
        acquire=None, read=_slotlease_lease(holder=cron._slot_holder())
    )
    # the adopting claim installs a renewer; reap whatever is there at exit
    slotlease_reaper(lambda: cron._slot_renewers.get("s"))
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is True
    assert cron._slot_leases["s"].holder == cron._slot_holder()
    assert cron._slot_refs["s"] == 1


async def test_slotlease_claim_expired_unreclaimed_falls_to_policy(
    monkeypatch,
):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    # a foreign lease whose TTL already lapsed: treated as unanswered, so the
    # degrade policy grants a node-local run.
    cron.state_backend = _SlotleaseBackend(
        acquire=None, read=_slotlease_lease(expires_at=1.0)
    )
    cron._state_on_unavailable = "degrade"
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is True
    assert cron._slot_refs["s"] == 1


async def test_slotlease_claim_read_timeout_is_unanswered(monkeypatch):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron.state_backend = _SlotleaseBackend(
        acquire=None, read_exc=TimeoutError()
    )
    cron._state_on_unavailable = "fail-closed"
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is None


async def test_slotlease_claim_read_error_is_unanswered(monkeypatch):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron.state_backend = _SlotleaseBackend(
        acquire=None, read_exc=RuntimeError("EIO")
    )
    cron._state_on_unavailable = "fail-closed"
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is None


async def test_slotlease_claim_success_cancels_stale_renewer(
    monkeypatch, slotlease_reaper
):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron.state_backend = _SlotleaseBackend(acquire=_slotlease_lease(holder=cron._slot_holder()))
    # a live renewer with no recorded lease (the adoption branch is skipped):
    # the fresh acquire must cancel it and install a replacement.
    stale = asyncio.create_task(_SLOTLEASE_REAL_SLEEP(30))
    cron._slot_renewers["s"] = stale
    slotlease_reaper(stale)
    slotlease_reaper(lambda: cron._slot_renewers.get("s"))
    assert await cron._claim_cluster_slot(cron.cron_jobs["s"]) is True
    new = cron._slot_renewers["s"]
    assert new is not stale  # replaced by a fresh renewer
    await _slotlease_cancel(stale, new)
    assert stale.cancelled()


# --- _spawn_slot_pursuit: single-flight ------------------------------------


async def test_slotlease_spawn_slot_pursuit_is_single_flight(
    slotlease_reaper,
):
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    job = cron.cron_jobs["s"]
    existing = asyncio.create_task(_SLOTLEASE_REAL_SLEEP(30))
    cron._slot_pursuits["s"] = existing
    slotlease_reaper(existing)
    cron._spawn_slot_pursuit(job, _slotlease_lease())
    assert cron._slot_pursuits["s"] is existing  # not replaced


async def test_slotlease_spawn_slot_pursuit_holds_the_newest_refused_launch(
    slotlease_reaper,
):
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    job = cron.cron_jobs["s"]
    existing = asyncio.create_task(_SLOTLEASE_REAL_SLEEP(30))
    cron._slot_pursuits["s"] = existing
    slotlease_reaper(existing)
    older = {"with_retries": True, "params": None}
    newer = {"with_retries": False, "params": {"region": "us"}}
    cron._spawn_slot_pursuit(job, _slotlease_lease(), older)
    cron._spawn_slot_pursuit(job, _slotlease_lease(), newer)
    # had both launches started, Replace would have let the newer one win
    assert cron._slot_pursuit_launch["s"] is newer
    assert cron._slot_pursuits["s"] is existing
    # a launch that hands nothing over (a pool entry) leaves it in place
    cron._spawn_slot_pursuit(job, _slotlease_lease())
    assert cron._slot_pursuit_launch["s"] is newer


async def test_slotlease_spawn_slot_pursuit_drops_the_launch_it_never_made():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    cron.state_backend = None  # the pursuit gives up at once
    cron._spawn_slot_pursuit(
        cron.cron_jobs["s"],
        _slotlease_lease(),
        {"with_retries": True, "params": None},
    )
    await cron._slot_pursuits["s"]
    await _SLOTLEASE_REAL_SLEEP(0)  # the task's done callback
    assert "s" not in cron._slot_pursuits
    assert "s" not in cron._slot_pursuit_launch


# --- _pursue_replace_slot --------------------------------------------------


async def test_slotlease_pursue_replace_no_backend_returns():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    cron.state_backend = None
    await cron._pursue_replace_slot(cron.cron_jobs["s"], _slotlease_lease())


async def test_slotlease_pursue_replace_append_failure_gives_up(caplog):
    import logging

    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    cron.state_backend = _SlotleaseBackend(append_exc=RuntimeError("no write"))
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._pursue_replace_slot(cron.cron_jobs["s"], _slotlease_lease())
    assert any(
        "could not record the cluster Replace cancel" in r.message
        for r in caplog.records
    )


async def test_slotlease_pursue_replace_stops_on_shutdown():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    backend = _SlotleaseBackend(read=_slotlease_lease())
    cron.state_backend = backend
    cron._stop_event.set()
    await cron._pursue_replace_slot(cron.cron_jobs["s"], _slotlease_lease())
    assert backend.appended  # the cancel request was recorded before stopping


async def test_slotlease_pursue_replace_relaunches_when_slot_frees(
    monkeypatch,
):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    # append ok, then the slot reads back free (holder released) -> relaunch.
    cron.state_backend = _SlotleaseBackend(read=None)
    relaunched = []

    async def _fake_launch(job, **kwargs):
        relaunched.append((job, kwargs))
        return True

    monkeypatch.setattr(cron, "maybe_launch_job", _fake_launch)
    # the launch that the refused claim handed to the pursuit
    held = {"with_retries": False, "params": {"region": "us"}}
    cron._slot_pursuit_launch["s"] = held
    # a reload lands while the pursuit waits, and the pursuit launches the
    # job's current configuration, whose declaration the values fit
    from cronstable.params import ParamSpec

    stale = cron.cron_jobs["s"]
    current = cron.cron_jobs["s"] = copy.copy(stale)
    current.params = (ParamSpec("region", default="eu"),)
    await cron._pursue_replace_slot(stale, _slotlease_lease())
    ((launched, kwargs),) = relaunched
    assert launched is current and kwargs == held
    assert "s" not in cron._slot_pursuit_launch
    # and it launches nothing for a job that the reload removed
    cron._slot_pursuit_launch["s"] = held
    del cron.cron_jobs["s"]
    await cron._pursue_replace_slot(current, _slotlease_lease())
    assert len(relaunched) == 1


async def test_slotlease_pursue_replace_without_a_launch_only_asks_to_yield(
    monkeypatch,
):
    # a pooled launch hands the pursuit nothing: its queue entry re-attempts
    # itself when the slot frees
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    backend = _SlotleaseBackend(read=None)
    cron.state_backend = backend
    relaunched = []

    async def _fake_launch(job, **kwargs):
        relaunched.append(job.name)
        return True

    monkeypatch.setattr(cron, "maybe_launch_job", _fake_launch)
    await cron._pursue_replace_slot(cron.cron_jobs["s"], _slotlease_lease())
    assert backend.appended and relaunched == []


async def test_slotlease_pursue_replace_read_error_is_ignored(monkeypatch, caplog):
    import logging

    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    # append ok; read raises (kept as observed = still foreign held), the
    # deadline (2 * ttl == 0) then trips and the launch is skipped.
    cron.state_backend = _SlotleaseBackend(read_exc=RuntimeError("blip"))
    cron._slot_ttl = 0.0
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._pursue_replace_slot(cron.cron_jobs["s"], _slotlease_lease())
    assert any("did not yield" in r.message for r in caplog.records)


async def test_slotlease_pursue_replace_read_cancel_propagates(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    cron.state_backend = _SlotleaseBackend(read_exc=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await cron._pursue_replace_slot(cron.cron_jobs["s"], _slotlease_lease())


# --- _slot_renewer ---------------------------------------------------------


async def test_slotlease_slot_renewer_returns_when_lease_gone(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron.state_backend = _SlotleaseBackend()
    # no lease recorded -> the renewer stands down on its first cycle.
    await asyncio.wait_for(cron._slot_renewer("s"), timeout=5)


async def test_slotlease_slot_renewer_retires_when_superseded(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron.state_backend = _SlotleaseBackend(renew=_slotlease_lease(holder="me#x"))
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder(), fence=5)
    # _slot_renewers has NO entry for "s": the renewer sees it was retired
    # mid-renew and stands down without touching _slot_leases.
    await asyncio.wait_for(cron._slot_renewer("s"), timeout=5)
    assert "s" in cron._slot_leases  # left for the finish path to release


class _SlotleaseRenewBackend:
    """Stateful renewer backend driven by a per-call script."""

    def __init__(self, cron, *, list_script, renew_script, read_script):
        self.cron = cron
        self.list_script = list(list_script)
        self.renew_script = list(renew_script)
        self.read_script = list(read_script)
        self.n = 0

    async def list_records(self, stream, *, limit=None, newest_first=False):
        self.n += 1
        item = self.list_script[min(self.n - 1, len(self.list_script) - 1)]
        if isinstance(item, Exception):
            raise item
        return item

    async def renew_lease(self, lease, ttl):
        item = self.renew_script[min(self.n - 1, len(self.renew_script) - 1)]
        if isinstance(item, Exception):
            raise item
        return item

    async def read_lease(self, name):
        item = self.read_script[min(self.n - 1, len(self.read_script) - 1)]
        if isinstance(item, Exception):
            raise item
        return item


async def test_slotlease_slot_renewer_list_error_then_taken_over(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    mine = _slotlease_lease(holder=cron._slot_holder(), fence=5)
    cron._slot_leases["s"] = mine
    backend = _SlotleaseRenewBackend(
        cron,
        # cycle 1: list raises -> recs=[]; renew succeeds -> stored, continue.
        # cycle 2: list ok empty; renew denied (None) -> read shows a peer
        #          took the slot over -> pop + return.
        list_script=[RuntimeError("list blip"), []],
        renew_script=[
            _slotlease_lease(holder=cron._slot_holder(), fence=6),
            None,
        ],
        read_script=[None, _slotlease_lease(holder="peer#9", fence=9)],
    )
    cron.state_backend = backend
    task = asyncio.create_task(cron._slot_renewer("s"))
    cron._slot_renewers["s"] = task
    await asyncio.wait_for(task, timeout=5)
    assert "s" not in cron._slot_leases  # dropped on the takeover


async def test_slotlease_slot_renewer_renew_timeout_then_error_then_taken_over(
    monkeypatch,
):
    delays = []

    async def sleep(delay):
        delays.append(delay)
        await _slotlease_fast_sleep()

    monkeypatch.setattr(asyncio, "sleep", sleep)
    _slow_first_renewal(monkeypatch)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    mine = _slotlease_lease(
        holder=cron._slot_holder(), fence=5, expires_at=time.time() + 15
    )
    cron._slot_leases["s"] = mine
    backend = _SlotleaseRenewBackend(
        cron,
        list_script=[[], [], []],
        # cycle 1: renew times out -> continue; cycle 2: renew errors ->
        # warn+continue; cycle 3: renew denied -> read shows takeover -> return.
        renew_script=[TimeoutError(), RuntimeError("EIO"), None],
        read_script=[None, None, _slotlease_lease(holder="peer#3", fence=7)],
    )
    cron.state_backend = backend
    task = asyncio.create_task(cron._slot_renewer("s"))
    cron._slot_renewers["s"] = task
    await asyncio.wait_for(task, timeout=5)
    assert "s" not in cron._slot_leases
    # After a failure, the next try comes before the lease expires, but a slow
    # try slows it down.
    assert max(delays[0], delays[2]) <= 7.5 < delays[1] == 10


async def test_slotlease_slot_renewer_replace_request_cancels_instance(
    monkeypatch,
):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    mine = _slotlease_lease(holder=cron._slot_holder(), fence=5)
    cron._slot_leases["s"] = mine

    class _FakeRun:
        def __init__(self):
            self.replaced = False
            self.ended = False
            self.cancelled = False

        async def cancel(self):
            self.cancelled = True

    run = _FakeRun()
    cron.running_jobs["s"] = [run]
    backend = _SlotleaseRenewBackend(
        cron,
        # cycle 1: a cancel record aimed at our fence -> cancel the instance;
        #          renew denied -> read shows our own lease -> keep going.
        # cycle 2: no record; renew denied -> read shows takeover -> return.
        list_script=[
            [{"kind": "cancel", "fence": 5, "by": "peerZ"}],
            [],
        ],
        renew_script=[None, None],
        read_script=[
            _slotlease_lease(holder=cron._slot_holder(), fence=5),
            _slotlease_lease(holder="peer#4", fence=8),
        ],
    )
    cron.state_backend = backend
    task = asyncio.create_task(cron._slot_renewer("s"))
    cron._slot_renewers["s"] = task
    await asyncio.wait_for(task, timeout=5)
    assert run.replaced is True and run.cancelled is True


async def test_slotlease_replace_request_leaves_an_ended_instance_alone():
    # An instance that has ended keeps its outcome: the request neither
    # marks it replaced nor cancels it.
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)

    class _EndedRun:
        replaced = False
        ended = True

        async def cancel(self):
            raise AssertionError("cancelled an instance that has ended")

    run = _EndedRun()
    cron.running_jobs["s"] = [run]
    cron._cancel_replaced_instances("s", "peerZ")
    assert run.replaced is False
    assert not cron._replace_cancel_tasks


async def test_slotlease_slot_renewer_replace_cancel_runs_in_background(
    monkeypatch, caplog
):
    # cancel() outlasts several renew periods, as a SIGTERM'd process
    # draining towards killTimeout does; the renewer must keep renewing
    # meanwhile, and the persisting cancel record must not re-signal.
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    mine = _slotlease_lease(holder=cron._slot_holder(), fence=5)
    cron._slot_leases["s"] = mine
    drained = asyncio.Event()

    class _SlowRun:
        def __init__(self):
            self.replaced = False
            self.ended = False
            self.cancel_calls = 0
            self.config = cron.cron_jobs["s"]

        async def cancel(self):
            self.cancel_calls += 1
            await drained.wait()

    class _BrokenRun(_SlowRun):
        async def cancel(self):
            self.cancel_calls += 1
            raise RuntimeError("signal failed")

    class _CountingBackend(_SlotleaseRenewBackend):
        renews = 0

        async def renew_lease(self, lease, ttl):
            self.renews += 1
            return await super().renew_lease(lease, ttl)

    slow, broken = _SlowRun(), _BrokenRun()
    cron.running_jobs["s"] = [slow, broken]
    backend = _CountingBackend(
        cron,
        # the cancel record is re-read every cycle; renewals keep landing
        # until cycle 4 shows a takeover.
        list_script=[[{"kind": "cancel", "fence": 5, "by": "peerZ"}]],
        renew_script=[mine, mine, mine, None],
        read_script=[
            None,
            None,
            None,
            _slotlease_lease(holder="peer#4", fence=8),
        ],
    )
    cron.state_backend = backend
    task = asyncio.create_task(cron._slot_renewer("s"))
    cron._slot_renewers["s"] = task
    while backend.renews < 2:
        await _SLOTLEASE_REAL_SLEEP(0)
    # two renewals landed with the slow cancel still pending
    assert not drained.is_set()
    assert slow.cancel_calls == 1 and broken.cancel_calls == 1
    assert slow.replaced is True and broken.replaced is True
    assert cron._replace_cancel_tasks
    drained.set()
    await asyncio.wait_for(task, timeout=5)
    await asyncio.gather(
        *list(cron._replace_cancel_tasks), return_exceptions=True
    )
    await _SLOTLEASE_REAL_SLEEP(0)
    assert slow.cancel_calls == 1  # the record re-read each cycle is inert
    assert not cron._replace_cancel_tasks
    assert "cancelling the replaced instance failed" in caplog.text


async def test_slotlease_slot_renewer_period_follows_slot_ttl(monkeypatch):
    # a state-section reload lowers slotTtlSeconds under a kept renewer:
    # the next period is a third of the new TTL.
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_ttl = 30.0
    delays = []

    async def _recording_sleep(delay, *args, **kwargs):
        delays.append(delay)
        cron._slot_ttl = 6.0
        await _SLOTLEASE_REAL_SLEEP(0)

    monkeypatch.setattr(asyncio, "sleep", _recording_sleep)
    mine = _slotlease_lease(holder=cron._slot_holder(), fence=5)
    cron._slot_leases["s"] = mine
    backend = _SlotleaseRenewBackend(
        cron,
        list_script=[[], []],
        renew_script=[mine, None],
        read_script=[None, _slotlease_lease(holder="peer#9", fence=9)],
    )
    cron.state_backend = backend
    task = asyncio.create_task(cron._slot_renewer("s"))
    cron._slot_renewers["s"] = task
    await asyncio.wait_for(task, timeout=5)
    assert delays == [10.0, 2.0]


async def test_slotlease_slot_renewer_waits_out_backend_gap(monkeypatch):
    # between the old backend's stop() and the replacement's start() the
    # renewer sees no backend; with the lease still held it idles that
    # period out and renews through the replacement.
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_leases["s"] = _slotlease_lease(
        holder=cron._slot_holder(), fence=5
    )
    backend = _SlotleaseRenewBackend(
        cron,
        list_script=[[]],
        renew_script=[None],
        read_script=[_slotlease_lease(holder="peer#9", fence=9)],
    )
    seen = []

    async def _gap_sleep(delay, *args, **kwargs):
        seen.append(cron.state_backend)
        if len(seen) == 2:
            cron.state_backend = backend
        await _SLOTLEASE_REAL_SLEEP(0)

    monkeypatch.setattr(asyncio, "sleep", _gap_sleep)
    assert cron.state_backend is None
    task = asyncio.create_task(cron._slot_renewer("s"))
    cron._slot_renewers["s"] = task
    await asyncio.wait_for(task, timeout=5)
    assert seen == [None, None]  # one idle period, then the takeover cycle
    assert backend.n == 1
    assert "s" not in cron._slot_leases


async def test_slotlease_previous_backend_serves_after_a_failed_edit(
    stateful_cron, slotlease_reaper, monkeypatch
):
    # Without the renewals, another node would start the job a second time.
    cron = await stateful_cron(_SLOTLEASE_CLUSTER_FORBID)
    job, backend = cron.cron_jobs["s"], cron.state_backend
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    assert await cron._claim_cluster_slot(job)
    slotlease_reaper(cron._slot_renewers["s"])
    cron.state_backend = None
    for _ in range(2):  # the first renewal can have begun before
        lease = cron._slot_leases["s"]
        async with asyncio.timeout(5):
            while cron._slot_leases["s"] is lease:
                await _SLOTLEASE_REAL_SLEEP(0.01)
    await cron._release_cluster_slot(job)
    await asyncio.gather(*cron._pending_state_writes)
    assert await backend.read_lease("slots/s") is None


async def test_slotlease_store_teardown_drops_idle_lease_quietly(
    stateful_cron, caplog
):
    # the store-move warning names live runs only; an idle lease (a run
    # between finish and release) is dropped without one.
    cron = await stateful_cron(_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_leases["s"] = _slotlease_lease(
        holder=cron._slot_holder(), fence=5
    )
    await cron.start_stop_state(None)
    assert cron.state_backend is None
    assert cron._slot_leases == {}
    assert "stays in the previous state store" not in caplog.text


async def test_slotlease_respelled_same_store_keeps_slots(
    stateful_cron, slotlease_reaper, tmp_path, caplog
):
    # the store's identity is what the backend resolves: an explicit
    # ``deploymentId: default`` or a respelled path names the same store,
    # so the held slot and its renewer keep across the rebuild; a real
    # move still drops them
    cron = await stateful_cron(_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_leases["s"] = _slotlease_lease(
        holder=cron._slot_holder(), fence=5
    )
    renewer = asyncio.create_task(cron._slot_renewer("s"))
    slotlease_reaper(renewer)
    cron._slot_renewers["s"] = renewer
    cron.running_jobs["s"] = [object()]
    respelled = str(tmp_path) + "/."
    for section in (
        "state:\n  path: {}\n  deploymentId: default\n".format(tmp_path),
        "state:\n  path: {}\n  maxRunsPerJob: 200\n".format(respelled),
    ):
        await start_state(cron, _state_cfg(section))
        assert cron.state_backend is not None
        assert "s" in cron._slot_leases and not renewer.done()
    assert "stays in the previous state store" not in caplog.text
    await start_state(
        cron,
        _state_cfg("state:\n  path: {}\n".format(tmp_path / "moved"))
    )
    assert cron._slot_leases == {} and cron._slot_renewers == {}
    await asyncio.sleep(0)
    assert renewer.cancelled()
    assert "stays in the previous state store" in caplog.text
    await cron._stop_job_api()


@pytest.mark.parametrize("removed", [False, True])
async def test_slotlease_store_change_while_down_drops_slots(
    stateful_cron, slotlease_reaper, tmp_path, monkeypatch, caplog, removed
):
    # a same-store reload whose restart fails keeps the held slots for the
    # retry; a move (or the section's removal) during that outage has no
    # live backend to compare against and still drops them.
    cron = await stateful_cron(_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_leases["s"] = _slotlease_lease(
        holder=cron._slot_holder(), fence=5
    )
    renewer = asyncio.create_task(cron._slot_renewer("s"))
    slotlease_reaper(renewer)
    cron._slot_renewers["s"] = renewer
    cron.running_jobs["s"] = [object()]  # a live run: the warning names it
    real_make = cronstable.cron.make_state_backend

    def _down(*args, **kwargs):
        raise OSError("mount gone")

    monkeypatch.setattr(cronstable.cron, "make_state_backend", _down)
    await start_state(
        cron,
        _state_cfg(
            "state:\n  path: {}\n  maxRunsPerJob: 200\n".format(tmp_path)
        )
    )
    assert cron.state_backend is None
    assert "s" in cron._slot_leases and not renewer.done()
    assert "stays in the previous state store" not in caplog.text
    monkeypatch.setattr(cronstable.cron, "make_state_backend", real_make)
    target = (
        None
        if removed
        else _state_cfg("state:\n  path: {}\n".format(tmp_path / "moved"))
    )
    await start_state(cron, target)
    assert (cron.state_backend is None) is removed
    assert cron._slot_leases == {} and cron._slot_renewers == {}
    await asyncio.sleep(0)
    assert renewer.cancelled()
    assert "stays in the previous state store" in caplog.text
    await cron._stop_job_api()


# --- release paths ---------------------------------------------------------


async def test_slotlease_release_cluster_slot_decrements_refcount():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_refs["s"] = 2
    await cron._release_cluster_slot(cron.cron_jobs["s"])
    assert cron._slot_refs["s"] == 1  # still one user; lease kept


async def test_slotlease_release_cluster_slot_kept_while_instance_runs():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_refs["s"] = 1
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder())
    cron.running_jobs["s"] = [object()]  # a spawning instance still present
    await cron._release_cluster_slot(cron.cron_jobs["s"])
    assert "s" in cron._slot_leases  # not released out from under the run
    assert "s" not in cron._slot_refs


async def test_slotlease_release_cluster_slot_releases_lease():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    lease = _slotlease_lease(holder=cron._slot_holder())
    backend = _SlotleaseBackend()
    cron.state_backend = backend
    cron._slot_refs["s"] = 1
    cron._slot_leases["s"] = lease
    renewer = asyncio.create_task(_SLOTLEASE_REAL_SLEEP(30))
    cron._slot_renewers["s"] = renewer
    await cron._release_cluster_slot(cron.cron_jobs["s"])
    for task in list(cron._pending_state_writes):
        await task
    assert renewer.cancelled() or renewer.done()
    assert backend.released == [lease]


async def test_slotlease_release_cluster_slot_phantom_cleanup():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    backend = _SlotleaseBackend(read=None)  # no lease on disk -> nothing to free
    cron.state_backend = backend
    cron._slot_refs["s"] = 1  # a degraded launch left a ref but no lease
    await cron._release_cluster_slot(cron.cron_jobs["s"])
    for task in list(cron._pending_state_writes):
        await task
    assert backend.released == []


async def test_slotlease_release_slot_lease_no_backend():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron.state_backend = None
    await cron._release_slot_lease("s", _slotlease_lease())  # returns, no error


async def test_slotlease_release_slot_lease_skips_when_reclaimed():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    backend = _SlotleaseBackend()
    cron.state_backend = backend
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder())
    await cron._release_slot_lease("s", _slotlease_lease())
    assert backend.released == []  # a fresh claim adopted the on-disk lease


async def test_slotlease_release_slot_lease_warns_on_error(caplog):
    import logging

    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron.state_backend = _SlotleaseBackend(release_exc=RuntimeError("EROFS"))
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        await cron._release_slot_lease("s", _slotlease_lease())
    assert any(
        "failed to release the concurrency slot" in r.message
        for r in caplog.records
    )


async def test_slotlease_release_phantom_slot_no_backend():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron.state_backend = None
    await cron._release_phantom_slot("s")  # returns, no error


async def test_slotlease_release_phantom_slot_releases_own_lease():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    mine = _slotlease_lease(holder=cron._slot_holder())
    backend = _SlotleaseBackend(read=mine)
    cron.state_backend = backend
    await cron._release_phantom_slot("s")
    assert backend.released == [mine]


async def test_slotlease_release_phantom_slot_swallows_error():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron.state_backend = _SlotleaseBackend(read_exc=RuntimeError("EIO"))
    await cron._release_phantom_slot("s")  # best-effort; no raise


# --- maybe_launch_job: cluster start-failure hands the slot back -----------


async def test_slotlease_maybe_launch_job_releases_slot_on_start_failure(
    monkeypatch,
):
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    job = cron.cron_jobs["s"]

    async def _claim(j, launch=None, refusals=None):
        return True

    monkeypatch.setattr(cron, "_claim_cluster_slot", _claim)
    released = []

    async def _release(j):
        released.append(j.name)

    monkeypatch.setattr(cron, "_release_cluster_slot", _release)
    finished = []

    class _Api:
        async def finish_run(self, token):
            finished.append(token)

    cron._job_api = _Api()

    async def _fake_prepare(j, rs, **kwargs):
        return ("tok123", {"CRONSTABLE_RUN_ID": "rid"})

    monkeypatch.setattr(cron, "_prepare_job_api_run", _fake_prepare)

    class _BoomRun:
        def __init__(self, *args, **kwargs):
            pass

        async def start(self):
            raise RuntimeError("spawn failed")

    monkeypatch.setattr(cronstable.cron, "RunningJob", _BoomRun)
    with pytest.raises(RuntimeError):
        await cron.maybe_launch_job(job)
    assert released == ["s"]
    assert finished == ["tok123"]


async def test_slotlease_maybe_launch_job_releases_slot_on_prepare_cancel(
    monkeypatch,
):
    """Cancellation inside _prepare_job_api_run hands the claim back.

    Staging fromFile secrets awaits the executor, so a client gone
    mid-POST cancels the launch right there; the claim made a few lines
    above must not outlive it (the leak pinned here kept the refcount and
    renew task forever, wedging a Forbid job cluster-wide).  finish_run
    stays uncalled: the await precedes register_run, so no token exists.
    """
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    job = cron.cron_jobs["s"]

    async def _claim(j, launch=None, refusals=None):
        return True

    monkeypatch.setattr(cron, "_claim_cluster_slot", _claim)
    released = []

    async def _release(j):
        released.append(j.name)

    monkeypatch.setattr(cron, "_release_cluster_slot", _release)
    finished = []

    class _Api:
        async def finish_run(self, token):
            finished.append(token)

    cron._job_api = _Api()
    parked = asyncio.Event()

    async def _hung_prepare(j, rs, **kwargs):
        parked.set()
        await asyncio.sleep(3600)

    monkeypatch.setattr(cron, "_prepare_job_api_run", _hung_prepare)
    task = asyncio.create_task(cron.maybe_launch_job(job))
    await parked.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert released == ["s"]
    assert finished == []


async def test_slotlease_launch_that_never_starts_leaves_the_pursuit_waiting(
    monkeypatch, slotlease_reaper
):
    """Only a run that started stands a waiting Replace pursuit down.

    A launch that claims the slot and is then cancelled (a client gone
    mid-POST) hands the claim back and starts nothing, so the launch that
    the pursuit holds is still the newest one to make.
    """
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    job = cron.cron_jobs["s"]
    pursuit = asyncio.create_task(_SLOTLEASE_REAL_SLEEP(30))
    slotlease_reaper(pursuit)
    held = {"with_retries": True, "params": None}
    cron._slot_pursuits["s"] = pursuit
    cron._slot_pursuit_launch["s"] = held

    async def _claim(j, launch=None, refusals=None):
        return True

    async def _release(j):
        pass

    monkeypatch.setattr(cron, "_claim_cluster_slot", _claim)
    monkeypatch.setattr(cron, "_release_cluster_slot", _release)
    parked = asyncio.Event()

    async def _hung_prepare(j, rs, **kwargs):
        parked.set()
        await asyncio.sleep(3600)

    monkeypatch.setattr(cron, "_prepare_job_api_run", _hung_prepare)
    task = asyncio.create_task(cron.maybe_launch_job(job))
    await parked.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await _SLOTLEASE_REAL_SLEEP(0)
    assert not pursuit.done()
    assert cron._slot_pursuit_launch["s"] is held


# --- cancellation propagates through every store call (never swallowed) -----


async def test_slotlease_claim_read_lease_cancel_propagates(monkeypatch):
    cron = _slotlease_cluster_cron(monkeypatch=monkeypatch)
    cron.state_backend = _SlotleaseBackend(
        acquire=None, read_exc=asyncio.CancelledError()
    )
    with pytest.raises(asyncio.CancelledError):
        await cron._claim_cluster_slot(cron.cron_jobs["s"])


async def test_slotlease_pursue_replace_append_cancel_propagates():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    cron.state_backend = _SlotleaseBackend(append_exc=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await cron._pursue_replace_slot(cron.cron_jobs["s"], _slotlease_lease())


async def test_slotlease_slot_renewer_list_cancel_propagates(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder())

    class _B:
        async def list_records(self, stream, *, limit=None, newest_first=False):
            raise asyncio.CancelledError

    cron.state_backend = _B()
    with pytest.raises(asyncio.CancelledError):
        await cron._slot_renewer("s")


async def test_slotlease_slot_renewer_renew_cancel_propagates(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder())

    class _B:
        async def list_records(self, stream, *, limit=None, newest_first=False):
            return []

        async def renew_lease(self, lease, ttl):
            raise asyncio.CancelledError

    cron.state_backend = _B()
    with pytest.raises(asyncio.CancelledError):
        await cron._slot_renewer("s")


async def test_slotlease_slot_renewer_readback_error_then_takeover(
    monkeypatch,
):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder(), fence=5)
    backend = _SlotleaseRenewBackend(
        cron,
        list_script=[[], []],
        # renew denied both cycles; cycle 1 read-back errors -> continue,
        # cycle 2 read-back shows a takeover -> pop + return.
        renew_script=[None, None],
        read_script=[
            RuntimeError("blip"),
            _slotlease_lease(holder="peer#2", fence=8),
        ],
    )
    cron.state_backend = backend
    task = asyncio.create_task(cron._slot_renewer("s"))
    cron._slot_renewers["s"] = task
    await asyncio.wait_for(task, timeout=5)
    assert "s" not in cron._slot_leases


async def test_slotlease_slot_renewer_readback_cancel_propagates(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder(), fence=5)

    class _B:
        async def list_records(self, stream, *, limit=None, newest_first=False):
            return []

        async def renew_lease(self, lease, ttl):
            return None  # denied -> falls through to the read-back

        async def read_lease(self, name):
            raise asyncio.CancelledError

    cron.state_backend = _B()
    task = asyncio.create_task(cron._slot_renewer("s"))
    cron._slot_renewers["s"] = task
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=5)


async def test_slotlease_release_slot_lease_cancel_propagates():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron.state_backend = _SlotleaseBackend(release_exc=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await cron._release_slot_lease("s", _slotlease_lease())


async def test_slotlease_release_phantom_slot_skips_when_claim_present():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    backend = _SlotleaseBackend(read=_slotlease_lease(holder=cron._slot_holder()))
    cron.state_backend = backend
    cron._slot_leases["s"] = _slotlease_lease(holder=cron._slot_holder())
    await cron._release_phantom_slot("s")
    assert backend.released == []  # a live claim owns the slot; not a phantom


async def test_slotlease_release_phantom_slot_cancel_propagates():
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_FORBID)
    cron.state_backend = _SlotleaseBackend(read_exc=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await cron._release_phantom_slot("s")


# Non-cluster start-failure cleanup and the slot pursuit poll loop.

_SLOTLEASE_NODE_JOB = job_yaml("s", "echo hi")


async def test_slotlease_maybe_launch_node_scope_start_failure_finishes_run(
    monkeypatch,
):
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_NODE_JOB)
    job = cron.cron_jobs["s"]
    released = []

    async def _release(j):
        released.append(j.name)

    monkeypatch.setattr(cron, "_release_cluster_slot", _release)
    finished = []

    class _Api:
        async def finish_run(self, token):
            finished.append(token)

    cron._job_api = _Api()

    async def _fake_prepare(j, rs, **kwargs):
        return ("tokN", {})

    monkeypatch.setattr(cron, "_prepare_job_api_run", _fake_prepare)

    class _BoomRun:
        def __init__(self, *args, **kwargs):
            pass

        async def start(self):
            raise RuntimeError("spawn failed")

    monkeypatch.setattr(cronstable.cron, "RunningJob", _BoomRun)
    with pytest.raises(RuntimeError):
        await cron.maybe_launch_job(job)
    assert released == []  # node scope: no cluster slot to hand back
    assert finished == ["tokN"]  # but the job-API run registration is dropped


async def test_slotlease_maybe_launch_start_failure_without_job_api(
    monkeypatch,
):
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_NODE_JOB)
    job = cron.cron_jobs["s"]

    async def _fake_prepare(j, rs, **kwargs):
        return (None, {})

    monkeypatch.setattr(cron, "_prepare_job_api_run", _fake_prepare)
    cron._job_api = None

    class _BoomRun:
        def __init__(self, *args, **kwargs):
            pass

        async def start(self):
            raise RuntimeError("spawn failed")

    monkeypatch.setattr(cronstable.cron, "RunningJob", _BoomRun)
    with pytest.raises(RuntimeError):
        await cron.maybe_launch_job(job)


async def test_slotlease_pursue_replace_polls_until_slot_frees(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", _slotlease_fast_sleep)
    cron = cronstable.cron.Cron(None, config_yaml=_SLOTLEASE_CLUSTER_REPLACE)
    cron._slot_ttl = 100.0  # deadline is far off, so the poll loop iterates
    reads = [_slotlease_lease(), None]  # foreign held, then the holder yields

    class _B:
        async def append_record(self, stream, data, *, prune_keep=None,
                                 prune_latest_by=None):
            return "rid"

        async def read_lease(self, name):
            return reads.pop(0) if reads else None

    cron.state_backend = _B()
    relaunched = []

    async def _launch(job, **kwargs):
        relaunched.append(job.name)
        return True

    monkeypatch.setattr(cron, "maybe_launch_job", _launch)
    cron._slot_pursuit_launch["s"] = {"with_retries": True, "params": None}
    await cron._pursue_replace_slot(cron.cron_jobs["s"], _slotlease_lease())
    assert relaunched == ["s"]

"""The loopback job-state API and its cron wiring.

Where test_state_job_primitives.py exercises the backend primitives and the
pure logic layer, this file exercises the *server*: it starts a real
:class:`cronstable.jobapi.JobStateAPI` (which binds an ephemeral 127.0.0.1
port) and drives it over real HTTP with an aiohttp client -- the same wire the
`cronstable` job CLI speaks -- covering auth, every primitive's endpoint, the
lease-backed lock manager, and run-scoped secrets.  It then checks the cron
wiring end to end: env injection at launch and token/lock cleanup at finish.

Style: bare ``async def`` tests, real temp store via the conftest ``job_api``
harness (the config-override cases build theirs via its conftest sibling,
``job_api_factory``), no frozen clock (lock TTLs are kept at the floor, and
only one test waits for a renewal).
"""

import asyncio
import datetime
import io
import json
import logging
import os
import sys
import time

import aiohttp
import pytest
from aiohttp import web

import cronstable.cron
import cronstable.state
from cronstable import jobapi, netutil
from cronstable.config import parse_config_string
from cronstable.cron import Cron, JobRunInfo
from cronstable.job import JobOutputStream, RunningJob
from cronstable.jobapi import (
    MAX_LOCK_PERMITS,
    MAX_LOCK_TTL,
    JobLockManager,
    JobStateAPI,
    RunContext,
    run_environment,
)
from cronstable.jobstate import JobStateError
from cronstable.state import FilesystemStateBackend, Lease
from tests._helpers import (
    _drain_state_writes,
    _free_port,
    _instant_sleep,
    _slow_first_renewal,
    _state_cfg,
    _wait_until,
    bare_http_raises,
    begin_request,
    start_state,
)

_ONE_JOB = (
    "state:\n  path: {path}\n"
    "jobs:\n  - name: j\n    command: 'true'\n    schedule: '* * * * *'\n"
)


def _ctx(token="tok", job="job", secrets=None, allowed_scopes=None):
    return RunContext(
        token=token,
        run_id="rid-" + token,
        job_name=job,
        attempt=0,
        scheduled_at=None,
        host="h",
        default_scope=job,
        allowed_scopes=set(allowed_scopes or ()),
        secrets=secrets or {},
    )


def _auth(token="tok"):
    return {"Authorization": "Bearer " + token}


# --------------------------------------------------------------------------
# Auth
# --------------------------------------------------------------------------


async def test_auth_required(job_api):
    api = job_api.api
    async with aiohttp.ClientSession() as s:
        r = await s.get(api.base_url + "/v1/run")
        assert r.status == 401
        r = await s.get(api.base_url + "/v1/run", headers=_auth("wrong"))
        assert r.status == 401
        r = await s.get(api.base_url + "/v1/run", headers=_auth())
        assert r.status == 200
        body = await r.json()
        assert body["job"] == "job"


async def test_auth_non_ascii_token_is_401_not_500(job_api):
    # compare_digest raises TypeError for a non-ASCII str, which used to
    # escape the auth check as a 500 + logged traceback; a garbage token can
    # never validate, so the answer on this boundary must be a clean 401.
    async with aiohttp.ClientSession() as s:
        r = await s.get(
            job_api.url("/v1/run"),
            headers={"Authorization": "Bearer t\xf6k"},
        )
        assert r.status == 401


# --------------------------------------------------------------------------
# The JSON error envelope
# --------------------------------------------------------------------------

# The four `get` routes that used to answer with a bare
# `raise web.HTTPNotFound()`.  error_mw re-raised HTTPException unwrapped, so
# unlike the web API's these really did reach the caller as text/plain
# `404: Not Found`.  Each reason names the missing thing, and the scoped
# three name the scope as well: it defaults to the run's own job name, so a
# caller who omitted `scope` and looked in the wrong namespace otherwise has
# nothing to go on.
_JOB_API_404_ROUTES = [
    ("/v1/kv/get?key=absent", "key 'absent' is not set in scope 'job'"),
    (
        "/v1/cursor/get?name=missing",
        "cursor 'missing' is not set in scope 'job'",
    ),
    (
        "/v1/artifact/get?name=nope",
        "artifact 'nope' not found in scope 'job'",
    ),
    (
        "/v1/secret/get?name=OTHER",
        "secret 'OTHER' is not staged for this run",
    ),
    # the row that can tell the two strings apart. Everywhere above, the
    # requested scope and the run's job name are both 'job', so a handler
    # formatting ctx.job_name instead of the RESOLVED scope would pass
    # every one of them. This one names a different scope ('global' needs
    # no stateAllowedScopes entry, per test_kv_explicit_scope_shared).
    (
        "/v1/kv/get?scope=global&key=absent",
        "key 'absent' is not set in scope 'global'",
    ),
]


@pytest.mark.parametrize("path,reason", _JOB_API_404_ROUTES)
async def test_job_api_404s_name_what_was_not_found(job_api, path, reason):
    r = await job_api.session.get(job_api.url(path))
    assert r.status == 404
    assert r.content_type == "application/json"
    assert await r.json() == {"error": reason}


async def test_job_api_errors_carry_the_json_envelope(job_api):
    # Everything error_mw did not build itself used to escape as aiohttp's
    # text/plain: the deliberately reasonless 401s, the router's own 404 on
    # an unrouted /v1 path and 405 on a wrong method. The 401 keeps its
    # reasonless body on purpose (see JobStateAPI._run), but its SHAPE is
    # the envelope like every other failure on this endpoint.
    async with aiohttp.ClientSession() as s:
        for headers in ({}, _auth("garbage")):
            r = await s.get(job_api.url("/v1/run"), headers=headers)
            assert r.status == 401
            assert r.content_type == "application/json"
            assert "error" in await r.json()

    r = await job_api.session.get(job_api.url("/v1/nope"))
    assert r.status == 404
    assert r.content_type == "application/json"
    assert "error" in await r.json()

    r = await job_api.session.post(job_api.url("/v1/kv/get"))
    assert r.status == 405
    assert r.content_type == "application/json"
    assert "error" in await r.json()
    # the header the 405 legitimately owns survives the rewrap; only the
    # pair describing the replaced body is dropped.
    assert "GET" in r.headers.get("Allow", "")


async def test_job_api_500_carries_the_json_envelope(
    job_api, monkeypatch, caplog
):
    # error_mw's last arm, the one change here that alters behavior on
    # EVERY route rather than the four in scope. Before it, an unhandled
    # error escaped to aiohttp's own handler and answered text/plain, so
    # the 500 was the one status a job's client could not parse like the
    # rest. It is a no-leak arm: the caller gets a fixed sentence and the
    # real reason goes only to the log, so BOTH halves are asserted here.
    # Reverting the arm must fail this test.
    async def _boom(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(jobapi.jobstate, "kv_get", _boom)
    with caplog.at_level(logging.ERROR, logger="cronstable.jobapi"):
        r = await job_api.session.get(job_api.url("/v1/kv/get?key=k"))
    assert r.status == 500
    assert r.content_type == "application/json"
    body = await r.text()
    assert json.loads(body) == {
        "error": "internal error; the reason is in the cronstable log"
    }
    assert "boom" not in body  # the reason never reaches the caller
    assert "boom" in caplog.text  # but it does reach the log


async def test_job_api_error_mw_passes_through_non_rewrap_cases(job_api):
    # The two disjuncts of error_mw's pass-through guard, which no route in
    # jobapi.py can reach today: nothing here redirects, and the bare-raise
    # guard forbids naming a web.HTTP* class outside the reasonless 401. The
    # branch is kept so the arm stays diff-identical with cron.py's
    # _error_envelope_middleware (change one, change the other), and it is
    # pinned here rather than left uncovered.
    async def _redirect(request):
        raise web.HTTPFound("/elsewhere")

    async def _already_json(request):
        raise web.HTTPNotFound(
            text=json.dumps({"error": "built by a handler"}),
            content_type="application/json",
        )

    from aiohttp.test_utils import TestClient, TestServer

    app = web.Application(middlewares=job_api.api._middlewares())
    app.router.add_get("/redirect", _redirect)
    app.router.add_get("/json", _already_json)
    async with TestClient(TestServer(app)) as client:
        r = await client.get("/redirect", allow_redirects=False)
        assert r.status == 302  # sub-400: untouched, not rewrapped
        assert r.content_type != "application/json"
        assert r.headers["Location"] == "/elsewhere"
        r = await client.get("/json")
        assert r.status == 404
        assert r.content_type == "application/json"
        assert await r.json() == {"error": "built by a handler"}


def test_no_job_api_handler_raises_a_bare_http_error():
    # The same pin cronstable/cron.py carries in tests/test_cron_web.py,
    # scanned here because this is jobapi's own test home: an error
    # response is built through JobStateError (which error_mw turns into
    # the envelope with its status), never by naming a web.HTTP* class in
    # a raise or a return. HTTPUnauthorized is allowlisted only for an
    # ARGUMENTLESS raise, which is what makes its body reasonless, and the
    # rationale is written at its three sites in JobStateAPI._run.
    assert bare_http_raises(jobapi.__file__) == []


# --------------------------------------------------------------------------
# KV over HTTP
# --------------------------------------------------------------------------


async def test_kv_http_roundtrip(job_api):
    api, s = job_api.api, job_api.session
    r = await s.post(
        api.base_url + "/v1/kv/set", json={"key": "k", "value": "v"}
    )
    assert r.status == 200
    r = await s.get(api.base_url + "/v1/kv/get?key=k")
    assert (await r.json())["value"] == "v"
    r = await s.get(api.base_url + "/v1/kv/get?key=absent")
    assert r.status == 404
    r = await s.get(api.base_url + "/v1/kv/list")
    assert [k["key"] for k in (await r.json())["keys"]] == ["k"]
    r = await s.post(api.base_url + "/v1/kv/delete", json={"key": "k"})
    assert (await r.json())["existed"] is True
    r = await s.get(api.base_url + "/v1/kv/get?key=k")
    assert r.status == 404


async def test_kv_default_scope_is_job_name(job_api):
    api, backend = job_api.api, job_api.backend
    # re-registering "tok" replaces the fixture's default run: same token,
    # but the job (and so the default scope) is now "alpha".
    api.register_run(_ctx(job="alpha"))
    await job_api.session.post(
        api.base_url + "/v1/kv/set", json={"key": "k", "value": "v"}
    )
    # landed in the job's own scope, not some global default.
    from cronstable import jobstate

    assert (await jobstate.kv_get(backend, "alpha", "k"))["value"] == "v"
    assert await jobstate.kv_get(backend, "global", "k") is None


async def test_kv_explicit_scope_shared(job_api):
    api = job_api.api
    api.register_run(_ctx(token="a", job="alpha"))
    api.register_run(_ctx(token="b", job="beta"))
    async with aiohttp.ClientSession() as s:
        await s.post(
            api.base_url + "/v1/kv/set",
            json={"scope": "global", "key": "shared", "value": "x"},
            headers=_auth("a"),
        )
        r = await s.get(
            api.base_url + "/v1/kv/get?scope=global&key=shared",
            headers=_auth("b"),
        )
        assert (await r.json())["value"] == "x"


async def test_kv_scope_naming_another_jobs_scope_is_forbidden(job_api):
    # "beta" is job alpha's own private default scope: without an explicit
    # allowlist entry, alpha may not name it (would let one job read/write/
    # destroy an unrelated job's state -- see cronstable.jobapi._scope).
    api = job_api.api
    api.register_run(_ctx(token="a", job="alpha"))
    api.register_run(_ctx(token="b", job="beta"))
    async with aiohttp.ClientSession() as s:
        await s.post(
            api.base_url + "/v1/kv/set",
            json={"key": "k", "value": "secret"},
            headers=_auth("b"),
        )
        r = await s.get(
            api.base_url + "/v1/kv/get?scope=beta&key=k",
            headers=_auth("a"),
        )
        assert r.status == 403
        r = await s.post(
            api.base_url + "/v1/kv/delete",
            json={"scope": "beta", "key": "k"},
            headers=_auth("a"),
        )
        assert r.status == 403
    # beta's value survived the attempted cross-job reach-in.
    from cronstable import jobstate

    got = await jobstate.kv_get(job_api.backend, "beta", "k")
    assert got["value"] == "secret"


async def test_kv_scope_allowlisted_explicitly_permitted(job_api):
    api = job_api.api
    api.register_run(
        _ctx(token="a", job="alpha", allowed_scopes=["shared-team"])
    )
    async with aiohttp.ClientSession(headers=_auth("a")) as s:
        r = await s.post(
            api.base_url + "/v1/kv/set",
            json={"scope": "shared-team", "key": "k", "value": "v"},
        )
        assert r.status == 200
        r = await s.get(api.base_url + "/v1/kv/get?scope=shared-team&key=k")
        assert (await r.json())["value"] == "v"


async def test_kv_value_size_limit_413(job_api_factory):
    job_api = await job_api_factory(maxValueBytes=8)
    r = await job_api.session.post(
        job_api.url("/v1/kv/set"),
        json={"key": "k", "value": "x" * 100},
    )
    assert r.status == 413


# --------------------------------------------------------------------------
# Cursor over HTTP
# --------------------------------------------------------------------------


async def test_cursor_http_monotonic(job_api):
    api, s = job_api.api, job_api.session
    r = await s.post(
        api.base_url + "/v1/cursor/advance",
        json={"name": "wm", "value": 100},
    )
    assert (await r.json()) == {"value": 100, "advanced": True}
    r = await s.post(
        api.base_url + "/v1/cursor/advance",
        json={"name": "wm", "value": 50},
    )
    assert (await r.json()) == {"value": 100, "advanced": False}
    r = await s.get(api.base_url + "/v1/cursor/get?name=wm")
    assert (await r.json())["value"] == 100


# --------------------------------------------------------------------------
# Idempotency over HTTP
# --------------------------------------------------------------------------


async def test_idempotency_http(job_api):
    api, s = job_api.api, job_api.session
    r = await s.post(
        api.base_url + "/v1/idempotency/claim", json={"key": "order-1"}
    )
    assert (await r.json())["fresh"] is True
    r = await s.post(
        api.base_url + "/v1/idempotency/claim", json={"key": "order-1"}
    )
    assert (await r.json())["fresh"] is False


# --------------------------------------------------------------------------
# Artifact over HTTP
# --------------------------------------------------------------------------


async def test_artifact_http(job_api):
    api, s = job_api.api, job_api.session
    r = await s.post(
        api.base_url + "/v1/artifact/put?name=report.csv",
        data=b"a,b,c\n",
    )
    assert r.status == 200
    assert (await r.json())["size"] == 6
    r = await s.get(api.base_url + "/v1/artifact/get?name=report.csv")
    assert await r.read() == b"a,b,c\n"
    assert r.headers["X-Cronstable-Size"] == "6"
    r = await s.get(api.base_url + "/v1/artifact/list")
    assert [a["name"] for a in (await r.json())["artifacts"]] == ["report.csv"]
    r = await s.get(api.base_url + "/v1/artifact/get?name=nope")
    assert r.status == 404


async def test_artifact_size_limit_413(job_api_factory):
    job_api = await job_api_factory(maxArtifactBytes=4)
    r = await job_api.session.post(
        job_api.url("/v1/artifact/put?name=big"), data=b"x" * 100
    )
    assert r.status == 413


async def test_artifact_put_2mib_with_no_limit(job_api):
    # maxArtifactBytes 0 is the documented "no limit": aiohttp's default
    # 1 MiB client_max_size must not override it with a spurious 413.
    # (the job_api fixture sets both size limits to 0)
    payload = b"x" * (2 * 1024 * 1024)
    r = await job_api.session.post(
        job_api.url("/v1/artifact/put?name=big"), data=io.BytesIO(payload)
    )
    assert r.status == 200
    assert (await r.json())["size"] == len(payload)


async def test_artifact_and_kv_2mib_within_raised_limits(job_api_factory):
    # with finite limits the transport cap is derived from them: a payload
    # under the configured maxArtifactBytes/maxValueBytes but over aiohttp's
    # 1 MiB default must succeed (xcom push rides the same artifact route).
    job_api = await job_api_factory(
        maxArtifactBytes=8 * 1024 * 1024,
        maxValueBytes=8 * 1024 * 1024,
    )
    r = await job_api.session.post(
        job_api.url("/v1/artifact/put?name=big"),
        data=io.BytesIO(b"x" * (2 * 1024 * 1024)),
    )
    assert r.status == 200
    # Stream the large body; aiohttp's json parameter sends raw bytes.
    body = json.dumps({"key": "k", "value": "v" * (2 * 1024 * 1024)})
    r = await job_api.session.post(
        job_api.url("/v1/kv/set"),
        data=io.BytesIO(body.encode()),
        headers={"Content-Type": "application/json"},
    )
    assert r.status == 200


async def test_json_body_over_transport_cap_is_413_not_400(job_api_factory):
    # a JSON body larger than the derived transport cap is a 413 and must
    # surface as one: _json_body used to swallow HTTPRequestEntityTooLarge
    # and mislabel it 400 "request body is not valid JSON".
    job_api = await job_api_factory(
        maxValueBytes=1024, maxArtifactBytes=1024
    )
    r = await job_api.session.post(
        job_api.url("/v1/kv/set"),
        json={"key": "k", "value": "v" * (512 * 1024)},
    )
    assert r.status == 413
    assert "not valid JSON" not in (await r.text())
    # It is also the one transport-level failure that reaches error_mw's
    # rewrap arm, which is why both module docstrings name it: _json_body
    # re-raises the HTTPException instead of masking it, so aiohttp's own
    # text/plain body is what the middleware turns into the envelope. A
    # 413 that still arrived as text/plain would be the one status a job's
    # client could not parse like the rest.
    assert r.content_type == "application/json"
    body = await r.json()
    assert set(body) == {"error"}
    assert body["error"]  # aiohttp's own reason, not an empty string


# --------------------------------------------------------------------------
# Secrets (run-scoped, in memory)
# --------------------------------------------------------------------------


async def test_secret_http(job_api):
    api, s = job_api.api, job_api.session
    # re-registering "tok" replaces the fixture's default run, this time
    # with a staged secret.
    api.register_run(_ctx(secrets={"TOKEN": "hunter2"}))
    r = await s.get(api.base_url + "/v1/secret/get?name=TOKEN")
    assert (await r.json())["value"] == "hunter2"
    r = await s.get(api.base_url + "/v1/secret/list")
    assert (await r.json())["names"] == ["TOKEN"]
    r = await s.get(api.base_url + "/v1/secret/get?name=OTHER")
    assert r.status == 404


async def test_secret_is_run_scoped(job_api):
    api = job_api.api
    api.register_run(_ctx(token="a", secrets={"S": "sekret"}))
    api.register_run(_ctx(token="b", secrets={}))
    async with aiohttp.ClientSession() as s:
        r = await s.get(
            api.base_url + "/v1/secret/get?name=S", headers=_auth("a")
        )
        assert (await r.json())["value"] == "sekret"
        # run b never had it staged.
        r = await s.get(
            api.base_url + "/v1/secret/get?name=S", headers=_auth("b")
        )
        assert r.status == 404


async def test_stage_secrets_warns_and_skips_unresolvable(monkeypatch, caplog):
    # direct unit test of the shared stager (jobs and dag tasks both call
    # it): an unresolvable secret is skipped with a warning, never fatal;
    # the run sees a 404 for it and fails as it sees fit.
    monkeypatch.delenv("JOBAPI_UNSET_SECRET", raising=False)
    specs = [
        {"name": "good", "value": "v"},
        {"name": "bad", "fromEnvVar": "JOBAPI_UNSET_SECRET"},
    ]
    with caplog.at_level(logging.WARNING, logger="cronstable.jobapi"):
        staged = await jobapi.stage_secrets(specs, "job x")
    assert staged == {"good": "v"}
    assert any("could not stage secret" in r.message for r in caplog.records)


# --------------------------------------------------------------------------
# Locks (mutex / semaphore) over HTTP
# --------------------------------------------------------------------------


async def test_lock_mutex_excludes(job_api):
    api = job_api.api
    api.register_run(_ctx(token="a", job="alpha"))
    api.register_run(_ctx(token="b", job="alpha"))
    async with aiohttp.ClientSession() as s:
        r = await s.post(
            api.base_url + "/v1/lock/acquire",
            json={"scope": "global", "name": "L"},
            headers=_auth("a"),
        )
        got_a = await r.json()
        assert got_a["acquired"] is True
        # a second run cannot take the held mutex.
        r = await s.post(
            api.base_url + "/v1/lock/acquire",
            json={"scope": "global", "name": "L"},
            headers=_auth("b"),
        )
        assert (await r.json())["acquired"] is False
        # once released, it is free again.
        r = await s.post(
            api.base_url + "/v1/lock/release",
            json={"token": got_a["token"]},
            headers=_auth("a"),
        )
        assert (await r.json())["released"] is True
        r = await s.post(
            api.base_url + "/v1/lock/acquire",
            json={"scope": "global", "name": "L"},
            headers=_auth("b"),
        )
        assert (await r.json())["acquired"] is True


async def test_lock_semaphore_two_permits(job_api):
    api = job_api.api
    for t in ("a", "b", "c"):
        api.register_run(_ctx(token=t, job="alpha"))
    async with aiohttp.ClientSession() as s:

        async def acq(token):
            r = await s.post(
                api.base_url + "/v1/lock/acquire",
                json={"scope": "global", "name": "S", "permits": 2},
                headers=_auth(token),
            )
            return await r.json()

        a, b = await acq("a"), await acq("b")
        assert a["acquired"] and b["acquired"]
        assert {a["slot"], b["slot"]} == {0, 1}
        # both permits taken: the third is refused.
        assert (await acq("c"))["acquired"] is False


async def test_lock_released_on_finish_run(job_api):
    api = job_api.api
    api.register_run(_ctx(token="a", job="alpha"))
    api.register_run(_ctx(token="b", job="alpha"))
    async with aiohttp.ClientSession() as s:
        r = await s.post(
            api.base_url + "/v1/lock/acquire",
            json={"scope": "global", "name": "L"},
            headers=_auth("a"),
        )
        assert (await r.json())["acquired"] is True
        # run a ends without releasing: finish_run must free its lock.
        await api.finish_run("a")
        r = await s.post(
            api.base_url + "/v1/lock/acquire",
            json={"scope": "global", "name": "L"},
            headers=_auth("b"),
        )
        assert (await r.json())["acquired"] is True


async def test_lock_acquire_after_run_ended_does_not_leak(job_api):
    # a blocking acquire that lands AFTER its run was already finished must not
    # record a hold or start a renewer (that would pin the lease forever).
    api = job_api.api
    api.register_run(_ctx(token="a", job="alpha"))
    api.register_run(_ctx(token="b", job="alpha"))
    await api.finish_run("a")  # run a ends before its acquire lands
    with pytest.raises(JobStateError, match="lost its access"):
        await api.locks.acquire("a", "global", "L")
    assert api.locks._holds == {}  # nothing recorded, no renewer
    # the lease was handed straight back, so a live run can take it.
    r = await api.locks.acquire("b", "global", "L")
    assert r["acquired"] is True


async def test_a_lapsed_lease_keeps_other_runs_out(job_api, monkeypatch):
    # the computer slept for longer than the TTL, and nothing renewed it
    api = job_api.api
    api.register_run(_ctx(token="a"))
    api.register_run(_ctx(token="b"))
    held = await api.locks.acquire("a", "global", "L")
    now = cronstable.state._now
    monkeypatch.setattr(cronstable.state, "_now", lambda: now() + 3600)
    assert not (await api.locks.acquire("b", "global", "L"))["acquired"]
    # also if another node took the lease and has released it
    api.locks._holds[held["token"]].lost = True
    assert not (await api.locks.acquire("b", "global", "L"))["acquired"]
    await api.finish_run("a")
    assert (await api.locks.acquire("b", "global", "L"))["acquired"]


async def test_lock_per_acquire_ttl_used_for_hold(job_api_factory):
    # a per-acquire --ttl must drive the hold (and thus the renewer), not the
    # manager default -- otherwise a short lease lapses before its first renew.
    job_api = await job_api_factory(ctx=_ctx(token="a"), lockTtlSeconds=30)
    api = job_api.api
    r = await api.locks.acquire("a", "s", "L", ttl=6)
    assert r["acquired"] is True
    assert r["ttl"] == 6  # reply reports the actual ttl, not the default
    hold = api.locks._holds[r["token"]]
    assert hold.ttl == 6  # the renewer renews on 6, not 30


async def test_lock_acquire_non_numeric_fields_400(job_api):
    # ttl/blockSeconds that cannot convert are the caller's bad input: a
    # clean 400 (like permits two lines above), not ValueError -> 500.
    for body in (
        {"name": "L", "ttl": "abc"},
        {"name": "L", "blockSeconds": "zz"},
        {"name": "L", "ttl": {"nested": 1}},
    ):
        r = await job_api.session.post(
            job_api.url("/v1/lock/acquire"), json=body
        )
        assert r.status == 400, body


async def test_lock_acquire_non_finite_ttl_400_lock_not_bricked(job_api):
    # --ttl inf sails through argparse type=float, and expires_at = now + inf
    # has no JSON form. Acquire, release AND the sweeper all fail closed on a
    # lease with no readable expiresAt, so a node that writes one as null
    # bricks that lock fleet-wide. Non-finite must be the caller's clean 400
    # up front, and the lock must remain acquirable.
    api, s = job_api.api, job_api.session
    for bad in ("inf", "-inf", "nan", "1e999"):
        for body in (
            {"name": "L", "ttl": bad},
            {"name": "L", "wait": True, "blockSeconds": bad},
        ):
            r = await s.post(api.base_url + "/v1/lock/acquire", json=body)
            assert r.status == 400, body
    # a huge but FINITE ttl is clamped to the ceiling, not rejected,
    # and the reply reports the ttl actually used (finite -> the
    # lease file stays readable and reclaimable).
    r = await s.post(
        api.base_url + "/v1/lock/acquire",
        json={"name": "L", "ttl": 1e308},
    )
    granted = await r.json()
    assert granted["acquired"] is True
    assert granted["ttl"] == MAX_LOCK_TTL
    r = await s.post(
        api.base_url + "/v1/lock/release",
        json={"token": granted["token"]},
    )
    assert (await r.json())["released"] is True
    # the lock is not bricked: a normal acquire still succeeds.
    r = await s.post(api.base_url + "/v1/lock/acquire", json={"name": "L"})
    assert (await r.json())["acquired"] is True


async def test_idempotency_claim_non_finite_ttl_400(job_api):
    # inf would make the claim's expiresAt non-finite, which is not
    # fleet-portable JSON: a clean 400 up front.
    for bad in ("inf", "nan"):
        r = await job_api.session.post(
            job_api.url("/v1/idempotency/claim"),
            json={"key": "k", "ttl": bad},
        )
        assert r.status == 400, bad


async def test_lock_acquire_permits_over_cap_400(job_api):
    # permits comes straight from the request body, and every permit is a
    # SEQUENTIALLY probed lease per acquire pass: an absurd count
    # (--permits 1000000000) must be the caller's clean 400 up front, not a
    # store-hammering scan.
    api, s = job_api.api, job_api.session
    body = {"name": "L", "permits": MAX_LOCK_PERMITS + 1}
    r = await s.post(api.base_url + "/v1/lock/acquire", json=body)
    assert r.status == 400
    # the ceiling itself is accepted (slot 0 is free: instant grant).
    body = {"name": "L", "permits": MAX_LOCK_PERMITS}
    r = await s.post(api.base_url + "/v1/lock/acquire", json=body)
    assert (await r.json())["acquired"] is True


def test_json_response_is_compact_and_falls_back():
    # Compact separators, and a value that JSON has no form for degrades to
    # null rather than 500ing a transient response.
    resp = jobapi._json_response({"a": 1, "b": "x"})
    assert resp.body == b'{"a":1,"b":"x"}'
    assert resp.content_type == "application/json"
    fallback = jobapi._json_response({"value": float("inf")})
    assert fallback.body == b'{"value":null}'
    assert jobapi._json_response({}, status=503).status == 503


def test_run_context_precomputes_its_token_bytes():
    # _run scans every live run per request; the encode used to happen inside
    # that loop, one throwaway bytes object per run per request.
    ctx = _ctx(token="tok")
    assert ctx.token_bytes == b"tok"




async def test_idempotency_claim_non_numeric_ttl_400(job_api):
    r = await job_api.session.post(
        job_api.url("/v1/idempotency/claim"),
        json={"key": "k", "ttl": "abc"},
    )
    assert r.status == 400


async def test_cursor_value_size_limit_413(job_api_factory):
    job_api = await job_api_factory(maxValueBytes=8)
    r = await job_api.session.post(
        job_api.url("/v1/cursor/advance"),
        json={"name": "wm", "value": "x" * 100},
    )
    assert r.status == 413


async def test_finish_run_revokes_token(job_api):
    # finishing the fixture's default registered run ("tok") revokes it.
    await job_api.api.finish_run("tok")
    r = await job_api.session.get(job_api.url("/v1/run"))
    assert r.status == 401  # token no longer valid


async def test_stop_cuts_a_request_in_progress_short(
    job_api_factory, monkeypatch
):
    # the scheduler and the daemon's exit both wait for stop()
    monkeypatch.setattr(netutil, "SHUTDOWN_TIMEOUT", 0.05)
    api = (await job_api_factory()).api
    port = int(api.base_url.rpartition(":")[2])
    await begin_request(
        port, "/v1/kv/set", "Authorization: Bearer tok\r\n"
    )
    await asyncio.wait_for(api.stop(), 5)


# --------------------------------------------------------------------------
# run_environment
# --------------------------------------------------------------------------


def test_run_environment_keys():
    ctx = _ctx()
    env = run_environment(ctx, "http://127.0.0.1:9999")
    assert env["CRONSTABLE_STATE_URL"] == "http://127.0.0.1:9999"
    assert env["CRONSTABLE_STATE_TOKEN"] == "tok"
    assert env["CRONSTABLE_JOB_NAME"] == "job"
    assert env["CRONSTABLE_ATTEMPT"] == "0"
    # None scheduled time -> empty string, not absent
    assert env["CRONSTABLE_SCHEDULED_AT"] == ""
    assert all(isinstance(v, str) for v in env.values())


# --------------------------------------------------------------------------
# Cron wiring: injection at launch, cleanup at finish
# --------------------------------------------------------------------------


async def test_cron_starts_job_api_and_injects_env(tmp_path):
    cron = Cron(None, config_yaml=_ONE_JOB.format(path=tmp_path))
    await start_state(cron, _state_cfg(_ONE_JOB.format(path=tmp_path)))
    try:
        assert cron._job_api is not None
        job = parse_config_string(_ONE_JOB.format(path=tmp_path), "").jobs[0]
        token, env = await cron._prepare_job_api_run(job, None)
        assert token is not None
        assert env["CRONSTABLE_STATE_URL"].startswith("http://127.0.0.1:")
        assert env["CRONSTABLE_STATE_TOKEN"] == token
        assert env["CRONSTABLE_JOB_NAME"] == "j"
        # the run is registered and reachable; finish revokes it.
        async with aiohttp.ClientSession(
            headers={"Authorization": "Bearer " + token}
        ) as s:
            r = await s.get(env["CRONSTABLE_STATE_URL"] + "/v1/run")
            assert r.status == 200
        await cron._job_api.finish_run(token)
    finally:
        await cron._stop_job_api()
        if cron.state_backend is not None:
            await cron.state_backend.stop()


async def test_cron_jobapi_disabled(tmp_path):
    cron = Cron(None, config_yaml=_ONE_JOB.format(path=tmp_path))
    await start_state(
        cron,
        _state_cfg(
            "state:\n  path: {}\n  jobApi:\n    enabled: false\n".format(
                tmp_path
            )
        )
    )
    try:
        assert cron._job_api is None
        job = parse_config_string(_ONE_JOB.format(path=tmp_path), "").jobs[0]
        token, env = await cron._prepare_job_api_run(job, None)
        assert token is None
        assert env == {}
    finally:
        if cron.state_backend is not None:
            await cron.state_backend.stop()


@pytest.mark.parametrize(
    "listen, more",
    [
        ("http://a..b:9", "    allowNonLoopbackBind: true\n"),
        ("http://a\\0b:9", "    allowNonLoopbackBind: true\n"),
        (
            "https://127.0.0.1:0",
            '    tls:\n      cert: "a\\0b"\n      key: k\n',
        ),
    ],
)
async def test_a_value_the_system_refuses_stops_only_the_job_api(
    tmp_path, caplog, listen, more
):
    # The rehydrate follows the job API's start, so a raise would skip it.
    cron = Cron(None, config_yaml=_ONE_JOB.format(path=tmp_path))
    await start_state(
        cron,
        _state_cfg(
            'state:\n  path: {}\n  jobApi:\n    listen: "{}"\n{}'.format(
                tmp_path, listen, more
            )
        ),
    )
    assert "job API failed to start" in caplog.text
    assert cron._job_api is None
    assert cron._state_rehydrated


async def test_end_to_end_real_subprocess(tmp_path):
    # The full chain in one process: the daemon injects the env, a REAL child
    # process runs the CLI, the CLI reaches the loopback endpoint over TCP, and
    # the write lands in the backend. This is the one seam the other tests
    # split across the server, the CLI parser, and env injection.
    cron = Cron(None, config_yaml=_ONE_JOB.format(path=tmp_path))
    await start_state(cron, _state_cfg(_ONE_JOB.format(path=tmp_path)))
    try:
        job = parse_config_string(_ONE_JOB.format(path=tmp_path), "").jobs[0]
        token, env = await cron._prepare_job_api_run(job, None)
        child_env = {**os.environ, **env}
        # run via create_subprocess_exec (not blocking subprocess.run) so the
        # daemon's event loop stays free to serve the child's loopback request.
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "cronstable",
            "state",
            "set",
            "greeting",
            "hi",
            env=child_env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _out, err = await proc.communicate()
        assert proc.returncode == 0, err.decode(errors="replace")
        # it landed in the job's own default scope (the job name), through the
        # endpoint the child reached over the injected CRONSTABLE_STATE_URL.
        from cronstable import jobstate

        body = await jobstate.kv_get(cron.state_backend, "j", "greeting")
        assert body is not None and body["value"] == "hi"
        await cron._job_api.finish_run(token)
    finally:
        await cron._stop_job_api()
        if cron.state_backend is not None:
            await cron.state_backend.stop()


async def test_cli_subprocess_ignores_proxy_env(tmp_path):
    # http_proxy in the job's environment (inherited from the host, common
    # behind corporate proxies) must not reroute loopback state calls: the
    # CLI pins a proxy-free opener, so the request still lands on the
    # daemon instead of shipping the bearer run token to an external proxy.
    # Nothing listens on the proxy address, so a proxied request would fail.
    cron = Cron(None, config_yaml=_ONE_JOB.format(path=tmp_path))
    await start_state(cron, _state_cfg(_ONE_JOB.format(path=tmp_path)))
    try:
        job = parse_config_string(_ONE_JOB.format(path=tmp_path), "").jobs[0]
        token, env = await cron._prepare_job_api_run(job, None)
        proxy = "http://127.0.0.1:1"
        child_env = {
            **os.environ,
            **env,
            "http_proxy": proxy,
            "HTTP_PROXY": proxy,
            "https_proxy": proxy,
            "HTTPS_PROXY": proxy,
            "all_proxy": proxy,
            "ALL_PROXY": proxy,
            "no_proxy": "",
            "NO_PROXY": "",
        }
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "cronstable",
            "state",
            "set",
            "via",
            "loopback",
            env=child_env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _out, err = await proc.communicate()
        assert proc.returncode == 0, err.decode(errors="replace")
        from cronstable import jobstate

        body = await jobstate.kv_get(cron.state_backend, "j", "via")
        assert body is not None and body["value"] == "loopback"
        await cron._job_api.finish_run(token)
    finally:
        await cron._stop_job_api()
        if cron.state_backend is not None:
            await cron.state_backend.stop()


async def test_job_command_invoking_cli_writes_state(tmp_path):
    # The feature as a job actually uses it: a job COMMAND LINE (string form,
    # so it runs under the platform's job shell) that shells out to
    # `cronstable state set`, asserted on the KV side effect rather than the
    # exit status. The frozen-build failure this shape guards against exited
    # 0 while writing nothing (the CLI's bootloader died on inherited _PYI_*
    # vars before the subcommand ran); the release lanes run this same shape
    # against the real frozen binary in acceptance/test_core.py
    # (test_scheduled_cli_state_survives_restart).
    config = _ONE_JOB.format(path=tmp_path)
    cron = Cron(None, config_yaml=config)
    await start_state(cron, _state_cfg(config))
    try:
        command = '"{}" -m cronstable state set beats ok'.format(
            sys.executable
        )
        job_yaml = (
            "jobs:\n"
            "  - name: j\n"
            "    command: {}\n"
            '    schedule: "* * * * *"\n'
            "    captureStderr: true\n"
        ).format(json.dumps(command))
        job = parse_config_string(job_yaml, "").jobs[0]
        token, env = await cron._prepare_job_api_run(job, None)
        running = RunningJob(
            job,
            None,
            extra_env=env,
            state_token=token,
            run_id=env.get("CRONSTABLE_RUN_ID"),
        )
        await running.start()
        await running.wait()
        assert running.retcode == 0, running.stderr
        from cronstable import jobstate

        body = await jobstate.kv_get(cron.state_backend, "j", "beats")
        assert body is not None and body["value"] == "ok"
        await cron._job_api.finish_run(token)
    finally:
        await cron._stop_job_api()
        if cron.state_backend is not None:
            await cron.state_backend.stop()


async def test_cron_stages_secrets(tmp_path):
    yaml = (
        "state:\n  path: {path}\n"
        "jobs:\n  - name: j\n    command: 'true'\n"
        "    schedule: '* * * * *'\n"
        "    secrets:\n      - name: TOKEN\n        value: s3cr3t\n"
    ).format(path=tmp_path)
    cron = Cron(None, config_yaml=yaml)
    await start_state(cron, _state_cfg(yaml))
    try:
        job = parse_config_string(yaml, "").jobs[0]
        token, env = await cron._prepare_job_api_run(job, None)
        async with aiohttp.ClientSession(
            headers={"Authorization": "Bearer " + token}
        ) as s:
            url = env["CRONSTABLE_STATE_URL"] + "/v1/secret/get?name=TOKEN"
            r = await s.get(url)
            assert (await r.json())["value"] == "s3cr3t"
        await cron._job_api.finish_run(token)
    finally:
        await cron._stop_job_api()
        if cron.state_backend is not None:
            await cron.state_backend.stop()


# --------------------------------------------------------------------------
# An edit of `state:` while jobs run
# --------------------------------------------------------------------------

_LOCK = {"scope": "global", "name": "m"}


def _section(path, state="", job_api="", ttl=5, limit=8):
    """A `state:` section with a short lock TTL and small size limits."""
    return _state_cfg(
        "state:\n  path: {}\n{}  jobApi:\n    lockTtlSeconds: {}\n"
        "    maxValueBytes: {}\n    maxArtifactBytes: {}\n{}".format(
            path, state, ttl, limit, limit, job_api
        )
    )


async def _cron_with_runs(tmp_path, job_api=""):
    """A started Cron, and the environment of two runs of its job."""
    cron = Cron(None, config_yaml=_ONE_JOB.format(path=tmp_path))
    await start_state(cron, _section(tmp_path, job_api=job_api))
    job = cron.cron_jobs["j"]
    envs = [(await cron._prepare_job_api_run(job, None))[1] for _ in "ab"]
    return cron, *envs


async def _post(env, path, **body):
    """Send a running job's request, with the environment it started with."""
    async with aiohttp.ClientSession(
        headers=_auth(env["CRONSTABLE_STATE_TOKEN"])
    ) as s:
        url = env["CRONSTABLE_STATE_URL"] + path
        async with s.post(url, json=body) as r:
            return r.status, await r.json()


def _refuse(*args):
    raise OSError("mount gone")


async def _has_access(env):
    """Whether a running job still reaches the store."""
    try:
        status, _ = await _post(env, "/v1/kv/set", key="k", value="x")
    except aiohttp.ClientError:
        return False
    return status == 200  # another listener can have the port by now


async def _serves_only_new_runs(cron, env):
    """Whether the endpoint serves a new run, but not the one of ``env``."""
    _, new = await cron._prepare_job_api_run(cron.cron_jobs["j"], None)
    old = {**env, "CRONSTABLE_STATE_URL": new["CRONSTABLE_STATE_URL"]}
    for token in env["CRONSTABLE_STATE_TOKEN"], "":
        if await _has_access({**old, "CRONSTABLE_STATE_TOKEN": token}):
            return False
    return await _has_access(new)


async def _wait_for_lock(env, locks, monkeypatch):
    """Start a request that waits for the held lock; return its task."""
    looked = asyncio.Event()
    lease_name = locks._slot_lease_name

    def noting(*args):
        looked.set()
        return lease_name(*args)

    monkeypatch.setattr(locks, "_slot_lease_name", noting)
    task = asyncio.create_task(
        _post(env, "/v1/lock/acquire", wait=True, blockSeconds=60, **_LOCK)
    )
    await asyncio.wait_for(looked.wait(), 5)
    return task


async def test_an_edit_that_keeps_the_store_spares_running_jobs(
    tmp_path, monkeypatch
):
    cron, a, b = await _cron_with_runs(tmp_path)
    _, held = await _post(a, "/v1/lock/acquire", **_LOCK)
    first = cron.state_backend
    waiting = await _wait_for_lock(b, cron._job_api.locks, monkeypatch)
    hold = cron._job_api.locks._holds[held["token"]]
    before = hold.lease.expires_at
    big = {"key": "k", "value": "x" * 90000}
    puts = "/v1/kv/set", "/v1/artifact/put?name=big"
    assert [(await _post(a, put, **big))[0] for put in puts] == [413, 413]
    await start_state(
        cron,
        _section(tmp_path, "  maxRunsPerJob: 200\n", ttl=6, limit=100000),
    )
    assert cron.state_backend is not first
    # the new backend renews the lease and serves the waiting job
    monkeypatch.setattr(first, "renew_lease", None)
    monkeypatch.setattr(first, "acquire_lease", None)
    await _wait_until(lambda: hold.lease.expires_at > before, tries=1000)
    assert not waiting.done()
    # the new limit and lock TTL apply to the running jobs
    assert [(await _post(a, put, **big))[0] for put in puts] == [200, 200]
    _, other = await _post(a, "/v1/lock/acquire", name="other")
    assert other["ttl"] == 6
    await _post(a, "/v1/lock/release", token=held["token"])
    _, got = await waiting
    assert got["acquired"] is True


async def test_a_run_that_ends_during_an_edit_is_recorded(
    tmp_path, monkeypatch
):
    cron, _a, _b = await _cron_with_runs(tmp_path)
    for cls in (JobStateAPI, FilesystemStateBackend):

        async def start(self, start=cls.start):
            # a run ends while the listener or the new backend starts
            now = datetime.datetime.now(datetime.UTC)
            output = JobOutputStream()
            cron._record_run(
                "j", JobRunInfo("success", 0, now, now, None, output)
            )
            await start(self)

        monkeypatch.setattr(cls, "start", start)
    edit = "    listen: 127.0.0.1:{}\n".format(_free_port())
    await start_state(cron, _section(tmp_path, job_api=edit))
    await _drain_state_writes(cron)
    assert len(await cron.state_backend.list_records("runs/j")) == 2


@pytest.mark.parametrize("edit", ["enabled: false", "listen: 127.0.0.1:{}"])
@pytest.mark.parametrize("down", [False, True])
async def test_a_job_that_loses_its_address_keeps_its_lock(
    tmp_path, monkeypatch, edit, down
):
    listen = "    listen: 127.0.0.1:{}\n".format(_free_port())
    cron, a, b = await _cron_with_runs(tmp_path, listen)
    await _post(a, "/v1/lock/acquire", **_LOCK)
    waiting = await _wait_for_lock(b, cron._job_api.locks, monkeypatch)
    edit = "    {}\n".format(edit.format(_free_port()))
    if "enabled" in edit:
        edit += listen

    def refuse(*args):
        # the edit applies to the endpoint without waiting for the store
        assert cron._job_api.base_url != a["CRONSTABLE_STATE_URL"]
        _refuse()

    with monkeypatch.context() as patch:
        if down:
            patch.setattr(cronstable.cron, "make_state_backend", refuse)
        await start_state(cron, _section(tmp_path, job_api=edit))
    assert not await _has_access(a)
    api = cron._job_api
    assert api.base_url != a["CRONSTABLE_STATE_URL"]
    token = b["CRONSTABLE_STATE_TOKEN"]
    assert not (await api.locks.acquire(token, "global", "m"))["acquired"]
    # only the end of its run releases it, for the request that still waits
    await api.finish_run(a["CRONSTABLE_STATE_TOKEN"])
    _, got = await waiting
    assert got["acquired"] is True
    # another edit brings the address back for new runs only: the old tokens
    # went on being sent there while anybody could take it
    await start_state(cron, _section(tmp_path, job_api=listen))
    assert await _serves_only_new_runs(cron, b)


@pytest.mark.parametrize("taken", [False, True])
async def test_a_rebind_that_loses_the_address_ends_the_tokens(
    tmp_path, monkeypatch, taken
):
    # `listen` names no port, or another process takes it in between
    listen = "    listen: 127.0.0.1:{}\n".format(_free_port() if taken else 0)
    cron, a, _b = await _cron_with_runs(tmp_path, listen)
    section = _section(tmp_path, job_api=listen)
    with monkeypatch.context() as patch:
        if taken:
            patch.setattr(web.TCPSite, "start", _refuse)
        while cron._job_api.base_url == a["CRONSTABLE_STATE_URL"]:
            # again if the kernel gives back the same port
            await cron._start_job_api(section, rebind=True)
        assert (cron._job_api.base_url is None) is taken
    await cron._start_job_api(section)  # as the next edit does
    assert await _serves_only_new_runs(cron, a)


@pytest.mark.parametrize("moved", [False, True])
@pytest.mark.parametrize(
    "path, body",
    [("artifact/put?name=n", b"x"), ("lock/acquire", b'{"name": "n"}')],
)
async def test_a_slow_request_outlives_the_listener_but_not_a_move(
    tmp_path, moved, path, body
):
    cron, a, _b = await _cron_with_runs(tmp_path)

    async def slowly():
        edit = "    listen: 127.0.0.1:{}\n".format(_free_port())
        store = tmp_path / "moved" if moved else tmp_path
        await start_state(cron, _section(store, job_api=edit))
        await asyncio.sleep(0.4)  # longer than the web server's clients get
        yield body

    async with aiohttp.ClientSession(
        headers=_auth(a["CRONSTABLE_STATE_TOKEN"]),
        timeout=aiohttp.ClientTimeout(total=10),
    ) as s:
        url = a["CRONSTABLE_STATE_URL"] + "/v1/" + path
        # with expect100, the body starts once the server waits for it
        async with s.post(url, data=slowly(), expect100=True) as r:
            assert r.status == (503 if moved else 200)
            # it didn't even try the new store
            assert ("backend is unavailable" in await r.text()) is moved


@pytest.mark.parametrize("removed", [False, True])
@pytest.mark.parametrize("down", [False, True])
async def test_a_store_that_moves_ends_the_access_of_running_jobs(
    tmp_path, monkeypatch, removed, down
):
    cron, a, _b = await _cron_with_runs(tmp_path)
    await _post(a, "/v1/lock/acquire", **_LOCK)
    first = cron.state_backend
    if down:
        # an edit whose backend can't start leaves the jobs their access
        with monkeypatch.context() as patch:
            patch.setattr(cronstable.cron, "make_state_backend", _refuse)
            await start_state(
                cron, _section(tmp_path, "  maxRunsPerJob: 200\n")
            )
        assert cron.state_backend is None
        assert await _has_access(a)
    api = cron._job_api
    begun, end = asyncio.Event(), asyncio.Event()
    mutate = first.mutate_document

    async def slow(*args):
        begun.set()
        await end.wait()
        return await mutate(*args)

    monkeypatch.setattr(first, "mutate_document", slow)
    request = asyncio.create_task(_post(a, "/v1/kv/set", key="k", value="x"))
    await asyncio.wait_for(begun.wait(), 5)
    await start_state(cron, None if removed else _section(tmp_path / "moved"))
    # the request that the store is still carrying out gets its answer
    end.set()
    assert (await request)[0] == 200
    assert not await _has_access(a)
    assert api.locks._holds == {}
    # the lock isn't released in the old store, but lapses there
    assert await first.read_lease("lock/global/m#0") is not None


async def test_a_stop_saves_what_an_edit_left(tmp_path, monkeypatch):
    # An edit's backend couldn't start. The previous one takes the record of a
    # job that ends during the stop and, at the second try, that of a pause.
    # The locks and leases end.
    path = tmp_path / "c.yaml"
    path.write_text(
        _ONE_JOB.format(path=tmp_path / "state").replace(
            "* * * * *", "0 0 29 2 *"
        )
    )
    cron = Cron(str(path))
    task = asyncio.create_task(cron.run())
    try:
        await _wait_until(lambda: cron._job_api is not None, tries=1000)
        job = cron.cron_jobs["j"]
        _, env = await cron._prepare_job_api_run(job, None)
        await _post(env, "/v1/lock/acquire", **_LOCK)
        renewer = asyncio.create_task(asyncio.sleep(3600))
        monkeypatch.setattr(cronstable.cron, "make_state_backend", _refuse)
        backend, cron.state_backend = cron.state_backend, None
        await cron.pause_job_by_name("j")
        lease = await backend.acquire_lease("dagadvance/d/r", "h", 60)
        cron._dag._owned["d", "r"] = lease
        cron._dag._renewers["d", "r"] = renewer
        lifted = asyncio.Event()
        monkeypatch.setattr(backend, "lift_rate_limit", lifted.set)
        append, refusals = backend.append_record, [OSError("read-only")]

        async def refuse_a_pause(stream, *args, **kwargs):
            if stream == "paused/j" and refusals:
                raise refusals.pop()
            return await append(stream, *args, **kwargs)

        monkeypatch.setattr(backend, "append_record", refuse_a_pause)

        async def drain(drain=cron._drain_completions):
            await _wait_until(lambda: "j" in cron._pause_pending_writes)
            now = datetime.datetime.now(datetime.UTC)
            cron._record_run(
                "j",
                JobRunInfo("success", 0, now, now, None, JobOutputStream()),
            )
            await drain()

        monkeypatch.setattr(cron, "_drain_completions", drain)
    finally:
        cron.signal_shutdown()
        await asyncio.wait_for(task, 30)
    # maxOpsPerSecond doesn't hold up the last commands of the jobs
    assert lifted.is_set()
    assert cron._job_api is None
    for stream in ("runs/j", "paused/j"):
        assert len(await backend.list_records(stream)) == 1
    for name in ("lock/global/m#0", "dagadvance/d/r"):
        assert await backend.read_lease(name) is None
    assert renewer.cancelled()


@pytest.mark.parametrize("peer", [False, True])
async def test_stop_ends_a_wait_for_a_lock(job_api, monkeypatch, peer):
    # another run holds the lock, or another node, which keeps it
    api = job_api.api
    if peer:
        await job_api.backend.acquire_lease("lock/global/m#0", "peer", 60)
    else:
        api.register_run(_ctx(token="a"))
        assert (await api.locks.acquire("a", "global", "m"))["acquired"]
    env = run_environment(job_api.ctx, api.base_url)
    waiting = await _wait_for_lock(env, api.locks, monkeypatch)
    release = job_api.backend.release_lease

    async def slow(lease):
        await release(lease)
        await asyncio.sleep(0.7)  # the waiting job looks again meanwhile

    monkeypatch.setattr(job_api.backend, "release_lease", slow)
    await api.stop()
    # an answer, not a cut connection, and no lock for a run that has ended
    assert (await waiting)[0] == 503
    assert api.locks._holds == {}


# ===========================================================================
# Degraded paths: a vanished backend, probe/renewal timeouts, lease
# takeover, junk request bodies, and the auth/bind parsers.
# ===========================================================================


def _lease(name="lock/s/l#0", holder="h#x", fence=1):
    return Lease(name, holder, fence, 9e18)


class _ScriptedBackend:
    """A lease backend whose renew and read outcomes are scripted per call.

    The read outcome "ours" is the lease of the last acquire. After the
    scripted reads, a peer holds the lease, and after the scripted renewals,
    the store no longer answers one.
    """

    def __init__(self, renew_outcomes=(), reads=(), expires_at=9e18):
        self.renews = list(renew_outcomes)
        self.reads = list(reads)
        self.expires_at = expires_at
        self.released = []

    async def acquire_lease(self, name, holder, ttl):
        self.lease = Lease(name, holder, 1, self.expires_at)
        return self.lease

    async def read_lease(self, name):
        outcome = self.reads.pop(0) if self.reads else _lease(holder="peer")
        if isinstance(outcome, Exception):
            raise outcome
        return self.lease if outcome == "ours" else outcome

    async def renew_lease(self, lease, ttl):
        if not self.renews:
            await asyncio.Event().wait()
        outcome = self.renews.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    async def release_lease(self, lease):
        self.released.append(lease.name)


def _manager(backend, ttl=5.0, live=True):
    return JobLockManager(
        lambda: backend,
        "h#proc",
        ttl,
        is_run_live=lambda token: live,
    )


# ---------------------------------------------------------------------------
# acquire: validation + degraded backends
# ---------------------------------------------------------------------------


async def test_acquire_permit_bounds():
    mgr = _manager(_ScriptedBackend())
    with pytest.raises(JobStateError, match="permits must be >= 1"):
        await mgr.acquire("run", "s", "l", permits=0)
    with pytest.raises(JobStateError, match="permits must be <="):
        await mgr.acquire("run", "s", "l", permits=10**9)


async def test_acquire_without_backend_is_503():
    mgr = _manager(None)
    with pytest.raises(JobStateError, match="backend is unavailable"):
        await mgr.acquire("run", "s", "l")


async def test_acquire_probe_timeout_skips_slot(monkeypatch):
    class _Hanging(_ScriptedBackend):
        async def acquire_lease(self, name, holder, ttl):
            await asyncio.Event().wait()  # never resolves

    monkeypatch.setattr(jobapi, "STATE_OP_TIMEOUT", 0.05)
    mgr = _manager(_Hanging())
    result = await mgr.acquire("run", "s", "l")
    assert result == {"acquired": False}


async def test_blocking_acquire_retries_until_deadline(monkeypatch):
    class _Denying(_ScriptedBackend):
        def __init__(self):
            super().__init__()
            self.attempts = 0

        async def acquire_lease(self, name, holder, ttl):
            self.attempts += 1
            return None  # held by someone else

    backend = _Denying()
    mgr = _manager(backend, ttl=5.0)
    _instant_sleep(monkeypatch)
    result = await mgr.acquire("run", "s", "l", wait=True, block_seconds=0.05)
    assert result == {"acquired": False}
    assert backend.attempts > 1  # it kept retrying between sleeps
    # the end of the run ends the wait
    mgr = _manager(backend, live=False)
    with pytest.raises(JobStateError, match="lost its access"):
        await mgr.acquire("run", "s", "l", wait=True, block_seconds=1)


async def test_acquire_after_run_ended_hands_lease_back():
    backend = _ScriptedBackend()
    mgr = _manager(backend, live=False)
    with pytest.raises(JobStateError, match="lost its access") as ended:
        await mgr.acquire("run", "s", "l")
    assert ended.value.status == 503
    assert backend.released  # the just-won lease went straight back


@pytest.mark.parametrize("fences", [(1, 2, 3), (2, 1, 3)])
async def test_a_run_in_a_lock_gets_the_newer_of_two_leases(fences):
    # Two runs ask at once, and one lease has lapsed before the store grants
    # the other. The answers can come in either order.
    leases, asked = [], []

    class _Slow(_ScriptedBackend):
        async def acquire_lease(self, name, holder, ttl):
            lease = Lease(name, holder, fences[len(leases)], 9e18)
            leases.append(lease)
            if len(leases) == 1:
                await _wait_until(lambda: len(leases) == 2)
            elif len(leases) == 2:
                await _wait_until(lambda: mgr._holds)
                for hold in mgr._holds.values():
                    hold.lost = True
            return lease

    mgr = _manager(_Slow())
    mgr._ttl = 0.5  # shorter pauses
    mgr._is_run_live = lambda run: asked.append(run) or True
    first, second = (
        asyncio.ensure_future(
            mgr.acquire(run, "s", "l", wait=True, block_seconds=60)
        )
        for run in ("run", "other")
    )
    token = (await first)["token"]
    hold = mgr._holds[token]
    await _wait_until(lambda: "other" in asked)  # it goes on waiting
    assert hold.lease is leases[fences.index(2)]
    assert hold.lost is (fences[0] == 2)
    assert await mgr.release("run", token) is True
    assert (await second)["acquired"] is True
    # The release of the first run can still be on its way.
    assert leases[2].holder != leases[1].holder


async def test_safe_release_swallows_backend_errors():
    class _Broken(_ScriptedBackend):
        async def release_lease(self, lease):
            raise RuntimeError("store on fire")

    await JobLockManager._safe_release(_Broken(), _lease())


# ---------------------------------------------------------------------------
# release
# ---------------------------------------------------------------------------


async def test_release_wrong_run_or_unknown_hold():
    backend = _ScriptedBackend()
    mgr = _manager(backend)
    got = await mgr.acquire("run", "s", "l")
    token = got["token"]
    assert await mgr.release("someone-else", token) is False
    assert await mgr.release("run", "no-such-hold") is False
    assert await mgr.release("run", token) is True


async def test_release_swallows_backend_errors():
    # Same name as a test in test_state_dag_run.py, but not a duplicate:
    # JobLockManager._release_hold (jobapi.py) has its own swallow,
    # separate from DagCoordinator._release (dagrun.py). Keep both.
    class _Broken(_ScriptedBackend):
        async def release_lease(self, lease):
            raise RuntimeError("boom")

    mgr = _manager(_Broken())
    got = await mgr.acquire("run", "s", "l")
    assert await mgr.release("run", got["token"]) is True


async def test_release_all_tolerates_stale_hold_tokens():
    backend = _ScriptedBackend()
    mgr = _manager(backend)
    first = await mgr.acquire("run", "s", "l")
    second = await mgr.acquire("run", "s", "l2")
    # releasing one of two holds keeps the run's hold-set for the other
    assert await mgr.release("run", first["token"]) is True
    assert mgr._run_holds["run"] == {second["token"]}
    # a stale token (hold already gone) is skipped, the live one released
    mgr._run_holds["run"].add("ghost-token")
    await mgr.release_all("run")
    assert mgr._holds == {}


async def test_finish_run_without_token_is_noop(job_api):
    await job_api.api.finish_run("")  # a run that never registered


# ---------------------------------------------------------------------------
# the renewal loop
# ---------------------------------------------------------------------------


async def _acquired(mgr, ttl=None):
    got = await mgr.acquire("run", "s", "l", ttl=ttl)
    assert got["acquired"] is True
    return got["token"]


async def test_renew_updates_then_flags_takeover(monkeypatch):
    fresh = _lease(fence=2)
    backend = _ScriptedBackend(renew_outcomes=[fresh, None])
    mgr = _manager(backend)
    _instant_sleep(monkeypatch)
    token = await _acquired(mgr)
    hold = mgr._holds[token]
    await _wait_until(lambda: hold.lost)
    # first tick adopted the renewed lease, second saw the takeover
    assert hold.lease is fresh
    # a lost hold is not released back (a peer holds it now)
    assert await mgr.release("run", token) is True
    assert backend.released == []


async def test_renew_retries_through_transient_errors(monkeypatch):
    # The store refuses three times before a peer has the lease: a write
    # failed, so the lease is still ours, and two reads found nothing out.
    backend = _ScriptedBackend(
        renew_outcomes=[TimeoutError(), RuntimeError("blip")] + [None] * 4,
        reads=["ours", None, OSError()],
        expires_at=time.time() + 15,
    )
    mgr = _manager(backend)
    delays = _instant_sleep(monkeypatch)
    _slow_first_renewal(monkeypatch)
    token = await _acquired(mgr, ttl=30)
    hold = mgr._holds[token]
    await _wait_until(lambda: hold.lost)
    assert backend.renews == []  # all outcomes were consumed
    # It tried again before the lease expired, but a slow try slowed it down.
    waits = [delay for delay in delays if delay >= 1]
    assert max(waits[0], waits[2]) <= 7.5 < waits[1] == 10


async def test_renew_goes_on_after_the_lease_lapsed(monkeypatch, caplog):
    # The lease expired and can't be read. It is still ours, or a peer had
    # it and has released it.
    fresh = _lease()
    backend = _ScriptedBackend(
        [None, None, fresh], reads=[None, None], expires_at=1.0
    )
    mgr = _manager(backend)
    _instant_sleep(monkeypatch)
    hold = mgr._holds[await _acquired(mgr)]
    await _wait_until(lambda: hold.lease is fresh)
    assert caplog.text.count("lapsed, so another job may have it") == 1
    assert hold.lost is False


@pytest.mark.parametrize("outcome", [_lease(), None])
async def test_a_late_answer_leaves_a_newer_lease_alone(monkeypatch, outcome):
    # The hold gets the lease of another run while the store renews its own
    # or, after a refusal, reads it.
    newer, renewed = _lease(fence=2), []

    class _Slow(_ScriptedBackend):
        async def renew_lease(self, lease, ttl):
            renewed.append(lease)
            if outcome is not None:
                hold.lease = newer
            return await super().renew_lease(lease, ttl)

        async def read_lease(self, name):
            hold.lease = newer
            return await super().read_lease(name)

    mgr = _manager(_Slow([outcome], reads=["ours"]))
    _instant_sleep(monkeypatch)
    hold = mgr._holds[await _acquired(mgr)]
    await _wait_until(lambda: len(renewed) == 2)
    assert renewed[1] is newer
    assert hold.lost is False


async def test_renew_stops_when_hold_vanishes(monkeypatch):
    backend = _ScriptedBackend(renew_outcomes=[])
    mgr = _manager(backend)
    _instant_sleep(monkeypatch)
    token = await _acquired(mgr)
    renewer = mgr._holds[token].renewer
    del mgr._holds[token]  # dropped without cancelling the renewer
    await asyncio.wait_for(renewer, 5)  # returns instead of renewing


# ---------------------------------------------------------------------------
# HTTP guards over the real server
# ---------------------------------------------------------------------------


async def test_body_guards_over_http(job_api):
    api, s = job_api.api, job_api.session
    # no body at all: an empty payload, so `key` is missing
    r = await s.post(api.base_url + "/v1/kv/set")
    assert r.status == 400
    assert "key is required" in (await r.json())["error"]
    # malformed JSON
    r = await s.post(
        api.base_url + "/v1/kv/set",
        data=b"{nope",
        headers={"Content-Type": "application/json"},
    )
    assert r.status == 400
    assert "not valid JSON" in (await r.json())["error"]
    # valid JSON, wrong shape
    r = await s.post(
        api.base_url + "/v1/kv/set",
        data=b"[1, 2]",
        headers={"Content-Type": "application/json"},
    )
    assert r.status == 400
    assert "JSON object" in (await r.json())["error"]
    # a non-portable value fails closed as the caller's 400
    r = await s.post(
        api.base_url + "/v1/kv/set",
        data=b'{"key": "k", "value": Infinity}',
        headers={"Content-Type": "application/json"},
    )
    assert r.status == 400
    assert "not portable" in (await r.json())["error"]


async def test_cursor_guards_over_http(job_api):
    api, s = job_api.api, job_api.session
    r = await s.get(api.base_url + "/v1/cursor/get?name=missing")
    assert r.status == 404
    r = await s.post(api.base_url + "/v1/cursor/advance", json={"name": "c"})
    assert r.status == 400
    assert "value is required" in (await r.json())["error"]


async def test_idempotency_release_over_http(job_api):
    api, s = job_api.api, job_api.session
    r = await s.post(
        api.base_url + "/v1/idempotency/claim",
        json={"key": "k", "ttl": 60},
    )
    assert (await r.json())["fresh"] is True
    r = await s.post(
        api.base_url + "/v1/idempotency/release", json={"key": "k"}
    )
    assert (await r.json())["released"] is True
    r = await s.post(
        api.base_url + "/v1/idempotency/release",
        json={"key": "never-claimed"},
    )
    assert (await r.json())["released"] is False


async def test_lock_permits_must_be_integer_over_http(job_api):
    r = await job_api.session.post(
        job_api.url("/v1/lock/acquire"),
        json={"name": "l", "permits": "many"},
    )
    assert r.status == 400
    assert "permits must be an integer" in (await r.json())["error"]


async def test_backend_gone_is_503_over_http(tmp_path):
    api = JobStateAPI(
        lambda: None,
        base_holder="h#proc",
        config={"maxValueBytes": 0, "maxArtifactBytes": 0},
    )
    await api.start()
    api.register_run(_ctx())
    try:
        async with aiohttp.ClientSession(headers=_auth()) as s:
            r = await s.get(api.base_url + "/v1/kv/get?key=k")
            assert r.status == 503
            assert "unavailable" in (await r.json())["error"]
    finally:
        await api.stop()


async def test_backend_document_error_is_503_over_http(job_api, monkeypatch):
    from cronstable.state import _DocumentUnreadable

    async def broken(*args, **kwargs):
        raise _DocumentUnreadable("kv/x", "corrupt")

    monkeypatch.setattr(jobapi.jobstate, "kv_get", broken)
    r = await job_api.session.get(job_api.url("/v1/kv/get?key=k"))
    assert r.status == 503


@pytest.mark.parametrize("wrapped", [False, True])
async def test_backend_error_503_keeps_the_store_detail_in_the_log(
    job_api, tmp_path, monkeypatch, caplog, wrapped
):
    # The 503 body is the fact, not the store's own words.  An OSError out
    # of the store reads "[Errno 13] Permission denied: <absolute document
    # path>", and _DocumentUnreadable is built from exactly that text, so
    # echoing either would hand the calling job the daemon's store layout
    # and errno.  The caller here is a job command, which is a less trusted
    # party than the daemon.  Mirrors
    # test_store_trouble_503_keeps_the_store_detail_in_the_log in
    # tests/test_push.py, which pins the same split for the push registry.
    from cronstable.state import _DocumentUnreadable

    # forward slashes on purpose: OSError renders its filename through
    # repr, which on Windows would double every backslash and stop this
    # test's own substring check from matching the path it planted.
    doc = str(tmp_path).replace(os.sep, "/") + "/store/kv/job/k.doc"
    detail = "[Errno 13] Permission denied: '{}'".format(doc)

    async def broken(*args, **kwargs):
        if wrapped:
            raise _DocumentUnreadable(detail)
        raise OSError(13, "Permission denied", doc)

    monkeypatch.setattr(jobapi.jobstate, "kv_get", broken)
    with caplog.at_level(logging.WARNING, logger="cronstable"):
        r = await job_api.session.get(job_api.url("/v1/kv/get?key=k"))
        assert r.status == 503
        body = await r.text()
    assert doc not in body
    assert "Errno" not in body
    assert json.loads(body)["error"] == (
        "state backend unavailable; the reason is in the cronstable log"
    )
    leaked = [r for r in caplog.records if doc in r.getMessage()]
    assert len(leaked) == 1
    assert leaked[0].levelno == logging.WARNING


# ---------------------------------------------------------------------------
# auth + bind-target parsing (direct)
# ---------------------------------------------------------------------------


class _HeaderReq:
    def __init__(self, header):
        self.headers = {"Authorization": header}


def test_auth_surrogate_token_is_401(tmp_path):
    api = JobStateAPI(
        lambda: None,
        base_holder="h#proc",
        config={},
    )
    # a raw-bytes header decodes to surrogates, which cannot re-encode; that
    # must be a clean 401, not a UnicodeEncodeError 500.
    with pytest.raises(web.HTTPUnauthorized):
        api._run(_HeaderReq("Bearer t\udc80k"))


def _bind_of(listen):
    api = JobStateAPI(
        lambda: None,
        base_holder="h#proc",
        config={"listen": listen} if listen else {},
    )
    return api._bind_target()


def test_bind_target_forms():
    assert _bind_of(None) == ("http", "127.0.0.1", 0)
    assert _bind_of("127.0.0.1:9123") == ("http", "127.0.0.1", 9123)
    assert _bind_of("http://10.0.0.5:8099") == ("http", "10.0.0.5", 8099)
    assert _bind_of("http://10.0.0.5") == ("http", "10.0.0.5", 0)
    # the scheme is carried through, not discarded: it decides whether start()
    # wraps the site in TLS and which scheme jobs are told to dial.
    assert _bind_of("https://10.0.0.5:8443") == ("https", "10.0.0.5", 8443)


# ---------------------------------------------------------------------------
# JobLockManager: CancelledError must propagate, never be swallowed
# ---------------------------------------------------------------------------


async def test_safe_release_propagates_cancellation():
    # _safe_release swallows ordinary backend errors (the TTL frees the lease
    # regardless) but must NOT swallow a CancelledError -- cancellation has to
    # propagate so the awaiting task actually unwinds.
    class _Cancelling(_ScriptedBackend):
        async def release_lease(self, lease):
            raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await JobLockManager._safe_release(_Cancelling(), _lease())


async def test_renew_loop_propagates_cancellation(monkeypatch):
    # a CancelledError raised while renewing is re-raised (not treated as a
    # transient blip that retries), ending the renewer task.
    backend = _ScriptedBackend(renew_outcomes=[asyncio.CancelledError()])
    mgr = _manager(backend)
    _instant_sleep(monkeypatch)
    got = await mgr.acquire("run", "s", "l")
    assert got["acquired"] is True
    renewer = mgr._holds[got["token"]].renewer
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(renewer, 5)


async def test_release_hold_propagates_cancellation():
    # _release_hold cancels the renewer then hands the lease back; a
    # CancelledError from that release must propagate rather than be swallowed.
    class _Cancelling(_ScriptedBackend):
        async def release_lease(self, lease):
            raise asyncio.CancelledError()

    mgr = _manager(_Cancelling())
    got = await mgr.acquire("run", "s", "l")
    with pytest.raises(asyncio.CancelledError):
        await mgr.release("run", got["token"])


async def test_error_mw_maps_unportable_value_to_400():
    # defence in depth: a handler that lets a non-portable value reach the
    # serializer raises _json.UnsupportedValue, which the error middleware maps
    # to a clean 400 (the caller's bad input), not a 500.
    api = JobStateAPI(lambda: None, base_holder="h#proc", config={})
    mw = api._middlewares()[0]

    async def handler(_request):
        raise jobapi._json.UnsupportedValue("bad-nan-value")

    resp = await mw(object(), handler)
    assert resp.status == 400
    assert b"bad-nan-value" in resp.body


# --------------------------------------------------------------------------
# Run parameters (a workflow run's stored map)
# --------------------------------------------------------------------------


async def test_param_http(job_api):
    import dataclasses

    api, s = job_api.api, job_api.session
    stored = {"target": "prod", "batch_size": 500, "dry": False, "ratio": 0.5}
    api.register_run(dataclasses.replace(_ctx(), params=stored))
    # each value keeps its JSON type
    for name, value in stored.items():
        r = await s.get(api.base_url + "/v1/param/get?name=" + name)
        assert r.status == 200
        assert (await r.json()) == {"value": value}
    r = await s.get(api.base_url + "/v1/param/list")
    assert (await r.json()) == {"params": stored}
    r = await s.get(api.base_url + "/v1/param/get?name=nope")
    assert r.status == 404
    assert (await r.json())["error"] == "this run has no parameter 'nope'"
    r = await s.get(api.base_url + "/v1/param/get")
    assert r.status == 400


async def test_param_is_run_scoped_and_empty_for_a_plain_job(job_api):
    import dataclasses

    api = job_api.api
    api.register_run(
        dataclasses.replace(_ctx(token="a"), params={"target": "prod"})
    )
    api.register_run(_ctx(token="b"))
    async with aiohttp.ClientSession() as s:
        r = await s.get(
            api.base_url + "/v1/param/get?name=target", headers=_auth("a")
        )
        assert (await r.json())["value"] == "prod"
        # a run with no parameters: nothing to get, an empty map to list
        r = await s.get(
            api.base_url + "/v1/param/get?name=target", headers=_auth("b")
        )
        assert r.status == 404
        r = await s.get(api.base_url + "/v1/param/list", headers=_auth("b"))
        assert (await r.json()) == {"params": {}}
        # the routes sit behind the run token like every /v1/ route
        r = await s.get(api.base_url + "/v1/param/list")
        assert r.status == 401

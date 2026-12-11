"""The cryptographic profile, from the configuration to each connection.

tests/test_crypto_profile.py covers the profile itself. This file covers how
it reaches the process: the ``crypto:`` section and its validation, the
daemon keeping one profile for its lifetime, and every listener and client
taking its TLS context from the profile.

The tests that complete a handshake need a runtime that can negotiate
ML-KEM-1024 and ML-DSA-87, and skip elsewhere. The rest replace the runtime
probe, so they run on every interpreter.
"""

import argparse
import asyncio
import ssl
import urllib.error

import aiohttp
import pytest

from cronstable import cryptoprofile, jobcli, tlsutil, webclient
from cronstable.config import (
    ConfigError,
    _validate_cross_sections,
    crypto_profile,
    parse_config,
    parse_config_string,
)
from cronstable.cron import Cron
from tests._helpers import _backend, _free_port
from tests._tls_profiles import (
    activate_profile,
    requires_profile_runtime,
    write_profile_tls,
)

_JOB = """
jobs:
  - name: one
    command: "true"
    schedule: "@reboot"
"""


def _enforceable(monkeypatch):
    """Answer the runtime probe as a runtime that can enforce any profile."""
    monkeypatch.setattr(
        tlsutil, "profile_unsupported_reason", lambda name=None: None
    )


def _checked(yaml):
    config = parse_config_string(yaml, "")
    _validate_cross_sections(config)
    return config


# --- the crypto: section ----------------------------------------------------


@pytest.mark.parametrize("name", ["default", "cnsa2", "cnsa2-transition"])
def test_the_crypto_section_names_the_profile(monkeypatch, name):
    _enforceable(monkeypatch)
    config = _checked("crypto:\n  profile: {}\n".format(name) + _JOB)
    assert crypto_profile(config) == name


@pytest.mark.parametrize(
    "section",
    [
        "crypto:\n  profile: cnsa3\n",
        "crypto:\n  profile: CNSA2\n",
        "crypto:\n  profile: cnsa2\n  tls: strict\n",
        "crypto: cnsa2\n",
        "crypto:\n",
    ],
)
def test_a_malformed_crypto_section_is_a_config_error(section):
    with pytest.raises(ConfigError):
        parse_config_string(section + _JOB, "")


def test_without_a_section_the_environment_names_the_profile(monkeypatch):
    _enforceable(monkeypatch)
    monkeypatch.delenv(cryptoprofile.ENV_VAR, raising=False)
    assert crypto_profile(_checked(_JOB)) == "default"
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa2")
    assert crypto_profile(_checked(_JOB)) == "cnsa2"


def test_the_section_outranks_the_environment(monkeypatch):
    _enforceable(monkeypatch)
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa2")
    config = _checked("crypto:\n  profile: cnsa2-transition\n" + _JOB)
    assert crypto_profile(config) == "cnsa2-transition"
    assert crypto_profile(_checked("crypto:\n  profile: default\n")) == (
        "default"
    )


def test_a_misspelled_environment_profile_is_a_config_error(monkeypatch):
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa-2")
    with pytest.raises(ConfigError) as caught:
        _checked(_JOB)
    assert "CRONSTABLE_CRYPTO_PROFILE" in str(caught.value)
    assert "'cnsa-2'" in str(caught.value)


def test_a_profile_this_runtime_cannot_enforce_is_a_config_error(
    monkeypatch,
):
    monkeypatch.setattr(
        tlsutil,
        "profile_unsupported_reason",
        lambda name=None: "the cnsa2 cryptographic profile needs more",
    )
    with pytest.raises(ConfigError) as caught:
        _checked("crypto:\n  profile: cnsa2\n" + _JOB)
    assert str(caught.value) == (
        "crypto.profile: the cnsa2 cryptographic profile needs more. The "
        "container images include a runtime that can enforce it."
    )


def test_the_default_profile_never_asks_the_runtime(monkeypatch):
    def probe(name=None):
        raise AssertionError("the default profile needs no probe")

    monkeypatch.setattr(tlsutil, "profile_unsupported_reason", probe)
    monkeypatch.delenv(cryptoprofile.ENV_VAR, raising=False)
    _checked(_JOB)
    _checked("crypto:\n  profile: default\n" + _JOB)


_SENTRY_JOB = """
jobs:
  - name: alerts
    command: "true"
    schedule: "@reboot"
    onFailure:
      report:
        sentry:
          dsn:
            value: http://key@sentry.example/1
"""


def test_a_restricted_profile_refuses_the_sentry_reporter(monkeypatch):
    _enforceable(monkeypatch)
    with pytest.raises(ConfigError) as caught:
        _checked("crypto:\n  profile: cnsa2\n" + _SENTRY_JOB)
    assert str(caught.value) == (
        "crypto.profile cnsa2 cannot cover the Sentry reporter, whose SDK "
        "opens its own TLS connections; remove report.sentry from alerts "
        "or report through a webhook, which runs under the profile"
    )
    # The default profile takes the same file.
    monkeypatch.delenv(cryptoprofile.ENV_VAR, raising=False)
    _checked(_SENTRY_JOB)


_K8S = """
cluster:
  backend: kubernetes
  nodeName: node-a
  kubernetes:
    leaseName: cronstable
    leaseNamespace: default
    clientLibrary: {}
"""


def test_a_restricted_profile_refuses_the_official_kubernetes_client(
    monkeypatch,
):
    _enforceable(monkeypatch)
    crypto = "crypto:\n  profile: cnsa2-transition\n"
    with pytest.raises(ConfigError) as caught:
        _checked(crypto + _K8S.format("library") + _JOB)
    assert "set cluster.kubernetes.clientLibrary to http or auto" in str(
        caught.value
    )
    for library in ("http", "auto"):
        _checked(crypto + _K8S.format(library) + _JOB)


def test_one_file_of_an_include_tree_names_the_profile(tmp_path, monkeypatch):
    _enforceable(monkeypatch)
    (tmp_path / "crypto.yaml").write_text("crypto:\n  profile: cnsa2\n")
    entry = tmp_path / "entry.yaml"
    entry.write_text("include:\n  - crypto.yaml\n" + _JOB)
    assert crypto_profile(parse_config(str(entry))) == "cnsa2"

    entry.write_text(
        "include:\n  - crypto.yaml\ncrypto:\n  profile: default\n" + _JOB
    )
    with pytest.raises(ConfigError, match="multiple crypto configs"):
        parse_config(str(entry))


def test_one_file_of_a_config_directory_names_the_profile(
    tmp_path, monkeypatch
):
    _enforceable(monkeypatch)
    (tmp_path / "10-crypto.yaml").write_text("crypto:\n  profile: cnsa2\n")
    (tmp_path / "20-jobs.yaml").write_text(_JOB)
    assert crypto_profile(parse_config(str(tmp_path))) == "cnsa2"

    (tmp_path / "30-crypto.yaml").write_text(
        "crypto:\n  profile: cnsa2-transition\n"
    )
    with pytest.raises(ConfigError) as caught:
        parse_config(str(tmp_path))
    assert "10-crypto.yaml" in str(caught.value)
    assert "30-crypto.yaml" in str(caught.value)


# --- one profile for the life of the daemon ---------------------------------


def test_the_daemon_runs_under_its_configurations_profile(monkeypatch):
    activate_profile(monkeypatch, None)
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa2-transition")
    Cron(None, config_yaml="crypto:\n  profile: cnsa2\n" + _JOB)
    assert cryptoprofile.active() == "cnsa2"


def test_the_daemon_takes_the_environments_profile_without_a_section(
    monkeypatch,
):
    activate_profile(monkeypatch, None)
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa2-transition")
    Cron(None, config_yaml=_JOB)
    # Pinned: a later change to the environment moves nothing.
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "default")
    assert cryptoprofile.active() == "cnsa2-transition"


def test_a_reload_cannot_change_the_profile(monkeypatch):
    activate_profile(monkeypatch, None)
    monkeypatch.delenv(cryptoprofile.ENV_VAR, raising=False)
    cron = Cron(None, config_yaml="crypto:\n  profile: cnsa2\n" + _JOB)
    outcomes = []
    monkeypatch.setattr(cron.metrics, "config_parse", outcomes.append)

    other = _JOB.replace("name: one", "name: two")
    for section in ("", "crypto:\n  profile: cnsa2-transition\n"):
        with pytest.raises(ConfigError) as caught:
            cron._apply_reload(parse_config_string(section + other, ""))
        assert "restart cronstable to apply the change" in str(caught.value)
    assert str(caught.value).startswith(
        "crypto.profile changed from cnsa2 to cnsa2-transition."
    )
    # The refused reloads changed nothing, and count as failed parses.
    assert list(cron.cron_jobs) == ["one"]
    assert cryptoprofile.active() == "cnsa2"
    assert outcomes == [False, False]

    same = "crypto:\n  profile: cnsa2\n" + other
    cron._apply_reload(parse_config_string(same, ""))
    assert list(cron.cron_jobs) == ["two"]
    assert outcomes == [False, False, True]


# --- the job state commands -------------------------------------------------


def _run_context():
    from cronstable.jobapi import RunContext

    return RunContext(
        token="t",
        run_id="r",
        job_name="j",
        attempt=0,
        scheduled_at=None,
        host="h",
        default_scope="j",
    )


def test_a_run_learns_a_restricted_profile_from_its_environment(monkeypatch):
    from cronstable.jobapi import run_environment

    monkeypatch.delenv(cryptoprofile.ENV_VAR, raising=False)
    activate_profile(monkeypatch, "default")
    env = run_environment(_run_context(), "http://127.0.0.1:1")
    assert cryptoprofile.ENV_VAR not in env
    activate_profile(monkeypatch, "cnsa2-transition")
    env = run_environment(_run_context(), "http://127.0.0.1:1")
    assert env[cryptoprofile.ENV_VAR] == "cnsa2-transition"


@pytest.mark.parametrize("inherited", ["cnsa2", "cnsa-2"])
def test_a_run_takes_the_daemons_profile_over_an_inherited_variable(
    monkeypatch, inherited
):
    # crypto.profile outranks the variable in the daemon, and a run
    # inherits the daemon's environment. The run is told the daemon's
    # answer, so a job-facing command and the endpoint agree.
    from cronstable.jobapi import run_environment

    monkeypatch.setenv(cryptoprofile.ENV_VAR, inherited)
    activate_profile(monkeypatch, "default")
    env = run_environment(_run_context(), "http://127.0.0.1:1")
    assert env[cryptoprofile.ENV_VAR] == "default"


def test_the_job_client_keeps_the_shared_opener_for_a_plaintext_endpoint(
    monkeypatch,
):
    # A loopback http:// endpoint has no TLS to restrict, so the call loads
    # no CA store and builds no context under any profile.
    monkeypatch.delenv(jobcli.ENV_CACERT, raising=False)
    monkeypatch.setattr(jobcli, "_TLS_OPENERS", {})
    activate_profile(monkeypatch, "cnsa2")
    monkeypatch.setattr(
        tlsutil,
        "apply_profile",
        lambda ctx, **kw: pytest.fail("a plaintext call built a context"),
    )
    assert jobcli._opener("http://127.0.0.1:8080") is jobcli._OPENER
    assert jobcli._opener("HTTP://127.0.0.1:8080") is jobcli._OPENER


def test_the_job_client_holds_an_https_endpoint_to_the_profile(monkeypatch):
    monkeypatch.delenv(jobcli.ENV_CACERT, raising=False)
    monkeypatch.setattr(jobcli, "_TLS_OPENERS", {})
    activate_profile(monkeypatch, "cnsa2")
    applied = []

    def apply_profile(ctx, **kw):
        applied.append(ctx)
        return ctx

    monkeypatch.setattr(tlsutil, "apply_profile", apply_profile)
    opener = jobcli._opener("https://daemon.example:8443")
    assert opener is not jobcli._OPENER
    assert len(applied) == 1
    assert applied[0].verify_flags & tlsutil.VERIFY_FLAGS == (
        tlsutil.VERIFY_FLAGS
    )
    # Built once for the process, as the CA opener is.
    assert jobcli._opener("https://daemon.example:8443") is opener
    assert len(applied) == 1


def test_the_job_client_reports_a_profile_it_cannot_enforce(monkeypatch):
    monkeypatch.delenv(jobcli.ENV_CACERT, raising=False)
    monkeypatch.setattr(jobcli, "_TLS_OPENERS", {})
    activate_profile(monkeypatch, "cnsa2")
    monkeypatch.setattr(
        tlsutil, "profile_unsupported_reason", lambda name=None: "too old"
    )
    with pytest.raises(jobcli._CliError, match="^too old$"):
        jobcli._opener("https://daemon.example:8443")


def test_the_job_client_reports_a_misspelled_profile(monkeypatch):
    activate_profile(monkeypatch, None)
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa")
    with pytest.raises(jobcli._CliError, match="unknown cryptographic"):
        jobcli._opener("http://127.0.0.1:8080")


# --- the terminal clients ---------------------------------------------------


def _tls_args(**over):
    args = {
        "cacert": None,
        "client_cert": None,
        "client_key": None,
        "insecure": False,
    }
    args.update(over)
    return argparse.Namespace(**args)


def _no_tls_environment(monkeypatch):
    from cronstable import _cliargs

    for name in (
        _cliargs.WEB_ENV_CACERT,
        _cliargs.WEB_ENV_CLIENT_CERT,
        _cliargs.WEB_ENV_CLIENT_KEY,
        _cliargs.WEB_ENV_INSECURE,
    ):
        monkeypatch.delenv(name, raising=False)


def test_a_terminal_client_reports_a_profile_it_cannot_enforce(monkeypatch):
    _no_tls_environment(monkeypatch)
    activate_profile(monkeypatch, "cnsa2")
    monkeypatch.setattr(
        tlsutil, "profile_unsupported_reason", lambda name=None: "too old"
    )
    with pytest.raises(webclient.ClientError) as caught:
        webclient.resolve_tls(_tls_args())
    assert str(caught.value) == "too old"


def test_a_terminal_client_reports_a_misspelled_profile(monkeypatch):
    _no_tls_environment(monkeypatch)
    activate_profile(monkeypatch, None)
    monkeypatch.setenv(cryptoprofile.ENV_VAR, "cnsa")
    with pytest.raises(webclient.ClientError) as caught:
        webclient.resolve_tls(_tls_args())
    assert str(caught.value).startswith(
        "the CRONSTABLE_CRYPTO_PROFILE environment variable names the "
        "unknown cryptographic profile 'cnsa'"
    )


def test_a_terminal_client_names_the_certificate_the_profile_refuses(
    tmp_path, monkeypatch
):
    _no_tls_environment(monkeypatch)
    _enforceable(monkeypatch)
    identity = write_profile_tls(tmp_path, "p384", role="client")
    activate_profile(monkeypatch, "cnsa2")
    monkeypatch.setattr(tlsutil, "apply_profile", lambda ctx, **kw: ctx)
    with pytest.raises(webclient.ClientError) as caught:
        webclient.resolve_tls(
            _tls_args(client_cert=identity["cert"], client_key=identity["key"])
        )
    assert str(caught.value).startswith(
        "the cnsa2 cryptographic profile refuses the client certificate "
        + identity["cert"]
    )


# --- the reporters and the backends -----------------------------------------


def test_mail_reports_keep_aiosmtplibs_context_under_the_default_profile(
    monkeypatch,
):
    from cronstable.job import _smtp_tls_options

    activate_profile(monkeypatch, "default")
    assert _smtp_tls_options(True) == {"validate_certs": True}
    assert _smtp_tls_options(False) == {"validate_certs": False}


def test_mail_reports_take_a_profile_context(monkeypatch):
    from cronstable.job import _smtp_tls_options

    _enforceable(monkeypatch)
    activate_profile(monkeypatch, "cnsa2")
    applied = []

    def apply_profile(ctx, **kw):
        applied.append(ctx)
        return ctx

    monkeypatch.setattr(tlsutil, "apply_profile", apply_profile)
    verifying = _smtp_tls_options(True)["tls_context"]
    assert verifying in applied
    assert verifying.verify_mode == ssl.CERT_REQUIRED
    assert verifying.check_hostname
    # validate_certs: false keeps its meaning, and keeps the algorithms.
    lax = _smtp_tls_options(False)["tls_context"]
    assert lax in applied
    assert lax.verify_mode == ssl.CERT_NONE


async def test_the_webhook_pool_takes_the_profile_context(monkeypatch):
    import cronstable.job

    _enforceable(monkeypatch)
    activate_profile(monkeypatch, "cnsa2")
    monkeypatch.setattr(tlsutil, "apply_profile", lambda ctx, **kw: ctx)
    try:
        connector = cronstable.job._webhook_connector()
        assert connector._ssl is tlsutil.default_client_ssl_context()
    finally:
        await cronstable.job.close_webhook_pool()


async def test_the_webhook_pool_keeps_aiohttps_context_by_default(
    monkeypatch,
):
    import cronstable.job

    activate_profile(monkeypatch, "default")
    try:
        assert cronstable.job._webhook_connector()._ssl is True
    finally:
        await cronstable.job.close_webhook_pool()


def test_the_etcd_client_runs_under_the_profile(tmp_path, monkeypatch):
    from cronstable.backends.etcd import EtcdBackend

    _enforceable(monkeypatch)
    tls = write_profile_tls(tmp_path, "p384", role="client")
    yaml = (
        "cluster:\n"
        "  backend: etcd\n"
        "  nodeName: node-a\n"
        "  etcd:\n"
        "    endpoints:\n"
        "      - https://127.0.0.1:2379\n"
        "    electionName: cronstable/leader\n"
        "    ttl: 15\n"
        "    tls:\n"
        "      ca: {ca}\n"
        "      cert: {cert}\n"
        "      key: {key}\n"
    ).format(**{k: v.replace("\\", "/") for k, v in tls.items()})
    backend = EtcdBackend(
        parse_config_string(yaml, "").cluster_config, lambda: "v1:job"
    )
    applied = []

    def apply_profile(ctx, **kw):
        applied.append(ctx)
        return ctx

    monkeypatch.setattr(tlsutil, "apply_profile", apply_profile)
    activate_profile(monkeypatch, "cnsa2-transition")
    assert backend._build_ssl() in applied
    # cnsa2 refuses the P-384 client certificate before any connection.
    activate_profile(monkeypatch, "cnsa2")
    with pytest.raises(tlsutil.TLSProfileError) as caught:
        backend._build_ssl()
    assert "refuses the etcd client certificate" in str(caught.value)
    assert backend.tls_files_loadable() is False


async def test_kubernetes_auto_takes_the_built_in_transport_under_a_profile(
    monkeypatch,
):
    from cronstable.backends.kubernetes import (
        KubernetesBackend,
        _K8sHttpTransport,
        _K8sLibraryTransport,
    )

    cluster = parse_config_string(_K8S.format("auto"), "").cluster_config
    chosen = []

    async def setup(self):
        chosen.append(type(self))
        raise RuntimeError("stop here")

    monkeypatch.setattr(_K8sHttpTransport, "setup", setup)
    monkeypatch.setattr(_K8sLibraryTransport, "setup", setup)
    for profile, transport in (
        ("default", _K8sLibraryTransport),
        ("cnsa2", _K8sHttpTransport),
    ):
        activate_profile(monkeypatch, profile)
        backend = KubernetesBackend(cluster, lambda: "v1:job")
        monkeypatch.setattr(backend, "_native_available", lambda: True)
        with pytest.raises(RuntimeError, match="stop here"):
            await backend.start()
        assert chosen.pop() is transport


# --- redirects --------------------------------------------------------------


def test_only_the_default_profile_follows_a_redirect(monkeypatch):
    activate_profile(monkeypatch, "default")
    assert tlsutil.follows_redirects()
    for profile in ("cnsa2", "cnsa2-transition"):
        activate_profile(monkeypatch, profile)
        assert not tlsutil.follows_redirects()


async def test_a_restricted_profile_leaves_a_webhook_redirect_unfollowed(
    monkeypatch, caplog
):
    # A redirect can name an http:// address, and the request that
    # follows it there leaves TLS.
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    import cronstable.job
    from tests.test_job import _url_value, _webhook_setup

    arrived = []

    async def moved(request):
        raise web.HTTPTemporaryRedirect("/elsewhere")

    async def elsewhere(request):
        arrived.append(request.method)
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_route("*", "/hook", moved)
    app.router.add_route("*", "/elsewhere", elsewhere)
    server = TestServer(app)
    await server.start_server()
    try:
        job_config, job = _webhook_setup(
            _url_value(str(server.make_url("/hook")))
        )
        report = job_config.onFailure["report"]
        activate_profile(monkeypatch, "default")
        await cronstable.job.WebhookReporter().report(False, job, report)
        assert len(arrived) == 1
        # the pool holds the context of the profile it was built under
        await cronstable.job.close_webhook_pool()
        _enforceable(monkeypatch)
        monkeypatch.setattr(tlsutil, "apply_profile", lambda ctx, **kw: ctx)
        activate_profile(monkeypatch, "cnsa2")
        with caplog.at_level("ERROR", logger="cronstable"):
            await cronstable.job.WebhookReporter().report(False, job, report)
        assert len(arrived) == 1
        assert (
            "server returned HTTP 307, a redirect, which a restricted "
            "cryptographic profile leaves unfollowed" in caplog.text
        )
    finally:
        await cronstable.job.close_webhook_pool()
        await server.close()


# --- end to end -------------------------------------------------------------


async def _get(url, ctx):
    async with aiohttp.ClientSession() as session:
        async with session.get(url, ssl=ctx) as resp:
            return resp.status


@requires_profile_runtime
async def test_a_cnsa2_web_listener_serves_cnsa2_clients_only(
    tmp_path, monkeypatch
):
    tls = write_profile_tls(tmp_path, "mldsa87")
    port = _free_port()
    url = "https://127.0.0.1:{}/version".format(port)
    activate_profile(monkeypatch, "cnsa2")
    cron = Cron(None)
    try:
        await cron.start_stop_web_app(
            {
                "listen": ["https://127.0.0.1:{}".format(port)],
                "tls": {"cert": tls["cert"], "key": tls["key"]},
                "ui": True,
            }
        )
        assert cron.web_runner is not None
        # an aiohttp client, as the cluster and the reporters are
        profiled = tlsutil.build_verifying_client_ssl_context(ca=tls["ca"])
        assert await _get(url, profiled) == 200
        # a urllib client, as the terminal clients and the job-facing
        # commands are
        opener = webclient.build_opener(profiled)
        loop = asyncio.get_running_loop()
        reply = await loop.run_in_executor(None, opener.open, url)
        try:
            assert reply.status == 200
        finally:
            reply.close()

        activate_profile(monkeypatch, "default")
        plain = tlsutil.build_verifying_client_ssl_context(ca=tls["ca"])
        with pytest.raises((aiohttp.ClientError, ssl.SSLError)):
            await _get(url, plain)
        with pytest.raises(urllib.error.URLError):
            await loop.run_in_executor(
                None, webclient.build_opener(plain).open, url
            )
    finally:
        await cron.start_stop_web_app(None)


@requires_profile_runtime
async def test_a_cnsa2_daemon_leaves_a_p384_listener_down(
    tmp_path, monkeypatch, caplog
):
    tls = write_profile_tls(tmp_path, "p384")
    port = _free_port()
    activate_profile(monkeypatch, "cnsa2")
    cron = Cron(None)
    try:
        with caplog.at_level("ERROR"):
            await cron.start_stop_web_app(
                {
                    "listen": ["https://127.0.0.1:{}".format(port)],
                    "tls": {"cert": tls["cert"], "key": tls["key"]},
                    "ui": True,
                }
            )
        assert cron.web_runner is None
        assert "its key is ECDSA P-384" in caplog.text
    finally:
        await cron.start_stop_web_app(None)


@requires_profile_runtime
async def test_the_job_state_api_and_its_client_share_the_profile(
    tmp_path, monkeypatch
):
    from cronstable.jobapi import JobStateAPI, run_environment

    tls = write_profile_tls(tmp_path, "mldsa87")
    port = _free_port()
    activate_profile(monkeypatch, "cnsa2")
    backend = _backend(tmp_path)
    await backend.start()
    api = JobStateAPI(
        lambda: backend,
        base_holder="h#proc",
        config={
            "listen": "https://localhost:{}".format(port),
            "maxValueBytes": 0,
            "maxArtifactBytes": 0,
            "lockTtlSeconds": 5,
            "tls": {"cert": tls["cert"], "key": tls["key"], "ca": tls["ca"]},
        },
    )
    try:
        await api.start()
        env = run_environment(_run_context(), api.base_url, api.cacert)
        assert env[cryptoprofile.ENV_VAR] == "cnsa2"
        # What a job-facing command does inside the run: no activated profile,
        # and the environment the daemon wrote.
        activate_profile(monkeypatch, None)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        monkeypatch.setattr(jobcli, "_TLS_OPENERS", {})
        loop = asyncio.get_running_loop()
        status, _headers, _body = await loop.run_in_executor(
            None, lambda: jobcli._http("GET", "/v1/run")
        )
        # 401: the request completed over TLS, with a token the API never
        # issued.
        assert status == 401
    finally:
        await api.stop()
        await backend.stop()


@requires_profile_runtime
async def test_the_job_client_names_a_trust_anchor_outside_the_profile(
    tmp_path, monkeypatch
):
    from cronstable.jobapi import JobStateAPI, run_environment

    # A P-384 leaf with a SHA-384 signature, from a P-256 CA. The listener
    # sends the leaf alone, so the CA shows in the chain the client verified.
    tls = write_profile_tls(tmp_path, "p384", ca_kind="p256", digest="sha384")
    port = _free_port()
    activate_profile(monkeypatch, "cnsa2-transition")
    backend = _backend(tmp_path)
    await backend.start()
    api = JobStateAPI(
        lambda: backend,
        base_holder="h#proc",
        config={
            "listen": "https://localhost:{}".format(port),
            "maxValueBytes": 0,
            "maxArtifactBytes": 0,
            "lockTtlSeconds": 5,
            "tls": {"cert": tls["cert"], "key": tls["key"], "ca": tls["ca"]},
        },
    )
    try:
        await api.start()
        env = run_environment(_run_context(), api.base_url, api.cacert)
        activate_profile(monkeypatch, None)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        monkeypatch.setattr(jobcli, "_TLS_OPENERS", {})
        loop = asyncio.get_running_loop()
        with pytest.raises(jobcli._CliError) as caught:
            await loop.run_in_executor(
                None, lambda: jobcli._http("GET", "/v1/run")
            )
        message = str(caught.value)
        assert message == (
            "cannot use the cronstable state endpoint at {}: the "
            "cnsa2-transition cryptographic profile refuses this "
            "connection: the peer's certificate chain rests on a "
            "certificate outside the profile: its key is ECDSA "
            "P-256".format(api.base_url)
        )
        # No CA changes what the profile refuses, so none is suggested.
        assert jobcli.ENV_CACERT not in message
    finally:
        await api.stop()
        await backend.stop()


@requires_profile_runtime
async def test_an_aiohttp_client_reports_what_the_profile_refuses(
    tmp_path, monkeypatch
):
    # The cluster, the reporters and the backends log aiohttp's error text.
    tls = write_profile_tls(tmp_path, "p384", ca_kind="p256", digest="sha384")
    port = _free_port()
    activate_profile(monkeypatch, "cnsa2-transition")
    cron = Cron(None)
    try:
        await cron.start_stop_web_app(
            {
                "listen": ["https://127.0.0.1:{}".format(port)],
                "tls": {"cert": tls["cert"], "key": tls["key"]},
                "ui": True,
            }
        )
        assert cron.web_runner is not None
        ctx = tlsutil.build_verifying_client_ssl_context(ca=tls["ca"])
        with pytest.raises(aiohttp.ClientConnectorError) as caught:
            await _get("https://127.0.0.1:{}/version".format(port), ctx)
        assert (
            "the peer's certificate chain rests on a certificate outside "
            "the profile: its key is ECDSA P-256" in str(caught.value)
        )
    finally:
        await cron.start_stop_web_app(None)

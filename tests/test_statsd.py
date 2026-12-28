"""Tests for the statsd metric emitters.

Exercise the UDP client protocol's datagram/error callbacks, the closing of
its endpoints, and the resource-usage and resource-limit arms of the per-job
metric writer.
"""

import asyncio
import logging
import socket
from asyncio import proactor_events
from types import SimpleNamespace

import pytest

from cronstable.limits import LimitsRecord
from cronstable.statsd import (
    StatsdClientProtocol,
    StatsdJobMetricWriter,
    close_endpoints,
    in_background,
    send_to_statsd,
)


# ---------------------------------------------------------------------------
# The datagram callbacks and the resource-usage metric arm.
# ---------------------------------------------------------------------------


def test_client_protocol_datagram_received_is_silent(caplog):
    # The statsd channel is write-only: an inbound datagram (a server reply, a
    # stray packet on the port) must be dropped without raising and without
    # logging, so it cannot turn into per-packet log noise. Asserting only
    # that it returns None would pass for any body that falls off the end,
    # including one that logged first.
    proto = StatsdClientProtocol("m.start:1|g\n", loop=None)
    with caplog.at_level(logging.DEBUG, logger="statsd"):
        proto.datagram_received(b"anything", ("127.0.0.1", 8125))
    assert caplog.records == []


def test_client_protocol_error_received_logs_the_exception_detail(caplog):
    proto = StatsdClientProtocol("m.start:1|g\n", loop=None)
    with caplog.at_level(logging.ERROR, logger="statsd"):
        proto.error_received(OSError("network is unreachable"))
    assert "UDP error received" in caplog.text
    # the placeholder must interpolate the actual exception, not drop it
    assert "network is unreachable" in caplog.text


@pytest.mark.parametrize("error", [None, OSError("no route to host")])
async def test_close_endpoints_closes_a_socket_on_windows(monkeypatch, error):
    # asyncio's transport for Windows, on every system.  Windows reports a
    # datagram as sent some turns of the loop after it was handed over.
    loop = asyncio.get_running_loop()
    address = ("127.0.0.1", 8125)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.connect(address)
    sent = []

    async def send(data):
        for _ in range(3):
            await asyncio.sleep(0)
        if error is not None:
            raise error
        sent.append(data)

    async def create_datagram_endpoint(protocol_factory, remote_addr):
        proactor = SimpleNamespace(
            recv=lambda sock, size: loop.create_future(),
            send=lambda sock, data: loop.create_task(send(data)),
        )
        opened, protocol = loop.create_future(), protocol_factory()
        transport = proactor_events._ProactorDatagramTransport(
            SimpleNamespace(call_soon=loop.call_soon, _proactor=proactor),
            sock,
            protocol,
            remote_addr,
            opened,
        )
        await opened
        return transport, protocol

    monkeypatch.setattr(
        loop, "create_datagram_endpoint", create_datagram_endpoint
    )
    for metric in ("a", "b", "c"):
        in_background(send_to_statsd(*address, metric))
    await close_endpoints()
    await asyncio.sleep(0)
    assert sock.fileno() == -1
    assert sent == ([b"a", b"b", b"c"] if error is None else [])


class _FakeUsage:
    def __init__(self, cpu_total_seconds, max_rss_bytes):
        self.cpu_total_seconds = cpu_total_seconds
        self.max_rss_bytes = max_rss_bytes


class _FakeJob:
    def __init__(self, failed=False, resource_usage=None, limits_record=None):
        self.failed = failed
        self.resource_usage = resource_usage
        self.limits_record = limits_record


class _SendRecorder:
    """Stands in for the UDP send seam; records the datagrams built."""

    def __init__(self):
        self.calls = []

    async def __call__(self, host, port, message, after=None):
        self.calls.append((host, port, message))


async def test_job_stopped_appends_cpu_and_rss_when_resource_monitored(
    monkeypatch,
):
    recorder = _SendRecorder()
    monkeypatch.setattr("cronstable.statsd.send_to_statsd", recorder)
    usage = _FakeUsage(cpu_total_seconds=1.5, max_rss_bytes=1048576)
    writer = StatsdJobMetricWriter(
        "host", 8125, "app.job", _FakeJob(resource_usage=usage)
    )
    await writer.job_started()
    await writer.job_stopped()

    message = recorder.calls[-1][2]
    assert "app.job.stop:1|g" in message
    assert "app.job.success:1|g" in message
    assert "app.job.cpu:1500|ms\n" in message  # 1.5s -> 1500ms
    # unsampled timers must carry no @rate flag: every run sends one
    # datagram, and "@0.1" made servers weight each observation 10x
    assert "@0.1" not in message
    assert "app.job.max_rss:1048576|g" in message


async def test_job_stopped_omits_usage_and_marks_failure(monkeypatch):
    recorder = _SendRecorder()
    monkeypatch.setattr("cronstable.statsd.send_to_statsd", recorder)
    writer = StatsdJobMetricWriter(
        "host", 8125, "app.job", _FakeJob(failed=True, resource_usage=None)
    )
    await writer.job_started()
    await writer.job_stopped()

    message = recorder.calls[-1][2]
    assert "app.job.success:0|g" in message  # failed -> 0
    assert "cpu" not in message and "max_rss" not in message


def _limits_record(memory_exceeded):
    return LimitsRecord(
        cpu=None,
        memory_bytes=64 * 1024 * 1024,
        processes=None,
        required=False,
        enforced=True,
        mechanism="cgroup-v2",
        unenforced=(),
        reason=None,
        memory_exceeded=memory_exceeded,
    )


async def test_job_stopped_counts_a_memory_limit_kill(monkeypatch):
    recorder = _SendRecorder()
    monkeypatch.setattr("cronstable.statsd.send_to_statsd", recorder)
    writer = StatsdJobMetricWriter(
        "host",
        8125,
        "app.job",
        _FakeJob(failed=True, limits_record=_limits_record(True)),
    )
    await writer.job_started()
    await writer.job_stopped()

    message = recorder.calls[-1][2]
    assert message.endswith("app.job.memory_limit_exceeded:1|c\n")
    assert "app.job.success:0|g" in message


@pytest.mark.parametrize(
    "record",
    [None, _limits_record(False)],
    ids=["uncapped", "within-cap"],
)
async def test_job_stopped_omits_the_memory_limit_counter(monkeypatch, record):
    recorder = _SendRecorder()
    monkeypatch.setattr("cronstable.statsd.send_to_statsd", recorder)
    writer = StatsdJobMetricWriter(
        "host", 8125, "app.job", _FakeJob(limits_record=record)
    )
    await writer.job_started()
    await writer.job_stopped()
    assert "memory_limit_exceeded" not in recorder.calls[-1][2]


async def test_job_stopped_is_a_noop_before_started(monkeypatch):
    recorder = _SendRecorder()
    monkeypatch.setattr("cronstable.statsd.send_to_statsd", recorder)
    writer = StatsdJobMetricWriter("host", 8125, "app.job", _FakeJob())
    await writer.job_stopped()  # start_time is None
    assert recorder.calls == []


async def test_prefix_metacharacters_are_stripped(monkeypatch):
    # a configured prefix carrying statsd wire metacharacters (newline, ':',
    # '|') must not be able to forge or inject extra samples into the datagram
    recorder = _SendRecorder()
    monkeypatch.setattr("cronstable.statsd.send_to_statsd", recorder)
    writer = StatsdJobMetricWriter(
        "host", 8125, "evil\nother.metric:0|g", _FakeJob()
    )
    assert writer.prefix == "evilother.metric0g"  # metachars removed
    await writer.job_started()
    # only the sanitised prefix reaches the wire; no injected extra line
    assert recorder.calls[-1][2] == "evilother.metric0g.start:1|g\n"

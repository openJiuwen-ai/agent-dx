"""Control-plane reads retry transient failures within one bounded budget."""
from unittest.mock import Mock

import httpx
import pytest

from adx_environment import ConnectionConfig, Environment
from adx_environment import _transport
from adx_environment._transport import EnvironmentClient, EnvironmentHTTPError


class Clock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def time(self):
        return 1_700_000_000 + self.now

    def sleep(self, delay):
        self.sleeps.append(delay)
        self.now += delay


@pytest.fixture(name="clock")
def fake_clock(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(_transport, "time", clock)
    monkeypatch.setattr(_transport.random, "uniform", lambda low, high: high)
    return clock


@pytest.fixture(name="make_client")
def client_factory(monkeypatch):
    clients = []

    def factory(handler):
        http = httpx.Client(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(_transport, "acquire_shared_http_client", Mock(return_value=http))
        client = EnvironmentClient(connection=ConnectionConfig(
            server_address="frontend:8889", token="test-token", use_tls=False,
        ))
        clients.append(client)
        return client

    yield factory
    for client in clients:
        client.close()


def unavailable(status=503, *, retry="after_backoff", outcome="not_started", headers=None):
    return httpx.Response(status, headers=headers, json={
        "message": "environment directory not synchronized",
        "error": {"code": "UNAVAILABLE", "retry": retry, "outcome": outcome, "requestId": "read-final"},
    })


@pytest.mark.parametrize("query,payload", [
    (lambda c: c.environment_info("env-a"), [{"id": "env-a", "status": "running"}]),
    (lambda c: c.resources(), {"nodes": []}),
    (lambda c: c.get_volume("volume-a"), {"data": {"id": "volume-a"}}),
    (lambda c: c.list_volumes(page_token="page-a", page_size=10), {"data": {"items": []}}),
    (lambda c: c.get_snapshot("snapshot-a"), {"data": {"id": "snapshot-a"}}),
    (lambda c: c.list_snapshots(page_token="page-a", page_size=10), {"data": {"items": []}}),
    (lambda c: c.require_workload_probes(), {"capabilities": ["workload-probes-v1"]}),
])
def test_each_control_read_retries_with_identical_query(query, payload, make_client, clock):
    calls = []

    def handle(request):
        calls.append(request)
        return unavailable() if len(calls) < 3 else httpx.Response(200, json=payload)

    query(make_client(handle))
    assert len(calls) == 3
    assert len({str(request.url) for request in calls}) == 1
    assert all(request.method == "GET" for request in calls)
    assert clock.sleeps == [0.2, 0.4]
    assert calls[2].extensions["timeout"]["read"] < calls[0].extensions["timeout"]["read"]


def test_public_list_retries_and_returns_one_page(monkeypatch, make_client, clock):
    calls = []

    def handle(request):
        calls.append(request)
        if len(calls) == 1:
            return unavailable()
        return httpx.Response(200, json={"items": [
            {"id": "env-a", "status": "running", "required_cpu": 100, "required_mem": 128, "image": "fixture"}
        ], "nextPageToken": "next"})

    client = make_client(handle)
    monkeypatch.setattr("adx_environment.environment_api.EnvironmentClient", lambda **kwargs: client)
    items, token = Environment.list(page_token="cursor", page_size=100, timeout=6)
    assert items[0].id == "env-a" and items[0].state == "running"
    assert token == "next"
    assert dict(calls[0].url.params) == {"pageToken": "cursor", "pageSize": "100"}
    assert len(calls) == 2 and clock.sleeps


@pytest.mark.parametrize("status,retry,outcome", [
    (400, "after_backoff", "not_started"), (401, "after_backoff", "not_started"),
    (403, "after_backoff", "not_started"), (404, "after_backoff", "not_started"),
    (500, "after_backoff", "not_started"), (503, "never", "not_started"),
    (503, "after_backoff", "terminal"),
])
def test_permanent_responses_are_not_retried(status, retry, outcome, make_client, clock):
    calls = []

    def handle(request):
        calls.append(request)
        return unavailable(status, retry=retry, outcome=outcome)

    with pytest.raises(EnvironmentHTTPError) as raised:
        make_client(handle).get_snapshot("snapshot-a")
    assert raised.value.status_code == status
    assert raised.value.request_id == "read-final"
    assert len(calls) == 1 and clock.sleeps == []


@pytest.mark.parametrize("status", [429, 502, 503, 504])
def test_retry_after_and_transport_error_share_budget(status, make_client, clock):
    calls = []
    first = httpx.ReadError("connection lost")

    def handle(request):
        calls.append(request)
        if len(calls) == 1:
            raise first
        return unavailable(status, headers={"Retry-After": "20"})

    with pytest.raises(EnvironmentHTTPError) as raised:
        make_client(handle).environment_info("env-a", timeout=3)
    assert raised.value.first_error is first
    assert raised.value.request_id == "read-final"
    assert len(calls) == 2
    assert clock.now == 0.2  # Never retry earlier than Retry-After, or sleep past the budget.


def test_retry_after_minimum_is_honored(make_client, clock):
    calls = []

    def handle(request):
        calls.append(request)
        return unavailable(429, headers={"Retry-After": "2"}) if len(calls) == 1 else httpx.Response(
            200, json=[{"id": "env-a"}])

    assert make_client(handle).environment_info("env-a")["id"] == "env-a"
    assert clock.sleeps == [2]


def test_deadline_includes_attempt_time_and_preserves_last_error(make_client, clock):
    calls = []

    def handle(request):
        calls.append(request)
        clock.now += 0.2
        return unavailable()

    with pytest.raises(EnvironmentHTTPError) as raised:
        make_client(handle).environment_info("env-a", timeout=0.7)
    assert len(calls) == 2
    assert clock.now == pytest.approx(0.6)
    assert raised.value.retry == "after_backoff" and raised.value.outcome == "not_started"
    assert raised.value.first_error is not raised.value


def test_attempt_limit_applies_even_when_clock_does_not_advance(monkeypatch, make_client, clock):
    monkeypatch.setattr(clock, "sleep", lambda _: None)
    handle = Mock(return_value=unavailable())
    with pytest.raises(EnvironmentHTTPError):
        make_client(handle).environment_info("env-a")
    assert handle.call_count == 12


def test_retry_jitter_stays_within_backoff_bounds(monkeypatch, make_client, clock):
    bounds = []

    def jitter(low, high):
        bounds.append((low, high))
        return low

    monkeypatch.setattr(_transport.random, "uniform", jitter)
    handle = Mock(return_value=unavailable())
    with pytest.raises(EnvironmentHTTPError):
        make_client(handle).environment_info("env-a")
    assert bounds[0] == (0.1, 0.2)
    assert all(0 < low <= high <= 2 for low, high in bounds)
    assert clock.now <= 10


def test_mutation_remains_a_single_request(make_client, clock):
    handle = Mock(return_value=unavailable())
    with pytest.raises(EnvironmentHTTPError):
        make_client(handle).ensure_volume({"name": "volume-a"})
    assert handle.call_count == 1 and clock.sleeps == []


def test_http_date_retry_after(make_client, clock):
    from email.utils import formatdate
    calls = []

    def handle(request):
        calls.append(request)
        return unavailable(headers={"Retry-After": formatdate(clock.time() + 3, usegmt=True)}) if len(
            calls) == 1 else httpx.Response(200, json=[{"id": "env-a"}])

    make_client(handle).environment_info("env-a")
    assert clock.sleeps == [3]


@pytest.mark.parametrize("value", ["bad-date", "NaN", "-20"])
def test_invalid_retry_after_uses_bounded_backoff(value, make_client, clock):
    calls = []

    def handle(request):
        calls.append(request)
        return unavailable(headers={"Retry-After": value}) if len(calls) == 1 else httpx.Response(
            200, json=[{"id": "env-a"}])

    make_client(handle).environment_info("env-a")
    assert clock.sleeps == [0.2]


def test_nontransient_transport_error_is_not_retried(make_client, clock):
    error = httpx.UnsupportedProtocol("invalid URL scheme")
    handle = Mock(side_effect=error)
    with pytest.raises(httpx.UnsupportedProtocol) as raised:
        make_client(handle).environment_info("env-a")
    assert raised.value is error and handle.call_count == 1 and clock.sleeps == []


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
def test_invalid_timeout_does_not_send_request(timeout, make_client):
    handle = Mock()
    with pytest.raises(ValueError):
        make_client(handle).environment_info("env-a", timeout=timeout)
    assert handle.call_count == 0

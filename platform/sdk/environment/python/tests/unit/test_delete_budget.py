"""SDK delete waits through configured termination grace without renewing."""
from functools import partial
from unittest.mock import Mock

import httpx

from adx_environment import ConnectionConfig
from adx_environment import _transport
from adx_environment._transport import EnvironmentClient


class Clock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, delay):
        self.sleeps.append(delay)
        self.now += delay


def test_delete_budget_covers_grace_and_reuses_request_id(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(_transport, "time", clock)
    calls = []

    def handle(request):
        calls.append(request)
        if len(calls) <= 5:
            clock.now += 60
            raise httpx.ReadTimeout("delete reply lost", request=request)
        return httpx.Response(200, json={})

    http = httpx.Client(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(_transport, "acquire_shared_http_client", Mock(return_value=http))
    client = EnvironmentClient(connection=ConnectionConfig(
        server_address="frontend:8889", token="test-token", use_tls=False,
    ))
    try:
        client.delete("env-a", grace_period_seconds=300)
    finally:
        client.close()
    assert len(calls) == 6
    assert len({request.headers["X-Request-Id"] for request in calls}) == 1
    assert calls[0].extensions["timeout"]["read"] >= 300
    first_timeout = calls[0].extensions["timeout"]["read"]
    for request in calls:
        assert request.extensions["timeout"]["read"] <= first_timeout
    assert clock.sleeps


def test_delete_connect_failures_keep_bounded_attempts(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(_transport, "time", clock)
    calls = []

    def handle(request):
        calls.append(request)
        raise httpx.ConnectTimeout("connect failed", request=request)

    http = httpx.Client(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(_transport, "acquire_shared_http_client", Mock(return_value=http))
    client = EnvironmentClient(connection=ConnectionConfig(
        server_address="frontend:8889", token="test-token", use_tls=False,
    ))
    try:
        try:
            client.delete("env-a")
            assert False, "connect failures must exhaust the bounded attempt count"
        except _transport.EnvironmentError as error:
            assert error.code == "OUTCOME_UNKNOWN"
    finally:
        client.close()
    assert len(calls) == 3


def test_delete_pool_timeout_uses_bounded_structured_failure(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(_transport, "time", clock)
    calls = []

    def handle(request):
        calls.append(request)
        raise httpx.PoolTimeout("pool exhausted", request=request)

    http = httpx.Client(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(_transport, "acquire_shared_http_client", Mock(return_value=http))
    client = EnvironmentClient(connection=ConnectionConfig(
        server_address="frontend:8889", token="test-token", use_tls=False,
    ))
    try:
        try:
            client.delete("env-a")
            assert False, "pool timeouts must raise a structured error"
        except _transport.EnvironmentError as error:
            assert error.code == "OUTCOME_UNKNOWN"
            assert error.retry == "same_operation"
    finally:
        client.close()
    assert len(calls) == 3
    assert len({request.headers["X-Request-Id"] for request in calls}) == 1


def _rapid_failure(request, *, failure, calls, clock=None, duration=0.0):
    calls.append(request)
    if clock is not None:
        clock.now += duration
    if failure == "503":
        return httpx.Response(503, json={
            "error": {
                "code": "UNAVAILABLE",
                "retry": "after_backoff",
                "outcome": "not_started",
                "requestId": "delete-rapid",
            }
        })
    raise httpx.ReadTimeout("immediate timeout", request=request)


def test_delete_without_grace_keeps_three_attempt_budget(monkeypatch):
    for failure in ("503", "read-timeout"):
        for duration in (0.0, 0.99, 1.01):
            clock = Clock()
            monkeypatch.setattr(_transport, "time", clock)
            calls = []
            handler = partial(
                _rapid_failure,
                failure=failure,
                calls=calls,
                clock=clock,
                duration=duration,
            )
            http = httpx.Client(transport=httpx.MockTransport(handler))
            monkeypatch.setattr(
                _transport, "acquire_shared_http_client", Mock(return_value=http)
            )
            client = EnvironmentClient(
                connection=ConnectionConfig(
                    server_address="frontend:8889",
                    token="test-token",
                    use_tls=False,
                )
            )
            try:
                try:
                    client.delete("env-a")
                    assert False, "unconfigured grace must keep the original failure"
                except _transport.EnvironmentError as error:
                    assert error.code == "OUTCOME_UNKNOWN"
            finally:
                client.close()
            assert len(calls) == 3, (failure, duration, len(calls))
            assert len({request.headers["X-Request-Id"] for request in calls}) == 1


def test_delete_positive_grace_bounds_retry_attempts(monkeypatch):
    for failure in ("503", "read-timeout"):
        clock = Clock()
        monkeypatch.setattr(_transport, "time", clock)
        calls = []
        handler = partial(_rapid_failure, failure=failure, calls=calls)
        http = httpx.Client(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(_transport, "acquire_shared_http_client", Mock(return_value=http))
        client = EnvironmentClient(connection=ConnectionConfig(
            server_address="frontend:8889", token="test-token", use_tls=False,
        ))
        try:
            try:
                client.delete("env-a", grace_period_seconds=300)
                assert False, "rapid failures must raise after the bounded attempts"
            except _transport.EnvironmentError as error:
                assert error.code == "OUTCOME_UNKNOWN"
        finally:
            client.close()
        assert len(calls) == 6, (failure, len(calls))
        assert len({request.headers["X-Request-Id"] for request in calls}) == 1

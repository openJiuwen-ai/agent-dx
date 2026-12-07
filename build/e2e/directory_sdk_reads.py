"""Measure real SDK list calls and every underlying HTTP attempt during reconnect."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import math
import threading
import time
from unittest.mock import patch

_LOCAL = threading.local()


def _request_hook(request):
    _LOCAL.attempts.append({"start": time.monotonic(), "status": None, "end": None})


def _response_hook(response):
    _LOCAL.attempts[-1].update(status=response.status_code, end=time.monotonic())


def _list_page(port, index, query, scheduled):
    from adx_environment import ConnectionConfig, Environment, EnvironmentError as SDKEnvironmentError
    import httpx

    _LOCAL.attempts = []
    started = time.monotonic()
    error = None
    count = 0
    try:
        items, token = Environment.list(
            connection=ConnectionConfig(
                server_address=f"127.0.0.1:{port}", token="directory-scale-fixture", use_tls=False,
            ),
            page_size=100,
            timeout=10,
        )
        if not (len(items) == 100 and token):
            raise AssertionError()
        if not ([item.id for item in items] == [f"environment-{i:06}" for i in range(100)]):
            raise AssertionError()
        count = len(items)
    except (SDKEnvironmentError, httpx.TransportError) as exc:
        error = {"type": type(exc).__name__, "message": str(exc), "status": getattr(exc, "status_code", None)}
    return {
        "api": index, "query": query, "scheduled": scheduled, "start": started, "end": time.monotonic(),
        "success": error is None, "records": count, "error": error, "attempts": _LOCAL.attempts,
    }


async def reconnect_reads(ports, started, output, round_index):
    """16 calls per API, four at each offset, with at most 48 active SDK calls."""
    import httpx

    original = httpx.Client

    def observed_client(*args, **kwargs):
        client = original(*args, **kwargs)
        client.event_hooks["request"].append(_request_hook)
        client.event_hooks["response"].append(_response_hook)
        return client

    with patch.object(httpx, "Client", observed_client):
        with ThreadPoolExecutor(max_workers=48, thread_name_prefix="sdk-read") as executor:
            async def call(index, query):
                scheduled = started + (query // 4) * 0.5
                await asyncio.sleep(max(0, scheduled - time.monotonic()))
                return await asyncio.get_running_loop().run_in_executor(
                    executor, _list_page, ports[index], index, query, scheduled,
                )

            rows = await asyncio.gather(*(call(index, query) for index in range(3) for query in range(16)))
    for row in rows:
        row["round"] = round_index
    (output / f"sdk-reads-{round_index}.json").write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")
    return rows


def summarize(rows, output):
    def quantile(values, fraction):
        return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)] if values else None

    groups = {}
    for index in range(3):
        selected = [row for row in rows if row["api"] == index]
        elapsed = [(row["end"] - row["start"]) * 1000 for row in selected]
        groups[f"api-{index}"] = {
            "calls": len(selected), "successes": sum(row["success"] for row in selected),
            "first_attempt_503": sum(row["attempts"][0]["status"] == 503 for row in selected),
            "http_attempts": sum(len(row["attempts"]) for row in selected),
            "total_latency_p95_ms": quantile(elapsed, .95), "total_latency_p99_ms": quantile(elapsed, .99),
            "total_latency_max_ms": max(elapsed),
            "dispatch_lag_max_ms": max((row["start"] - row["scheduled"]) * 1000 for row in selected),
        }
    result = {
        "calls": len(rows), "successes": sum(row["success"] for row in rows), "processes": groups,
        "latency": "SDK call start through final complete page, including HTTP attempts and all backoff",
        "load": "48 concurrent calls per round; each API starts four calls at 0/0.5/1/1.5 seconds after disconnect",
    }
    (output / "sdk-summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    if not (result["successes"] == result["calls"] and result["calls"] > 0):
        raise AssertionError(result)
    if not (all(group["first_attempt_503"] > 0 for group in groups.values())):
        raise AssertionError(groups)
    if not (all(len(row["attempts"]) <= 12 for row in rows)):
        raise AssertionError()
    return result

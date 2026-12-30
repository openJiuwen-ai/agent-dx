"""Check Access placement via the installed SDK's public resources API."""

import logging
import os
import time


def test_runtime():
    return os.environ.get("ADX_TEST_RUNTIME", "runsc")


def _wait_for_access_label(label, query, *, runtime=None, timeout=60, interval=1, unsupported=False):
    runtime = runtime or test_runtime()
    deadline = time.monotonic() + timeout
    while True:
        nodes = query()
        snapshot = [(node.id, node.status, node.labels.get(label)) for node in nodes]
        for node_id, status, version in snapshot:
            if not node_id or status != 0:
                continue
            capable = version == "v1" and runtime == "runsc"
            if version and version.startswith("v1:"):
                capable = runtime in version[3:].split(",")
            eligible = len(nodes) == 1 and not capable if unsupported else capable
            if eligible:
                logging.info("Accepting node %s: %s=%s", node_id, label, version)
                return node_id
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            expected = f"no matching {label}" if unsupported else f"a node with {label}=v1"
            raise TimeoutError(
                f"Expected {expected} for {runtime} accepting allocations; observed (id, status, version): {snapshot}"
            )
        time.sleep(min(interval, remaining))


def wait_for_access(query, *, runtime=None, timeout=60, interval=1, unsupported=False):
    """Wait for registration, not just a live API server or an open Egress port."""
    return _wait_for_access_label(
        "ADX_INLINE_ACCESS", query, runtime=runtime, timeout=timeout, interval=interval, unsupported=unsupported
    )


def wait_for_egress_access(query, *, runtime=None, timeout=60, interval=1, unsupported=False):
    """Wait for a node that advertises policy-based Egress access support."""
    return _wait_for_access_label(
        "ADX_EGRESS_ACCESS", query, runtime=runtime, timeout=timeout, interval=interval, unsupported=unsupported
    )

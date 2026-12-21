"""Check Access placement via the installed SDK's public resources API."""

import logging
import os
import time


def test_runtime():
    return os.environ.get("ADX_TEST_RUNTIME", "runsc")


def wait_for_access(query, *, runtime=None, timeout=60, interval=1, unsupported=False):
    """Wait for registration, not just a live API server or an open Egress port."""
    runtime = runtime or test_runtime()
    deadline = time.monotonic() + timeout
    while True:
        nodes = query()
        snapshot = [(node.id, node.status, node.labels.get("ADX_INLINE_ACCESS")) for node in nodes]
        for node_id, status, version in snapshot:
            if not node_id or status != 0:
                continue
            capable = version == "v1" and runtime == "runsc"
            if version and version.startswith("v1:"):
                capable = runtime in version[3:].split(",")
            eligible = len(nodes) == 1 and not capable if unsupported else capable
            if eligible:
                logging.info("Accepting node %s: ADX_INLINE_ACCESS=%s", node_id, version)
                return node_id
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            expected = "no matching ADX_INLINE_ACCESS" if unsupported else "a node with ADX_INLINE_ACCESS=v1"
            raise TimeoutError(
                f"Expected {expected} for {runtime} accepting allocations; observed (id, status, version): {snapshot}"
            )
        time.sleep(min(interval, remaining))

"""Check Access placement via the installed SDK's public resources API."""

import logging
import time


def wait_for_access(query, *, timeout=60, interval=1, unsupported=False):
    """Wait for registration, not just a live API server or an open Egress port."""
    deadline = time.monotonic() + timeout
    while True:
        nodes = query()
        snapshot = [(node.id, node.status, node.labels.get("ADX_INLINE_ACCESS")) for node in nodes]
        for node_id, status, version in snapshot:
            if not node_id or status != 0:
                continue
            eligible = len(nodes) == 1 and version is None if unsupported else version == "v1"
            if eligible:
                logging.info("Accepting node %s: ADX_INLINE_ACCESS=%s", node_id, version)
                return node_id
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            expected = "one node without ADX_INLINE_ACCESS" if unsupported else "a node with ADX_INLINE_ACCESS=v1"
            raise TimeoutError(f"Expected {expected} accepting allocations; observed (id, status, version): {snapshot}")
        time.sleep(min(interval, remaining))

"""Live checks shared by the isolated DFS recovery phases."""

import hashlib
import json
import logging
import os
from pathlib import Path
import signal
import time

from ns_http import get_text

LOGGER = logging.getLogger(__name__)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def chunks(root, node):
    return root / node / "state/dfs/chunks"


def placed(response, chunk, expected):
    if response["chunk_id"] != chunk or response["health"] != "Satisfied":
        return False
    nodes = set()
    for copy in response["copies"]:
        record = copy["record"]
        if copy["available"] is True and record["state"] == "Ready" and record["role"] == "DurableReplica":
            nodes.add(record["location"]["Node"]["node_id"])
    return nodes == expected


def check_disk(directory, expected):
    if not expected:
        raise ValueError("no confirmed chunks")
    for chunk, wanted in expected.items():
        if digest((directory / chunk).read_bytes()) != wanted:
            raise ValueError(f"{directory}/{chunk} differs from the original")


def wait_replicas(root, target, expected, seconds=300):
    required = {os.environ["NODE_A_ID"], os.environ[f"NODE_{target}_ID"]}
    started = time.monotonic()
    while True:
        try:
            for chunk in expected:
                url = f"{os.environ['META_HTTP_URL']}/v1/dfs/chunks/{chunk}/replication"
                info = json.loads(get_text(url))
                if not placed(info, chunk, required):
                    raise ValueError(f"{chunk}: expected {required}, observed {info}")
            check_disk(chunks(root, "node"), expected)
            check_disk(chunks(root, "node-" + target.lower()), expected)
            break
        except (OSError, ValueError, KeyError) as error:
            if time.monotonic() - started >= seconds:
                raise TimeoutError(f"replicas did not converge: {error}") from error
            time.sleep(1)
    LOGGER.info("verified %d chunks, durable placement and disk hashes on A/%s after %.2fs",
                len(expected), target, time.monotonic() - started)


def stop_node(root, node, sig):
    """Signal only the harness-owned instance. Keep its PID for harness teardown on failure."""
    pid_file = root / (node + ".pid")
    pid = int(pid_file.read_text())
    proc = Path("/proc") / str(pid)
    if not (proc / "exe").samefile(Path(os.environ["REAL_BIN"]) / "afs-node") or not (proc / "cwd").samefile(root):
        raise RuntimeError(f"unexpected {node} process {pid}")
    os.kill(pid, sig)
    deadline = time.monotonic() + 30
    if sig == signal.SIGSTOP:
        while (proc / "stat").read_text().split(") ", 1)[1][0] != "T":
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{node} did not stop")
            time.sleep(0.05)
    else:
        while proc.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{node} did not exit")
            time.sleep(0.1)
        pid_file.unlink()
    LOGGER.info("confirmed %s pid=%d signal=%s", node, pid, sig.name)

"""Evidence for the two-replica wipe phase, executed inside its private fault harness."""

import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time


LOGGER = logging.getLogger(__name__)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def ready_nodes(chunk, response):
    if response["chunk_id"] != chunk or response["health"] != "Satisfied":
        return set()
    nodes = set()
    for copy in response["copies"]:
        record = copy["record"]
        if copy["available"] is True and record["state"] == "Ready" and record["role"] == "DurableReplica":
            node = record["location"].get("Node")
            if node:
                nodes.add(node["node_id"])
    return nodes


def replica_health(chunk):
    url = f"{os.environ['META_HTTP_URL']}/v1/dfs/chunks/{chunk}/replication"
    # The fault harness routes curl to Meta's network namespace.
    curl = shutil.which("curl")
    if curl is None:
        raise FileNotFoundError("fault harness curl is unavailable")
    command = [curl, "-fsS", "--max-time", "3", url]
    result = subprocess.run(command, check=True, capture_output=True, timeout=4)
    return json.loads(result.stdout)


def verify_copies(root, chunks):
    if not chunks:
        raise ValueError("no baseline chunks")
    expected_nodes = {os.environ["NODE_A_ID"], os.environ["NODE_B_ID"]}
    for chunk, expected in chunks.items():
        response = replica_health(chunk)
        nodes = ready_nodes(chunk, response)
        if nodes != expected_nodes:
            raise ValueError(f"{chunk}: health={response.get('health')} available durable nodes={sorted(nodes)}")
        path = root / "node-b/state/dfs/chunks" / chunk
        if digest(path.read_bytes()) != expected:
            raise ValueError(f"{chunk}: B disk contents differ from baseline")


def wait_for_copies(root, chunks):
    started = time.monotonic()
    while True:
        try:
            verify_copies(root, chunks)
            break
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            if time.monotonic() - started >= 300:
                raise TimeoutError(f"replicas did not converge: {error}") from error
            time.sleep(2)
    LOGGER.info("verified %d chunks on B and both durable placements after %.1fs",
                len(chunks), time.monotonic() - started)


def main(action):
    root = Path(os.environ["ROOT"])
    manifest = Path(os.environ["OUT"]) / "repair-baseline.json"
    if action == "seed":
        files = {}
        for i in range(1, 5):
            name = f"f{i}"
            data = os.urandom(8 * 1024 * 1024)
            with (root / "mnt" / name).open("xb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            files[name] = digest(data)
        chunks = {p.name: digest(p.read_bytes()) for p in (root / "node/state/dfs/chunks").iterdir() if p.is_file()}
        manifest.write_text(json.dumps({"files": files, "chunks": chunks}, indent=2))
        wait_for_copies(root, chunks)
    elif action == "repaired":
        wait_for_copies(root, json.loads(manifest.read_text())["chunks"])
    elif action == "readback":
        for name, expected in json.loads(manifest.read_text())["files"].items():
            actual = digest((root / "mnt-b" / name).read_bytes())
            if actual != expected:
                raise ValueError(f"{name}: expected {expected}, read {actual} on B with A down")
            LOGGER.info("B-only read %s sha256=%s", name, actual)
    else:
        raise ValueError(action)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main(sys.argv[1])

"""LF05, LF15 and LF16: recover the original fsync ledger on a newly serving replica."""

import json
import logging
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

from bad_replica_read import check_coverage
from dfs_recovery import chunks, digest, stop_node, wait_replicas
from ns_http import get_text

LOGGER = logging.getLogger(__name__)


def start_peer(root, target):
    name = "node-" + target.lower()
    config = root / (name + ".toml")
    if target == "C":
        lines = (root / "node-b.toml").read_text().splitlines()
        for index, line in enumerate(lines):
            if line.startswith("cluster_nodes ="):
                continue
            line = line.replace(os.environ["NODE_B_ID"], os.environ["NODE_C_ID"])
            line = line.replace(os.environ["NODE_B_IP"], os.environ["NODE_C_IP"])
            line = line.replace("node-b", "node-c").replace("mnt-b", "mnt-c")
            lines[index] = line.replace("7510", "7520").replace("7511", "7521")
        config.write_text("\n".join(lines) + "\n")
    with (Path(os.environ["OUT"]) / (name + ".log")).open("a") as log:
        node = subprocess.Popen([str(Path(os.environ["BIN"]) / "afs-node"), "--config", config.name],
                                cwd=root, stdout=log, stderr=log)
    (root / (name + ".pid")).write_text(str(node.pid))
    deadline = time.monotonic() + 60
    mount = root / ("mnt-" + target.lower())
    while not mount.is_mount():
        if node.poll() is not None or time.monotonic() >= deadline:
            raise RuntimeError(f"replacement {name} did not mount")
        time.sleep(0.1)
    LOGGER.info("replacement %s pid=%d mounted", name, node.pid)


def kill_peer(root):
    stop_node(root, "node-b", signal.SIGKILL)
    mount = root / "mnt-b"
    tool = shutil.which("findmnt")
    if not tool:
        raise RuntimeError("findmnt missing")
    if subprocess.run([tool, "-rn", "-M", str(mount)]).returncode == 0:
        unmount = shutil.which("fusermount3")
        if not unmount:
            raise RuntimeError("fusermount3 missing")
        subprocess.run([unmount, "-u", str(mount)], check=True)


def write_file(root, ledger, name, size):
    directory = chunks(root, "node")
    before = set(directory.iterdir())
    body = os.urandom(size)
    started = time.monotonic()
    with (root / "mnt" / name).open("xb", buffering=0) as stream:
        if stream.write(body) != len(body):
            raise ValueError(f"short write on {name}")
        os.fsync(stream.fileno())
    paths = [p for p in set(directory.iterdir()) - before if p.is_file()]
    check_coverage(body, paths)
    hashes = {p.name: digest(p.read_bytes()) for p in paths}
    record = {"name": name, "sha256": digest(body), "chunks": hashes, "seconds": time.monotonic() - started}
    ledger.write(json.dumps(record) + "\n")
    ledger.flush()
    return record


def chunk_hashes(files):
    return {name: sha for record in files for name, sha in record["chunks"].items()}


def check_degraded(root, record):
    for chunk in record["chunks"]:
        info = json.loads(get_text(f"{os.environ['META_HTTP_URL']}/v1/dfs/chunks/{chunk}/replication"))
        if info["chunk_id"] != chunk or info["health"] != "UnderReplicated" or info["available_copies"] != 1:
            raise ValueError(f"{chunk} did not commit degraded: {info}")
        if (chunks(root, "node-b") / chunk).exists():
            raise ValueError(f"peer already holds {chunk} during the fault")
    LOGGER.info("confirmed single-copy commit %s while B unavailable", record["name"])


def degrade(root, ledger):
    count = int(os.getenv("R12_FILES", "40"))
    if count < 2:
        raise ValueError("R12 requires writes both before and during the fault")
    first = min(4, count - 1)
    files = []
    for index in range(first):
        files.append(write_file(root, ledger, f"w{index + 1}", 4 * 1024**2))
    wait_replicas(root, "B", chunk_hashes(files))
    stopped = os.getenv("R12_FAULT", "kill") == "stop"
    try:
        if stopped:
            stop_node(root, "node-b", signal.SIGSTOP)
        else:
            kill_peer(root)
        deadline = time.monotonic() + int(os.getenv("R12_WRITER_LIMIT", "180"))
        for index in range(first, count):
            if time.monotonic() >= deadline:
                raise TimeoutError("degraded writer exceeded deadline")
            record = write_file(root, ledger, f"w{index + 1}", 4 * 1024**2)
            if index == first:
                check_degraded(root, record)
            files.append(record)
            # The original R12 workload continues at this cadence through session expiry.
            time.sleep(1.5)
    finally:
        if stopped:
            kill_peer(root)
    return files


def verify_files(mount, files):
    if not mount.is_mount():
        raise ValueError(f"missing mount {mount}")
    for record in files:
        path = mount / record["name"]
        if digest(path.read_bytes()) != record["sha256"]:
            raise ValueError(f"{path} differs from its original fsync ledger")
    LOGGER.info("verified %d complete files via %s", len(files), mount)


def main(action):
    root = Path(os.environ["ROOT"])
    with (Path(os.environ["OUT"]) / "confirmed.jsonl").open("x") as ledger:
        if action == "third":
            files = [write_file(root, ledger, f"f{i}", 8 * 1024**2) for i in range(1, 5)]
            wait_replicas(root, "B", chunk_hashes(files))
            start_peer(root, "C")
            kill_peer(root)
            target = "C"
        elif action == "degrade":
            files = degrade(root, ledger)
            start_peer(root, "B")
            target = "B"
        else:
            raise ValueError(action)
    wait_replicas(root, target, chunk_hashes(files), int(os.getenv("R12_UP_SECS", "300")))
    verify_files(root / "mnt", files)
    stop_node(root, "node", signal.SIGTERM)
    verify_files(root / ("mnt-" + target.lower()), files)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main(sys.argv[1])

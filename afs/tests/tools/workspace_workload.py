"""Run one side of an isolated, content-checked small-file measurement."""

import hashlib
import json
import logging
import math
import os
from pathlib import Path
import sys
import time


def stats(values):
    ordered = sorted(values)
    if not ordered:
        raise ValueError("no samples")
    return {"count": len(ordered), **{
        f"p{p}_ns": ordered[math.ceil(len(ordered) * p / 100) - 1] for p in (50, 95, 99)
    }}


def file_body(generation, name):
    return hashlib.sha256(f"{generation}/{name}".encode()).digest() * 128


def publish(root, generation, names):
    root.mkdir()
    durations = {operation: [] for operation in ("create_write", "fsync", "close", "rename")}
    for name in names:
        data = file_body(generation, name)
        tmp = root / ("." + name)
        start = time.monotonic_ns()
        with tmp.open("xb", buffering=0) as stream:
            if stream.write(data) != len(data):
                raise ValueError(f"short write: {name}")
            written = time.monotonic_ns()
            os.fsync(stream.fileno())
            synced = time.monotonic_ns()
        closed = time.monotonic_ns()
        tmp.rename(root / name)
        durations["create_write"].append(written - start)
        durations["fsync"].append(synced - written)
        durations["close"].append(closed - synced)
        durations["rename"].append(time.monotonic_ns() - closed)
    return {key: stats(times) for key, times in durations.items()}


def verify(root, generation, names):
    start = time.monotonic_ns()
    if sorted(os.listdir(root)) != names:
        raise ValueError("workspace file set differs")
    listing = time.monotonic_ns() - start
    metadata, opens, reads = [], [], []
    digest = hashlib.sha256()
    for name in names:
        path = root / name
        expected = file_body(generation, name)
        start = time.monotonic_ns()
        size = path.stat().st_size
        stated = time.monotonic_ns()
        with path.open("rb", buffering=0) as stream:
            opened = time.monotonic_ns()
            data = stream.read()
        finished = time.monotonic_ns()
        if size != len(expected) or data != expected:
            raise ValueError(f"wrong data: {name}")
        digest.update(data)
        metadata.append(stated - start)
        opens.append(opened - stated)
        reads.append(finished - opened)
    return {"list_ns": listing, "stat": stats(metadata), "open": stats(opens), "read_close": stats(reads),
            "sha256": digest.hexdigest()}


def run(action, root, generation):
    names = [f"item-{i:04d}" for i in range(128)]
    result = {"action": action, "generation": generation, "files": len(names), "bytes_per_file": 4096}
    start = time.monotonic_ns()
    if action == "publish":
        result["operations"] = publish(root, generation, names)
    elif action == "verify":
        result["first"] = verify(root, generation, names)
        result["repeat"] = verify(root, generation, names)
    elif action == "remove":
        if root.is_symlink():
            raise ValueError("unexpected workspace directory symlink")
        verify(root, generation, names)
        for name in names:
            (root / name).unlink()
        root.rmdir()
    else:
        raise ValueError(action)
    result["total_ns"] = time.monotonic_ns() - start
    return result


if __name__ == "__main__":
    output = logging.Logger(__name__, level=logging.INFO)
    output.addHandler(logging.StreamHandler(sys.stdout))
    output.info("%s", json.dumps(run(sys.argv[1], Path(sys.argv[2]), sys.argv[3])))

"""One measured OwnerFs action per process. All workers use the same deterministic file set."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import stat
import sys
import threading
import time


def stats(samples):
    ordered = sorted(samples)
    if not ordered:
        raise ValueError("no operation samples")
    result = {"count": len(ordered)}
    for percentile in (50, 95, 99):
        result[f"p{percentile}_ns"] = ordered[math.ceil(len(ordered) * percentile / 100) - 1]
    return result


def file_body(generation, relative):
    seed = f"{generation}/{relative.as_posix()}".encode()
    return hashlib.sha256(seed).digest() * 128


@contextmanager
def directory(path, parent=None):
    # Pin the directory while reading or unlinking its entries. Never follow a replaced shard.
    if not stat.S_ISDIR(os.stat(path, dir_fd=parent, follow_symlinks=False).st_mode):
        raise ValueError(f"expected a directory, got {path}")
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, 0o700, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def publish_one(parent, name, data):
    temporary = "." + name
    start = time.monotonic_ns()
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    fd = os.open(temporary, flags, 0o600, dir_fd=parent)
    with os.fdopen(fd, "wb", buffering=0) as stream:
        if stream.write(data) != len(data):
            raise ValueError(f"short write: {name}")
        written = time.monotonic_ns()
        os.fsync(fd)
        synced = time.monotonic_ns()
    closed = time.monotonic_ns()
    os.rename(temporary, name, src_dir_fd=parent, dst_dir_fd=parent)
    return data, {"create_write": written - start, "fsync": synced - written,
                  "close": closed - synced, "rename": time.monotonic_ns() - closed}


def verify_one(parent, name, data):
    start = time.monotonic_ns()
    info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    stated = time.monotonic_ns()
    if not stat.S_ISREG(info.st_mode) or info.st_size != len(data):
        raise ValueError(f"unexpected file type or size: {name}")
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, 0o600, dir_fd=parent)
    opened = time.monotonic_ns()
    with os.fdopen(fd, "rb", buffering=0) as stream:
        actual = stream.read(len(data) + 1)
    finished = time.monotonic_ns()
    if actual != data:
        raise ValueError(f"wrong data: {name}")
    return actual, {"stat": stated - start, "open": opened - stated, "read_close": finished - opened}


def require_names(fd, expected):
    actual = sorted(os.listdir(fd))
    if actual != sorted(expected):
        raise ValueError(f"file set differs: {len(actual)} found, {len(expected)} expected")


def run(action, root, generation, files, workers):
    root = Path(root)
    if action not in ("publish", "verify", "remove") or not root.is_absolute() or ".." in root.parts:
        raise ValueError("expected publish, verify or remove and an absolute test directory")
    if not isinstance(generation, str) or not generation:
        raise ValueError("a generation string is required")
    if not isinstance(files, int) or isinstance(files, bool) or files < 1:
        raise ValueError("expected a positive file count")
    if not isinstance(workers, int) or isinstance(workers, bool) or workers not in (1, 4, 16, 32):
        raise ValueError("expected 1, 4, 16 or 32 workers")
    if workers > files:
        raise ValueError("each worker needs at least one file")

    started = time.monotonic_ns()
    shards = [f"shard-{i:02d}" for i in range(min(files, 16))]
    paths = [Path(shards[i % len(shards)]) / f"item-{i:08d}" for i in range(files)]
    if action == "publish":
        root.mkdir()
    result = {"action": action, "generation": generation, "files": files, "workers": workers}
    digest = hashlib.sha256()
    timings = {}
    with directory(root) as base, ExitStack() as stack:
        listing = time.monotonic_ns()
        if action != "publish":
            require_names(base, shards)
        parents = {}
        for index, shard in enumerate(shards):
            if action == "publish":
                os.mkdir(shard, dir_fd=base)
            parents[shard] = stack.enter_context(directory(shard, base))
            if action != "publish":
                require_names(parents[shard], [p.name for p in paths[index::len(shards)]])
        if action == "verify":
            result["list_ns"] = time.monotonic_ns() - listing

        ready = threading.Barrier(workers)
        operation = publish_one if action == "publish" else verify_one

        def parent_fd(relative):
            fd = parents.get(relative.parent.name)
            if fd is None:
                raise ValueError(f"unopened workload directory: {relative.parent}")
            return fd

        def process(index):
            relative = paths[index]
            if index < workers:
                ready.wait(timeout=30)
            return operation(parent_fd(relative), relative.name, file_body(generation, relative))

        def unlink(relative):
            parent = parent_fd(relative)
            start = time.monotonic_ns()
            os.unlink(relative.name, dir_fd=parent)
            return time.monotonic_ns() - start

        with ThreadPoolExecutor(max_workers=workers) as pool:
            # map preserves the input order even when workers finish in a different order.
            for data, durations in pool.map(process, range(files)):
                digest.update(data)
                if action != "remove":
                    for key, value in durations.items():
                        timings.setdefault(key, []).append(value)
            if action == "remove":
                # No unlink is scheduled until every shard and every byte have been checked.
                timings["unlink"] = list(pool.map(unlink, paths))
        stack.close()
        if action == "remove":
            for shard in shards:
                os.rmdir(shard, dir_fd=base)
    if action == "remove":
        root.rmdir()
    result["total_ns"] = time.monotonic_ns() - started
    result["sha256"] = digest.hexdigest()
    result["operations"] = {key: stats(values) for key, values in timings.items()}
    return result


if __name__ == "__main__":
    output = logging.Logger(__name__, level=logging.INFO)
    output.addHandler(logging.StreamHandler(sys.stdout))
    output.info("%s", json.dumps(run(sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5]))))

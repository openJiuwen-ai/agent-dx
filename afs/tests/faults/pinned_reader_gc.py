"""LF21: a held remote reader must keep its version, without retaining every write."""

import json
import logging
import os
from pathlib import Path
import time

from dfs_recovery import chunks, digest
from ns_http import get_text

LOGGER = logging.getLogger(__name__)
MIB = 1024**2


def verify(fd, expected, label):
    os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
    actual = os.pread(fd, len(expected) + 1, 0)
    if actual != expected:
        raise ValueError(f"{label}: expected sha256={digest(expected)}, actual={digest(actual)}")
    LOGGER.info("%s sha256=%s", label, digest(actual))


def wait_gc(count, retained, retired, timeout=90):
    deadline = time.monotonic() + timeout
    while True:
        if any(not path.is_file() for path in retained):
            raise ValueError("GC deleted a chunk still referenced by the held reader")
        entities = json.loads(get_text(f"{os.environ['META_HTTP_URL']}/v1/store"))["entities"]
        remaining = [path.name for path in retired if path.exists()]
        if entities["dfs_file_version"] == count and not remaining:
            LOGGER.info("GC verified %d live versions, %d protected and %d retired chunks",
                        count, len(retained), len(retired))
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"expected {count} versions, got {entities}, retired chunks remaining: {remaining}")
        time.sleep(1)


def write_region(writer, directory, data, index):
    offset = index % 8 * MIB
    patch = os.urandom(MIB)
    before = set(directory.iterdir())
    if os.pwrite(writer, patch, offset) != len(patch):
        raise ValueError("short region write")
    os.fsync(writer)
    data[offset:offset + MIB] = patch
    if index in (10, 11):
        # These two whole ranges are subsequently overwritten; neither is shared with the final head.
        paths = {p for p in set(directory.iterdir()) - before if p.is_file()}
        if not paths:
            raise ValueError(f"no new physical chunk at round {index}")
        return paths
    return set()


def main():
    root = Path(os.environ["ROOT"])
    directory = chunks(root, "node")
    peer = root / "mnt-b/pinned"
    data = bytearray(os.urandom(8 * MIB))
    with (root / "mnt/pinned").open("xb", buffering=0) as stream:
        writer = stream.fileno()
        if stream.write(data) != len(data):
            raise ValueError("short seed write")
        os.fsync(writer)
        for index in range(11):
            protected = write_region(writer, directory, data, index)
        pinned = bytes(data)
        with peer.open("rb", buffering=0) as reader:
            verify(reader.fileno(), pinned, "held reader at open")
            intermediate = write_region(writer, directory, data, 11)
            for index in range(12, 60):
                write_region(writer, directory, data, index)
                time.sleep(0.5)  # Allow GC to run throughout the original 2 Hz write workload.
            wait_gc(2, protected, intermediate)
            verify(reader.fileno(), pinned, "held reader after GC")
            with peer.open("rb", buffering=0) as fresh:
                verify(fresh.fileno(), data, "fresh reader while old version pinned")
    wait_gc(1, set(), protected | intermediate)
    with peer.open("rb", buffering=0) as fresh:
        verify(fresh.fileno(), data, "head after final reader released")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main()

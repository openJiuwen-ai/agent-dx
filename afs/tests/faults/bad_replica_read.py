"""LF06: corrupt only confirmed replicas and check every byte returned to C."""

import errno
import hashlib
import json
import logging
import mmap
import os
from pathlib import Path
import sys

from dfs_recovery import placed
from ns_http import get_text

LOGGER = logging.getLogger(__name__)
OFFSET = 4096


def check_coverage(body, paths):
    intervals = []
    for path in paths:
        part = path.read_bytes()
        start = body.find(part)
        if start < 0 or not part:
            raise ValueError(f"{path.name} is not part of the seeded data")
        intervals.append((start, len(part)))
    cursor = 0
    for start, size in sorted(intervals):
        if start != cursor:
            raise ValueError(f"unexpected chunk offset {start}, expected {cursor}")
        cursor += size
    if not intervals or cursor != len(body):
        raise ValueError(f"replicas cover {cursor} of {len(body)} bytes")


def corrupt(path, original):
    with path.open("r+b", buffering=0) as stream:
        if stream.read() != original:
            raise ValueError(f"{path} differs from the confirmed replica before injection")
        offset = min(OFFSET, len(original) - 1)
        flipped = bytes([original[offset] ^ 0xff])
        if os.pwrite(stream.fileno(), flipped, offset) != 1:
            raise ValueError(f"short fault write at {path}")
        os.fsync(stream.fileno())
    if path.read_bytes() != original[:offset] + flipped + original[offset + 1:]:
        raise ValueError(f"fault did not persist at {path}")
    LOGGER.info("verified corruption %s offset=%d before=%02x after=%02x", path, offset, original[offset], flipped[0])


def seed(root, name, size):
    """The isolated A/B stores start empty. Qualify only the chunks from this write."""
    directory = root / "node/state/dfs/chunks"
    before = set(directory.iterdir())
    body = os.urandom(size)
    with (root / "mnt" / name).open("xb") as stream:
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())
    chunks = sorted(p for p in set(directory.iterdir()) - before if p.is_file())
    check_coverage(body, chunks)
    expected = {os.environ["NODE_A_ID"], os.environ["NODE_B_ID"]}
    for path in chunks:
        url = f"{os.environ['META_HTTP_URL']}/v1/dfs/chunks/{path.name}/replication"
        info = json.loads(get_text(url))
        if not placed(info, path.name, expected):
            raise ValueError(f"expected both durable replicas for {path.name}: {info}")
        if (root / "node-b/state/dfs/chunks" / path.name).read_bytes() != path.read_bytes():
            raise ValueError(f"replicas disagree on {path.name}")
    LOGGER.info("seed %s sha256=%s chunks=%d A+B", name, hashlib.sha256(body).hexdigest(), len(chunks))
    (root / name).write_bytes(body)
    (root / (name + ".json")).write_text(json.dumps([p.name for p in chunks]))


def inject(root, name, both=False):
    body = (root / name).read_bytes()
    paths = [root / "node/state/dfs/chunks" / chunk for chunk in json.loads((root / (name + ".json")).read_text())]
    check_coverage(body, paths)
    for path in paths:
        original = path.read_bytes()
        corrupt(root / "node-b/state/dfs/chunks" / path.name, original)
        if both:
            corrupt(path, original)


def read_file(fd, expected, *, allowed_errors=()):
    offset = 0
    with mmap.mmap(-1, 1024 * 1024) as buffer:
        while True:
            try:
                count = os.preadv(fd, [buffer], offset)
            except OSError as error:
                if error.errno not in allowed_errors:
                    raise
                LOGGER.info("read errno=%d after %d verified bytes", error.errno, offset)
                return error.errno
            if count == 0:
                if offset != len(expected):
                    raise ValueError(f"unexpected EOF at {offset} of {len(expected)}")
                return 0
            if buffer[:count] != expected[offset:offset + count]:
                raise ValueError(f"wrong bytes delivered at offset {offset}")
            offset += count


def read_from_c(root, name, *, allowed_errors=()):
    expected = (root / name).read_bytes()
    # Only errors raised by the actual read can satisfy a fault expectation.
    fd = os.open(root / "mnt-c" / name, os.O_RDONLY | os.O_DIRECT, 0o600)
    try:
        result = read_file(fd, expected, allowed_errors=allowed_errors)
    finally:
        os.close(fd)
    LOGGER.info("C direct read %s errno=%d", name, result)
    return result


def main(action):
    root = Path(os.environ["ROOT"])
    if action == "seed":
        seed(root, "payload", 32 * 1024**2)
        seed(root, "cold", 128 * 1024)
        seed(root, "control", 128 * 1024)
    elif action == "both-up":
        inject(root, "payload")
        for _ in range(5):
            read_from_c(root, "payload")
        LOGGER.info("GOOD_READS_BOTH_UP=5")
        # A separate, previously unread file has no valid cached copy at C.
        inject(root, "cold", both=True)
        if read_from_c(root, "cold", allowed_errors=(errno.EIO,)) != errno.EIO:
            raise ValueError("cold read of exclusively corrupt replicas did not return EIO")
    elif action == "a-down":
        # The original file may now have a repaired copy or a valid cached source.
        # A stopped serving. C must still be able to read healthy data from B.
        read_from_c(root, "control")
        for _ in range(3):
            read_from_c(root, "payload", allowed_errors=(errno.EIO, errno.EHOSTUNREACH))
        LOGGER.info("BAD_DELIVERIES=0")
    else:
        raise ValueError(action)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main(sys.argv[1])

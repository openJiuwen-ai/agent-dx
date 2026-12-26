"""LF34/35: an old proxy must not migrate or block takeover after its owner dies."""

from contextlib import ExitStack
import errno
import json
import logging
import os
from pathlib import Path
import signal
import time

from bad_replica_read import check_coverage
from dfs_recovery import chunks, digest, stop_node, wait_replicas
from repair_replicas import start_peer

LOGGER = logging.getLogger(__name__)
OWNER_ERRORS = {errno.EHOSTUNREACH, errno.ETIMEDOUT, errno.ESTALE, errno.EIO}


def must_fail(operation, function, *args):
    try:
        function(*args)
    except OSError as error:
        if error.errno not in OWNER_ERRORS:
            raise
        LOGGER.info("old session %s errno=%s", operation, error.errno)
        return
    raise AssertionError(f"old session unexpectedly accepted {operation}")


def check_prefix(body, committed, tail):
    if not body.startswith(committed) or not tail.startswith(body[len(committed):]):
        raise AssertionError("confirmed prefix lost or unrecognized bytes after owner crash")


def acquire_after_crash(path):
    deadline = time.monotonic() + 90
    while True:
        try:
            return os.open(path, os.O_RDWR, 0o600)
        except OSError as error:
            if error.errno not in OWNER_ERRORS | {errno.EBUSY, errno.EAGAIN} or time.monotonic() >= deadline:
                raise
            time.sleep(0.5)


def probe_after_close(peer, proxy, committed, tail, next_write):
    """Diagnose a same-node reopen failure without changing the original verdict."""
    try:
        must_fail("close after reopen failure", proxy.close)
        new = acquire_after_crash(peer)
        try:
            recovered = os.pread(new, len(committed) + len(tail) + 1, 0)
            check_prefix(recovered, committed, tail)
            if os.pwrite(new, next_write, len(recovered)) != len(next_write):
                raise AssertionError("short control write after stale close")
            os.fsync(new)
        finally:
            os.close(new)
        if peer.read_bytes() != recovered + next_write:
            raise AssertionError("B control read after stale close lost data")
        LOGGER.info("control after closing old B handle: reopen, fsync and readback succeeded")
    except (OSError, AssertionError):
        LOGGER.exception("control after closing old B handle failed")


def main():
    root = Path(os.environ["ROOT"])
    local = root / "mnt/owner-crash"
    peer = root / "mnt-b/owner-crash"
    first, second, tail, next_write = (os.urandom(128 * 1024) for _ in range(4))
    committed = first + second
    ledger = {
        "A": digest(first), "proxy": digest(second), "unconfirmed_tail": digest(tail), "next": digest(next_write),
    }
    (Path(os.environ["OUT"]) / "owner-crash.json").write_text(json.dumps(ledger, indent=2))
    with ExitStack() as handles:
        owner = os.open(local, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        try:
            if os.write(owner, first) != len(first):
                raise AssertionError("short write on A")
            os.fsync(owner)
            proxy = handles.enter_context(peer.open("r+b", buffering=0))
            commit_and_kill(root, owner, proxy.fileno(), first, second, tail)
        finally:
            try:
                os.close(owner)
            except OSError as error:
                LOGGER.info("owner close errno=%d", error.errno)
        try:
            take_over(root, proxy, committed, tail, next_write)
        finally:
            # A failing probe must keep its first error even when the stale close fails too.
            if not proxy.closed:
                try:
                    proxy.close()
                except OSError as error:
                    LOGGER.warning("old proxy cleanup errno=%d", error.errno)


def commit_and_kill(root, owner, old, first, second, tail):
    committed = first + second
    if os.pwrite(old, second, len(first)) != len(second):
        raise AssertionError("short proxy write")
    # A's original live writer must see B's bytes even before B submits its barrier.
    if os.pread(owner, len(committed), 0) != committed:
        raise AssertionError("A's active writer did not see the proxy write")
    os.fsync(old)
    paths = [p for p in chunks(root, "node").iterdir() if p.is_file()]
    check_coverage(committed, paths)
    wait_replicas(root, "B", {p.name: digest(p.read_bytes()) for p in paths})
    LOGGER.info("B write observed by A, B fsync committed sha256=%s", digest(committed))
    if os.pwrite(old, tail, len(committed)) != len(tail):
        raise AssertionError("short unconfirmed write")
    stop_node(root, "node", signal.SIGKILL)


def take_over(root, proxy, committed, tail, next_write):
    old = proxy.fileno()
    peer = root / "mnt-b/owner-crash"
    must_fail("fsync after crash", os.fsync, old)
    # A fresh writer on C bypasses any inode state left at B. LF35 exercises that state directly.
    same_node = os.environ.get("PROXY_REOPEN_ON_B") == "1"
    if same_node:
        successor = peer
    else:
        start_peer(root, "C")
        successor = root / "mnt-c/owner-crash"
    LOGGER.info("attempting takeover through %s with stale B FD held", successor)
    try:
        new = acquire_after_crash(successor)
    except OSError:
        if same_node:
            probe_after_close(peer, proxy, committed, tail, next_write)
        raise
    try:
        recovered = os.pread(new, len(committed) + len(tail) + 1, 0)
        check_prefix(recovered, committed, tail)
        LOGGER.info("opened new writer with A down, confirmed=%d tail=%d",
                    len(committed), len(recovered) - len(committed))
        # Append at the independently verified EOF. The failed write must not alter the confirmed prefix.
        if os.pwrite(new, next_write, len(recovered)) != len(next_write):
            raise AssertionError("short write after takeover")
        os.fsync(new)
        must_fail("write after takeover", os.pwrite, old, b"STALE", 0)
        must_fail("fsync after takeover", os.fsync, old)
        must_fail("close after takeover", proxy.close)
    finally:
        os.close(new)
    actual = successor.read_bytes()
    if actual != recovered + next_write:
        raise AssertionError("fresh read differs from the new writer's commit")
    if not same_node and peer.read_bytes() != actual:
        raise AssertionError("fresh B reader did not see the new writer's commit after stale close")
    LOGGER.info("takeover through %s with A down, bytes=%d sha256=%s", successor, len(actual), digest(actual))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main()

"""Exercise actual DFS writes across a pinned offline upgrade, WAL replay and history turnover."""

import hashlib
import json
import os
from pathlib import Path
from posixpath import join as remote_join
import time

from fixtures.common import Blocked
from suites.operations import wait_read

CASE = "dfs.version.meta_history_recovery"
PHASES = ("baseline", "upgrade_wal", "wal_recovery", "history_turnover", "checkpoint_recovery")
METRICS = ("log_sequence", "checkpoint_sequence", "checkpoint_inflight", "checkpoints_total",
           "checkpoint_failures_total", "watch_events_evicted_total", "request_evictions_total",
           "requests_retained", "events_retained", "compacted_revision", "request_bytes", "event_bytes")


def duration():
    seconds = int(os.environ.get("AFS_META_HISTORY_SECONDS", "0"))
    if seconds < 0:
        raise ValueError("AFS_META_HISTORY_SECONDS must be nonnegative")
    return seconds


def timeout():
    seconds = duration()
    if not seconds:
        return 180
    limit = int(os.environ.get("AFS_META_HISTORY_TIMEOUT_SECONDS", max(14400, seconds + 180)))
    if limit < seconds:
        raise ValueError("history deadline is shorter than the requested observation")
    return limit


def metrics(cluster):
    values = {}
    for line in cluster.health("M", "/metrics").splitlines():
        name, _, raw = line.partition(" ")
        key = name.removeprefix("afs_meta_")
        if key in METRICS:
            values[key] = int(float(raw))
    if values.keys() != set(METRICS):
        raise Blocked(f"missing Meta history counters: {sorted(set(METRICS) - values.keys())}")
    if values.get("checkpoint_failures_total"):
        raise AssertionError(f"checkpoint failed: {values}")
    return values


def verify_layouts(windows, commits):
    for kind, before, after in windows:
        actual = [record for sequence, record in commits if before < sequence <= after]
        if not actual or any(record != kind for record in actual):
            raise AssertionError(f"expected {kind} commit in ({before}, {after}], found {actual}")


def turnover_complete(points):
    # Require ongoing eviction through two independent completed checkpoint intervals.
    keys = ("watch_events_evicted_total", "request_evictions_total", "checkpoint_sequence")
    return len(points) >= 3 and all(right[key] > left[key] for left, right in zip(points[-3:], points[-2:])
                                    for key in keys)


CHURN = """
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

root = Path(sys.argv[1])
rounds, writers = map(int, sys.argv[2:])

def mutate(index):
    path = root / f"history-{index}"
    tmp = root / f"history-{index}-tmp"
    with path.open("xb") as stream:
        stream.write(f"worker {index}".encode())
        stream.flush()
        os.fsync(stream.fileno())
    for _ in range(rounds):
        path.rename(tmp)
        tmp.rename(path)
    path.unlink()

with ThreadPoolExecutor(max_workers=writers) as pool:
    list(pool.map(mutate, range(writers)))
"""

RESOURCES = """
from pathlib import Path
proc = Path("/proc") / sys.argv[1]
memory = {}
for line in (proc / "smaps_rollup").read_text().splitlines():
    key, _, value = line.partition(":")
    if key in ("Rss", "Pss_Anon", "Swap"):
        memory[key] = int(value.split()[0]) * 1024
json.dump({"pid": int(sys.argv[1]), "fds": len(list((proc / "fd").iterdir())), "bytes": memory}, sys.stdout)
"""


def churn(cluster, seconds, files, removed, capacity):
    started = time.monotonic()
    deadline = started + timeout()
    points = []
    pid = cluster.channel("M").call("status")["M"]["pid"]
    cycles = 0
    rounds, writers = (64, 4) if seconds else (16, 2)
    for i in range(writers):
        removed.update((f"history-{i}", f"history-{i}-tmp"))
    last_observation = -10
    with (cluster.output / "history.jsonl").open("x") as output:
        while time.monotonic() < deadline:
            cluster.python("A", CHURN, cluster.workspace("A"), rounds, writers, timeout=120)
            cycles += rounds * writers
            sample = metrics(cluster)
            elapsed = time.monotonic() - started
            observed = sample["checkpoint_sequence"]
            previous = points[-1]["checkpoint_sequence"] if points else 0
            completed = not sample["checkpoint_inflight"] and observed > previous
            if not completed and elapsed - last_observation < 10:
                continue
            proc = json.loads(cluster.python("M", RESOURCES, pid, owner=False)["stdout"])
            sample.update(elapsed_seconds=elapsed, cycles=cycles, process=proc, post_checkpoint=completed,
                          rss_headroom_bytes=capacity * 1024**2 - proc["bytes"]["Rss"])
            output.write(json.dumps(sample) + "\n")
            output.flush()
            last_observation = elapsed
            if not completed:
                continue
            points.append(sample)
            files["pulse"] = f"checkpoint {observed}, workload cycles {cycles}".encode()
            cluster.write("A", "pulse", files["pulse"])
            wait_read(cluster, "B", "pulse", files["pulse"])
            if elapsed >= seconds and turnover_complete(points):
                cluster.record("history.steady", points[-3:])
                return observed
    raise Blocked(f"two consecutive checkpoint intervals with both histories evicting not observed: {points[-3:]}")


def verify_files(cluster, files, removed):
    for name, data in files.items():
        cluster.record("history.read." + name, wait_read(cluster, "B", name, data))
    cluster.python("B", """
for path in sys.argv[1:]:
    try:
        os.lstat(path)
    except FileNotFoundError:
        continue
    raise AssertionError("deleted path returned: " + path)
""", *(remote_join(cluster.workspace("B"), name) for name in removed))
    cluster.record("history.absent", sorted(removed))


def exercise(cluster, new_inputs, new, phases):
    from tools import version_switch as switch

    state = cluster.record("history.initial_state", switch.state_identity(cluster))
    files = {}
    removed = set()
    seconds = duration()
    capacity = int(os.environ.get("AFS_META_HISTORY_CAPACITY_MIB", "2048"))
    if capacity <= 0:
        raise ValueError("expected a positive observation capacity")
    cluster.record("history.profile", {"accelerated": not seconds, "minimum_seconds": seconds,
                                       "maximum_seconds": timeout(), "observed_capacity_mib": capacity})
    target = "versioned"

    def start():
        switch.start_all(cluster, new)
        if switch.state_identity(cluster) != state:
            raise AssertionError("Meta or Node data directory changed")

    def seed():
        files[target] = b"seed" * 16384
        cluster.write("A", target, files[target])
        cluster.write("A", "retired", b"pre-upgrade")
        wait_read(cluster, "B", "retired", b"pre-upgrade")
        cluster.python("A", """
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECTORY)
os.unlink("retired", dir_fd=fd)
os.fsync(fd)
os.close(fd)
""", cluster.workspace("A"))
        cluster.poll_python("B", "absent(a[0])", remote_join(cluster.workspace("B"), "retired"),
                            label="history-unlink", setup="""
def absent(path):
    try:
        os.lstat(path)
    except FileNotFoundError:
        return True
    return False
""")
        removed.add("retired")
        verify_files(cluster, files, removed)
        switch.quiesce(cluster, require_running=True)

    def change():
        switch.install(cluster, new_inputs, new)
        start()
        verify_files(cluster, files, removed)
        windows = []
        for mode, data in (("ab", b"X" * 65536), ("r+b", b"Y" * 65536), ("ab", b"Z" * 65536)):
            before = metrics(cluster)["log_sequence"]
            result = cluster.python("A", """
import time
started = time.monotonic()
busy = 0
# A restarted writer may still meet the previous session's lease. Retry only OPEN,
# never an ambiguous write, fsync or close; do not recreate a missing file.
flags = os.O_RDWR | (os.O_APPEND if sys.argv[2] == "ab" else 0)
while True:
    try:
        fd = os.open(sys.argv[1], flags)
        break
    except OSError as error:
        if sys.argv[3] != "first" or error.errno != errno.EBUSY or time.monotonic() - started >= 45:
            raise
        busy += 1
        time.sleep(0.25)
with os.fdopen(fd, "r+b") as f:
    f.write(bytes.fromhex(sys.stdin.read()))
    f.flush()
    os.fsync(f.fileno())
json.dump({"open_busy": busy, "seconds": time.monotonic() - started}, sys.stdout)
""", remote_join(cluster.workspace("A"), target), mode, "first" if not windows else "next",
                                    stdin=data.hex(), timeout=80)
            cluster.record("history.update", json.loads(result["stdout"]))
            after = metrics(cluster)["log_sequence"]
            windows.append(("append" if mode == "ab" else "full", before, after))
            files[target] = files[target] + data if mode == "ab" else data + files[target][len(data):]
            cluster.record("history.confirmed", {"window": windows[-1], "file": target,
                                                 "sha256": hashlib.sha256(files[target]).hexdigest()})
            verify_files(cluster, files, removed)
        switch.quiesce(cluster, require_running=True)
        script = Path(__file__).with_name("meta_history_wal.py").read_text()
        path = remote_join(cluster.role_dir("M"), "state/meta-store")
        commits = json.loads(cluster.python("M", script, path, owner=False)["stdout"])
        verify_layouts(windows, cluster.record("history.commits", commits))
        return windows[0][1]

    def replay():
        if not seconds:
            cluster.meta_store_toml += ("meta_request_outcomes_max = 128\nmeta_watch_events_max = 128\n"
                                        "meta_checkpoint_wal_records = 128\nmeta_checkpoint_interval_ms = 5000\n")
            cluster.write_configs()
        start()
        recovered = cluster.record("history.pre_checkpoint", metrics(cluster))
        if recovered["checkpoint_sequence"] > initial_sequence:
            raise Blocked("checkpoint already covers the WAL replay window")
        verify_files(cluster, files, removed)
        files["after-wal"] = b"confirmed after WAL replay"
        cluster.write("A", "after-wal", files["after-wal"])
        verify_files(cluster, files, removed)

    def recover():
        switch.quiesce(cluster, require_running=True)
        start()
        recovered = cluster.record("history.post_checkpoint", metrics(cluster))
        if recovered["checkpoint_sequence"] < last_checkpoint:
            raise AssertionError("reopened Meta lost the observed checkpoint")
        verify_files(cluster, files, removed)
        cluster.write("B", "after-checkpoint", b"confirmed after checkpoint")
        cluster.record("history.final", wait_read(cluster, "A", "after-checkpoint", b"confirmed after checkpoint"))

    initial_sequence = last_checkpoint = None

    def upgrade():
        nonlocal initial_sequence
        initial_sequence = change()

    def history():
        nonlocal last_checkpoint
        last_checkpoint = churn(cluster, seconds, files, removed, capacity)

    for name, operation in zip(PHASES, (seed, upgrade, replay, history, recover)):
        switch.run_phase(phases, name, operation)
        if phases[name]["status"] != "passed":
            break

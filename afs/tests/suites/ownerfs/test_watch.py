"""A live bind client must survive falling behind Meta's persisted watch window."""

import json
from posixpath import join
import time

from fixtures.common import Blocked, Case
from suites.dfs.test_read_special import metric
from suites.operations import wait_read
from suites.ownerfs.test_lifecycle import SUITE, home_epoch


def poll_calls(c):
    return metric(c.health("M", "/metrics"), "afs_meta_rpc_requests_total",
                  {"method": "afs.meta.v1.OwnerRoots/PollRootCommandBatch"}, 0)


def wait_for_polls(c, baseline):
    # Only A is a bind consumer. The second request follows completion of the first.
    deadline = time.monotonic() + 15
    while True:
        current = poll_calls(c)
        if current >= baseline + 2:
            return current
        if time.monotonic() >= deadline:
            raise AssertionError(("Home stopped polling root commands", baseline, current))
        time.sleep(0.05)


def check_lag(before, after):
    assert after["watch_floor"] > before["revision"], ("cursor did not get compacted", before, after)
    assert after["watch_floor"] <= after["revision"], after


def signal_home(c, pid, action):
    c.python("A", """
from pathlib import Path
import signal
import time
pid = int(sys.argv[1])
proc = Path("/proc") / str(pid)
assert pid > 1 and (proc / "exe").samefile(sys.argv[2])
os.kill(pid, getattr(signal, sys.argv[3]))
deadline = time.monotonic() + 3
while ((proc / "stat").read_text().rsplit(")", 1)[1].split()[0] == "T") != (sys.argv[3] == "SIGSTOP"):
    if time.monotonic() >= deadline:
        raise TimeoutError("Home did not enter the requested state")
    time.sleep(0.01)
""", pid, join(c.root("A"), "bin", "afs-node"), action, owner=False)


def watch_catchup(c):
    if c.meta_store_toml != 'meta_store = "local-file"\n':
        raise Blocked("watch turnover requires the case's own local-file Meta log")
    c.write("A", "anchor", b"before watch turnover")
    epoch = home_epoch(c, "workspace")
    c.stop("M")
    c.python("M", """
from pathlib import Path
p = Path(sys.argv[1])
p.write_text("meta_watch_events_max = 8\\n" + p.read_text())
""", join(c.role_dir("M"), "config.toml"), owner=False)
    c.start("M")
    wait_for_polls(c, 0)
    wait_read(c, "B", "anchor", b"before watch turnover")
    session = json.loads(c.health("A"))["checks"]["node_registration"]["session_id"]
    pid = c.channel("A").call("status")["A"]["pid"]
    try:
        signal_home(c, pid, "SIGSTOP")
        stopped = poll_calls(c)
        before = c.record("watch.before", json.loads(c.health("M", "/v1/store")))
        # B creates real roots while A is stopped. Its own FUSE access uses no bind poller.
        c.python("B", """
for index in range(16):
    path = os.path.join(sys.argv[1], "turnover-" + str(index))
    os.mkdir(path, 0o700)
    os.rmdir(path)
""", c.mount("B"), owner=False, timeout=10)
        after = c.record("watch.after", json.loads(c.health("M", "/v1/store")))
        check_lag(before, after)
        assert poll_calls(c) == stopped, "another command poll ran during the intended gap"
    finally:
        signal_home(c, pid, "SIGCONT")
    resumed = wait_for_polls(c, stopped)
    current = json.loads(c.health("A"))["checks"]["node_registration"]["session_id"]
    assert current == session and current, (session, current)
    assert c.channel("A").call("status")["A"]["pid"] == pid
    home_epoch(c, "workspace", epoch=epoch)
    c.read("B", "anchor", b"before watch turnover")
    c.write("B", "post-watch", b"after watch turnover")
    c.read("A", "post-watch", b"after watch turnover")
    c.record("watch.resumed", {"pid": pid, "session": session, "polls_before": stopped, "polls_after": resumed})


CASES = (Case("ownerfs.cluster.watch_catchup", SUITE, "ownerfs", (), watch_catchup),)

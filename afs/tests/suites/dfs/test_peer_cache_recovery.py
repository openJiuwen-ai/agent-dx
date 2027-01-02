"""Verify that a native CRC32C read cache never makes old bytes authoritative."""

import json
from posixpath import join
import time

from fixtures.common import Case, DfsProfile
from suites.dfs.test_read_special import metric, read_probe
from suites.operations import READABLE, peer_counter
from tools.benchlib import node_overrides_toml

CAPACITY = 64 * 1024**2


def events(c):
    text = c.health("B", "/metrics")
    values = {name: metric(text, "afs_dfs_read_cache_events_total", {"event": name})
              for name in ("installed", "published", "install_failed")}
    for source in ("local", "durable", "verified_cache"):
        values[source] = metric(text, "afs_dfs_read_source_bytes_total", {"role": source})
    return values


def peer_cache_restart(c):
    # The legacy dfs_peer_cache only admits whole BLAKE3 objects. Current native
    # writes use segmented CRC32C chunks and the Node's verified read cache.
    config = join(c.role_dir("B"), "config.toml")
    c.stop("B")
    overrides = node_overrides_toml({"dfs_read_cache_bytes": CAPACITY}, None)
    c.python("B", 'with open(sys.argv[1],"a") as f:f.write(sys.argv[2])', config, overrides, owner=False)
    effective = c.command("B", [join(c.root("B"), "bin/afs-node"), "--config", config, "--print-config"])
    setting = c.record("peer.capacity", json.loads(effective["stdout"])["dfs_read_cache_bytes"])
    assert setting == CAPACITY, setting
    c.start("B")
    name = "read-special"
    size = 8 * 1024**2
    old = read_probe(c, "A", "create", size)
    before = events(c)
    calls = peer_counter(c, "B")
    assert read_probe(c, "B", "direct", size)["sha256"] == old["sha256"]
    assert peer_counter(c, "B") > calls
    deadline = time.monotonic() + 30
    filled = events(c)
    while filled["installed"] <= before["installed"] or filled["published"] <= before["published"]:
        if time.monotonic() >= deadline:
            raise AssertionError(("cache was never installed and published", before, filled))
        time.sleep(0.1)
        filled = events(c)
    c.record("peer.filled", filled)
    assert read_probe(c, "B", "direct", size)["sha256"] == old["sha256"]
    hit = c.record("peer.reused", events(c))
    assert hit["local"] > filled["local"], (filled, hit)
    c.restart(["B"])
    assert read_probe(c, "B", "direct", size)["sha256"] == old["sha256"]
    c.record("peer.after_restart", events(c))
    new = b"new-data" * (size // 8)
    c.write("A", name, new)
    c.read("B", name, new)
    for mode, allowed in (("0", False), ("0o600", True)):
        c.python("A", f"os.chmod(sys.argv[1], {mode})", join(c.workspace("A"), name))
        c.poll_python("B", "readable(a[0])" if allowed else "not readable(a[0])",
                      join(c.workspace("B"), name), label="peer-permission-" + mode, setup=READABLE)
    c.read("B", name, new)


CASES = (Case("dfs.cluster.peer_cache_restart", ("cluster-cache",), "dfs", (), peer_cache_restart,
              profile=DfsProfile()),)

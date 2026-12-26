"""A writes via the DFS local path SDK. A different Node reads via its FUSE mount."""

import json
from posixpath import join

from fixtures.common import Blocked, Case, DfsProfile
from suites.dfs.test_read_special import metric
from suites.operations import peer_counter

BLOCK = 65536
FILE_BYTES = 8 * BLOCK
# Golden hashes computed independently from afs-bench's documented multifile
# block_seed + xorshift_fill for files 0/1 and block indices 0..7, little-endian.
EXPECTED = {
    "bench-000.bin": "cad511a278b9a7bccf4f5d829260c5decfcbd0c6ae000bdc68f0a8682ffad61b",
    "bench-001.bin": "9e17fee52a8d4a28e20e9ec3f8c4fa7c0646f65a34a40ecd5b728b6b7aee7d7c",
}


def sdk_path_write(c):
    manifest = json.loads((c.output / "identity.json").read_text())["artifact_identity"]
    expected = manifest["binaries"].get("afs-bench")
    if not expected or not (c.binary_dir / "afs-bench").is_file():
        raise Blocked("SDK path test requires afs-bench pinned alongside the DFS products")
    binary = join(c.root("A"), "bin", "afs-bench")
    host = c.config["hosts"][c.config["roles"]["A"]["host"]]
    actual = c.place_binary(c.channel("A"), host, "afs-bench", binary)
    if actual != expected:
        raise Blocked("afs-bench differs from the frozen package")
    c.record("sdk.bench_sha256", actual)
    # afs-bench creates the files via FUSE at the mount root, then opens the
    # corresponding absolute DFS paths through A's UDS for ring writes and sync.
    report = join(c.role_dir("A"), "sdk-write.json")
    before = c.health("A", "/metrics")
    c.command("A", [binary, c.mount("A"), "--sock", join(c.role_dir("A"), "run/node.sock"),
                    "--arm", "sdk", "--mode", "write", "--files", len(EXPECTED), "--file-bytes", FILE_BYTES,
                    "--block", BLOCK, "--threads", 2, "--q", 4, "--rounds", 1, "--settle-secs", 0,
                    "--keep", "--json", report], timeout=120)
    summary = c.record("sdk.write", json.loads(c.command("A", ["cat", report])["stdout"]))
    case, = summary["cases"]
    assert (case["name"], case["arm"], case["phase"]) == ("multifile", "sdk", "write"), case
    result, = case["rounds"]
    assert result["bytes"] == len(EXPECTED) * FILE_BYTES, result
    after = c.health("A", "/metrics")
    counters = {}
    for event in ("bytes", "completed", "failed"):
        name = "afs_usrbio_ring_io_total"
        counters[event] = metric(after, name, {"event": event}, 0) - metric(before, name, {"event": event}, 0)
    c.record("sdk.ring_delta", counters)
    assert counters == {"bytes": result["bytes"], "completed": result["bytes"] // BLOCK, "failed": 0}, counters

    for filename, checksum in EXPECTED.items():
        path = join(c.mount("B"), filename)
        previous = peer_counter(c, "B")
        read = c.python("B", 'with open(sys.argv[1],"rb",buffering=0) as stream: data=stream.read()\n'
                        'print(json.dumps({"bytes":len(data),"sha256":hashlib.sha256(data).hexdigest()}))',
                        path, owner=False)
        observed = c.record("sdk.fuse." + filename, json.loads(read["stdout"]))
        assert observed == {"bytes": FILE_BYTES, "sha256": checksum}, observed
        calls = c.record("sdk.peer_calls." + filename, peer_counter(c, "B") - previous)
        assert calls > 0, "fresh FUSE reader did not issue a peer read"


CASES = (Case("dfs.sdk.path_write_fuse_read", ("cluster-sdk",), "dfs", (), sdk_path_write, profile=DfsProfile()),)

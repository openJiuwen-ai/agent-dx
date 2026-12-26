"""OwnerFs operations that require a Home and a distinct remote FUSE client."""

import json
from posixpath import join

from fixtures.common import Case
from suites.dfs.test_read_special import metric
from tools.version_switch import root_location

SUITE = ("cluster-ownerfs-special",)


def check_root(location, name, home, epoch=None):
    assert location["root_id"] == "root-" + name.encode().hex(), location
    assert location["status"] == "serving" and location["home_node_id"] == home, location
    actual = location["root_epoch"]
    assert type(actual) is int and actual > 0 and (epoch is None or actual == epoch), location
    return actual


def home_epoch(c, name, *, role="A", epoch=None):
    current = c.record("ownerfs.home." + name, root_location(c, name))
    return check_root(current, name, c.node_id(role), epoch)


def create_home(c, name, role="A"):
    c.python(role, "os.mkdir(sys.argv[1],0o700);os.chown(sys.argv[1],int(sys.argv[2]),int(sys.argv[3]))",
             join(c.mount(role), name), c.uid, c.gid, owner=False)
    return home_epoch(c, name, role=role)


def home_calls(c, method):
    return metric(c.health("A", "/metrics"), "afs_ownerfiles_rpc_duration_seconds_count",
                  {"side": "server", "method": "OwnerFiles." + method}, 0)


def check_copy(expected, copied, calls):
    assert copied == expected and calls > 0, (expected, copied, calls)


def copied_bytes(c):
    return metric(c.health("B", "/metrics"), "afs_fuse_copy_file_range_bytes_total", {"filesystem": "ownerfs"}, 0)


COPY = """
import time
source, target, length = sys.argv[1], sys.argv[2], int(sys.argv[3])
parts = []
with open(source, "rb", buffering=0) as src, open(target, "r+b", buffering=0) as dst:
    assert dst.read(32) == b"_" * 32
    start = time.monotonic()
    done = 0
    while done < length:
        n = os.copy_file_range(src.fileno(), dst.fileno(), length - done, 19 + done, 11 + done)
        assert 0 < n <= length - done, (done, n, length)
        done += n
        parts.append(n)
    os.fsync(dst.fileno())
    assert os.pread(dst.fileno(), 64, 11) == os.pread(src.fileno(), 64, 19)
print(json.dumps({"parts":parts, "bytes":done, "seconds":time.monotonic()-start}))
"""


def remote_copy(c):
    """Copy across roots on the same Home. Kernel fallback alone must not satisfy this case."""
    length = 17 * 1024**2 + 37
    home_epoch(c, "workspace")
    create_home(c, "destination")
    seed = c.python("A", """
size = int(sys.argv[3])
data = os.urandom(size + 43)
for path, body in ((sys.argv[1], data), (sys.argv[2], b"_" * (size + 29))):
    with open(path, "xb") as f:
        f.write(body)
        f.flush()
        os.fsync(f.fileno())
print(json.dumps({"source":hashlib.sha256(data).hexdigest(),
                  "target":hashlib.sha256(b"_" * 11 + data[19:19+size] + b"_" * 18).hexdigest()}))
""", join(c.workspace("A"), "source"), join(c.mount("A"), "destination", "target"), length, timeout=90)
    expected = c.record("copy.expected", json.loads(seed["stdout"]))
    before = copied_bytes(c)
    calls = home_calls(c, "CopyFileRange")
    out = c.python("B", COPY, join(c.workspace("B"), "source"), join(c.mount("B"), "destination", "target"),
                   length, timeout=90)
    result = json.loads(out["stdout"])
    result.update(backend_bytes=copied_bytes(c) - before, home_calls=home_calls(c, "CopyFileRange") - calls)
    c.record("copy.verified_path", result)
    check_copy(length, result["backend_bytes"], result["home_calls"])
    for role in ("A", "B"):
        for name, root in (("source", "workspace"), ("target", "destination")):
            actual = c.python(role, 'print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())',
                              join(c.mount(role), root, name), timeout=90)["stdout"].strip()
            c.record(f"copy.{role}.{name}", actual)
            assert actual == expected[name], (role, name, actual, expected[name])


def check_scan(expected, actual, pages):
    assert pages > 1, ("no second Home readdir", pages)
    assert sorted(actual) == sorted(expected), (len(actual), len(expected), set(actual) ^ set(expected))


SCAN = """
from pathlib import Path
import time
control, directory = map(Path, sys.argv[1:])
with os.scandir(directory) as entries:
    first = next(entries).name
    pending = control / "opened.pending"
    pending.write_text(json.dumps({"first":first}))
    pending.replace(control / "opened.json")
    deadline = time.monotonic() + 60
    while not (control / "replaced.json").exists():
        if time.monotonic() >= deadline:
            raise TimeoutError("missing replacement signal")
        time.sleep(0.02)
    count = 1 + sum(1 for _ in entries)
pending = control / "done.pending"
pending.write_text(json.dumps({"visited":count}))
pending.replace(control / "done.json")
"""


def scan_replace(c):
    """Overwrite during a live directory walk, then check a fresh stable listing and every file."""
    home_epoch(c, "workspace")
    names = [f"item-{index:04d}-" + "v" * 112 for index in range(321)]
    local, remote = (join(c.workspace(role), "scan") for role in ("A", "B"))
    c.python("A", """
from pathlib import Path
root = Path(sys.argv[1])
root.mkdir()
for name in json.load(sys.stdin):
    (root / name).write_text("old-" + name)
""", local, stdin=json.dumps(names))
    c.spawn_python("B", "scan-replace", SCAN, remote)
    c.await_helper_signal("scan-replace", "opened")
    c.python("A", """
from pathlib import Path
root = Path(sys.argv[1])
tmp = root.parent / "replacement"
for name in json.load(sys.stdin):
    tmp.write_text("new-" + name)
    tmp.replace(root / name)
""", local, stdin=json.dumps(names[::7]))
    c.helper_signal("scan-replace", "replaced", {})
    c.await_helper_signal("scan-replace", "done")
    c.wait_helper("scan-replace")
    before = home_calls(c, "Readdir")
    observed = c.python("B", """
from pathlib import Path
import time
root = Path(sys.argv[1])
started = time.monotonic()
names = os.listdir(root)
for index, name in enumerate(json.load(sys.stdin)):
    expected = ("new-" if index % 7 == 0 else "old-") + name
    assert (root / name).read_text() == expected, name
print(json.dumps({"names":names, "seconds":time.monotonic()-started}))
""", remote, stdin=json.dumps(names), timeout=120)
    result = json.loads(observed["stdout"])
    pages = home_calls(c, "Readdir") - before
    c.record("scan.stable", {"entries": len(result["names"]), "readdir_calls": pages, "seconds": result["seconds"]})
    check_scan(names, result["names"], pages)


def shared_close(c):
    """Enter through FUSE on both nodes to exercise the local-to-shared transition."""
    name = "shared"
    epoch = create_home(c, name)
    a, b = (join(c.mount(role), name, "file") for role in ("A", "B"))
    c.python("A", 'with open(sys.argv[1],"xb") as f: f.write(b"local")', a)
    before = home_calls(c, "Open")
    c.python("B", 'assert open(sys.argv[1],"rb").read() == b"local"', b)
    calls = home_calls(c, "Open") - before
    assert calls > 0, "B never opened the remote file"
    c.python("A", 'with open(sys.argv[1],"wb") as f: f.write(b"shared")', a)
    c.python("B", 'assert open(sys.argv[1],"rb").read() == b"shared"', b)
    c.python("A", "os.chmod(sys.argv[1],0)", a)
    c.python("B", """
try:
    open(sys.argv[1], "rb")
except OSError as error:
    assert error.errno == errno.EACCES, error
else:
    raise AssertionError("unauthorized open")
""", b)
    c.python("A", "os.chmod(sys.argv[1],0o600)", a)
    for action in ("fsync", "fdatasync"):
        before = home_calls(c, "Fsync")
        c.python("B", """
with open(sys.argv[1], "wb", buffering=0) as f:
    assert f.write(sys.argv[2].encode()) == len(sys.argv[2])
    getattr(os, sys.argv[2])(f.fileno())
""", b, action)
        calls = home_calls(c, "Fsync") - before
        c.record("shared." + action, {"home_fsync_calls": calls})
        assert calls > 0, action
        c.python("A", 'assert open(sys.argv[1],"rb").read() == sys.argv[2].encode()', a, action)
    home_epoch(c, name, epoch=epoch)


CASES = (
    Case("ownerfs.cluster.remote_copy", SUITE, "ownerfs", (), remote_copy),
    Case("ownerfs.cluster.scan_replace", SUITE, "ownerfs", (), scan_replace),
    Case("ownerfs.cluster.shared_close", SUITE, "ownerfs", (), shared_close),
)

"""Exercise recursive deletion and late retries against the real Workspace API."""

from contextlib import ExitStack, contextmanager
import json
from posixpath import join
from urllib.parse import urljoin

from fixtures.common import Blocked, Case
from suites.operations import wait_read
from suites.ownerfs.test_lifecycle import SUITE, home_epoch


API = """
from pathlib import Path
import ssl
from urllib.error import HTTPError
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener

tls = Path(sys.argv[1])
context = ssl.create_default_context(cafile=tls / "ca.pem")
context.load_cert_chain(tls / "node-a.pem", tls / "node-a.key")
client = build_opener(ProxyHandler({}), HTTPSHandler(context=context))
data = sys.stdin.buffer.read()
request = Request(sys.argv[2], method=sys.argv[3], data=data or None, headers={"Content-Type": "application/json"})
try:
    response = client.open(request, timeout=15)
except HTTPError as error:
    response = error
with response:
    print(json.dumps({"status":response.status, "body":json.load(response)}))
"""


def request(c, url, method, expected, payload=None):
    response = c.python("A", API, join(c.root("A"), "tls"), url, method,
                        stdin=json.dumps(payload) if payload else "", owner=False)
    action = "resolve" if url.endswith("/resolve") else method
    receipt = c.record("generation." + action, json.loads(response["stdout"]))
    assert receipt["status"] == expected, receipt
    return receipt["body"]


def check_location(record, name, home):
    assert record["owner"] == name and record["node_id"] == home and record["state"] == "ready", record


def check_generation(record, name, home, access, uid, gid, epoch):
    check_location(record, name, home)
    assert record["access_path"] == access and record["epoch"] == epoch, record
    assert (record["uid"], record["gid"], record["mode"]) == (uid, gid, "0700"), record


def check_stale_delete(body):
    assert body["error"] == "workspace_conflict" and "epoch" in body["message"], body


def unmount_import(c, point, storage):
    # Import binds are kept across Node restarts. Retire only this worker's verified local bind.
    mounted = c.command("A", ["findmnt", "-rn", "--mountpoint", point], check=False)
    if mounted["returncode"] == 0:
        c.python("A", "assert os.path.samefile(sys.argv[1],sys.argv[2])", point, storage, owner=False)
        c.command("A", ["umount", point])


@contextmanager
def workspace_api(c):
    """Expose only A's local outlet. The peer uses its already mounted OwnerFs FUSE tree."""
    host = c.config["roles"]["A"]["host"]
    if c.config["kind"] != "namespaces" or c.config["hosts"][host]["transport"] != "exec":
        raise Blocked("workspace lifecycle requires a dedicated mount namespace for A")
    propagation = c.command("A", ["findmnt", "-rn", "-M", "/", "-o", "PROPAGATION"])["stdout"].strip()
    if propagation != "private":
        raise Blocked("expected the namespace worker's private mount tree")
    c.stop("A")
    role = c.role_dir("A")
    public, imports, storage = (join(role, name) for name in ("public", "imports", "state/ownerfs"))
    address = c.address("A")
    port = int(c.python("A", """
import socket
with socket.socket() as s:
    s.bind((sys.argv[1], 0))
    print(s.getsockname()[1])
""", address)["stdout"])
    endpoint = f"{address}:{port}"
    options = {
        "outlet_public_root": public, "outlet_import_root": imports, "outlet_users_root": storage,
        "ownerfs_workspace_default_uid": c.uid, "ownerfs_workspace_default_gid": c.gid,
    }
    header = "".join(f"{key} = {json.dumps(value)}\n" for key, value in options.items())
    header += f'ownerfs_workspace_api = {{ listen = "{endpoint}" }}\n'
    config = join(role, "config.toml")
    c.python("A", """
from pathlib import Path
path = Path(sys.argv[1])
path.write_text(sys.stdin.read() + path.read_text())
os.mkdir(sys.argv[2])
os.mkdir(sys.argv[3])
""", config, public, imports, owner=False, stdin=header)
    c.record("generation.outlet", dict(options, listen=endpoint))
    # The exec transport unshares a private mount namespace before starting its worker.
    # Give that isolated root its own peer group, never shared with the host.
    with ExitStack() as cleanup:
        c.command("A", ["mount", "--make-shared", "/"])
        cleanup.callback(c.command, "A", ["mount", "--make-private", "/"])
        c.command("A", ["mount", "-t", "tmpfs", "-o", "size=1m,mode=0755", "afs-test-outlet", public])
        cleanup.callback(c.command, "A", ["umount", public])
        cleanup.callback(unmount_import, c, join(imports, c.node_id("A"), "users"), storage)
        cleanup.callback(c.stop, "A")
        c.start("A")
        yield urljoin(f"https://{endpoint}", "/v1/workspaces"), public, storage


def check_body(c, role, directory, data):
    value = c.python(role, """
with open(sys.argv[1], "rb") as stream:
    data = stream.read()
    assert data == bytes.fromhex(sys.argv[2]), (len(data), hashlib.sha256(data).hexdigest())
    print(json.dumps({"bytes":len(data), "sha256":hashlib.sha256(data).hexdigest()}))
""", join(directory, "file"), data.hex())
    c.record("generation.read." + role, json.loads(value["stdout"]))


def resolve_workspace(c, resolver, name, outlet, native, epoch):
    home = c.node_id("A")
    imports = join(c.role_dir("A"), "imports")
    imported = join(imports, home, "users", name)
    identity = c.python("A", """
outlet, native, imported = sys.argv[1:]
assert os.readlink(outlet) == imported and os.path.samefile(imported, native)
stat = os.stat(native)
print(json.dumps({"device":stat.st_dev, "inode":stat.st_ino}))
""", outlet, native, imported, owner=False)
    c.record("generation.native", {"epoch": epoch, "path": imported, **json.loads(identity["stdout"])})
    for path in (outlet, imported):
        record = request(c, resolver, "POST", 200, {"paths": [path, join(path, "file")]})
        check_location(record, name, home)
    other_home = join(imports, c.node_id("B"), "users", name)
    sibling = join(c.role_dir("A"), "public", "workspace")
    for paths in ([other_home], [outlet, sibling]):
        conflict = request(c, resolver, "POST", 409, {"paths": paths})
        assert conflict["error"] == "owner_conflict", conflict


def generation_isolation(c):
    name = "cycle-" + c.token[-12:]
    home = c.node_id("A")
    anchor = home_epoch(c, "workspace")
    anchor_body = b"kept through both generations"
    c.write("A", "anchor", anchor_body)
    with workspace_api(c) as (url, public, storage):
        entry = urljoin(url + "/", name)
        resolver = urljoin(url, "workspace-locations/resolve")
        outlet = join(public, name)
        native = join(storage, name)
        remote = join(c.mount("B"), name)
        payload = {"owner": name, "uid": c.uid, "gid": c.gid}
        previous = 0
        for data in (b"generation-1", b"generation-2"):
            created = request(c, url, "POST", 201, payload)
            assert created["created"] is True, created
            epoch = home_epoch(c, name)
            check_generation(created, name, home, outlet, c.uid, c.gid, epoch)
            assert epoch > previous, (previous, epoch)
            resolve_workspace(c, resolver, name, outlet, native, epoch)
            c.python("A", """
with open(sys.argv[1], "xb") as f:
    f.write(bytes.fromhex(sys.argv[2]))
    f.flush()
    os.fsync(f.fileno())
""", join(outlet, "file"), data.hex())
            check_body(c, "B", remote, data)
            wait_read(c, "B", "anchor", anchor_body)
            if previous:
                before = json.loads(c.health("A"))["checks"]["node_registration"]["session_id"]
                c.restart(["A"])
                after = json.loads(c.health("A"))["checks"]["node_registration"]["session_id"]
                assert after and after != before, (before, after)
                c.record("generation.home_restart", {"previous": before, "current": after})
                home_epoch(c, name, epoch=epoch)
                check_stale_delete(request(c, f"{entry}?epoch={previous}", "DELETE", 409))
                check_generation(request(c, entry, "GET", 200), name, home, outlet, c.uid, c.gid, epoch)
                c.poll_python("A", "os.path.islink(a[0]) and os.path.isdir(a[0])", outlet, label="recovered outlet")
                resolve_workspace(c, resolver, name, outlet, native, epoch)
                check_body(c, "A", outlet, data)
                check_body(c, "B", remote, data)
            removed = request(c, f"{entry}?epoch={epoch}", "DELETE", 200)
            assert removed["deleted"] is True and removed["owner"] == name and removed["node_id"] == home, removed
            assert request(c, entry, "GET", 404)["error"] == "not_found"
            assert request(c, resolver, "POST", 404, {"paths": [outlet]})["error"] == "not_found"
            c.poll_python("A", "not os.path.lexists(a[0])", outlet, label="removed outlet")
            c.python("A", "assert not os.path.lexists(sys.argv[1])", native, owner=False)
            home_epoch(c, "workspace", epoch=anchor)
            wait_read(c, "B", "anchor", anchor_body)
            c.write("B", "progress", data)
            c.read("A", "progress", data)
            previous = epoch


CASES = (Case("ownerfs.cluster.generation_isolation", SUITE, "ownerfs", (), generation_isolation),)

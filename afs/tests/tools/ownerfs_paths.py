"""Qualify each real OwnerFs access path. NFS is provisioned by the site, never by a test Pod."""

import json
from pathlib import PurePosixPath
from posixpath import join
import uuid

from fixtures.common import Blocked

DEFAULT_PATHS = ("bind", "local-fuse", "remote-fuse")
ALL_PATHS = DEFAULT_PATHS + ("native", "nfs")


def nfs_site(config):
    site = config.get("ownerfs_nfs")
    if not isinstance(site, dict):
        raise Blocked("nfs requires a pre-mounted export of the test-only A base on B")
    path = PurePosixPath(site.get("mount", ""))
    if not path.is_absolute() or ".." in path.parts or path == PurePosixPath("/"):
        raise ValueError("unsafe NFS test mount")
    source = site.get("source")
    if not isinstance(source, str) or not source.startswith(config["roles"]["A"]["address"] + ":/"):
        raise ValueError("expected the configured A export as NFS source")
    if site.get("version") not in ("3", "4.0", "4.1", "4.2"):
        raise ValueError("specify the exact negotiated NFS version")
    return site


def endpoints(cluster, names):
    home = ("A", cluster.workspace("A"))
    paths = {"bind": home}
    if "local-fuse" in names:
        paths["local-fuse"] = ("A", join(cluster.mount("A"), "workspace"))
    if "remote-fuse" in names:
        paths["remote-fuse"] = ("B", cluster.workspace("B"))
    if "native" in names:
        native = join(cluster.role_dir("A"), "native-reference")
        cluster.python("A", "os.mkdir(sys.argv[1],0o700);os.chown(sys.argv[1],int(sys.argv[2]),int(sys.argv[3]))",
                       native, cluster.uid, cluster.gid, owner=False)
        paths["native"] = ("A", native)
    if "nfs" in names:
        site = nfs_site(cluster.config)
        host = cluster.config["roles"]["A"]["host"]
        backing = PurePosixPath(cluster.role_dir("A"), "state", "ownerfs", "workspace")
        relative = backing.relative_to(cluster.config["hosts"][host]["base"])
        paths["nfs"] = ("B", join(site["mount"], str(relative)))
    return paths


def check_mount(name, path, mount, site=None):
    target = mount["target"]
    options = set(mount["options"].split(","))
    if "rw" not in options or (target != path and PurePosixPath(target) not in PurePosixPath(path).parents):
        raise ValueError(f"wrong mount or read-only path for {name}: {mount}")
    if name == "nfs":
        if mount["fstype"] not in ("nfs4", "nfs") or target != site["mount"] or mount["source"] != site["source"]:
            raise ValueError(f"unexpected client mount: {mount}")
        if "vers=" + site["version"] not in options:
            raise ValueError(f"NFS version not negotiated: {mount}")
    elif name in ("remote-fuse", "local-fuse"):
        if mount["fstype"] != "fuse" or mount["source"] != "afs-ownerfs" or join(target, "workspace") != path:
            raise ValueError(f"expected OwnerFs FUSE at {path}: {mount}")
    elif name == "bind":
        if target != path or mount["fstype"] != "ext4" or not {"nodev", "nosuid"} <= options:
            raise ValueError(f"expected the private OwnerFs bind at {path}: {mount}")
    elif name != "native" or mount["fstype"] != "ext4":
        raise ValueError(f"expected native ext4, got {mount}")


def inspect_paths(cluster, paths):
    proof = {}
    for name, (role, path) in paths.items():
        response = cluster.command(role, ["findmnt", "-J", "-T", path, "-o", "TARGET,SOURCE,FSTYPE,ID,OPTIONS"],
                                   uid=cluster.uid, gid=cluster.gid)
        mount, = json.loads(response["stdout"])["filesystems"]
        check_mount(name, path, mount, cluster.config.get("ownerfs_nfs"))
        proof[name] = {"role": role, "path": path, "mount": mount}
    return proof


def prove_home(cluster, paths):
    """A per-run challenge also catches a valid-looking export serving some other tree."""
    marker = "home-" + uuid.uuid4().hex
    value = uuid.uuid4().hex
    cluster.write("A", marker, value.encode())
    for name, (role, path) in paths.items():
        if name == "native":
            continue
        cluster.python(role, """
with open(sys.argv[1], "rb") as source:
    if source.read() != sys.argv[2].encode():
        raise ValueError("workspace is not the tested A Home")
""", join(path, marker), value)
    cluster.python("A", "os.unlink(sys.argv[1])", join(cluster.workspace("A"), marker))
    return marker

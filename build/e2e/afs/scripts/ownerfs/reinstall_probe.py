"""Runs inside one of the two deployed Linux nodes, via the controller's transport."""

import base64
import hashlib
import json
import logging
import os
import re
import shlex
import shutil
import ssl
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode, urljoin
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener

LOGGER = logging.getLogger(__name__)


def executable(name):
    path = shutil.which(name, path=os.pathsep.join((os.defpath, "/usr/sbin", "/sbin")))
    if path is None:
        raise FileNotFoundError(f"required node tool is missing: {name}")
    return path


def digest(stream):
    result = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        result.update(chunk)
    return result.hexdigest()


def elf_identity(stream):
    header = stream.read(20)
    if len(header) != 20 or header[:4] != b"\x7fELF":
        raise ValueError("expected a complete ELF identification and machine header")
    if header[4] not in (1, 2) or header[5] not in (1, 2) or header[6] != 1:
        raise ValueError("invalid ELF class, byte order or identification version")
    byte_order = "little" if header[5] == 1 else "big"
    machine = int.from_bytes(header[18:20], byte_order)
    stream.seek(0)
    return {"class": header[4], "byte_order": byte_order, "machine": machine}


def file_record(root, name):
    path = root / name
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"expected a regular file at {path}")
        return {"name": name, "uid": info.st_uid, "gid": info.st_gid,
                "mode": oct(stat.S_IMODE(info.st_mode)), "size": info.st_size,
                "sha256": digest(stream)}


def publish_file(root, name, content):
    path = root / name
    with path.open("xb") as stream:
        os.fchmod(stream.fileno(), 0o640)
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())
    result = file_record(root, name)
    if result["sha256"] != hashlib.sha256(content).hexdigest() or result["mode"] != "0o640":
        raise ValueError(f"newly published bytes or mode differ at {path}")
    return result


def check_file(root, expected):
    actual = file_record(root, expected["name"])
    for field, value in expected.items():
        if actual[field] != value:
            raise ValueError(f"{field} differs at {root / expected['name']}: {actual[field]} != {value}")
    return actual


def remove_test_files(root, records):
    if [item["name"] for item in records] != ["before-reinstall", "after-reinstall"]:
        raise ValueError("cleanup requires the two recorded test files")
    for item in records:
        check_file(root, item)
    for item in records:
        (root / item["name"]).unlink()


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def api(url, method="GET", data=None, *, tls=None):
    handlers = [ProxyHandler({}), NoRedirect()]
    if tls:
        context = ssl.create_default_context(cafile=tls["cafile"])
        context.load_cert_chain(tls["certfile"], tls["keyfile"])
        handlers.append(HTTPSHandler(context=context))
    request = Request(url, method=method, data=None if data is None else json.dumps(data).encode(),
                      headers={"Content-Type": "application/json"})
    with build_opener(*handlers).open(request, timeout=35) as response:
        return response.status, json.load(response)


def package_manifest(version):
    root = Path(version["package"])
    raw = (root / "manifest.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != version["manifest_sha256"]:
        raise ValueError("package manifest SHA-256 differs from the frozen release")
    manifest = json.loads(raw)
    if manifest["commit"] != version["commit"] or manifest.get("target") != version["target"]:
        raise ValueError("package manifest commit or target differs from the frozen release")
    if manifest.get("with_afs") is not True or manifest.get("dirty") is not False:
        raise ValueError("package must be an AFS-enabled build from clean source")
    return manifest


def role_services(role):
    return ("afs-node", "afs-meta") if role == "A" else ("afs-node",)


def service_unit(name):
    return f"agentos-{name}.service"


def package_identity(version, role):
    manifest = package_manifest(version)
    services = {}
    for name in role_services(role):
        unit = service_unit(name)
        output = subprocess.check_output([executable("systemctl"), "show", "-p", "MainPID", "-p", "FragmentPath",
                                          unit], text=True)
        properties = dict(line.split("=", 1) for line in output.splitlines())
        pid = int(properties["MainPID"])
        if pid <= 1:
            raise ValueError(f"{unit} is not running")
        unit_path = Path(properties["FragmentPath"])
        if not unit_path.is_absolute() or unit_path.name != unit:
            raise ValueError(f"cannot identify the installed service unit: {unit}")
        with Path(f"/proc/{pid}/exe").open("rb") as stream:
            architecture = elf_identity(stream)
            elf = digest(stream)
        if elf != manifest["files"]["bin/" + name]:
            raise ValueError(f"running {name} does not match {version['commit']}")
        services[name] = {"pid": pid, "sha256": elf, "elf": architecture, "unit_path": str(unit_path)}
    return {"commit": manifest["commit"], "target": manifest["target"],
            "manifest_sha256": version["manifest_sha256"], "services": services}


def confirm_candidate(candidate, services):
    manifest = package_manifest(candidate)
    for name, running in services.items():
        with (Path(candidate["package"]) / "bin" / name).open("rb") as stream:
            architecture = elf_identity(stream)
            if digest(stream) != manifest["files"]["bin/" + name]:
                raise ValueError(f"staged candidate {name} differs from the frozen manifest")
        if architecture != running["elf"]:
            raise ValueError(f"staged candidate {name} ELF architecture differs from the running baseline")


def home_export_active(storage):
    path = storage["home_nfs_source"].rpartition(":")[2]
    output = subprocess.check_output([executable("exportfs"), "-s"], text=True)
    exports = {shlex.split(line)[0] for line in output.splitlines() if line.strip()}
    return path in exports


def present(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def confirm_stopped(action, args):
    names = role_services(args["role"])
    result = {action: names}
    removed = []
    for name in names:
        check = subprocess.run([executable("pgrep"), "-x", name], capture_output=True)
        if check.returncode != 1:
            raise ValueError(f"cannot confirm {name} stopped: {check.stdout!r} {check.stderr!r}")
        if action == "uninstalled":
            unit = service_unit(name)
            path = Path(args["services"][name]["unit_path"])
            check = subprocess.run([executable("systemctl"), "show", "-p", "LoadState", "--value", unit],
                                   capture_output=True, text=True)
            if check.stdout.strip() != "not-found" or present(path):
                raise ValueError(f"unit was not removed: {unit}: {check.stdout} {check.stderr}")
            removed.append(str(path))
    if action == "uninstalled":
        result["removed_units"] = removed
        if args["role"] == "A":
            if home_export_active(args["storage"]):
                raise ValueError("the original Home NFS export remains after uninstall")
            result["withdrawn_export"] = args["storage"]["home_nfs_source"]
    return result


def directory_identity(path):
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError(f"expected a native directory at {path}")
    return {"path": str(path.resolve(strict=True)), "device": info.st_dev, "inode": info.st_ino}


def verify_nfs_version(options, expected):
    """Compare the effective kernel mount version, including a split minorversion."""
    versions = []
    minors = []
    for option in options.split(","):
        key, _, value = option.partition("=")
        if key in ("vers", "nfsvers"):
            versions.append(value)
        if key == "minorversion":
            minors.append(value)
    if len(versions) != 1 or len(minors) > 1:
        raise ValueError(f"missing or ambiguous effective NFS version: {options}")
    version = versions[0]
    if minors:
        if version not in ("4", "4." + minors[0]):
            raise ValueError(f"contradictory effective NFS version: {options}")
        version = "4." + minors[0]
    if version != expected:
        raise ValueError(f"expected NFS {expected}, found {version}")


def outlet_identity(root, args):
    target = root.resolve(strict=True)
    storage = args["storage"]
    if args["role"] == "A":
        native = Path(storage["home_root"]) / args["owner"]
        identity = directory_identity(native)
        if not target.samefile(native):
            raise ValueError(f"Home outlet does not resolve to its native workspace: {target}")
        expected = args.get("expected_directory")
        if expected is not None and identity != expected:
            raise ValueError(f"the original workspace directory changed: {identity}")
        return identity
    output = subprocess.check_output([executable("findmnt"), "--json", "--target", target,
                                      "--output", "SOURCE,TARGET,FSTYPE,OPTIONS"], text=True)
    mount, = json.loads(output)["filesystems"]
    if mount["fstype"] not in ("nfs", "nfs4") or mount["source"] != storage["home_nfs_source"]:
        raise ValueError(f"B outlet does not use the expected Home NFS export: {mount}")
    if args.get("nfs_version") is not None:
        verify_nfs_version(mount["options"], args["nfs_version"])
    if target != Path(mount["target"]).resolve(strict=True) / args["owner"]:
        raise ValueError(f"B outlet resolves to the wrong directory on the Home export: {target}")
    return mount


def confirm_absent(url, args):
    try:
        api(url, tls=args.get("api_tls"))
    except HTTPError as error:
        if error.code != 404 or json.load(error).get("error") != "not_found":
            raise
    else:
        raise ValueError("workspace still registered after cleanup")
    owner = args["owner"]
    outlet = Path(args["access_path"])
    if not outlet.is_absolute() or outlet.name != owner:
        raise ValueError("invalid former outlet path in cleanup")
    paths = [outlet]
    if args["role"] == "A":
        paths.append(Path(args["storage"]["home_root"]) / owner)
    if "native_path" in args:
        native = Path(args["native_path"])
        if not native.is_absolute() or native.name != owner:
            raise ValueError("invalid former native workspace path in cleanup")
        paths.append(native)
    deadline = time.monotonic() + 30
    while True:
        remaining = [path for path in paths if present(path)]
        if not remaining:
            return {"removed": owner, "absent_paths": [str(path) for path in paths]}
        if time.monotonic() >= deadline:
            raise ValueError(f"workspace paths still present after cleanup: {remaining}")
        time.sleep(0.25)


def delete_workspace(url, epoch, *, tls, legacy_owner=None):
    if type(epoch) is not int or epoch <= 0:
        raise ValueError("workspace deletion requires a positive epoch")
    query = urlencode({"epoch": epoch})
    status, deletion = api(f"{url}?{query}", "DELETE", tls=tls)
    if legacy_owner is not None and status == 200 and deletion == {"owner": legacy_owner}:
        return deletion
    if deletion.get("deleted") is not True:
        raise ValueError("test workspace removal was not confirmed")
    return deletion


def empty_directory_probe(root, file):
    # The controller enters a private mount namespace before this action.
    if os.readlink("/proc/self/ns/mnt") == os.readlink("/proc/1/ns/mnt"):
        raise ValueError("empty-directory control needs a private mount namespace")
    target = root.resolve(strict=True)
    propagation = subprocess.check_output([executable("findmnt"), "-n", "-o", "PROPAGATION", "-T", target],
                                          text=True)
    if propagation.strip() != "private":
        raise ValueError(f"test outlet is not private: {propagation.strip()}")
    with tempfile.TemporaryDirectory() as temp:
        empty = Path(temp) / root.name
        empty.mkdir()
        subprocess.run([executable("mount"), "--bind", empty, target], check=True)
        primary_error = None
        try:
            if not root.samefile(empty):
                raise ValueError("workspace API outlet does not resolve to the injected empty directory")
            try:
                check_file(root, file)
            except FileNotFoundError as error:
                if Path(error.filename) != root / file["name"]:
                    raise
                return {"empty_directory_visible": True, "rejected": str(error.filename), "errno": error.errno}
            raise ValueError("same-name empty directory passed the content check")
        except BaseException as error:
            primary_error = error
            raise
        finally:
            try:
                subprocess.run([executable("umount"), target], check=True)
            except (OSError, subprocess.SubprocessError) as cleanup_error:
                if primary_error is None:
                    raise
                LOGGER.error("empty-directory probe cleanup also failed: %s", cleanup_error)


def run(action, args):
    tls = args.get("api_tls")
    api_root = f"{args['api'].rstrip('/')}/"
    owner = args["owner"]
    if not re.fullmatch(r"afstest-[0-9a-f]{20}", owner):
        raise ValueError("invalid test workspace name")
    url = urljoin(api_root, f"v1/workspaces/{owner}")
    if action == "identity":
        result = package_identity(args["version"], args["role"])
        if "candidate" in args:
            candidate = args["candidate"]
            confirm_candidate(candidate, result["services"])
            result["candidate_manifest_sha256"] = candidate["manifest_sha256"]
        _, health = api(urljoin(api_root, "healthz"), tls=tls)
        if not health.get("node_id") or health.get("status") != "ok":
            raise ValueError(f"node API is not healthy: {health}")
        executable("pgrep")
        if args["role"] == "A":
            result["storage"] = directory_identity(Path(args["storage"]["home_root"]))
            if not home_export_active(args["storage"]):
                raise ValueError("the expected Home NFS export is not active")
        else:
            for name in ("findmnt", "mount", "umount"):
                executable(name)
            subprocess.run([executable("unshare"), "--mount", "--propagation", "private", "--",
                            executable("true")], check=True)
        return dict(result, node_id=health["node_id"])
    if action in ("stopped", "uninstalled"):
        return confirm_stopped(action, args)
    if action == "absent":
        return confirm_absent(url, args)
    created = None
    if action == "create":
        status, record = api(urljoin(api_root, "v1/workspaces"), "POST", {"owner": owner}, tls=tls)
        if status != 201 or record.get("created") is not True:
            raise ValueError("fresh test workspace was not created")
        created = record
    _, record = api(url, tls=tls)
    if record.get("owner") != owner:
        raise ValueError("workspace lookup returned a different owner")
    if created is not None and (created.get("owner"), created.get("node_id"), created.get("epoch")) != (
            owner, record.get("node_id"), record.get("epoch")):
        raise ValueError("fresh workspace owner, Home or epoch differs between creation and lookup")
    expected_home = args["expected_home"]
    home = record.get("node_id")
    on_peer = created is not None and home and home == args.get("peer_home")
    if home != expected_home and not on_peer:
        raise ValueError(f"workspace Home {record.get('node_id')!r} differs from the original {expected_home!r}")
    if on_peer:
        return {"peer_placement": record}
    if action in ("peer-location", "discard") and record.get("epoch") != args["expected_epoch"]:
        raise ValueError("fresh workspace epoch changed before discard")
    root = Path(record["access_path"])
    if not root.is_absolute() or root.name != owner:
        raise ValueError("invalid workspace access_path in lookup")
    deadline = time.monotonic() + 30
    while not (root.is_symlink() and root.is_dir()) and time.monotonic() < deadline:
        time.sleep(0.25)
    if not (root.is_symlink() and root.is_dir()):
        raise ValueError(f"published workspace outlet is unavailable: {root}")
    if action == "peer-location":
        native = root.resolve(strict=True)
        if native.name != owner:
            raise ValueError("peer outlet does not resolve to the workspace directory")
        return {"access_path": str(root), "native_path": str(native)}
    if action == "discard":
        if any(root.iterdir()):
            raise ValueError("fresh workspace on B contains unexpected entries")
        deletion = delete_workspace(url, record["epoch"], tls=tls, legacy_owner=owner)
        absence = confirm_absent(url, dict(args, access_path=str(root)))
        return {"discarded_placement": record, "deletion": deletion, "absence": absence}
    directory = outlet_identity(root, args)
    if action == "remove":
        if {entry.name for entry in root.iterdir()} != {item["name"] for item in args["files"]}:
            raise ValueError("workspace contains entries outside the recorded test files")
        remove_test_files(root, args["files"])
        return delete_workspace(url, record["epoch"], tls=tls)
    if action in ("create", "publish"):
        name = "before-reinstall" if action == "create" else "after-reinstall"
        result = publish_file(root, name, os.urandom(65537))
    elif action == "read":
        result = check_file(root, args["file"])
    elif action == "negative":
        result = empty_directory_probe(root, args["file"])
    else:
        raise ValueError(f"unknown probe {action}")
    return {"workspace": record, "file": result, "directory": directory}


def write_result(result):
    """Write an unprefixed JSON line on the worker protocol stream."""
    output = logging.Logger(__name__, level=logging.INFO)
    output.addHandler(logging.StreamHandler(sys.stdout))
    output.info("%s", json.dumps(result))


if __name__ == "__main__":
    write_result(run(sys.argv[1], json.loads(base64.urlsafe_b64decode(sys.argv[2]))))

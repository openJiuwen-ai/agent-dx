"""Runs inside one of the two deployed Linux nodes, via the controller's transport."""

import base64
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener


def executable(name):
    path = shutil.which(name, path=os.defpath)
    if path is None:
        raise FileNotFoundError(f"required node tool is missing: {name}")
    return path


def digest(stream):
    result = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        result.update(chunk)
    return result.hexdigest()


def file_record(root, name):
    path = root / name
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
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


def api(url, method="GET", data=None):
    request = Request(url, method=method, data=None if data is None else json.dumps(data).encode(),
                      headers={"Content-Type": "application/json"})
    with build_opener(ProxyHandler({})).open(request, timeout=35) as response:
        return response.status, json.load(response)


def package_identity(version, role):
    root = Path(version["package"])
    manifest = json.loads((root / "manifest.json").read_text())
    if manifest["commit"] != version["commit"] or manifest.get("with_afs") is not True:
        raise ValueError("package manifest differs from expected AFS version")
    services = {}
    for name in (("afs-node", "afs-meta") if role == "A" else ("afs-node",)):
        unit = "agentos-" + name + ".service"
        pid = int(subprocess.check_output([executable("systemctl"), "show", "--value", "-p", "MainPID", unit]))
        if pid <= 1:
            raise ValueError(f"{unit} is not running")
        with Path(f"/proc/{pid}/exe").open("rb") as stream:
            elf = digest(stream)
        if elf != manifest["files"]["bin/" + name]:
            raise ValueError(f"running {name} does not match {version['commit']}")
        services[name] = {"pid": pid, "sha256": elf}
    return {"commit": manifest["commit"], "services": services}


def run(action, args):
    api_root = args["api"].rstrip("/")
    owner = args["owner"]
    if not re.fullmatch(r"afstest-[0-9a-f]{20}", owner):
        raise ValueError("invalid test workspace name")
    url = api_root + "/v1/workspaces/" + owner
    if action == "identity":
        result = package_identity(args["version"], args["role"])
        _, health = api(api_root + "/healthz")
        if not health.get("node_id") or health.get("status") != "ok":
            raise ValueError(f"node API is not healthy: {health}")
        return dict(result, node_id=health["node_id"])
    if action in ("stopped", "uninstalled"):
        names = ["afs-node", "afs-meta"] if args["role"] == "A" else ["afs-node"]
        for name in names:
            check = subprocess.run([executable("pgrep"), "-x", name], capture_output=True)
            if check.returncode != 1:
                raise ValueError(f"cannot confirm {name} stopped: {check.stdout!r} {check.stderr!r}")
            if action == "uninstalled":
                unit = "agentos-" + name + ".service"
                check = subprocess.run([executable("systemctl"), "show", "-p", "LoadState", "--value", unit],
                                       capture_output=True, text=True)
                if check.stdout.strip() != "not-found":
                    raise ValueError(f"unit was not removed: {unit}: {check.stdout} {check.stderr}")
        return {action: names}
    if action == "absent":
        try:
            api(url)
        except HTTPError as error:
            if error.code == 404 and json.load(error).get("error") == "not_found":
                return {"removed": owner}
            raise
        raise ValueError("workspace still registered after cleanup")
    if action == "create":
        status, record = api(api_root + "/v1/workspaces", "POST", {"owner": owner})
        if status != 201 or record.get("created") is not True:
            raise ValueError("fresh test workspace was not created")
    _, record = api(url)
    if record.get("owner") != owner:
        raise ValueError("workspace lookup returned a different owner")
    expected_home = args["expected_home"]
    if record.get("node_id") != expected_home:
        raise ValueError(f"workspace Home {record.get('node_id')!r} differs from the original {expected_home!r}")
    root = Path(record["access_path"])
    if not root.is_absolute() or root.name != owner:
        raise ValueError("invalid workspace access_path in lookup")
    deadline = time.monotonic() + 30
    while not (root.is_symlink() and root.is_dir()) and time.monotonic() < deadline:
        time.sleep(0.25)
    if not (root.is_symlink() and root.is_dir()):
        raise ValueError(f"published workspace outlet is unavailable: {root}")
    if action == "remove":
        remove_test_files(root, args["files"])
        _, deletion = api(url + "?epoch=" + str(int(record["epoch"])), "DELETE")
        if deletion.get("deleted") is not True:
            raise ValueError("test workspace removal was not confirmed")
        return deletion
    if action in ("create", "publish"):
        name = "before-reinstall" if action == "create" else "after-reinstall"
        result = publish_file(root, name, os.urandom(65537))
    elif action == "read":
        result = check_file(root, args["file"])
    elif action == "negative":
        # The controller starts this probe in a private mount namespace. Refuse
        # to mount if a transport dropped unshare or propagation is shared.
        if os.readlink("/proc/self/ns/mnt") == os.readlink("/proc/1/ns/mnt"):
            raise ValueError("empty-directory control needs a private mount namespace")
        target = root.resolve(strict=True)
        propagation = subprocess.check_output([executable("findmnt"), "-n", "-o", "PROPAGATION", "-T", target],
                                              text=True)
        if propagation.strip() != "private":
            raise ValueError(f"test outlet is not private: {propagation.strip()}")
        with tempfile.TemporaryDirectory() as temp:
            empty = Path(temp) / owner
            empty.mkdir()
            subprocess.run([executable("mount"), "--bind", empty, target], check=True)
            try:
                if not root.samefile(empty):
                    raise ValueError("workspace API outlet does not resolve to the injected empty directory")
                try:
                    check_file(root, args["file"])
                except FileNotFoundError as error:
                    if Path(error.filename) != root / args["file"]["name"]:
                        raise
                    result = {"empty_directory_visible": True, "rejected": str(error.filename), "errno": error.errno}
                else:
                    raise ValueError("same-name empty directory passed the content check")
            finally:
                subprocess.run([executable("umount"), target], check=True)
    else:
        raise ValueError(f"unknown probe {action}")
    return {"workspace": record, "file": result}


if __name__ == "__main__":
    sys.stdout.write(json.dumps(run(sys.argv[1], json.loads(base64.urlsafe_b64decode(sys.argv[2])))) + "\n")

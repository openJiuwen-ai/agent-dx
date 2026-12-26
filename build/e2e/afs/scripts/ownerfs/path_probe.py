"""Run inside a private bind fixture. Use the application identity for every file operation."""

import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from reinstall_probe import verify_nfs_version, write_result


def nfs_mount(workspace, source, version):
    tool = shutil.which("findmnt")
    if tool is None:
        raise FileNotFoundError("findmnt")
    report = subprocess.check_output([tool, "-J", "-T", workspace, "-o", "TARGET,SOURCE,FSTYPE,OPTIONS"], text=True)
    entry, = json.loads(report)["filesystems"]
    if entry["fstype"] not in ("nfs", "nfs4") or entry["source"] != source:
        raise ValueError(f"expected NFS export {source}, found {entry}")
    verify_nfs_version(entry["options"], version)
    return entry


def publish(path, data):
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def require_data(path, expected):
    data = path.read_bytes()
    if data != expected:
        raise ValueError(f"unexpected data at {path}, size={len(data)}")
    return hashlib.sha256(data).hexdigest()


def posix(home, other, label):
    before = os.urandom(65537)
    after = os.urandom(len(before))
    local = home / label
    target = other / label
    publish(local, before)
    # The peer must see our fresh, unique fixture before any peer mutation.
    original = require_data(target, before)
    with target.open("rb", buffering=0) as reader:
        temporary = other / (label + ".new")
        publish(temporary, after)
        os.replace(temporary, target)
        if reader.read() != before:
            raise ValueError("replacement changed the original open file")
    replacement = require_data(local, after)
    with target.open("r+b") as stream:
        stream.truncate(1234)
        stream.truncate(8192)
        os.fsync(stream.fileno())
    resized = require_data(local, after[:1234] + bytes(8192 - 1234))
    target.unlink()
    try:
        local.stat()
    except FileNotFoundError:
        return {"initial": original, "replacement": replacement, "truncated": resized}
    raise ValueError("unlink did not remove the Home entry")


def shared_quota(home, other, limit):
    first = os.urandom(3 * limit // 8)
    second = os.urandom(3 * limit // 8)
    publish(home / "first", first)
    publish(other / "second", second)
    accepted = 0
    block = b"x" * 65536
    errors = {}
    with (home / "overflow").open("xb", buffering=0) as stream:
        while accepted < limit // 2:
            try:
                count = stream.write(block)
            except OSError as error:
                if error.errno != errno.EDQUOT:
                    raise
                errors["write"] = error.errno
                break
            if not count:
                raise ValueError("quota check made no write progress")
            accepted += count
        try:
            os.fsync(stream.fileno())
        except OSError as error:
            if error.errno != errno.EDQUOT:
                raise
            errors["fsync"] = error.errno
    if not errors or not accepted:
        raise ValueError(f"expected a partial write and EDQUOT, accepted={accepted}, errors={errors}")
    return {"limit": limit, "overflow_accepted": accepted, "errors": errors,
            "first_seen_on_peer": require_data(other / "first", first),
            "second_seen_at_home": require_data(home / "second", second)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("home", type=Path)
    parser.add_argument("peer", type=Path)
    parser.add_argument("uid", type=int)
    parser.add_argument("gid", type=int)
    parser.add_argument("--quota", type=int)
    parser.add_argument("--nfs", nargs=3)
    args = parser.parse_args()
    if args.uid <= 0 or args.gid <= 0:
        raise ValueError("expected an unprivileged application uid/gid")
    os.setgroups([])
    os.setgid(args.gid)
    os.setuid(args.uid)
    report = {"uid": os.geteuid(), "gid": os.getegid()}
    peers = {"fuse": args.peer}
    if args.nfs:
        workspace, source, version = args.nfs
        report["nfs_mount"] = nfs_mount(workspace, source, version)
        peers["nfs"] = Path(workspace)
    for label, peer in peers.items():
        with tempfile.TemporaryDirectory(prefix="paths-", dir=args.home) as directory:
            home = Path(directory)
            other = peer / home.name
            report[label] = posix(home, other, label)
            if args.quota:
                report[label]["quota"] = shared_quota(home, other, args.quota)
    write_result(report)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Install the checksum-pinned gVisor release and its adjacent runtime helpers."""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

from package_manifest import GVISOR_BINARIES, RUNSC_HISTORY

PIN = Path(__file__).resolve().parents[2] / "third_party/sandboxd/artifacts.json"
TARGETS = {"x86_64-unknown-linux-gnu": ("amd64", 62), "aarch64-unknown-linux-gnu": ("arm64", 183)}
RELEASE_TAG = re.compile(r"release-[0-9]{8}\.[0-9]+-akernel\.[1-9][0-9]*")


def artifact_for(target, pin):
    data = json.loads(pin.read_text())
    gvisor = data["gvisor"]
    # Existing OBS bundles are indexed by tag. Source builds use the full commit.
    tag = gvisor.get("release", gvisor["revision"])
    if data.get("schema_version") != 1 or not re.fullmatch(r"[0-9a-f]{40}", gvisor["revision"]):
        raise ValueError("invalid gVisor revision or schema")
    if "release" in gvisor and not RELEASE_TAG.fullmatch(tag):
        raise ValueError("invalid gVisor release or schema")
    artifact = gvisor["artifacts"][target]
    arch, _ = TARGETS[target]
    digest = artifact["sha256"]
    url = (f"https://agent-dx.obs.cn-southwest-2.myhuaweicloud.com/adx/release/gvisor/"
           f"{tag}/linux/{arch}/{digest}/gvisor-{arch}.tar.bz2")
    if not re.fullmatch(r"[0-9a-f]{64}", digest) or artifact["url"] != url:
        raise ValueError("invalid gVisor OBS artifact pin")
    return artifact


def unpack(archive, payload, machine):
    payload.mkdir()
    expected = set(GVISOR_BINARIES)
    seen = set()
    with tarfile.open(archive, "r:bz2") as bundle:
        for member in bundle:
            path = PurePosixPath(member.name)
            name = member.name.removeprefix("./")
            if path.is_absolute() or ".." in path.parts:
                raise ValueError("unsafe gVisor archive entry: " + member.name)
            if member.isdir() and name in (".", "", "gvisor-bin", "gvisor-bin/"):
                continue
            if not member.isfile() or name not in expected or name in seen:
                raise ValueError("unsafe or duplicate gVisor archive entry: " + member.name)
            seen.add(name)
            destination = payload / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            with bundle.extractfile(member) as source, destination.open("wb") as dest:
                shutil.copyfileobj(source, dest)
            with destination.open("rb") as binary:
                header = binary.read(20)
            if header[:6] != b"\x7fELF\x02\x01" or int.from_bytes(header[18:20], "little") != machine:
                raise ValueError("gVisor architecture mismatch: " + name)
            destination.chmod(0o755)
    if seen != expected:
        raise ValueError("gVisor archive file set mismatch")


def download(target, output, pin=PIN):
    install_bundle(output, artifact_for(target, pin), TARGETS[target][1])


def download_release(target, output):
    download(target, output)
    history = json.loads(PIN.with_name("runsc-history.json").read_text())[target]
    for version in RUNSC_HISTORY[target]:
        install_bundle(output.parent / "history" / version / "runsc", history[version], TARGETS[target][1])


def install_bundle(output, artifact, machine):
    destinations = [output.parent / name for name in ("gvisor-bin", "containerd-shim-runsc-v1")] + [output]
    if any(path.exists() or path.is_symlink() for path in destinations):
        raise ValueError("gVisor output already exists")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as directory:
        staging = Path(directory)
        archive = staging / "gvisor.tar.bz2"
        url = artifact["url"]
        curl = shutil.which("curl")
        if curl is None:
            raise FileNotFoundError("curl is required to download runsc")
        subprocess.run(
            [curl, "--fail", "--location", "--silent", "--show-error", "--proto", "=https",
             "--proto-redir", "=https", "--retry", "3", "--max-time", "600", "--output", str(archive), url],
            check=True,
        )
        data = archive.read_bytes()
        if len(data) != artifact["bytes"]:
            raise ValueError("gVisor archive size mismatch")
        if hashlib.sha256(data).hexdigest() != artifact["sha256"]:
            raise ValueError("gVisor SHA256 mismatch")
        if hashlib.sha512(data).hexdigest() != artifact["sha512"]:
            raise ValueError("gVisor SHA512 mismatch")
        payload = staging / "payload"
        unpack(archive, payload, machine)
        published = []
        try:
            for destination in destinations:
                source = payload / ("runsc" if destination == output else destination.name)
                source.rename(destination)
                published.append(destination)
        except OSError:
            for destination in reversed(published):
                if destination.is_dir():
                    shutil.rmtree(destination)
                else:
                    destination.unlink()
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", choices=TARGETS, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    download_release(args.target, args.output)

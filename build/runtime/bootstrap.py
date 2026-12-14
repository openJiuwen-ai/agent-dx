#!/usr/bin/env python3
"""Build a reproducible read-only bootstrap without modifying the deployment rootfs."""
import argparse
import json
from pathlib import Path
import platform
import shutil
import subprocess
import tempfile
import uuid

from rootfs import _executable, sha256, static_executable


def build(binary, output, envd=None, target=None):
    target = target or platform.machine() + "-unknown-linux-gnu"
    inputs = {"adx-execd": binary}
    if envd is not None:
        inputs["envd"] = envd
    output.mkdir(parents=True, exist_ok=True)
    image = output / "adx-runtime-bootstrap.img"
    manifest = image.with_suffix(".json")
    if image.exists() or manifest.exists():
        raise ValueError("bootstrap output already exists")
    with tempfile.TemporaryDirectory(dir=output) as temporary:
        stage = Path(temporary)
        root = stage / "tree"
        guest_bin = root / "usr/local/bin"
        guest_bin.mkdir(parents=True)
        hashes = {}
        for name, source in inputs.items():
            destination = guest_bin / name
            shutil.copyfile(source, destination)
            static_executable(destination, target)
            hashes[name] = sha256(destination)
        for path in [root, *root.rglob("*")]:
            path.chmod(0o555)
        artifact = stage / image.name
        fs_uuid = uuid.uuid5(uuid.NAMESPACE_URL, json.dumps(hashes, sort_keys=True))
        subprocess.run([_executable("mkfs.erofs"), "--all-root", "-x-1", "-T0", "-U", str(fs_uuid),
                        "-E", "noinline_data", str(artifact), str(root)], check=True)
        subprocess.run([_executable("fsck.erofs"), str(artifact)], check=True)
        metadata = {"file": image.name, "sha256": sha256(artifact), "target": target, "binaries": hashes}
        (stage / manifest.name).write_text(json.dumps(metadata, indent=2) + "\n")
        artifact.replace(image)
        (stage / manifest.name).replace(manifest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--envd-binary", type=Path)
    parser.add_argument("--target", choices=["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"])
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    build(args.binary, args.output_dir, args.envd_binary, args.target)

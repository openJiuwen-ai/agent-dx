#!/usr/bin/env python3
"""Verify one ADX release package with the same contract at build and install time."""

import argparse
import logging
import sys
import hashlib
import json
import platform
import re
import os
import shutil
import stat
import tempfile
from pathlib import Path

BINARIES = (
    "adxctl",
    "adx-inspect",
    "adx-coordinator",
    "adxlet",
    "adx-apiserver",
    "adx-ingress",
    "adx-relay",
)
SANDBOXD_BINARIES = ("sandboxd", "sbox", "runc", "runc-shim", "sandbox-logger", "redis-cli")
GVISOR_BINARIES = (
    "runsc",
    "containerd-shim-runsc-v1",
    "gvisor-bin/checkpointgofer",
    "gvisor-bin/gvisor-sentry-prewarmer",
    "gvisor-bin/gvisor_sentry",
    "gvisor-bin/runsc-fd-parking",
    "gvisor-bin/runsc-metric-server",
)
RUNSC_HISTORY = {
    "x86_64-unknown-linux-gnu": ("akernel.3", "akernel.4"),
    "aarch64-unknown-linux-gnu": ("akernel.4",),
}
SANDBOXD_DEPLOYMENT_FILES = (
    "sandboxd.service",
    "sandboxd.toml",
    "oss.json",
    "registry.json",
    "oss_auths.json",
    "registry_auths.json",
)
AFS_BINARIES = ("afs-meta", "afs-node")
AFS_HIXL_MODULES = ("libafs_hixl.so", "libafs_hixl_fabric.so")
AFS_REQUIRED_FILES = {
    "etc/examples/afs/meta.toml",
    "etc/examples/afs/meta-plain.toml",
    "etc/examples/afs/node.toml",
    "etc/examples/afs/node-plain.toml",
    "etc/examples/afs/deployment-ownerfs-local.yaml",
    "third_party/afs-source/LICENSE",
    "third_party/afs-source/NOTICE",
}
ENVD_BINARY = "bin/runtime/envd/envd"
ENVD_PROVENANCE_FILES = {
    ENVD_BINARY,
    "runtime/envd/manifest.json",
    "runtime/envd/LICENSE",
}


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def gvisor_binaries(target, profile):
    history = RUNSC_HISTORY.get(target, ()) if profile == "release" else ()
    return GVISOR_BINARIES + tuple(
        f"history/{version}/{name}" for version in history for name in GVISOR_BINARIES
    )


def verify(directory: Path, *, enforce_host_architecture: bool = False) -> dict:
    root = directory.resolve()
    manifest_path = root / "manifest.json"
    if not manifest_path.is_file():
        raise ValueError("manifest.json is missing")
    manifest = json.loads(manifest_path.read_text())
    files = manifest.get("files")
    if manifest.get("schema_version") != 1 or not isinstance(files, dict):
        raise ValueError("invalid package manifest")
    if "with_dfs" in manifest:
        raise ValueError("legacy with_dfs manifest; rebuild with --with-afs")
    if "with_afs" in manifest and not isinstance(manifest["with_afs"], bool):
        raise ValueError("with_afs must be a boolean")
    if "with_hixl" in manifest and not isinstance(manifest["with_hixl"], bool):
        raise ValueError("with_hixl must be a boolean")

    expected = set(files)
    required = {f"bin/{binary}" for binary in BINARIES} | {
        "bin/redis-server",
        "bin/redis-cli",
        "install.sh",
        "lib/package_manifest.py",
        "runtime/adx-execd",
    }
    target = manifest.get("target", "")
    if manifest.get("profile") == "release" and "linux" in target:
        required.update({"runtime/adx-init", "runtime/adx-bootstrap.img",
                         "runtime/adx-runtime-rootfs.img", "runtime/adx-runtime-rootfs.json",
                         "third_party/runtime-rootfs/source.json", "third_party/runtime-rootfs/NOTICE"})
    with_sandboxd = manifest.get("with_sandboxd", False)
    if not isinstance(with_sandboxd, bool):
        raise ValueError("with_sandboxd must be a boolean")
    backend_prefix = "runtime/sandboxd/"
    backend_files = {backend_prefix + name for name in (*SANDBOXD_BINARIES, "manifest.json")}
    backend_files.update(
        f"etc/examples/sandboxd/{name}" for name in SANDBOXD_DEPLOYMENT_FILES
    )
    backend_files.add("lib/sandboxd_preflight.py")
    gvisor_files = gvisor_binaries(target, manifest.get("profile"))
    backend_files.update(backend_prefix + name for name in gvisor_files)
    if with_sandboxd:
        required.update(backend_files)
        required.add("third_party/sandboxd/source.json")
    elif expected & backend_files:
        raise ValueError("sandboxd artifacts are present without with_sandboxd")
    envd_artifacts = expected & ENVD_PROVENANCE_FILES
    if envd_artifacts and envd_artifacts != ENVD_PROVENANCE_FILES:
        raise ValueError("incomplete envd provenance")
    afs_artifacts = {f"bin/{binary}" for binary in AFS_BINARIES} & expected
    afs_artifacts.update(path for path in expected if path.startswith("etc/examples/afs/"))
    afs_artifacts.update(path for path in expected if path.startswith("third_party/afs-source/"))
    if manifest.get("with_afs") is True:
        required.update({f"bin/{binary}" for binary in AFS_BINARIES})
        required.update(AFS_REQUIRED_FILES)
    elif afs_artifacts:
        raise ValueError("AFS artifacts are present in a default package")
    hixl_modules = {f"bin/{name}" for name in AFS_HIXL_MODULES}
    if manifest.get("with_hixl") is True:
        if manifest.get("with_afs") is not True or "linux" not in manifest.get("target", ""):
            raise ValueError("the HIXL module requires an AFS package for Linux")
        required.update(hixl_modules)
    elif expected & hixl_modules:
        raise ValueError("HIXL module is present without with_hixl")
    if not required.issubset(expected) or not any(
        name.startswith("sdk/adx_environment-") and name.endswith(".whl") for name in expected
    ):
        raise ValueError("incomplete package")

    actual = set()
    for path in root.rglob("*"):
        if path.is_symlink():
            raise ValueError(f"package contains a symlink: {path.relative_to(root)}")
        if path.is_file() and path != manifest_path:
            actual.add(path.relative_to(root).as_posix())
    if actual != expected:
        raise ValueError("package file list does not match manifest")
    for name, digest in files.items():
        relative = Path(name)
        if relative.is_absolute() or ".." in relative.parts or sha256(root / relative) != digest:
            raise ValueError(f"package integrity check failed: {name}")

    if "runtime/adx-runtime-rootfs.img" in expected:
        provenance = json.loads((root / "runtime/adx-runtime-rootfs.json").read_text())
        pin = json.loads((root / "third_party/runtime-rootfs/source.json").read_text())
        base = pin["artifacts"].get(target, {})
        expected_provenance = {
            "target": target,
            "base_sha256": base.get("sha256"),
            "manifest_digest": base.get("manifest_digest"),
            "layout": "split-v1",
            "rootfs_sha256": files["runtime/adx-runtime-rootfs.img"],
        }
        if not base or "execd_sha256" in provenance or any(
            provenance.get(key) != value for key, value in expected_provenance.items()
        ):
            raise ValueError("runtime rootfs provenance mismatch")

    if with_sandboxd:
        backend = json.loads((root / backend_prefix / "manifest.json").read_text())
        pin = json.loads((root / "third_party/sandboxd/source.json").read_text())
        machine = {"x86_64-unknown-linux-gnu": 62, "aarch64-unknown-linux-gnu": 183}.get(target)
        if machine is None or backend["target"] != target or backend["sandboxd_revision"] != pin["revision"]:
            raise ValueError("sandboxd revision or target mismatch")
        if backend["files"] != {name: files[backend_prefix + name] for name in SANDBOXD_BINARIES}:
            raise ValueError("sandboxd file hashes differ from backend manifest")
        for name in (*SANDBOXD_BINARIES, *gvisor_files):
            with (root / backend_prefix / name).open("rb") as binary:
                header = binary.read(20)
            if header[:6] != b"\x7fELF\x02\x01" or int.from_bytes(header[18:20], "little") != machine:
                raise ValueError(f"sandboxd executable architecture mismatch: {name}")

    commit = manifest.get("commit", "")
    if len(commit) != 40 or any(character not in "0123456789abcdef" for character in commit):
        raise ValueError("manifest commit must be a 40-character lowercase hexadecimal Git SHA")
    if enforce_host_architecture:
        machine = {"x86_64": "x86_64", "aarch64": "aarch64"}.get(platform.machine())
        if machine is None or not target.startswith(machine + "-") or "linux" not in target:
            raise ValueError(f"package target {target!r} does not match Linux host {platform.machine()!r}")
    return manifest


def _verify_execd_tree(root: Path, digest: str) -> None:
    current = root
    for child in ("usr", "local", "bin", "adx-execd", None):
        info = current.lstat()
        expected = stat.S_IFDIR if child else stat.S_IFREG
        if (info.st_uid, info.st_gid, info.st_mode) != (0, 0, expected | 0o555):
            raise ValueError(f"invalid Execd tree ownership, mode or type: {current}")
        if child:
            if list(current.iterdir()) != [current / child]:
                raise ValueError(f"unexpected Execd tree contents: {current}")
            current = current / child
    if sha256(current) != digest:
        raise ValueError("Execd SHA256 mismatch")


def install_execd(prefix: Path, source: Path, digest: str) -> Path:
    """Publish a private copy outside the verified package, never update a live tree."""
    if not prefix.is_absolute() or prefix.resolve() != prefix:
        raise ValueError("Execd prefix must be an absolute physical path")
    if not re.fullmatch(r"[0-9a-f]{64}", digest) or not stat.S_ISREG(source.lstat().st_mode):
        raise ValueError("invalid Execd package file or digest")
    parent = prefix
    for part in ("runtime", "execd"):
        parent = parent / part
        parent.mkdir(exist_ok=True)
        if parent.is_symlink():
            raise ValueError(f"unexpected symlink: {parent}")
    root = parent / digest
    if not os.path.lexists(root):
        with tempfile.TemporaryDirectory(dir=parent) as staging:
            tree = Path(staging) / "tree"
            binary = tree / "usr/local/bin/adx-execd"
            binary.parent.mkdir(parents=True)
            shutil.copyfile(source, binary)
            for path in [tree, *tree.rglob("*")]:
                os.chown(path, 0, 0)
                path.chmod(0o555)
            _verify_execd_tree(tree, digest)
            try:
                return tree.rename(root)
            except OSError:
                if not root.exists():
                    raise
    _verify_execd_tree(root, digest)
    return root


def install_runtime(prefix: Path, package: Path, files: dict) -> None:
    """Keep each executable in its own read-only bind directory."""
    runtime = prefix / "runtime"
    # Node images copy runtime/execd but may supply their own rootfs.
    drives = runtime / "execd/bootstrap"
    if drives.resolve() != drives:
        raise ValueError("invalid runtime directory")
    drives.mkdir(exist_ok=True)
    rootfs = "runtime/adx-runtime-rootfs.img"
    bootstrap = "runtime/adx-bootstrap.img"
    artifacts = {
        "runtime/adx-init": runtime / "init/adx-init",
        rootfs: runtime / (files[rootfs] + ".erofs"),
        bootstrap: drives / (files[bootstrap] + ".erofs"),
    }
    if ENVD_BINARY in files:
        artifacts[ENVD_BINARY] = runtime / "envd/envd"
    for name, path in artifacts.items():
        executable = name not in (rootfs, bootstrap)
        if executable:
            directory = path.parent
            if directory.is_symlink():
                raise ValueError("invalid runtime bind directory")
            directory.mkdir(exist_ok=True)
            if any(p != path for p in directory.iterdir()):
                raise ValueError("unexpected runtime bind directory contents")
            os.chown(directory, 0, 0)
            directory.chmod(0o555)
        if path.is_symlink():
            raise ValueError("invalid split runtime destination")
        if path.exists():
            info = path.stat()
            # Replace a drifted executable rather than modifying an inode that may be mounted.
            valid_mode = (info.st_uid, info.st_gid, info.st_mode) == (0, 0, stat.S_IFREG | 0o555)
            if (not executable or valid_mode) and sha256(path) == files[name]:
                continue
            if not executable:
                raise ValueError("unexpected split image digest")
        with tempfile.TemporaryDirectory(dir=runtime) as stage:
            tmp = Path(stage) / "payload"
            shutil.copyfile(package / name, tmp)
            if sha256(tmp) != files[name]:
                raise ValueError("split runtime digest mismatch")
            os.chown(tmp, 0, 0)
            tmp.chmod(0o555 if executable else 0o444)
            if executable:
                path.parent.chmod(0o755)
            try:
                tmp.replace(path)
            finally:
                if executable:
                    path.parent.chmod(0o555)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host-architecture", action="store_true")
    parser.add_argument("--install-prefix", type=Path)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(message)s")
    try:
        manifest = verify(args.directory, enforce_host_architecture=args.host_architecture)
        if args.install_prefix and "runtime/adx-init" in manifest["files"]:
            name = "runtime/adx-execd"
            root = install_execd(args.install_prefix, args.directory / name, manifest["files"][name])
            install_runtime(args.install_prefix, args.directory, manifest["files"])
            logging.info("Execd bind root: %s", root)
    except (OSError, ValueError) as error:
        raise SystemExit(str(error)) from error
    logging.info("package verified: %s (%s)", manifest["commit"], manifest.get("target", ""))


if __name__ == "__main__":
    main()

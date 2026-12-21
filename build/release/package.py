#!/usr/bin/env python3
"""Assemble explicit build artifacts; never compile or fetch during deployment."""

import argparse
import logging
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from package_manifest import (  # noqa: E402
    AFS_BINARIES,
    AFS_HIXL_MODULES,
    BINARIES,
    ENVD_BINARY,
    GVISOR_BINARIES,
    SANDBOXD_BINARIES,
    SANDBOXD_DEPLOYMENT_FILES,
)
from package_manifest import verify as verify_manifest


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@dataclass(frozen=True)
class BuildIdentity:
    commit: str
    dirty: bool
    target: str
    profile: str


def assemble(binary_dir, redis, redis_cli, wheel, output, identity, *,
             with_afs=False, with_hixl=False, backend_dir=None, runsc=None):
    if output.exists():
        raise ValueError("output already exists")
    inputs = {f"bin/{name}": binary_dir / name for name in BINARIES}
    if with_afs:
        inputs.update({f"bin/{name}": binary_dir / name for name in AFS_BINARIES})
    if with_hixl:
        if not with_afs or "linux" not in identity.target:
            raise ValueError("the HIXL module requires an AFS package for Linux")
        inputs.update({f"bin/{name}": binary_dir / name for name in AFS_HIXL_MODULES})
    inputs["runtime/adx-execd"] = binary_dir / "adx-execd"
    envd_dir = binary_dir / "envd"
    envd_component = (binary_dir / "adx-envd", binary_dir / "envd-manifest.json", binary_dir / "envd-LICENSE")
    if envd_dir.exists() and any(path.exists() for path in envd_component):
        raise ValueError("envd provenance has multiple sources")
    if envd_dir.exists():
        if envd_dir.is_symlink() or not envd_dir.is_dir():
            raise ValueError("envd build output must be a directory")
        envd_binary = envd_dir / "envd"
        envd_manifest = envd_dir / "manifest.json"
        envd_license = envd_dir / "LICENSE"
    elif any(path.exists() for path in envd_component):
        envd_binary, envd_manifest, envd_license = envd_component
    else:
        envd_manifest = envd_license = None
    if envd_manifest is not None:
        if any(path.is_symlink() or not path.is_file() for path in (envd_manifest, envd_license)):
            raise ValueError("envd build manifest and license are required")
        envd = json.loads(envd_manifest.read_text())
        if envd_binary.is_symlink() or not envd_binary.is_file() or sha(envd_binary) != envd.get("sha256"):
            raise ValueError("envd binary does not match its manifest")
        inputs[ENVD_BINARY] = envd_binary
        inputs["runtime/envd/manifest.json"] = envd_manifest
        inputs["runtime/envd/LICENSE"] = envd_license
    # Native Linux release builder supplies the EROFS payload. Debug/native macOS
    # packages retain binary-only development support.
    runtime_root = binary_dir / "adx-runtime-rootfs.img"
    if identity.profile == "release" and "linux" in identity.target:
        inputs["runtime/adx-runtime-rootfs.img"] = runtime_root
    elif runtime_root.is_file():
        inputs["runtime/adx-runtime-rootfs.img"] = runtime_root
    if "runtime/adx-runtime-rootfs.img" in inputs:
        for name in ("adx-init", "adx-bootstrap.img"):
            inputs["runtime/" + name] = binary_dir / name
        inputs["runtime/adx-runtime-rootfs.json"] = runtime_root.with_suffix(".json")
        for name in ("source.json", "NOTICE"):
            inputs[f"third_party/runtime-rootfs/{name}"] = ROOT / "third_party/runtime-rootfs" / name
    inputs["bin/redis-server"] = redis
    inputs["bin/redis-cli"] = redis_cli
    inputs["install.sh"] = ROOT / "build/release/install.sh"
    inputs["lib/package_manifest.py"] = ROOT / "build/release/package_manifest.py"
    if not wheel.name.startswith("adx_environment-") or wheel.suffix != ".whl":
        raise ValueError("an adx_environment wheel is required")
    inputs[f"sdk/{wheel.name}"] = wheel
    if (backend_dir is None) != (runsc is None):
        raise ValueError("sandboxd and runsc must be packaged together")
    if backend_dir is not None:
        for name in GVISOR_BINARIES:
            inputs[f"runtime/sandboxd/{name}"] = runsc if name == "runsc" else runsc.parent / name
        inputs["lib/sandboxd_preflight.py"] = ROOT / "build/e2e/preflight.py"
        for name in (*SANDBOXD_BINARIES, "manifest.json"):
            inputs[f"runtime/sandboxd/{name}"] = backend_dir / name
        for name in SANDBOXD_DEPLOYMENT_FILES:
            inputs[f"etc/examples/sandboxd/{name}"] = ROOT / "build/release/sandboxd" / name
    for source in inputs.values():
        if source.is_symlink() or not source.is_file():
            raise ValueError("a required artifact is missing or is a symlink")
    if not identity.target or identity.profile not in ("debug", "release") or len(identity.commit) != 40:
        raise ValueError("build identity required")
    version = subprocess.check_output([str(redis.resolve()), "--version"], text=True)
    if "v=7.2.5 " not in version:
        raise ValueError("Redis version differs from pinned 7.2.5")
    cli_version = subprocess.check_output([str(redis_cli.resolve()), "--version"], text=True)
    if cli_version.strip() != "redis-cli 7.2.5":
        raise ValueError("Redis CLI version differs from pinned 7.2.5")
    for path in (ROOT / "build/config/examples").iterdir():
        if path.is_file():
            inputs[f"etc/examples/{path.name}"] = path
    if with_afs:
        for path in (ROOT / "build/config/examples/afs").iterdir():
            if path.is_file():
                inputs[f"etc/examples/afs/{path.name}"] = path
        for path in (ROOT / "docs/migration/licenses/afs-source").iterdir():
            if path.is_file():
                inputs[f"third_party/afs-source/{path.name}"] = path
    for component in ("redis", "sandboxd"):
        for name in ("source.json", "LICENSE"):
            inputs[f"third_party/{component}/{name}"] = ROOT / "third_party" / component / name
    sandboxd_source = json.loads((ROOT / "third_party/sandboxd/source.json").read_text())
    for patch in sandboxd_source.get("patches", []):
        relative = Path(patch["path"])
        if (
            relative.is_absolute()
            or ".." in relative.parts
            or relative.parts[:3] != ("third_party", "sandboxd", "patches")
        ):
            raise ValueError("invalid sandboxd patch path")
        source = ROOT / relative
        if sha(source) != patch["sha256"]:
            raise ValueError("sandboxd patch integrity mismatch")
        inputs[relative.as_posix()] = source
    inputs["LICENSE"] = ROOT / "LICENSE"
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".adx-package-", dir=output.parent) as temp:
        stage = Path(temp) / "package"
        stage.mkdir()
        for name, source in inputs.items():
            dest = stage / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, dest)
            if name.startswith(("bin/", "runtime/")) or name in {
                "install.sh",
            }:
                dest.chmod(0o755)
        files = {name: sha(stage / name) for name in sorted(inputs)}
        # Multi-stage images can retain bin/ and supply their own rootfs. Keep
        # their bind mounts in the manifest without duplicating ELF bytes.
        if "runtime/adx-init" in files:
            digest = files["runtime/adx-execd"]
            for name, relative in (("adx-init", "init/adx-init"),
                                   ("adx-execd", f"execd/{digest}/usr/local/bin/adx-execd")):
                path = "bin/runtime/" + relative
                (stage / path).parent.mkdir(parents=True, exist_ok=True)
                os.link(stage / "runtime" / name, stage / path)
                files[path] = files["runtime/" + name]
        manifest = {
            "schema_version": 1,
            "commit": identity.commit,
            "dirty": identity.dirty,
            "target": identity.target,
            "profile": identity.profile,
            "redis_version": "7.2.5",
            "files": files,
        }
        if backend_dir is not None:
            manifest["with_sandboxd"] = True
        if with_afs:
            manifest["with_afs"] = True
        if with_hixl:
            manifest["with_hixl"] = True
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        verify(stage)
        stage.rename(output)
    return manifest


def verify(directory):
    return verify_manifest(directory)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("assemble")
    for arg in ("binary-dir", "redis", "redis-cli", "wheel", "output"):
        p.add_argument("--" + arg, type=Path, required=True)
    p.add_argument("--target", required=True)
    p.add_argument("--profile", choices=("debug", "release"), required=True)
    p.add_argument("--with-afs", action="store_true", help="include OwnerFs and DistributedFs binaries")
    p.add_argument("--with-hixl", action="store_true", help="include the optional AFS HIXL modules")
    p.add_argument("--backend-dir", type=Path)
    p.add_argument("--runsc", type=Path)
    v = sub.add_parser("verify")
    v.add_argument("directory", type=Path)
    args = parser.parse_args()
    if args.command == "verify":
        verify(args.directory)
    else:
        git = shutil.which("git")
        if git is None:
            raise FileNotFoundError("Git executable is required")
        commit = subprocess.check_output([git, "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        status = subprocess.check_output([git, "status", "--porcelain"], cwd=ROOT, text=True)
        dirty = bool(status)
        if os.getenv("BUILDKITE"):
            if commit != os.environ.get("BUILDKITE_COMMIT"):
                raise ValueError("CI checkout differs from the requested commit")
            if dirty:
                raise ValueError("CI source checkout changed during build:\n" + status)
        assemble(
            args.binary_dir,
            args.redis,
            args.redis_cli,
            args.wheel,
            args.output,
            BuildIdentity(commit, dirty, args.target, args.profile),
            with_afs=args.with_afs,
            with_hixl=args.with_hixl,
            backend_dir=args.backend_dir,
            runsc=args.runsc,
        )
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(message)s")
    logging.info("package verified")


if __name__ == "__main__":
    main()

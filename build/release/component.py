#!/usr/bin/env python3
"""Create and verify immutable manifests for split ADX build artifacts."""

import argparse
import hashlib
import json
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path


def _stdout_logger():
    logger = logging.getLogger(__name__)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def _executable(name, environment=None, cwd=None):
    """Resolve an external command using the child's execution environment."""
    directory = os.getcwd() if cwd is None else os.path.abspath(cwd)
    search_path = os.pathsep.join(
        os.path.abspath(os.path.join(directory, entry)) for entry in os.get_exec_path(environment)
    )
    executable = shutil.which(name, path=search_path)
    if executable is None:
        raise FileNotFoundError(f"required executable not found: {name}")
    return os.path.abspath(executable)


BASE_COMPONENTS = ("platform", "gateway", "execd")
OPTIONAL_COMPONENTS = ("afs",)
COMPONENTS = BASE_COMPONENTS + OPTIONAL_COMPONENTS
REQUIRED_FILES = {
    "platform": {"adxctl", "adx-inspect", "adx-coordinator", "adxlet"},
    "gateway": {"adx-apiserver", "adx-ingress", "adx-relay"},
    "execd": {"adx-execd", "adx-runtime-rootfs.img"},
    "afs": {"afs-meta", "afs-node"},
}
OPTIONAL_FILE_SETS = {
    "execd": {"envd-LICENSE", "envd-manifest.json"},
}


def valid_files(component, files):
    required = REQUIRED_FILES[component]
    if component == "execd":
        split = {"adx-init", "adx-split-rootfs.img", "adx-split-rootfs.json"}
        if split & files:
            required = required | split
    optional = OPTIONAL_FILE_SETS.get(component, set())
    return required.issubset(files) and files.issubset(required | optional) and (
        not (files & optional) or optional.issubset(files)
    )


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _identity(commit, target):
    if len(commit) != 40 or any(character not in "0123456789abcdef" for character in commit):
        raise ValueError("a full lowercase Git commit is required")
    if not target:
        raise ValueError("a build target is required")


def _regular_files(directory):
    files = {}
    for path in sorted(directory.rglob("*")):
        if path.is_symlink():
            raise ValueError("component contains a symlink")
        if path.is_file() and path.name != "manifest.json":
            files[path.relative_to(directory).as_posix()] = sha256(path)
    if not files:
        raise ValueError("component contains no artifacts")
    return files


def verify_rootfs_metadata(metadata, files, target):
    if not isinstance(metadata, dict):
        raise ValueError("component rootfs provenance mismatch")
    if (
        metadata.get("target") != target
        or metadata.get("execd_sha256") != files.get("adx-execd")
        or metadata.get("rootfs_sha256") != files.get("adx-runtime-rootfs.img")
    ):
        raise ValueError("component rootfs provenance mismatch")


def create_manifest(component, directory, commit, target, rootfs_metadata=None):
    if component not in COMPONENTS:
        raise ValueError("unknown component")
    _identity(commit, target)
    directory = Path(directory)
    files = _regular_files(directory)
    if not valid_files(component, set(files)):
        raise ValueError("component artifact file set is incomplete or unexpected")
    manifest = {
        "schema_version": 1,
        "component": component,
        "commit": commit,
        "target": target,
        "files": files,
    }
    if rootfs_metadata is not None:
        if component != "execd":
            raise ValueError("rootfs provenance belongs to the Execd component")
        metadata = json.loads(Path(rootfs_metadata).read_text())
        verify_rootfs_metadata(metadata, files, target)
        manifest["runtime_rootfs"] = metadata
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def verify_manifest(directory, component=None, commit=None, target=None):
    directory = Path(directory)
    manifest_path = directory / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise ValueError("component manifest is missing")
    manifest = json.loads(manifest_path.read_text())
    if manifest.get("schema_version") != 1 or manifest.get("component") not in COMPONENTS:
        raise ValueError("invalid component manifest")
    _identity(manifest.get("commit", ""), manifest.get("target", ""))
    if component is not None and manifest["component"] != component:
        raise ValueError("component identity mismatch")
    if commit is not None and manifest["commit"] != commit:
        raise ValueError("component commit mismatch")
    if target is not None and manifest["target"] != target:
        raise ValueError("component target mismatch")
    if not valid_files(manifest["component"], set(manifest.get("files", {}))):
        raise ValueError("component artifact file set is incomplete or unexpected")
    if manifest.get("files") != _regular_files(directory):
        raise ValueError("component artifact integrity check failed")
    if "runtime_rootfs" in manifest:
        if manifest["component"] != "execd":
            raise ValueError("rootfs provenance belongs to the Execd component")
        verify_rootfs_metadata(manifest["runtime_rootfs"], manifest["files"], manifest["target"])
    return manifest


def write_rootfs_metadata(directory, output):
    manifest = verify_manifest(directory, component="execd")
    if "runtime_rootfs" not in manifest:
        raise ValueError("Execd component rootfs provenance is missing")
    if output.exists():
        raise ValueError("rootfs metadata output already exists")
    output.write_text(json.dumps(manifest["runtime_rootfs"], indent=2) + "\n")


def _artifact(path):
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise ValueError("summarized artifact is missing or is a symlink")
    return {"name": path.name, "sha256": sha256(path)}


def create_build_manifest(
    component_root,
    commit,
    target,
    package_manifest,
    release_archive,
    wheel,
    backend_manifest,
    backend_archive,
    with_afs=False,
):
    if (backend_manifest is None) != (backend_archive is None):
        raise ValueError("backend manifest and archive must be supplied together")
    _identity(commit, target)
    component_root = Path(component_root)
    components = {}
    expected_components = list(BASE_COMPONENTS) + (["afs"] if with_afs else [])
    for name in expected_components:
        directory = component_root / name
        manifest = verify_manifest(directory, component=name, commit=commit, target=target)
        components[name] = {
            "manifest_sha256": sha256(directory / "manifest.json"),
            "files": manifest["files"],
        }
    package_manifest = Path(package_manifest)
    package = json.loads(package_manifest.read_text())
    if "with_dfs" in package or package.get("with_afs", False) is not with_afs:
        raise ValueError("package AFS mode differs from build manifest mode")
    if package.get("commit") != commit or package.get("target") not in (None, target):
        raise ValueError("package identity differs from component identity")
    manifest = {
        "schema_version": 1,
        "commit": commit,
        "target": target,
        "with_afs": with_afs,
        "components": components,
        "package": {
            "manifest": _artifact(package_manifest),
            "archive": _artifact(release_archive),
        },
        "sdk": _artifact(wheel),
        "backend": None if backend_manifest is None else {
            "manifest": _artifact(backend_manifest),
            "archive": _artifact(backend_archive),
        },
    }
    return manifest


def _verify_artifact(record, path, label, recorded_name=None):
    path = Path(path)
    if not isinstance(record, dict):
        raise ValueError(f"{label} record is missing")
    expected_name = recorded_name or path.name
    if record.get("name") != expected_name or record.get("sha256") != sha256(path):
        raise ValueError(f"{label} artifact integrity check failed")


def verify_build_manifest(
    manifest_path,
    commit,
    target,
    package_manifest,
    release_archive,
    wheel,
    backend_manifest,
    backend_archive,
    with_afs=False,
):
    _identity(commit, target)
    manifest_path = Path(manifest_path)
    manifest = json.loads(manifest_path.read_text())
    if manifest.get("schema_version") != 1:
        raise ValueError("invalid build manifest")
    if manifest.get("commit") != commit or manifest.get("target") != target:
        raise ValueError("build manifest identity mismatch")
    if "with_dfs" in manifest:
        raise ValueError("legacy with_dfs build manifest; rebuild with --with-afs")
    if not isinstance(manifest.get("with_afs", False), bool):
        raise ValueError("with_afs must be a boolean")
    if manifest.get("with_afs", False) != with_afs:
        raise ValueError("build manifest AFS component mode mismatch")
    expected_components = set(list(BASE_COMPONENTS) + (["afs"] if with_afs else []))
    if set(manifest.get("components", {})) != expected_components:
        raise ValueError("build manifest component set is incomplete")
    for name, record in manifest["components"].items():
        if not valid_files(name, set(record.get("files", {}))):
            raise ValueError(f"{name} component file set is incomplete")
        digest = record.get("manifest_sha256", "")
        if len(digest) != 64 or any(character not in "0123456789abcdef" for character in digest):
            raise ValueError(f"{name} component manifest digest is invalid")
    package = json.loads(Path(package_manifest).read_text())
    if "with_dfs" in package or package.get("with_afs", False) is not with_afs:
        raise ValueError("package AFS mode differs from build manifest mode")
    _verify_artifact(
        manifest.get("package", {}).get("manifest"),
        package_manifest,
        "package manifest",
        recorded_name="release-manifest.json",
    )
    _verify_artifact(manifest.get("package", {}).get("archive"), release_archive, "release archive")
    _verify_artifact(manifest.get("sdk"), wheel, "SDK wheel")
    if (backend_manifest is None) != (backend_archive is None):
        raise ValueError("backend manifest and archive must be supplied together")
    if backend_manifest is None:
        if "backend" not in manifest or manifest["backend"] is not None:
            raise ValueError("unexpected external backend record")
    else:
        _verify_artifact((manifest.get("backend") or {}).get("manifest"), backend_manifest, "backend manifest")
        _verify_artifact((manifest.get("backend") or {}).get("archive"), backend_archive, "backend archive")
    return manifest


def _git_commit():
    return subprocess.check_output([_executable("git"), "rev-parse", "HEAD"], text=True).strip()


def main():
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)

    create = subparsers.add_parser("create")
    create.add_argument("--component", choices=COMPONENTS, required=True)
    create.add_argument("--directory", type=Path, required=True)
    create.add_argument("--commit", default=None)
    create.add_argument("--target", required=True)
    create.add_argument("--rootfs-metadata", type=Path)

    rootfs = subparsers.add_parser("rootfs-metadata")
    rootfs.add_argument("--directory", type=Path, required=True)
    rootfs.add_argument("--output", type=Path, required=True)

    verify = subparsers.add_parser("verify")
    verify.add_argument("--component", choices=COMPONENTS)
    verify.add_argument("--directory", type=Path, required=True)
    verify.add_argument("--commit")
    verify.add_argument("--target")

    aggregate = subparsers.add_parser("aggregate")
    aggregate.add_argument("--component-root", type=Path, required=True)
    aggregate.add_argument("--commit", default=None)
    aggregate.add_argument("--target", required=True)
    aggregate.add_argument("--package-manifest", type=Path, required=True)
    aggregate.add_argument("--release-archive", type=Path, required=True)
    aggregate.add_argument("--wheel", type=Path, required=True)
    aggregate.add_argument("--backend-manifest", type=Path)
    aggregate.add_argument("--backend-archive", type=Path)
    aggregate.add_argument("--output", type=Path, required=True)
    aggregate.add_argument("--with-afs", action="store_true")

    verify_build = subparsers.add_parser("verify-build")
    verify_build.add_argument("--manifest", type=Path, required=True)
    verify_build.add_argument("--commit", default=None)
    verify_build.add_argument("--target", required=True)
    verify_build.add_argument("--package-manifest", type=Path, required=True)
    verify_build.add_argument("--release-archive", type=Path, required=True)
    verify_build.add_argument("--wheel", type=Path, required=True)
    verify_build.add_argument("--backend-manifest", type=Path)
    verify_build.add_argument("--backend-archive", type=Path)
    verify_build.add_argument("--with-afs", action="store_true")

    arguments = parser.parse_args()
    commit = getattr(arguments, "commit", None) or _git_commit()
    if arguments.command == "create":
        create_manifest(arguments.component, arguments.directory, commit, arguments.target, arguments.rootfs_metadata)
    elif arguments.command == "rootfs-metadata":
        write_rootfs_metadata(arguments.directory, arguments.output)
    elif arguments.command == "verify":
        verify_manifest(arguments.directory, arguments.component, arguments.commit, arguments.target)
    elif arguments.command == "aggregate":
        manifest = create_build_manifest(
            arguments.component_root,
            commit,
            arguments.target,
            arguments.package_manifest,
            arguments.release_archive,
            arguments.wheel,
            arguments.backend_manifest,
            arguments.backend_archive,
            arguments.with_afs,
        )
        arguments.output.parent.mkdir(parents=True, exist_ok=True)
        arguments.output.write_text(json.dumps(manifest, indent=2) + "\n")
    else:
        verify_build_manifest(
            arguments.manifest,
            commit,
            arguments.target,
            arguments.package_manifest,
            arguments.release_archive,
            arguments.wheel,
            arguments.backend_manifest,
            arguments.backend_archive,
            arguments.with_afs,
        )
    _stdout_logger().info("component artifacts verified")


if __name__ == "__main__":
    main()

"""Verify both native runtime archives before publishing immutable OBS objects."""

import argparse
import hashlib
import json
import logging
import os
from pathlib import Path
import sys
import tempfile

import download_runsc
import obs_upload

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "e2e"))
import download_backend
from build_backend import runtime_repository
from download_backend import fetch_archive
from verify_backend import verify_revision

TARGETS = {arch: target for target, (arch, _) in download_runsc.TARGETS.items()}
BUCKET = obs_upload.DEFAULT_BUCKET
ENDPOINT = obs_upload.DEFAULT_ENDPOINT
LOG = logging.getLogger(__name__)


def verify_backend(archive, target, revision, repository):
    with tempfile.TemporaryDirectory(dir=archive.parent) as directory:
        payload = Path(directory)
        download_backend.unpack(archive, payload)
        manifest = verify_revision(payload, target, revision)
        if manifest.get("sandboxd_repository") != repository:
            raise ValueError("sandboxd repository mismatch")
        download_backend.verify_elf(payload, target)
        return manifest.get("source_files")


def verify_gvisor(archive, target, repository, revision):
    if archive.with_suffix(".bz2.source").read_text().strip() != f"{repository}@{revision}":
        raise ValueError("gVisor source mismatch")
    checksum = archive.with_suffix(".bz2.sha512")
    digest = hashlib.sha512(archive.read_bytes()).hexdigest()
    if checksum.read_text().split() != [digest, archive.name]:
        raise ValueError("built gVisor SHA512 mismatch")
    _, machine = download_runsc.TARGETS[target]
    with tempfile.TemporaryDirectory(dir=archive.parent) as directory:
        download_runsc.unpack(archive, Path(directory) / "payload", machine)
    return digest


def upload_verified(client, path, key, pin):
    status = client.getObjectMetadata(BUCKET, key).status
    if status == 404:
        response = client.putFile(BUCKET, key, str(path))
        if response.status >= 300:
            raise RuntimeError(f"OBS upload failed for {path.name}: status={response.status}")
    elif status != 200:
        raise RuntimeError(f"OBS metadata failed for {path.name}: status={status}")
    # Read through the public URL used by ADX, including when retrying a partial publication.
    with tempfile.TemporaryDirectory(dir=path.parent) as directory:
        copy = Path(directory) / path.name
        fetch_archive(pin["url"], copy)
        if obs_upload.digest(copy) != pin["sha256"]:
            raise RuntimeError(f"OBS readback mismatch for {path.name}")


def object_pin(path, prefix, arch):
    digest = obs_upload.digest(path)
    key = f"adx/release/{prefix}/linux/{arch}/{digest}/{path.name}"
    LOG.info("Verified %s %s", path.name, digest)
    return key, {"url": obs_upload.public_url(ENDPOINT, BUCKET, key), "sha256": digest, "bytes": path.stat().st_size}


def publish(root, revision, gvisor_revision, *, upload):
    if not revision and not gvisor_revision:
        raise ValueError("select sandboxd or gVisor")
    if revision and not obs_upload.COMMIT.fullmatch(revision):
        raise ValueError("expected a full sandboxd commit SHA")
    if gvisor_revision and not obs_upload.COMMIT.fullmatch(gvisor_revision):
        raise ValueError("expected a full gVisor commit SHA")
    pins = json.loads(download_backend.PIN.read_text())
    objects = []
    if revision:
        source = json.loads(download_backend.PIN.with_name("source.json").read_text())
        repository = runtime_repository("sandboxd")
        pins["sandboxd_repository"] = repository
        pins["sandboxd_revision"] = revision
        source_files = []
        for arch, target in TARGETS.items():
            path = root / f"backend-{revision[:12]}-linux-{arch}.tar.gz"
            files = verify_backend(path, target, revision, repository)
            if files is None and revision == source["revision"]:
                files = source["files"]
            if not files or (source_files and source_files != files):
                raise ValueError("missing or inconsistent sandboxd source files")
            source_files = files
            key, pin = object_pin(path, f"sandboxd-{revision}", arch)
            pins["artifacts"][target] = pin
            objects.append((path, key, pin))
        source.update(repository=repository, revision=revision, files=source_files)
    if gvisor_revision:
        repository = runtime_repository("gvisor")
        pins["gvisor"] = {"repository": repository, "revision": gvisor_revision, "artifacts": {}}
        for arch, target in TARGETS.items():
            path = root / gvisor_revision / f"gvisor-{arch}.tar.bz2"
            sha512 = verify_gvisor(path, target, repository, gvisor_revision)
            key, pin = object_pin(path, f"gvisor/{gvisor_revision}", arch)
            pins["gvisor"]["artifacts"][target] = {"sha512": sha512, **pin}
            objects.append((path, key, pin))
    if upload:
        client = obs_upload.configured_obs_client(ENDPOINT)
        try:
            for path, key, pin in objects:
                upload_verified(client, path, key, pin)
        finally:
            client.close()
    output = root if upload else root / "preview"
    output.mkdir(exist_ok=True)
    if revision:
        (output / "source.json").write_text(json.dumps(source, indent=2) + "\n")
    (output / "artifacts.json").write_text(json.dumps(pins, indent=2) + "\n")
    LOG.info("%s %s", "Published" if upload else "Preview", output / "artifacts.json")
    return pins


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--upload", action="store_true")
    args = parser.parse_args()
    component = os.getenv("ADX_RUNTIME_COMPONENT") or "both"
    revision = None
    gvisor_revision = None
    current = json.loads(download_backend.PIN.read_text())
    if component in ("sandboxd", "both"):
        revision = os.getenv("ADX_SANDBOXD_REVISION") or current["sandboxd_revision"]
    if component in ("gvisor", "both"):
        gvisor_revision = os.getenv("ADX_GVISOR_REVISION") or current["gvisor"]["revision"]
    args.directory.mkdir(parents=True, exist_ok=True)
    pins = publish(args.directory, revision, gvisor_revision, upload=args.upload)
    LOG.info("%s", json.dumps(pins, indent=2))


if __name__ == "__main__":
    main()

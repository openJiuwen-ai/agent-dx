"""Verify both native runtime archives before publishing immutable OBS objects."""

import argparse
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sys
import tempfile

import download_runsc
import obs_upload

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "e2e"))
import download_backend
from download_backend import fetch_archive
from verify_backend import verify_revision

TARGETS = {"amd64": "x86_64-unknown-linux-gnu", "arm64": "aarch64-unknown-linux-gnu"}
BUCKET = obs_upload.DEFAULT_BUCKET
ENDPOINT = obs_upload.DEFAULT_ENDPOINT
LOG = logging.getLogger(__name__)


def verify_backend(archive, target, revision):
    with tempfile.TemporaryDirectory(dir=archive.parent) as directory:
        payload = Path(directory)
        download_backend.unpack(archive, payload)
        manifest = verify_revision(payload, target, revision)
        download_backend.verify_elf(payload, target)
        return manifest.get("source_files")


def mirror_gvisor(archive, release, target):
    url = f"https://github.com/akernel-dev/gvisor/releases/download/{release}/{archive.name}"
    checksum = archive.with_suffix(".bz2.sha512")
    fetch_archive(url, archive)
    fetch_archive(url + ".sha512", checksum)
    digest = hashlib.sha512(archive.read_bytes()).hexdigest()
    if checksum.read_text().split() != [digest, archive.name]:
        raise ValueError("upstream gVisor SHA512 mismatch")
    _, _, pinned, machine = download_runsc.ARTIFACTS[target]
    if release == download_runsc.RELEASE and digest != pinned:
        raise ValueError("gVisor SHA512 differs from ADX pin")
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


def publish(root, revision, release, *, upload):
    if not revision and not release:
        raise ValueError("select sandboxd or gVisor")
    if revision and not obs_upload.COMMIT.fullmatch(revision):
        raise ValueError("expected a full sandboxd commit SHA")
    if release and not re.fullmatch(r"release-[0-9]{8}\.[0-9]+-akernel\.[1-9][0-9]*", release):
        raise ValueError("expected an AKernel gVisor release tag")
    result = {"schema_version": 1, "published": False}
    objects = []
    if revision:
        result["sandboxd"] = {"schema_version": 1, "sandboxd_revision": revision, "artifacts": {}}
    if release:
        result["gvisor"] = {"release": release, "artifacts": {}}
    for arch, target in TARGETS.items():
        for component, version in (("sandboxd", revision), ("gvisor", release)):
            if not version:
                continue
            if component == "sandboxd":
                path = root / f"backend-{version[:12]}-linux-{arch}.tar.gz"
                files = verify_backend(path, target, version)
                if result.setdefault("sandboxd_source_files", files) != files:
                    raise ValueError("sandboxd source differs across architectures")
                prefix = f"sandboxd-{version}"
                pin = {}
            else:
                path = root / f"gvisor-{arch}.tar.bz2"
                pin = {"sha512": mirror_gvisor(path, version, target)}
                prefix = f"gvisor/{version}"
            digest = obs_upload.digest(path)
            key = f"adx/release/{prefix}/linux/{arch}/{digest}/{path.name}"
            pin.update(url=obs_upload.public_url(ENDPOINT, BUCKET, key), sha256=digest, bytes=path.stat().st_size)
            result[component]["artifacts"][target] = pin
            objects.append((path, key, pin))
            LOG.info("Verified %s %s", path.name, digest)
    if upload:
        client = obs_upload.configured_obs_client(ENDPOINT)
        try:
            for path, key, pin in objects:
                upload_verified(client, path, key, pin)
            result["published"] = True
        finally:
            client.close()
    return result


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--upload", action="store_true")
    args = parser.parse_args()
    component = os.getenv("ADX_RUNTIME_COMPONENT") or "both"
    revision = None
    release = None
    if component in ("sandboxd", "both"):
        source = json.loads((download_backend.ROOT / "third_party/sandboxd/source.json").read_text())
        revision = os.getenv("ADX_SANDBOXD_REVISION") or source["revision"]
    if component in ("gvisor", "both"):
        release = os.getenv("ADX_GVISOR_RELEASE") or download_runsc.RELEASE
    args.directory.mkdir(parents=True, exist_ok=True)
    pins = publish(args.directory, revision, release, upload=args.upload)
    content = json.dumps(pins, indent=2)
    (args.directory / "runtime-pins.json").write_text(content + "\n")
    LOG.info("%s", content)


if __name__ == "__main__":
    main()

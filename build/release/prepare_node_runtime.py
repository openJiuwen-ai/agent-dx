#!/usr/bin/env python3
"""Prepare the verified Linux amd64 --backend directory for the existing Node image build."""

import argparse
import json
import sys
import tempfile
from pathlib import Path

from download_runsc import download_bundle
from package_manifest import GVISOR_BINARIES

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "e2e"))
from download_backend import MACHINES, fetch_archive, unpack, verify_elf
from verify_backend import sha, verify_files

sys.path.pop(0)

# Temporary Node release. The standalone and E2E builds retain their existing pins.
BACKEND_BASE = "https://gitcode.com/zhouyuhw/agent-dx/releases/download/adx-node-sb134-b8beedcc-amd64.1/"
TARGET = "x86_64-unknown-linux-gnu"
SANDBOXD_REVISION = "b8beedcc0eca852a1f288f1857372aa8b23e91fe"
BACKEND_URL = BACKEND_BASE + "backend-b8beedcc0eca-linux-amd64.tar.gz"
BACKEND_BYTES = 32427871
BACKEND_SHA256 = "ada17d1f4905b800eeb210d85d04520b59d2c4ea01cc2174f4560162d2be4805"

GVISOR_REPOSITORY = "zhouyuhw/gvisor"
GVISOR_UPSTREAM_COMMIT = "70a2aed22821d97f1b6e2b80c66878bfec4b1691"
GVISOR_SOURCE_COMMIT = "f07eb495442ee04cfb9f72cec0880cc95f63c22d"
GVISOR_RELEASE_TAG = "release-20261216.0-adx-pr24.70a2aed.test4"
GVISOR_URL = f"https://gitcode.com/{GVISOR_REPOSITORY}/releases/download/{GVISOR_RELEASE_TAG}/gvisor-amd64.tar.bz2"
GVISOR_SHA256 = "b8c27c2276796f254304abf369659b3f463d8cff81bbd0abddbb5af662d5ebe8"
GVISOR_SHA512 = (
    "3b8e5115ed5f962547dc28e85254c27ed0b4751056c3576f6143f64c5a72870a"
    "2731ac0b99fbd417d39bb9d483a14ba1bb2ff1925bb03274a7798d28d4d2f641"
)


def prepare(output):
    if output.exists() or output.is_symlink():
        raise ValueError("node runtime output already exists")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".node-runtime-", dir=output.parent) as temporary:
        staging = Path(temporary)
        archive = staging / "backend.tar.gz"
        fetch_archive(BACKEND_URL, archive)
        if archive.stat().st_size != BACKEND_BYTES or sha(archive) != BACKEND_SHA256:
            raise ValueError("backend archive integrity mismatch")
        payload = staging / "payload"
        payload.mkdir()
        unpack(archive, payload)
        verify_files(payload, TARGET, SANDBOXD_REVISION)
        verify_elf(payload, TARGET)
        size = download_bundle(GVISOR_URL, payload / "runsc", GVISOR_SHA256, GVISOR_SHA512, MACHINES[TARGET])
        metadata = {
            "repository": GVISOR_REPOSITORY,
            "release_tag": GVISOR_RELEASE_TAG,
            "source_commit": GVISOR_SOURCE_COMMIT,
            "upstream_commit": GVISOR_UPSTREAM_COMMIT,
            "architecture": "amd64",
            "archive": {"url": GVISOR_URL, "bytes": size, "sha256": GVISOR_SHA256},
            "files": sorted(GVISOR_BINARIES),
            "sandboxd_revision": SANDBOXD_REVISION,
        }
        (payload / "runsc-release.json").write_text(json.dumps(metadata, indent=2) + "\n")
        payload.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="New directory for the Node --backend input")
    args = parser.parse_args()
    prepare(args.output)

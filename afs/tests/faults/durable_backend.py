"""Restart Meta with confirmed writes and a pending repair or cold S3 reader."""

import errno
import json
import logging
import os
from pathlib import Path
import signal
import subprocess
import time
from urllib.parse import urljoin

from dfs_recovery import digest, stop_node, wait_replicas
from ns_http import get_text
from repair_replicas import check_degraded, chunk_hashes, start_peer, verify_files, write_file

LOGGER = logging.getLogger(__name__)


def restart_meta(root, output, backend):
    pid_file = root / "meta.pid"
    pid = int(pid_file.read_text())
    proc = Path("/proc") / str(pid)
    binary = Path(os.environ["REAL_BIN"]) / "afs-meta"
    if not (proc / "exe").samefile(binary) or not (proc / "cwd").samefile(root):
        raise RuntimeError("the original Meta is not the test instance")
    os.kill(pid, signal.SIGKILL)
    deadline = time.monotonic() + 30
    while proc.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError("Meta did not exit")
        time.sleep(0.1)
    pid_file.unlink()
    log = output / "meta-restarted.log"
    with log.open("xb") as stream:
        replacement = subprocess.Popen([str(Path(os.environ["BIN"]) / "afs-meta"), "--config", "meta.toml"],
                                       cwd=root, stdout=stream, stderr=stream)
    pid_file.write_text(str(replacement.pid))
    deadline = time.monotonic() + 60
    while True:
        if replacement.poll() is not None or time.monotonic() >= deadline:
            raise RuntimeError("replacement Meta never became ready")
        try:
            get_text(urljoin(os.environ["META_HTTP_URL"], "/health"))
            break
        except OSError:
            time.sleep(0.2)
    for source in (output / "meta.log", log):
        if not any(f'"meta.store.{backend}"' in line and 'afs/fault' in line
                   for line in source.read_text().splitlines()):
            raise ValueError(f"missing {backend} store identity in {source}")
    LOGGER.info("Meta %s restarted as %s on %s", pid, replacement.pid, backend)


def synced(path, data):
    with path.open("xb", buffering=0) as stream:
        if stream.write(data) != len(data):
            raise ValueError(f"short write to {path}")
        os.fsync(stream.fileno())
    return {"name": path.name, "sha256": digest(data)}


def seed_objects(root, ledger):
    import boto3

    client = boto3.client("s3", endpoint_url=f"http://{os.environ['BRIDGE_IP']}:9000", region_name="us-east-1",
                          aws_access_key_id=os.environ["MINIO_ROOT_USER"],
                          aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"])
    bucket = "afs-chunks"
    records = []
    for name in ("original", "lost-sidecar", "corrupt"):
        data = os.urandom(512 * 1024)
        record = synced(root / "mnt" / name, data)
        objects = client.list_objects_v2(Bucket=bucket)["Contents"]
        matches = []
        for item in objects:
            if item["Size"] != len(data):
                continue
            with client.get_object(Bucket=bucket, Key=item["Key"])["Body"] as body:
                if body.read() == data:
                    matches.append(item["Key"])
        key, = matches
        client.head_object(Bucket=bucket, Key=key + ".bao")
        if name == "lost-sidecar":
            client.delete_object(Bucket=bucket, Key=key + ".bao")
            if client.list_objects_v2(Bucket=bucket, Prefix=key + ".bao")["KeyCount"] != 0:
                raise ValueError("sidecar still present")
        if name == "corrupt":
            changed = bytes([data[0] ^ 1]) + data[1:]
            client.put_object(Bucket=bucket, Key=key, Body=changed)
            if client.get_object(Bucket=bucket, Key=key)["Body"].read() != changed:
                raise ValueError("object fault not applied")
        ledger.write(json.dumps(dict(record, key=key)) + "\n")
        records.append(record)
    return records


def main():
    root, output = Path(os.environ["ROOT"]), Path(os.environ["OUT"])
    reader = root / "mnt-b"
    if not all(p.is_mount() for p in (root / "mnt", reader)):
        raise RuntimeError("both FUSE mounts required")
    external = os.environ["MODE"] == "s3"
    with (output / "confirmed.jsonl").open("x") as ledger:
        if external:
            stop_node(root, "node-b", signal.SIGTERM)
            records = seed_objects(root, ledger)
        else:
            records = [write_file(root, ledger, "original", 1024**2)]
            wait_replicas(root, "B", chunk_hashes(records))
            stop_node(root, "node-b", signal.SIGTERM)
            records.append(write_file(root, ledger, "degraded", 1024**2))
            check_degraded(root, records[-1])
    restart_meta(root, output, os.environ["META_BACKEND"])
    start_peer(root, "B")
    if not external:
        wait_replicas(root, "B", chunk_hashes(records))
    stop_node(root, "node", signal.SIGTERM)
    verify_files(reader, [r for r in records if r["name"] != "corrupt"])
    if external:
        with (reader / "corrupt").open("rb", buffering=0) as stream:
            try:
                stream.read(4096)
            except OSError as error:
                if error.errno != errno.EIO:
                    raise
            else:
                raise ValueError("corrupt external object was readable")
        LOGGER.info("cold S3 read without sidecar verified, corrupt body rejected with EIO")
    fresh = synced(reader / "post-recovery", os.urandom(65537))
    verify_files(reader, [fresh])
    LOGGER.info("post-recovery write verified %s", fresh)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main()

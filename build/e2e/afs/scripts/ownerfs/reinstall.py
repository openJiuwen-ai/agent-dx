#!/usr/bin/env python3
"""Verify an existing two-node OwnerFs deployment across the site's actual reinstall commands."""

import argparse
import base64
import json
import logging
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit

LOGGER = logging.getLogger(__name__)
MAX_HOME_PLACEMENT_ATTEMPTS = 16


def read_config(path):
    config = json.loads(path.read_text())
    commands = [config["roles"][role] for role in ("A", "B")]
    commands.extend(config["lifecycle"][step] for step in ("down", "uninstall", "install", "up"))
    for command in commands:
        if not isinstance(command, list) or not command or not all(isinstance(arg, str) and arg for arg in command):
            raise ValueError("each role transport and lifecycle command must be a nonempty argument array")
    for phase in ("old", "new"):
        spec = config[phase]
        if not re.fullmatch("[0-9a-f]{40}", spec["commit"]) or not Path(spec["package"]).is_absolute():
            raise ValueError(f"{phase} requires a full commit and an absolute guest package path")
        if not re.fullmatch("[0-9a-f]{64}", spec["manifest_sha256"]) or "-linux-" not in spec["target"]:
            raise ValueError(f"{phase} requires a frozen manifest SHA-256 and a Linux target")
        if "nfs_version" in spec and spec["nfs_version"] not in ("3", "4.0", "4.1", "4.2"):
            raise ValueError(f"{phase}.nfs_version must pin the effective NFS version")
        spec.setdefault("api", config.get("api", "http://127.0.0.1:18889"))
        endpoint = urlsplit(spec["api"])
        tls = spec.get("api_tls")
        if endpoint.scheme not in ("http", "https") or not endpoint.hostname:
            raise ValueError(f"{phase}.api must be an HTTP or HTTPS URL")
        if endpoint.scheme == "https":
            if not isinstance(tls, dict) or not all(
                isinstance(tls.get(key), str) and Path(tls[key]).is_absolute()
                for key in ("cafile", "certfile", "keyfile")
            ):
                raise ValueError(f"{phase}.api_tls requires absolute cafile, certfile and keyfile paths")
        elif tls is not None:
            raise ValueError(f"{phase}.api_tls requires an HTTPS endpoint")
    if config["old"]["target"] != config["new"]["target"]:
        raise ValueError("old and new packages must have the same Linux target")
    storage = config["storage"]
    home_root = Path(storage["home_root"])
    host, separator, export = storage["home_nfs_source"].rpartition(":")
    if not home_root.is_absolute() or home_root == Path("/") or ".." in home_root.parts:
        raise ValueError("storage.home_root must be an absolute OwnerFs storage directory")
    if not separator or not host or not Path(export).is_absolute():
        raise ValueError("storage.home_nfs_source must identify the Home host and its absolute NFS export")
    return config


class Reinstall:
    def __init__(self, config_path, output):
        self.config = read_config(config_path)
        self.version = self.config["old"]
        self.cwd = config_path.resolve().parent
        self.output = output
        self.worker = Path(__file__).with_name("reinstall_probe.py").read_bytes()
        self.owner = "afstest-" + uuid.uuid4().hex[:20]
        self.report = {"status": "RUNNING", "owner": self.owner, "old": self.config["old"],
                       "new": self.config["new"], "steps": []}
        output.mkdir(parents=True, exist_ok=False)
        self.save()

    def save(self):
        staging = self.output / "result.tmp"
        staging.write_text(json.dumps(self.report, indent=2, ensure_ascii=False) + "\n")
        staging.replace(self.output / "result.json")

    def command(self, name, argv, worker=False):
        step = {"name": name, "status": "RUNNING"}
        self.report["steps"].append(step)
        self.save()
        started = time.monotonic()
        output_path = self.output / (name + ".out")
        error_path = self.output / (name + ".err")
        try:
            with output_path.open("xb") as stdout, error_path.open("xb") as stderr:
                subprocess.run(argv, input=self.worker if worker else None, stdout=stdout, stderr=stderr,
                               timeout=150 if worker else 900, cwd=self.cwd, check=True)
            if worker:
                step["result"] = json.loads(output_path.read_bytes())
            step["status"] = "PASS"
        except subprocess.TimeoutExpired as error:
            step.update(status="FAILED" if worker else "UNKNOWN", error=str(error))
            raise
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            step.update(status="FAILED", error=str(error))
            raise
        finally:
            step["seconds"] = round(time.monotonic() - started, 3)
            self.save()
        return step.get("result")

    def probe(self, phase, role, action, **values):
        params = dict(values, owner=self.owner, role=role, storage=self.config["storage"],
                      api=self.version["api"], api_tls=self.version.get("api_tls"))
        params["nfs_version"] = self.version.get("nfs_version")
        encoded = base64.urlsafe_b64encode(json.dumps(params).encode()).decode()
        command = list(self.config["roles"][role])
        if action == "negative":
            command.extend(["unshare", "--mount", "--propagation", "private", "--"])
        command.extend(["python3", "-B", "-", action, encoded])
        return self.command(f"{phase}-{role}-{action}", command, worker=True)

    def identities(self, phase):
        candidate = {"candidate": self.config["new"]} if phase == "old" else {}
        nodes = {role: self.probe(phase, role, "identity", version=self.config[phase], **candidate)
                 for role in ("A", "B")}
        if nodes["A"]["node_id"] == nodes["B"]["node_id"]:
            raise ValueError(f"expected two distinct live Node identities: {nodes}")
        return nodes

    def seed(self, expected_home, peer_home):
        for attempt in range(1, MAX_HOME_PLACEMENT_ATTEMPTS + 1):
            if attempt > 1:
                self.owner = "afstest-" + uuid.uuid4().hex[:20]
                self.report["owner"] = self.owner
            phase = "old" if attempt == 1 else f"placement-{attempt}"
            seeded = self.probe(phase, "A", "create", expected_home=expected_home, peer_home=peer_home)
            if "peer_placement" not in seeded:
                return seeded
            placement = {"expected_home": peer_home, "expected_epoch": seeded["peer_placement"]["epoch"]}
            peer_paths = self.probe(phase, "B", "peer-location", **placement)
            self.probe(phase, "A", "discard", **placement)
            self.probe(phase, "B", "absent", **peer_paths)
        raise ValueError(f"fresh test workspaces did not land on A after {MAX_HOME_PLACEMENT_ATTEMPTS} attempts")

    def run(self):
        try:
            old = self.identities("old")
            old_home = old["A"]
            ownership = {"expected_home": old_home["node_id"]}
            seeded = self.seed(old_home["node_id"], old["B"]["node_id"])
            original = seeded["file"]
            ownership["expected_directory"] = seeded["directory"]
            self.probe("old", "B", "read", file=original, **ownership)
            for name in ("down", "uninstall", "install", "up"):
                self.command(name, self.config["lifecycle"][name])
                if name == "down":
                    for role in ("A", "B"):
                        self.probe(name, role, "stopped")
                if name == "uninstall":
                    for role in ("A", "B"):
                        self.probe(name, role, "uninstalled", services=old[role]["services"])
            self.version = self.config["new"]
            new = self.identities("new")
            for role in ("A", "B"):
                if new[role]["node_id"] != old[role]["node_id"]:
                    raise ValueError(f"Node {role} identity changed after reinstall")
            if new["A"]["storage"] != old_home["storage"]:
                raise ValueError("the original OwnerFs storage root changed after reinstall")
            adopted = {role: self.probe("adopted", role, "read", file=original, **ownership) for role in ("A", "B")}
            self.probe("new", "B", "negative", file=original, **ownership)
            self.probe("restored", "B", "read", file=original, **ownership)
            fresh = self.probe("new", "B", "publish", **ownership)["file"]
            self.probe("new", "A", "read", file=fresh, **ownership)
            self.probe("cleanup", "A", "remove", files=[original, fresh], **ownership)
            for role in ("A", "B"):
                self.probe("cleanup", role, "absent", access_path=adopted[role]["workspace"]["access_path"])
            self.report["status"] = "PASS"
        except subprocess.TimeoutExpired as error:
            status = "UNKNOWN" if self.report["steps"][-1]["status"] == "UNKNOWN" else "FAILED"
            self.report.update(status=status, error=str(error))
            raise
        except (OSError, ValueError, KeyError, subprocess.SubprocessError, KeyboardInterrupt) as error:
            self.report.update(status="FAILED", error=str(error))
            raise
        finally:
            self.save()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        Reinstall(args.config, args.output).run()
    except (ValueError, OSError, subprocess.SubprocessError, KeyError) as error:
        LOGGER.error("%s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

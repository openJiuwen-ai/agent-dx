#!/usr/bin/env python3
"""Verify an existing two-node OwnerFs deployment across the site's actual reinstall commands."""

import argparse
import base64
import json
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path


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
    return config


class Reinstall:
    def __init__(self, config_path, output):
        self.config = read_config(config_path)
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
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            step.update(status="FAILED", error=str(error))
            raise
        finally:
            step["seconds"] = round(time.monotonic() - started, 3)
            self.save()
        return step.get("result")

    def probe(self, phase, role, action, **values):
        params = dict(values, owner=self.owner, role=role, api=self.config.get("api", "http://127.0.0.1:18889"))
        encoded = base64.urlsafe_b64encode(json.dumps(params).encode()).decode()
        command = list(self.config["roles"][role])
        if action == "negative":
            command.extend(["unshare", "--mount", "--propagation", "private", "--"])
        command.extend(["python3", "-B", "-", action, encoded])
        return self.command(f"{phase}-{role}-{action}", command, worker=True)

    def identities(self, phase):
        nodes = {role: self.probe(phase, role, "identity", version=self.config[phase])["node_id"]
                 for role in ("A", "B")}
        if nodes["A"] == nodes["B"]:
            raise ValueError(f"expected two distinct live Node identities: {nodes}")
        return nodes

    def run(self):
        try:
            original_home = self.identities("old")["A"]
            ownership = {"expected_home": original_home}
            original = self.probe("old", "A", "create", **ownership)["file"]
            self.probe("old", "B", "read", file=original, **ownership)
            for name in ("down", "uninstall", "install", "up"):
                self.command(name, self.config["lifecycle"][name])
                if name in ("down", "uninstall"):
                    for role in ("A", "B"):
                        self.probe(name, role, "stopped" if name == "down" else "uninstalled")
            new_a = self.identities("new")["A"]
            if new_a != original_home:
                raise ValueError(f"Node A identity changed after reinstall: {new_a} != {original_home}")
            for role in ("A", "B"):
                self.probe("adopted", role, "read", file=original, **ownership)
            self.probe("new", "B", "negative", file=original, **ownership)
            self.probe("restored", "B", "read", file=original, **ownership)
            fresh = self.probe("new", "B", "publish", **ownership)["file"]
            self.probe("new", "A", "read", file=fresh, **ownership)
            self.probe("cleanup", "A", "remove", files=[original, fresh], **ownership)
            for role in ("A", "B"):
                self.probe("cleanup", role, "absent")
            self.report["status"] = "PASS"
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
        sys.stderr.write(f"{error}\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Check dispatch and credential boundaries of the standalone runtime release."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[3]
PIPELINE = ".buildkite/pipeline-runtime.yml"


class RuntimePipelineTests(unittest.TestCase):
    def test_runtime_dispatch_and_invalid_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            agent = Path(tmp) / "buildkite-agent"
            agent.write_text('#!/bin/sh\necho "$@"\n')
            agent.chmod(0o755)
            env = {"PATH": tmp + os.pathsep + os.environ["PATH"], "BUILDKITE_PIPELINE_SLUG": "agent-dx-runtime"}
            for values, status in [
                ({}, 0), ({"ADX_RUNTIME_COMPONENT": "both", "ADX_OBS_UPLOAD": "1"}, 0),
                ({"ADX_RUNTIME_COMPONENT": "gvisor"}, 0), ({"ADX_RUNTIME_COMPONENT": "sandboxd"}, 0),
                ({"ADX_RUNTIME_COMPONENT": "invalid"}, 2), ({"ADX_OBS_UPLOAD": "yes"}, 2),
            ]:
                with self.subTest(values=values):
                    proc = subprocess.run([shutil.which("bash"), ".buildkite/select-pipeline.sh"],
                                          env={**env, **values}, cwd=ROOT, text=True, capture_output=True)
                    self.assertEqual(proc.returncode, status, proc.stderr)
                    if status:
                        self.assertEqual(proc.stdout, "")
                    else:
                        self.assertIn("pipeline upload " + PIPELINE, proc.stdout)

    def test_publish_is_opt_in_and_only_publisher_mounts_obs(self):
        builds, final = yaml.safe_load((ROOT / PIPELINE).read_text())["steps"], {}
        self.assertEqual(builds[4], "wait")
        self.assertEqual({s["key"] for s in builds[:4]},
                         {"sandboxd-amd64", "sandboxd-arm64", "gvisor-amd64", "gvisor-arm64"})
        for step in builds[:4] + builds[5:]:
            key = step["key"]
            container = step["plugins"][0]["kubernetes"]["podSpec"]["containers"][0]
            if key == "runtime-publish":
                self.assertEqual({item["name"] for item in container["env"]},
                                 {"OBS_ACCESS_KEY_ID", "OBS_SECRET_ACCESS_KEY"})
            else:
                self.assertNotIn("env", container)
            if key.startswith("sandboxd-"):
                self.assertEqual(key, "sandboxd-" + step["agents"]["arch"])
                self.assertEqual(step["if"], 'build.env("ADX_RUNTIME_COMPONENT") != "gvisor"')
            elif key.startswith("gvisor-"):
                self.assertEqual(key, "gvisor-" + step["agents"]["arch"])
                self.assertEqual(step["if"], 'build.env("ADX_RUNTIME_COMPONENT") != "sandboxd"')
                self.assertIn("build-gvisor.sh", step["command"])
            else:
                final[key] = step["if"]
        self.assertEqual(final, {
            "runtime-verify": 'build.env("ADX_OBS_UPLOAD") != "1"',
            "runtime-publish": 'build.env("ADX_OBS_UPLOAD") == "1"',
        })

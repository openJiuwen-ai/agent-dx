"""Run the real component control flow with local stand-ins for expensive commands."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

GATE = Path(__file__).resolve().parents[1]
SHA = "a" * 40


@unittest.skipUnless(shutil.which("timeout"), "component.sh requires GNU timeout")
class ComponentTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.env = dict(PATH=f"{self.bin}:{os.environ['PATH']}", WORKSPACE=str(self.root),
                        PYTHON_BIN=sys.executable, CI_RUN_ID="run1", PR_ID="631", PR_COMMIT=SHA)
        self.tool("git", 'if [[ $1 == rev-parse ]]; then echo "${HEAD_SHA:-$PR_COMMIT}"; fi')
        self.tool("strace", 'exit "${PTRACE_RC:-0}"')
        self.tool("cargo", """
[[ -z "${OBS_AK-}${OBS_SK-}${gitcode_token-}${AWS_ACCESS_KEY_ID-}${AWS_SECRET_ACCESS_KEY-}" ]] || exit 90
echo "$JOBS $RUST_TEST_THREADS ${CARGO_PROFILE_TEST_DEBUG-unset} $CARGO_INCREMENTAL $*" >> calls
exit "${TEST_RC:-0}"
""")
        for name in ("sccache", "rustc", "uv"):
            self.tool(name, "exit 0")
        self.tool("make", 'echo "$*" >> calls')
        self.tool("../.venv-ci/bin/python", "exit 0")

    def tool(self, name, body):
        path = self.bin / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("#!/bin/bash\nset -eu\n" + body + "\n")
        path.chmod(0o700)

    def component(self, suite, **options):
        env = dict(self.env, CI_SUITE=suite, **options)
        result = subprocess.run([str(GATE / "component.sh")], cwd=self.root, env=env,
                                capture_output=True, text=True, timeout=20, check=False)
        folder = self.root / "out/codearts" / suite
        marker = json.loads((folder / "ut_result.json").read_text())
        self.assertEqual(marker["status"], str(result.returncode), result.stderr)
        self.assertEqual(marker["suite"], suite)
        self.assertEqual(marker["run_id"], env["CI_RUN_ID"])
        return result.returncode, json.loads((folder / "ut.json").read_text())

    def test_dispatch(self):
        for suite, expected in (
            ("afs", "1 2 0 0 test --locked -j 1 -p afs "),
            ("execd", "2 1 unset 0 test --locked -j 2 -p adx-execd"),
            ("gateway", "2 2 unset 0 test --locked -j 2 -p adx-apiserver -p data-plane-gateway"),
            ("platform", "2 1 unset 0 test --locked -j 2 -p adx-deployment"),
            ("source-gate", "rust-check JOBS=2"),
        ):
            with self.subTest(suite=suite):
                rc, report = self.component(suite, OBS_AK="fixture", OBS_SK="fixture", gitcode_token="fixture")
                self.assertEqual((rc, report["phase"], report["commit"]), (0, "complete", SHA))
                command = (self.root / "calls").read_text().splitlines()[-1]
                self.assertTrue(command.startswith(expected), command)
                if suite == "afs":
                    self.assertEqual(command.count(" -p "), 9)
                    self.assertNotIn("--skip", command)
                if suite == "platform":
                    self.assertIn("--skip lease:: --skip standby::", command)

    def test_failed_test_and_unavailable_ptrace(self):
        code, report = self.component("afs", TEST_RC="101", PTRACE_RC="1")
        self.assertEqual((code, report["phase"], report["status"]), (101, "afs-tests", "FAILED"))
        self.assertEqual((self.root / "calls").read_text().count("--skip "), 4)

    def test_timeout_preserves_exit_status(self):
        self.tool("cargo", "exec sleep 60")
        code, report = self.component("execd", UT_RUST_TIMEOUT="0.2")
        self.assertEqual((code, report["exit_code"], report["phase"]), (124, 124, "execd-tests"))

    def test_gate_must_survive_checkout(self):
        script = self.root / "component.sh"
        shutil.copy(GATE / "component.sh", script)
        result = subprocess.run([str(script)], cwd=self.root, env=dict(self.env, CI_SUITE="afs"),
                                capture_output=True, text=True, timeout=10, check=False)
        self.assertEqual(result.returncode, 2)
        self.assertIn("outside", result.stderr)

    def test_checkout_must_match(self):
        code, report = self.component("afs", HEAD_SHA="b" * 40)
        self.assertEqual((code, report["phase"]), (2, "checkout"))
        self.assertFalse((self.root / "calls").exists())

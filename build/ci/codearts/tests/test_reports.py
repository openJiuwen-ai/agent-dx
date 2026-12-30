"""Verify publication ordering, component identity and log rendering without network access."""
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

sys.path.append(str(Path(__file__).resolve().parents[1]))
import gate
import publish
import report
import summary


class Storage:
    def __init__(self):
        self.files = {}
        self.writes = []
        self.fail_on = None
        self.getObject = self.get_object
        self.putFile = self.put_file

    def get_object(self, bucket, key, **kwargs):
        if key not in self.files:
            return SimpleNamespace(status=404)
        return SimpleNamespace(status=200, body=SimpleNamespace(buffer=self.files[key]))

    def put_file(self, bucket, key, filename):
        if key == self.fail_on:
            return SimpleNamespace(status=503)
        self.files[key] = Path(filename).read_text()
        self.writes.append((key, self.files[key]))
        return SimpleNamespace(status=200)


class ReportTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.storage = Storage()
        self.root = "agent-dx/debug-ut/631/run1/"
        for suite in report.SUITES:
            data = dict(status="0", run_id="run1", suite=suite, commit="head")
            self.storage.files[self.root + suite + "/ut_result.json"] = json.dumps(data)

    def test_summary_and_gate(self):
        key = self.root + "afs/ut_result.json"
        for mode in ("success", "missing", "failed", "stale", "wrong_commit", "wrong_suite"):
            with self.subTest(mode=mode):
                marker = dict(status="0", run_id="run1", suite="afs", commit="head")
                marker.update({"failed": {"status": "101"}, "stale": {"run_id": "run0"},
                               "wrong_commit": {"commit": "previous"}, "wrong_suite": {"suite": "execd"}}.get(mode, {}))
                self.storage.files[key] = json.dumps(marker)
                if mode == "missing":
                    del self.storage.files[key]
                expected = int(mode != "success")
                self.storage.writes.clear()
                code = summary.collect(self.storage, "bucket", "631", "run1", "head", self.folder, fetch)
                self.assertEqual(code, expected)
                self.assertEqual(self.storage.writes[-1][0], "agent-dx/debug-ut/631/ut_result.json")
                result = json.loads(self.storage.files[self.root + "ut_result.json"])
                self.assertEqual(result["status"], str(expected))
                self.assertEqual(gate.verdict(result, "run1", "head")[0], not expected)

    def test_stale_incomplete_duplicate_and_inconsistent_success(self):
        rows = [dict(suite=suite, status="PASS", commit="head") for suite in report.SUITES]
        good = dict(status="0", run_id="run1", commit="head", same_commit=True, results=rows)
        for change in (dict(run_id="old"), dict(commit="old"), dict(same_commit=False),
                       dict(results=rows[1:]), dict(results=rows[1:] + [rows[-1]]),
                       dict(results=rows[1:] + [dict(rows[0], status="FAILED")])):
            with self.subTest(change=change):
                self.assertFalse(gate.verdict({**good, **change}, "run1", "head")[0])

    def test_gate_fails_closed_during_partial_upload(self):
        prefix = "agent-dx/ut/631/"
        self.storage.fail_on = prefix + "unit_test_report.html"
        with self.assertRaises(RuntimeError):
            gate.upload_gate(self.storage, prefix, self.folder, "page", dict(status="0", reason="pass"))
        self.assertEqual(json.loads(self.storage.files[prefix + "ut_result.json"])["status"], "1")
        self.assertFalse((self.folder / "exit-status").exists())

    def test_component_publishes_marker_last_and_checks_external_status(self):
        marker = dict(suite="afs", run_id="run1", commit="head", status="0")
        (self.folder / "ut_result.json").write_text(json.dumps(marker))
        for name in ("ut.log", "ut.json", "unit_test_report.html"):
            (self.folder / name).write_text("sample")
        with self.assertRaises(ValueError):
            publish.upload_component(self.storage, "bucket", self.folder, "631", dict(marker, status="101"))
        with self.assertRaises(ValueError):
            publish.upload_component(self.storage, "bucket", self.folder, "631", dict(marker, commit="previous"))
        self.assertFalse(self.storage.writes)
        publish.upload_component(self.storage, "bucket", self.folder, "631", marker)
        self.assertEqual(self.storage.writes[-1][0], self.root + "afs/ut_result.json")

    def test_mismatched_checkout_failure_retains_diagnostics(self):
        marker = dict(suite="afs", run_id="run1", commit="other", status="2")
        (self.folder / "ut_result.json").write_text(json.dumps(marker))
        publish.upload_component(self.storage, "bucket", self.folder, "631", dict(marker, commit="head"))
        self.assertEqual(json.loads(self.storage.writes[-1][1]), marker)

    def test_component_rejects_linked_artifacts(self):
        marker = dict(suite="afs", run_id="run1", commit="head", status="0")
        (self.folder / "ut_result.json").write_text(json.dumps(marker))
        (self.folder / "ut.log").symlink_to(Path(__file__))
        with self.assertRaises(ValueError):
            publish.upload_component(self.storage, "bucket", self.folder, "631", marker)
        self.assertFalse(self.storage.writes)

    def test_unavailable_log_does_not_change_result(self):
        def unavailable(url, tail=False):
            raise OSError("unavailable")

        rows = [dict(suite="afs", status="FAILED", detail="Missing result", commit="")]
        report.enrich_rows(rows, "https://example.invalid/", "run1", unavailable)
        self.assertEqual(rows[0]["status"], "FAILED")
        self.assertIn("不可用", rows[0]["error_excerpt"])

    def test_failure_excerpt_escaped(self):
        rows = [dict(suite="afs", commit="head", status="FAILED", detail="exit=101")]
        report.enrich_rows(rows, "https://example.invalid/", "run1", fetch)
        page = report.render_report("631", "run1", "head", rows, False, "failed")
        self.assertIn("src/lib.rs:8", page)
        self.assertIn("&lt;value&gt;", page)
        self.assertIn('class="failed">1 Failed', page)
        self.assertEqual(rows[0]["failed_tests"], ["upload"])


def fetch(url, tail=False):
    if tail:
        return "test upload ... FAILED\nthread 'upload' panicked at src/lib.rs:8:\n<value>"
    return "{}"

"""Summary rendering uses the validated comparison and the explicit budget scope."""

from pathlib import Path
import sys
import unittest

sys.path.append(str(Path(__file__).resolve().parents[1]))
from tools import ownerfs_report
from tools.ownerfs_compare import compare
from tools.ownerfs_samples import expected_metrics

OPEN = "bind.w1.first.open.p95_ns"


def example(budget=None):
    suffixes = ("publish.total_ns", "first.total_ns", "repeat.total_ns", "first.open.p95_ns", "publish.fsync.p95_ns")
    names = ["bind.w1." + suffix for suffix in suffixes]
    names.extend("bind.large." + phase for phase in ("write.synced_ns", "first.complete_ns", "repeat.complete_ns"))
    rows = []
    for pair in (1, 2, 3):
        for arm in (("new", "old") if pair == 2 else ("old", "new")):
            metrics = dict.fromkeys(names, 100000000 if arm == "old" else 200000000)
            if pair == 2 and arm == "new":
                metrics["bind.w1.first.total_ns"] = 300000000
            rows.append({"pair": pair, "arm": arm, "metrics": metrics})
    summary = compare(rows, names, pairs=3)
    gate = None
    if budget is not None:
        inputs = []
        for row in rows:
            inputs.append(dict(row, metrics={OPEN: row["metrics"][OPEN]}))
        gate = compare(inputs, [OPEN], pairs=3, budget_pct=budget)
    products = {}
    for label, seed in (("old", "a"), ("new", "b")):
        products[label] = {"commit": seed * 40, "target": "aarch64-unknown-linux-gnu",
                           "binaries": {"afs-node": seed * 64, "afs-meta": seed * 64}}
    return {"parameters": {"files": 64, "workers": [1], "size": 1048576, "request": 4096, "paths": ["bind"],
                           "extended_seconds": 0, "watch": [OPEN] if gate else []},
            "versions": products, "rows": rows, "comparison": summary, "gate": gate,
            "status": gate["status"] if gate else summary["status"]}


class OwnerFsReportTests(unittest.TestCase):
    def test_measurement_keeps_latency_direction_and_marks_noise(self):
        text = ownerfs_report.render(example())
        for item in ("MEASURED", "仅测量", "100 → 200", "+100.0%", "10 → 5", "MiB/s", "波动", "result.json"):
            self.assertIn(item, text)
        self.assertNotIn("REGRESSION", text)
        self.assertNotIn("扩展负载", text)

    def test_budget_applies_only_to_the_watched_subset(self):
        text = ownerfs_report.render(example(20))
        for item in ("REGRESSION", "20%", OPEN, "1 项"):
            self.assertIn(item, text)
        self.assertNotIn("全部指标", text)

    def test_explicit_budget_exposes_uncertainty_for_noisy_metrics(self):
        report = example()
        names = set(report["comparison"]["metrics"])
        gate = compare(report["rows"], names, pairs=3, budget_pct=100)
        report.update(status=gate["status"], gate=gate)
        text = ownerfs_report.render(report)
        for token in ("INCONCLUSIVE", "1 项波动大", "†", "全部指标"):
            self.assertIn(token, text)
        self.assertNotIn("稳定超预算", text)

    def test_bidirectional_and_optional_project_columns_use_negotiated_protocol(self):
        report = example()
        params = dict(report["parameters"], paths=["nfs", "remote-fuse"], workers=[1, 4], extended_seconds=10)
        names = expected_metrics(params)
        for row in report["rows"]:
            row["paths"] = {"nfs": {"mount": {"options": "rw,vers=4.1,hard"}}}
            row["metrics"] = dict.fromkeys(names, 1000000)
        report.update(parameters=params, comparison=compare(report["rows"], names, pairs=3))
        text = ownerfs_report.render(report)
        for token in ("vers=4.1", "nfs.from-home / 4", "nfs.to-home / 1", "remote-fuse.to-home / 4",
                      "扩展负载", "负载中保存 P95"):
            self.assertIn(token, text)
        self.assertNotIn("可疑慢项", text)

    def test_failed_run_cannot_publish_a_successful_table(self):
        report = example()
        report["status"] = "FAILED"
        text = ownerfs_report.render(report)
        self.assertIn("FAILED", text)
        self.assertNotIn("100 → 200", text)

    def test_missing_key_never_becomes_zero_latency(self):
        report = example()
        del report["comparison"]["metrics"][OPEN]
        with self.assertRaisesRegex(ValueError, OPEN):
            ownerfs_report.render(report)

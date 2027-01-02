"""Controller receipts for OwnerFs version comparisons, including release-blocking counterexamples."""

from copy import deepcopy
import hashlib
import json
import signal
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.append(str(Path(__file__).resolve().parents[1]))
from fixtures.common import Blocked
from fixtures.worker import Worker
from tools import ownerfs_paths, ownerfs_perf as perf, ownerfs_samples as samples

WATCH = "bind.w1.first.open.p95_ns"
ARGS = dict(paths=("bind",), workers=(1,), files=32, size=4096, request=4096, budget_pct=15, watch=(WATCH,))


def identity(digit):
    return {"commit": digit * 40, "profile": "release", "binaries": {"afs-node": digit * 64, "afs-meta": digit * 64},
            "target": "aarch64-unknown-linux-gnu"}


def receipt(arm, version, number):
    raw = {}
    target = "bind.w1"
    digest = samples.small_digest(target, 32)
    for phase, operations in samples.PHASES.items():
        action = phase if phase in ("publish", "remove") else "verify"
        values = {}
        for name in operations:
            p95 = 20 if name == "open" and arm == "new" else 10
            values[name] = dict(count=32, p50_ns=6, p95_ns=p95, p99_ns=22)
        raw[f"{target}.{phase}"] = dict(action=action, generation=target, workers=1, files=32, operations=values,
                                       sha256=digest, total_ns=2000, list_ns=25)
    for phase in ("write", "first", "repeat"):
        raw["bind.large." + phase] = dict(
            operation="write" if phase == "write" else "read", bytes=4096, request_bytes=4096,
            sha256=hashlib.sha256(b"w" * 4096).hexdigest(), payload_calls=1,
            validation_read_bytes_outside_timing=4096 if phase == "write" else 0,
            measurement=dict(delivery_ns=12, data_sync_or_read_verified_ns=18, complete_ns=21),
        )
    mount = {"target": "/bind", "options": "rw,nosuid,nodev", "fstype": "ext4"}
    processes = {}
    for role in "MAB":
        binary = "afs-meta" if role == "M" else "afs-node"
        processes[role] = dict(commit=version["commit"], sha256=version["binaries"][binary], pid=123)
    return dict(pair=number, arm=arm, hosts={"A": "guest-a"}, paths={"bind": dict(role="A", path="/bind", mount=mount)},
                verified=True, cleanup="PASS", challenge=f"probe-{number}-{arm}", running=processes,
                samples=raw, metrics=samples.timings_from(raw, perf.options(**ARGS)))


def example():
    versions = perf.versions(identity("1"), identity("2"))
    rows = []
    for number, arms in enumerate((("old", "new"), ("new", "old"), ("old", "new")), 1):
        for arm in arms:
            rows.append(receipt(arm, versions[arm], number))
    report = dict(case=perf.CASE.id, versions=versions, parameters=perf.options(**ARGS), rows=rows, cleanup_errors=[])
    report["comparison"], report["gate"] = perf.summarize(report)
    report["status"] = report["gate"]["status"]
    return report


class ControllerTests(unittest.TestCase):
    def test_stable_regression_cannot_be_reported_as_passing(self):
        report = example()
        self.assertEqual(report["status"], "REGRESSION")
        self.assertEqual(set(report["gate"]["metrics"]), {WATCH})
        perf.validate_report(report, identity("1"), identity("2"), **ARGS)
        report["status"] = "WITHIN_BUDGET"
        with self.assertRaisesRegex(ValueError, "verdict"):
            perf.validate_report(report, identity("1"), identity("2"), **ARGS)

    def test_missing_phases_wrong_content_wrong_identity_and_cleanup_are_rejected(self):
        valid = example()
        changes = (
            lambda r: r["rows"].pop(),
            lambda r: r["rows"][0].update(cleanup="FAIL"),
            lambda r: r["rows"][0]["running"]["B"].update(sha256="0" * 64),
            lambda r: r["rows"][0]["hosts"].update(A="wrong"),
            lambda r: r["rows"][0]["paths"]["bind"]["mount"].update(fstype="fuse"),
            lambda r: r["rows"][0]["samples"].pop("bind.large.repeat"),
            lambda r: r["rows"][0]["samples"]["bind.w1.first"].update(sha256="0" * 64),
            lambda r: r["rows"][0]["samples"]["bind.large.first"].update(payload_calls=0),
            lambda r: r["rows"][0]["metrics"].update({WATCH: 123}),
            lambda r: r["rows"][0].update(challenge=r["rows"][1]["challenge"]),
            lambda r: r.update(cleanup_errors=["mount"]),
        )
        for index, change in enumerate(changes):
            with self.subTest(index=index):
                report = deepcopy(valid)
                change(report)
                with self.assertRaises((ValueError, KeyError)):
                    perf.validate_report(report, identity("1"), identity("2"), **ARGS)

    def test_wrong_or_unqualified_inputs(self):
        for args in (dict(watch=(WATCH,)), dict(watch=("typo",), budget_pct=15),
                     dict(paths=("invalid",)), dict(pairs=2), dict(workers=(1, 1))):
            with self.assertRaises(ValueError):
                perf.options(**args)
        with self.assertRaisesRegex(ValueError, "profile"):
            perf.versions(dict(identity("1"), profile=None), dict(identity("2"), profile=None))
        for new in (identity("1"), dict(identity("2"), dirty=True), dict(identity("2"), profile="other"),
                    dict(identity("2"), binaries=identity("1")["binaries"])):
            with self.assertRaises(ValueError):
                perf.versions(identity("1"), new)

    def test_nfs_client_cannot_fall_back_to_another_export_or_local_directory(self):
        with self.assertRaises(Blocked):
            ownerfs_paths.nfs_site({})
        site = {"mount": "/b", "source": "10.0.0.1:/", "version": "4.1"}
        mount = {"target": "/b", "source": site["source"], "fstype": "nfs4", "options": "rw,vers=4.1"}
        ownerfs_paths.check_mount("nfs", "/b/tree", mount, site)
        for wrong in (dict(mount, options="rw,vers=4.2"), dict(mount, target="/"), dict(mount, fstype="ext4"),
                      dict(mount, source="10.0.0.2:/")):
            with self.assertRaises(ValueError):
                ownerfs_paths.check_mount("nfs", "/b/tree", wrong, site)

    def test_interruption_retires_cluster_and_keeps_completed_sample(self):
        def interrupt(_cluster, _identity, _params, row):
            row["samples"] = {"bind.w1.publish": {"total_ns": 42}}
            perf.interrupted(signal.SIGTERM, None)

        with tempfile.TemporaryDirectory() as tmp, patch.object(perf, "Cluster") as factory, \
                patch.object(perf, "artifact_pair", return_value=(identity("1"), identity("2"))), \
                patch.object(perf, "arm_config", return_value={}), patch.object(perf, "collect", side_effect=interrupt):
            output = Path(tmp) / "report"
            factory.return_value.cleanup.return_value = {"status": "PASS", "errors": []}
            with self.assertRaises(InterruptedError):
                perf.exercise({"kind": "multivm", "uid": 1000, "gid": 1000}, Path(tmp), Path(tmp), output, **ARGS)
            factory.return_value.cleanup.assert_called_once_with(discard_sample=False)
            result = json.loads((output / "result.json").read_text())
            self.assertEqual(result["status"], "FAILED")
            first, = result["rows"]
            self.assertEqual(first["cleanup"], "PASS")
            self.assertEqual(first["samples"]["bind.w1.publish"]["total_ns"], 42)
            self.assertFalse((output / "report.md").exists())

    def test_retire_sample_requires_the_original_idle_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            token = "afs-test-" + "a" * 32
            root = Path(tmp).resolve() / token / "b001b001b001"
            root.mkdir(parents=True)
            marker = root / ".afs-test-owner"
            marker.write_text(token)
            worker = Worker.__new__(Worker)
            worker.root = root
            worker.root_identity = root.stat()
            worker.processes = {}
            worker.dispatch = Mock(return_value={"mounts": ["active"]})
            with self.assertRaises(RuntimeError):
                worker.discard_sample(token)
            worker.dispatch.return_value = {"mounts": []}
            with self.assertRaises(ValueError):
                worker.discard_sample("wrong")
            moved = root.with_name("original")
            root.rename(moved)
            root.mkdir()
            marker.write_text(token)
            with self.assertRaises(ValueError):
                worker.discard_sample(token)
            marker.unlink()
            root.rmdir()
            moved.rename(root)
            worker.discard_sample(token)
            self.assertFalse(root.exists())

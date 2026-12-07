# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0
"""Offline checks for scoring boundaries and lifecycle permit ownership."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time
import unittest

from create_throughput import Settings, Workload, distribution, summarize


class Handle:
    def __init__(self, name):
        self.id = "default-" + name

    @staticmethod
    def close():
        return None


class Client:
    def __init__(self, fail_create=False, fail_delete=False):
        self.fail_create = fail_create
        self.fail_delete = fail_delete
        self.lock = threading.Lock()
        self.creates = 0
        self.deletes = 0

    def create(self, name):
        with self.lock:
            self.creates += 1
        if self.fail_create:
            raise RuntimeError("synthetic_create_failure")
        time.sleep(0.001)
        return Handle(name)

    def delete(self, environment_id):
        with self.lock:
            self.deletes += 1
        if self.fail_delete:
            raise RuntimeError("synthetic_delete_failure")


class BenchmarkTests(unittest.TestCase):
    def run_case(self, output, client):
        settings = Settings(2, 0.03, output / "p0", warmup=0)
        start = Workload(settings, client, threading.Event()).run(time.monotonic)
        return summarize(output, [2], start, settings.seconds)

    def test_successful_pipeline_drains(self):
        with TemporaryDirectory() as directory:
            client = Client()
            result = self.run_case(Path(directory), client)
            self.assertGreater(result["successful_running"], 0)
            self.assertEqual(client.creates, client.deletes)
            self.assertEqual(result["requires_reconciliation"], [])
            self.assertEqual(result["errors_including_warmup_and_drain"], {"create": 0, "delete": 0, "close": 0})

    def test_failed_creates_keep_their_lifecycle_permits(self):
        with TemporaryDirectory() as directory:
            client = Client(fail_create=True)
            result = self.run_case(Path(directory), client)
            self.assertEqual(client.creates, 4)
            self.assertEqual(client.deletes, 4)
            self.assertEqual(result["successful_running"], 0)
            self.assertEqual(len(result["requires_reconciliation"]), 4)

    def test_failed_deletes_keep_their_lifecycle_permits(self):
        with TemporaryDirectory() as directory:
            client = Client(fail_delete=True)
            result = self.run_case(Path(directory), client)
            self.assertEqual(client.creates, 4)
            self.assertEqual(result["errors_including_warmup_and_drain"]["delete"], 4)
            self.assertEqual(len(result["requires_reconciliation"]), 4)

    def test_warmup_failure_prevents_scoring(self):
        with TemporaryDirectory() as directory:
            settings = Settings(1, 0.01, Path(directory) / "p0")
            workload = Workload(settings, Client(fail_create=True), threading.Event())
            with self.assertRaisesRegex(RuntimeError, "warmup_failed"):
                workload.run(time.monotonic)

    def test_scoring_excludes_warmup_and_end_boundary_but_keeps_delete_tail(self):
        with TemporaryDirectory() as directory:
            output = Path(directory)
            (output / "p0").mkdir()
            events = []
            for number, finished, warmup in [(1, 9.0, True), (2, 10.0, False), (3, 11.0, False)]:
                events.append({"event": "admitted", "id": str(number), "warmup": warmup})
                events.append(
                    {
                        "event": "finished",
                        "id": str(number),
                        "warmup": warmup,
                        "create_finished": finished,
                        "create_ms": 2.0,
                        "delete_ms": 1500.0,
                        "create_error": "",
                        "delete_error": "",
                        "close_error": "",
                    }
                )
            (output / "p0/events.jsonl").write_text("\n".join(json.dumps(row) for row in events), encoding="utf-8")
            result = summarize(output, [1], 10.0, 1.0)
            self.assertEqual(result["qps"], 1.0)
            self.assertEqual(result["scored_create_ms"]["count"], 1)
            self.assertEqual(result["scored_cohort_delete_ms"]["mean"], 1500.0)
            self.assertEqual(result["all_admitted_create_ms"]["count"], 2)

    def test_empty_and_nearest_rank_distributions(self):
        self.assertIsNone(distribution([])["mean"])
        self.assertEqual(distribution(range(1, 101)), {"count": 100, "mean": 50.5, "p95": 95, "p99": 99})


if __name__ == "__main__":
    unittest.main()

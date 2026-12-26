"""Offline controls for paired OwnerFs latency measurements."""

import json
import math
from pathlib import Path
import sys
import unittest

sys.path.append(str(Path(__file__).resolve().parents[1]))
from tools.ownerfs_compare import compare

OPEN = "remote.open.p95_ns"
SYNC = "home.fsync.p50_ns"


def measurements(old, new):
    rows = []
    for pair, (baseline, candidate) in enumerate(zip(old, new), start=1):
        arms = [("old", baseline), ("new", candidate)]
        if pair % 2 == 0:
            arms.reverse()
        for arm, value in arms:
            rows.append({"pair": pair, "arm": arm, "metrics": {OPEN: value}})
    return rows


class OwnerFsCompareTests(unittest.TestCase):
    def test_measurement_reports_disjoint_slowdown_without_budget(self):
        rows = measurements([100, 102, 101], [120, 124, 122])
        report = compare(rows, {OPEN}, pairs=3)
        self.assertEqual(report["status"], "MEASURED")
        self.assertEqual(report["suspected_slowdowns"], [OPEN])
        metric = report["metrics"][OPEN]
        self.assertEqual(metric["old_values"], [100, 102, 101])
        self.assertEqual(metric["new_values"], [120, 124, 122])
        self.assertEqual(metric["old_median"], 101)
        self.assertEqual(metric["new_median"], 122)
        self.assertAlmostEqual(metric["delta_pct"], 2100 / 101)
        self.assertEqual(metric["old_spread_pct"], 2)
        self.assertAlmostEqual(metric["new_spread_pct"], 400 / 120)
        self.assertTrue(metric["stable"])
        self.assertEqual(metric["status"], "MEASURED")
        json.dumps(report, allow_nan=False)

    def test_overlap_is_not_a_disjoint_slowdown_even_when_each_pair_is_slower(self):
        rows = measurements([100, 105, 110], [110, 115, 120])
        report = compare(rows, {OPEN}, pairs=3)
        self.assertEqual(report["suspected_slowdowns"], [])
        self.assertFalse(report["metrics"][OPEN]["suspected_slowdown"])

    def test_exact_limits_and_even_median_are_inclusive(self):
        rows = measurements([100, 100, 100, 110], [110, 110, 110, 121])
        report = compare(rows, {OPEN}, pairs=4, budget_pct=10)
        self.assertEqual(report["status"], "WITHIN_BUDGET")
        self.assertEqual(report["metrics"][OPEN]["delta_pct"], 10)
        rows = measurements([100, 101, 102, 103], [90, 91, 92, 93])
        metric = compare(rows, {OPEN}, pairs=4, budget_pct=0)["metrics"][OPEN]
        self.assertEqual(metric["old_median"], 101.5)
        self.assertEqual(metric["new_median"], 91.5)
        self.assertLess(metric["delta_pct"], 0)
        self.assertEqual(metric["status"], "WITHIN_BUDGET")

    def test_noise_on_either_arm_never_clears_a_budget(self):
        for old, new in (([100, 150, 100], [100] * 3), ([100] * 3, [110, 150, 130])):
            with self.subTest(old=old, new=new):
                rows = measurements(old, new)
                report = compare(rows, {OPEN}, pairs=3, budget_pct=10)
                self.assertEqual(report["status"], "INCONCLUSIVE")
                self.assertFalse(report["metrics"][OPEN]["stable"])
                self.assertEqual(compare(rows, {OPEN}, pairs=3)["status"], "MEASURED")

    def test_regression_outweighs_noise_on_another_metric(self):
        rows = measurements([100, 100, 148], [50] * 3)
        for row in rows:
            row["metrics"][SYNC] = 10 if row["arm"] == "old" else 11
        report = compare(rows, {OPEN, SYNC}, pairs=3, budget_pct=9.99)
        self.assertEqual(report["status"], "REGRESSION")
        self.assertEqual(report["metrics"][OPEN]["status"], "INCONCLUSIVE")
        self.assertEqual(report["metrics"][SYNC]["status"], "REGRESSION")

    def test_missing_duplicate_or_wrong_order_rows_are_rejected(self):
        rows = measurements([100] * 3, [102] * 3)
        reversed_second = rows[:2] + rows[2:4][::-1] + rows[4:]
        bad_lists = (rows[:-1], rows + rows[:1], rows[1:3] + rows[:1] + rows[3:], reversed_second,
                     rows[:2] + rows[:2] + rows[4:], rows[:-1] + [rows[-2]])
        for bad in bad_lists:
            with self.subTest(rows=bad), self.assertRaises(ValueError):
                compare(bad, {OPEN}, pairs=3)
        for change in ({"pair": True}, {"pair": 1.0}, {"arm": "baseline"}, {"metrics": None}, {"metrics": {}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare([dict(rows[0], **change), *rows[1:]], {OPEN}, pairs=3)

    def test_expected_set_cannot_be_inferred_from_incomplete_measurements(self):
        rows = measurements([1] * 3, [2] * 3)
        for expected in ({OPEN, SYNC}, set(), [OPEN, OPEN], [None], OPEN, [" "]):
            with self.subTest(expected=expected), self.assertRaises(ValueError):
                compare(rows, expected, pairs=3)
        rows[-1]["metrics"][SYNC] = 3
        with self.assertRaises(ValueError):
            compare(rows, {OPEN}, pairs=3)

    def test_invalid_samples_or_limits_are_rejected(self):
        rows = measurements([1] * 3, [2] * 3)
        for value in (True, "1", -1, math.inf, -math.inf, math.nan):
            for name in ("budget_pct", "spread_pct"):
                with self.subTest(value=value, name=name), self.assertRaises(ValueError):
                    compare(rows, {OPEN}, pairs=3, **{name: value})
        for value in (True, 0, "1", -1, math.inf, -math.inf, math.nan, None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                compare(measurements([1] * 3, [1, value, 1]), {OPEN}, pairs=3)
        for pairs in (True, 2, 3.0, None):
            with self.subTest(pairs=pairs), self.assertRaises(ValueError):
                compare(rows[:4] if pairs == 2 else rows, {OPEN}, pairs=pairs)

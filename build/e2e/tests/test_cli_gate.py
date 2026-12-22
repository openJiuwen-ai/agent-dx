"""G02: an absent, skipped, duplicate or failed installed CLI check cannot pass."""
import importlib.util
import json
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("driver", Path(__file__).resolve().parents[1] / "run.py")
driver = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(driver)


class CliGateTests(unittest.TestCase):
    def test_cli_results_required(self):
        complete = [{"id": name, "status": "passed"} for name in driver.CLI_CASES]
        driver.check_cli_cases(complete)
        for invalid in [[], complete[1:], complete + complete[:1]]:
            with self.assertRaises(ValueError):
                driver.check_cli_cases(invalid)
        for status in ("skipped", "failed"):
            items = [*complete[1:], dict(complete[0], status=status)]
            with self.assertRaises(ValueError):
                driver.check_cli_cases(driver.sdk_subcases_from_output(json.dumps({"cases": items})))

    def test_cleanup_must_pass(self):
        self.assertEqual(driver.finish_report(None, ["leftover"], ["data-plane"], ("data-plane",))["status"],
                         "failed")

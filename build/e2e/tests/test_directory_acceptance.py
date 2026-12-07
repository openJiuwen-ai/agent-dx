"""Acceptance failures must still reject bad results under Python optimization."""

import os
from pathlib import Path
import subprocess
import sys
import textwrap
import unittest

sys.path.append(str(Path(__file__).resolve().parents[1]))
import directory_process_scale as directory_driver


class DirectoryAcceptanceTests(unittest.TestCase):
    def run_optimized(self, program):
        result = subprocess.run(
            [sys.executable, '-O', '-c', textwrap.dedent(program)],
            env={**os.environ, 'PYTHONPATH': str(Path(__file__).resolve().parents[1])},
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_directory_validation_rejects_incomplete_results_under_optimization(self):
        self.run_optimized('''
            import asyncio
            import json
            from unittest.mock import patch
            import directory_process_scale as driver

            async def page(port, path):
                return 200, json.dumps({'items': [], 'nextPageToken': ''}).encode()

            with patch.object(driver, 'http', page):
                try:
                    asyncio.run(driver.validate(1, 100000))
                except AssertionError:
                    pass
                else:
                    raise RuntimeError('an empty directory passed acceptance')
        ''')

    def test_sdk_summary_rejects_failed_calls_under_optimization(self):
        self.run_optimized('''
            from pathlib import Path
            import tempfile
            import directory_sdk_reads as driver

            rows = [
                {'api': index, 'success': False, 'start': 1, 'end': 2,
                 'scheduled': 1, 'attempts': [{'status': 503}]}
                for index in range(3)
            ]
            with tempfile.TemporaryDirectory() as output:
                try:
                    driver.summarize(rows, Path(output))
                except AssertionError:
                    pass
                else:
                    raise RuntimeError('failed SDK calls passed acceptance')
        ''')

    def test_cross_boundary_failure_is_counted_without_failing_the_steady_phase(self):
        phase = {'name': 'steady-2', 'start': 1, 'end': 10}
        complete = {'api': 0, 'endpoint': 'list', 'scheduled': 2, 'start': 2, 'end': 3, 'status': 200}
        crossing = {**complete, 'scheduled': 9, 'start': 9.9, 'end': 10.1, 'status': 503}
        summary = directory_driver.summarize_http([complete, crossing], phase, 0, 'list')
        self.assertEqual(summary['statuses'], {200: 1, 503: 1})
        self.assertEqual(summary['completed_within_phase_statuses'], {200: 1})
        self.assertEqual(summary['cross_boundary_requests'], 1)

    def test_failure_completed_inside_steady_phase_still_fails_acceptance(self):
        phase = {'name': 'steady-2', 'start': 1, 'end': 10}
        failure = {'api': 0, 'endpoint': 'list', 'scheduled': 2, 'start': 2, 'end': 3, 'status': 503}
        with self.assertRaises(AssertionError):
            directory_driver.summarize_http([failure], phase, 0, 'list')

    def test_empty_steady_phase_does_not_count_as_success(self):
        phase = {'name': 'steady-2', 'start': 1, 'end': 10}
        with self.assertRaises(AssertionError):
            directory_driver.summarize_http([], phase, 0, 'list')


if __name__ == '__main__':
    unittest.main()

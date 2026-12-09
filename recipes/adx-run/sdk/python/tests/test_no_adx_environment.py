"""The SDK must never pull in the platform client package."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))


class NoPlatformDependencyTests(unittest.TestCase):
    def test_import_does_not_pull_adx_environment(self):
        import adx_run  # noqa: F401

        self.assertNotIn("adx_environment", sys.modules)

    def test_package_sources_do_not_reference_adx_environment(self):
        source_root = Path(__file__).resolve().parents[1] / "src" / "adx_run"
        for module in source_root.glob("*.py"):
            with self.subTest(module=module.name):
                text = module.read_text(encoding="utf-8")
                self.assertNotIn("adx_environment", text)


if __name__ == "__main__":
    unittest.main()

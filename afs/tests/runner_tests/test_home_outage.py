"""A healthy probe must observe the file access failure itself."""

import errno
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1]), *sys.path]):
    from suites.operations import check_home_error


class HomeOutageTests(unittest.TestCase):
    def test_only_a_real_unavailable_home_is_accepted(self):
        for mode in ("ownerfs", "dfs"):
            check_home_error(mode, {"operation": "open", "errno": errno.EHOSTUNREACH})
            for error in (0, errno.EACCES, errno.ENOENT, errno.EINVAL):
                with self.subTest(mode=mode, error=error), self.assertRaises(AssertionError):
                    check_home_error(mode, {"operation": "read", "errno": error})
            with self.assertRaises(AssertionError):
                check_home_error(mode, {"operation": "startup", "errno": errno.EHOSTUNREACH})

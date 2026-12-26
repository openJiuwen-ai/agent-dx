"""Per-name outcomes and final contents of DFS create races."""

from pathlib import Path
import sys
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1]), *sys.path]):
    from suites.dfs import test_posix_boundary as posix


class CreationRaceTests(unittest.TestCase):
    def test_exclusive_creation_rejects_offsetting_double_wins_and_double_losses(self):
        names = ["x-0000", "x-0001"]
        results = {"A": ["created", "EEXIST"], "B": ["EEXIST", "created"]}
        files = {"x-0000": "a", "x-0001": "b"}
        posix.check_creation_race(names, results, files, exclusive=True)
        results["B"].reverse()
        with self.assertRaisesRegex(AssertionError, "x-0000"):
            posix.check_creation_race(names, results, files, exclusive=True)

    def test_wrong_winner_or_wrong_name_cannot_pass(self):
        names = ["x-0000"]
        results = {"A": ["EEXIST"], "B": ["created"]}
        for files in ({"x-0000": "a"}, {"x-0000": "bb"}, {"x-0001": "b"}):
            with self.subTest(files=files), self.assertRaises(AssertionError):
                posix.check_creation_race(names, results, files, exclusive=True)

    def test_plain_creation_requires_both_tags_in_either_order(self):
        names = ["p-0000"]
        results = {"A": ["ok"], "B": ["ok"]}
        for body in ("ab", "ba"):
            posix.check_creation_race(names, results, {"p-0000": body}, exclusive=False)
        for body in ("", "a", "aa", "abb"):
            with self.subTest(body=body), self.assertRaises(AssertionError):
                posix.check_creation_race(names, results, {"p-0000": body}, exclusive=False)

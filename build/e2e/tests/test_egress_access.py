import importlib.util
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

spec = importlib.util.spec_from_file_location("egress_ready", Path(__file__).resolve().parents[1] / "egress_ready.py")
ready = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ready)
wait_for_access = ready.wait_for_access


def node(name, status=0, version=None):
    return SimpleNamespace(id=name, status=status, labels={"ADX_INLINE_ACCESS": version} if version else {})


class AccessReadinessTest(unittest.TestCase):
    def test_requires_both_conditions_on_one_node(self):
        for nodes in ([], [node("old", version="v0")], [node("ready"), node("draining", 1, "v1")]):
            with self.subTest(nodes=nodes), self.assertRaisesRegex(TimeoutError, "ADX_INLINE_ACCESS=v1"):
                wait_for_access(Mock(return_value=nodes), timeout=0)

    def test_waits_for_registration(self):
        query = Mock(side_effect=[[], [node("plain"), node("enabled", version="v1")]])
        self.assertEqual(wait_for_access(query, interval=0), "enabled")

    def test_negative_fixture_must_be_schedulable_and_isolated(self):
        self.assertEqual(wait_for_access(lambda: [node("plain")], unsupported=True), "plain")
        for nodes in ([], [node("busy", 1)], [node("enabled", version="v1")], [node("a"), node("b")]):
            with self.subTest(nodes=nodes), self.assertRaises(TimeoutError):
                wait_for_access(Mock(return_value=nodes), timeout=0, unsupported=True)

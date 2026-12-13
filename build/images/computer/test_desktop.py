"""Pure contract regressions. No display, network or browser needed."""

import unittest

from protocol import Geometry, Invalid, check_action, Journal


class ProtocolTest(unittest.TestCase):
    def test_coordinates(self):
        frame = Geometry({"maxSide": 640})
        self.assertEqual(frame.point(320, 200), (640, 400))
        self.assertEqual(frame.point(639, 399), (1278, 798))
        region = Geometry({"region": [800, 300, 480, 500], "maxSide": 250})
        self.assertEqual(region.point(100, 200), (1000, 700))
        self.assertEqual(Geometry({"maxSide": 4096}).size, (1280, 800))
        self.assertEqual(Geometry({"region": [1279, 799, 1, 1]}).point(0, 0), (1279, 799))
        for x in [-1, 640, 1.2, False, "3"]:
            with self.assertRaises(Invalid):
                frame.point(x, 10)
        with self.assertRaises(Invalid):
            Geometry({"region": [1279, 799, 10, 10]})

    def test_unsafe_requests(self):
        for step in [
            {"type": "key", "key": "ctrl+v;cmd"},
            {"type": "click", "x": 1, "y": 0, "button": "4"},
            {"type": "drag", "x": 0, "y": 0, "toX": 1280, "toY": 3},
            {"type": "scroll", "delta": 0},
            {"type": "type", "text": "test\0bad"},
            {"type": "wait", "ms": 50000},
            {"type": "wait", "ms": 5, "shell": "ls"},
            {"type": "exec"},
        ]:
            with self.assertRaises(Invalid):
                check_action(Geometry({}), step)

    def test_replay(self):
        journal = Journal()
        request = {"id": "one", "actions": [{"type": "click", "x": 1, "y": 2}]}
        self.assertIsNone(journal.lookup(request))
        journal.record(request, {"status": "unknown"})
        self.assertEqual(journal.lookup(request), {"status": "unknown"})
        with self.assertRaises(Invalid):
            journal.lookup({"id": "one", "actions": []})


if __name__ == "__main__":
    unittest.main()

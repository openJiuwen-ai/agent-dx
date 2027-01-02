"""Qualify LF06's fault injection and read verdicts independently of Linux FUSE."""

import errno
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

TESTS = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(TESTS / "faults"), str(TESTS), *sys.path]):
    import bad_replica_read as probe
    from fixtures.common import Blocked, Case
    from fixtures.multivm import Cluster


class BadReplicaTests(unittest.TestCase):
    def test_fault_harness_owns_startup_but_still_requires_verified_binaries(self):
        config = json.loads((TESTS / "fixtures/singlevm.example.json").read_text())
        case = Case("dfs.fault.bad_replica_never_delivered", ("local-fault",), "dfs", (), None)
        with tempfile.TemporaryDirectory() as tmp:
            cluster = Cluster(config, Path(tmp), Path(tmp), case, "afs-test-staging")
            cluster.channels = {"guest": Mock()}
            cluster.connect = Mock(return_value={})
            cluster.inputs = Mock(return_value={"binaries": {"afs-meta": "meta", "afs-node": "node"}})
            cluster.place_binary = Mock(side_effect=["meta", "node"])
            cluster.start = Mock()
            cluster.prepare()
            self.assertEqual(cluster.place_binary.call_count, 2)
            self.assertFalse((cluster.output / "private-tls").exists())
            cluster.start.assert_not_called()
            cluster.place_binary.side_effect = ["wrong"]
            with self.assertRaisesRegex(Blocked, "artifact changed"):
                cluster.prepare()

    def test_chunks_must_cover_the_written_file_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            first = directory / "one"
            last = directory / "two"
            data = os.urandom(16384)
            first.write_bytes(data[:8192])
            last.write_bytes(data[8192:])
            for paths in ([], [first], [first, first], [last, first, last]):
                with self.subTest(paths=paths), self.assertRaises(ValueError):
                    probe.check_coverage(data, paths)
            probe.check_coverage(data, [last, first])
            last.write_bytes(b"x" * 8192)
            with self.assertRaises(ValueError):
                probe.check_coverage(data, [first, last])

    def test_fault_is_verified_on_disk(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "chunk"
            data = os.urandom(8192)
            path.write_bytes(data)
            with patch.object(os, "pwrite", return_value=1, create=True), self.assertRaises(ValueError):
                probe.corrupt(path, data)
            probe.corrupt(path, data)
            self.assertEqual(path.read_bytes()[4096], data[4096] ^ 255)

    def test_only_read_eio_is_allowed_in_the_failure_phase(self):
        data = b"x" * 8192
        with patch.object(os, "preadv", side_effect=OSError(errno.EIO, "bad data"), create=True):
            self.assertEqual(probe.read_file(0, data, allowed_errors=(errno.EIO,)), errno.EIO)
            with self.assertRaises(OSError):
                probe.read_file(0, data)
        for code in (errno.EACCES, errno.ENOENT, errno.ETIMEDOUT, errno.EHOSTUNREACH):
            with patch.object(os, "preadv", side_effect=OSError(code, "unexpected"), create=True):
                with self.assertRaises(OSError):
                    probe.read_file(0, data, allowed_errors=(errno.EIO,))

    def test_unavailable_source_is_distinct_from_corrupt_data(self):
        with patch.object(os, "preadv", side_effect=OSError(errno.EHOSTUNREACH, "offline"), create=True):
            result = probe.read_file(0, b"x" * 8192, allowed_errors=(errno.EIO, errno.EHOSTUNREACH))
            self.assertEqual(result, errno.EHOSTUNREACH)

    def test_corrupt_prefix_followed_by_error_is_never_accepted(self):
        def bad_read(_fd, buffers, offset):
            if offset:
                raise OSError(errno.EIO, "read failed")
            buffers[0][:4096] = b"y" * 4096
            return 4096

        with patch.object(os, "preadv", side_effect=bad_read, create=True), self.assertRaises(ValueError):
            probe.read_file(0, b"x" * 8192, allowed_errors=(errno.EIO,))

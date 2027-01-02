"""Adversarial inputs for DFS fault verdicts, without a product or mount."""

import errno
import hashlib
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "faults"), *sys.path]):
    import dfs_recovery as recovery
    import proxy_writer_owner_crash as proxy
    import pinned_reader_gc as pinned
    import repair_replicas as repair


class ProxyOwnerTests(unittest.TestCase):
    def test_stale_session_requires_a_real_io_error(self):
        def denied():
            raise OSError(errno.EACCES, "permission")

        def offline():
            raise OSError(errno.EHOSTUNREACH, "owner unavailable")

        with self.assertRaises(OSError):
            proxy.must_fail("write", denied)
        with self.assertRaises(AssertionError):
            proxy.must_fail("write", len, b"overwritten")
        proxy.must_fail("write", offline)

    def test_reopen_does_not_retry_wrong_path_or_permissions(self):
        for number in (errno.EACCES, errno.ENOENT):
            with self.subTest(number=number), patch.object(proxy.os, "open", side_effect=OSError(number, "bad path")), \
                    patch.object(proxy.time, "sleep") as sleep:
                with self.assertRaises(OSError) as error:
                    proxy.acquire_after_crash("unused")
                self.assertEqual(error.exception.errno, number)
                sleep.assert_not_called()

    def test_repeated_owner_unavailability_cannot_satisfy_reopen(self):
        with patch.object(proxy.os, "open", side_effect=OSError(errno.EHOSTUNREACH, "stale owner")), \
                patch.object(proxy.time, "monotonic", side_effect=(0, 32, 91)), \
                patch.object(proxy.time, "sleep") as sleep:
            with self.assertRaises(OSError) as error:
                proxy.acquire_after_crash("unused")
            self.assertEqual(error.exception.errno, errno.EHOSTUNREACH)
            sleep.assert_called_once()

    def test_unconfirmed_tail_cannot_hide_damage_to_confirmed_data(self):
        for data in (b"ack", b"acktail"):
            proxy.check_prefix(data, b"ack", b"tail")
        for data in (b"bad", b"ac", b"ackstale"):
            with self.assertRaises(AssertionError):
                proxy.check_prefix(data, b"ack", b"tail")


class RepairTests(unittest.TestCase):
    def test_only_matching_available_durable_replicas_count(self):
        def replica(node, *, state="Ready", available=True):
            record = {"role": "DurableReplica", "state": state, "location": {"Node": {"node_id": node}}}
            return {"available": available, "record": record}

        good = {"chunk_id": "expected", "health": "Satisfied", "copies": [replica("a"), replica("c")]}
        self.assertTrue(recovery.placed(good, "expected", {"a", "c"}))
        for wrong in (dict(good, chunk_id="wrong"), dict(good, health="Unknown"),
                      dict(good, copies=[replica("a"), replica("b")]),
                      dict(good, copies=[replica("a"), replica("c", available=False)]),
                      dict(good, copies=[replica("a"), replica("c", state="Corrupt")])):
            self.assertFalse(recovery.placed(wrong, "expected", {"a", "c"}))

    def test_matching_counts_or_health_cannot_stand_in_for_the_data(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            expected = {"original": hashlib.sha256(b"payload").hexdigest()}
            (root / "wrong").write_bytes(b"payload")
            with self.assertRaises(FileNotFoundError):
                recovery.check_disk(root, expected)
            (root / "original").write_bytes(b"damaged")
            with self.assertRaises(ValueError):
                recovery.check_disk(root, expected)
            (root / "original").write_bytes(b"payload")
            recovery.check_disk(root, expected)
            with self.assertRaises(ValueError):
                recovery.check_disk(root, {})

    def test_degraded_write_must_show_a_missing_replica_on_the_correct_chunk(self):
        record = {"name": "w5", "chunks": {"one": "digest"}}
        with tempfile.TemporaryDirectory() as directory, patch.dict("os.environ", META_HTTP_URL="http://localhost"):
            root = Path(directory)
            result = '{"chunk_id":"one","health":"UnderReplicated","available_copies":1}'
            with patch.object(repair, "get_text", return_value=result):
                repair.check_degraded(root, record)
                path = recovery.chunks(root, "node-b") / "one"
                path.parent.mkdir(parents=True)
                path.touch()
                with self.assertRaisesRegex(ValueError, "already holds"):
                    repair.check_degraded(root, record)
            with patch.object(repair, "get_text", return_value=result.replace("one", "unrelated")):
                with self.assertRaisesRegex(ValueError, "did not commit degraded"):
                    repair.check_degraded(root, record)


class ReaderGcTests(unittest.TestCase):
    def test_pinned_only_and_final_retirement_are_both_required(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict("os.environ", META_HTTP_URL="http://localhost"):
            old = Path(directory) / "old"
            intermediate = Path(directory) / "intermediate"
            old.touch()
            intermediate.touch()
            report = '{"entities":{"dfs_file_version":2}}'
            with patch.object(pinned, "get_text", return_value=report):
                with self.assertRaises(TimeoutError):
                    pinned.wait_gc(2, {old}, {intermediate}, timeout=0)
                intermediate.unlink()
                pinned.wait_gc(2, {old}, {intermediate}, timeout=0)
                with self.assertRaises(TimeoutError):
                    pinned.wait_gc(1, set(), {old}, timeout=0)
                old.unlink()
                with self.assertRaisesRegex(ValueError, "deleted a chunk"):
                    pinned.wait_gc(2, {old}, {intermediate}, timeout=0)
                with self.assertRaises(TimeoutError):
                    pinned.wait_gc(1, set(), {old}, timeout=0)
            with patch.object(pinned, "get_text", return_value=report.replace("2", "1")):
                pinned.wait_gc(1, set(), {old}, timeout=0)

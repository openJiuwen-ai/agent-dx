"""Controller-level checks for the mounted SDK Full workload."""

import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


def load_probe(name):
    path = Path(__file__).resolve().parents[1] / (name + '.py')
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


sdk = load_probe('afs_sdk')
special = load_probe('afs_special_sdk')


class MountedSDKTests(unittest.TestCase):
    def test_exclusive_race_requires_one_winner_and_one_eexist_and_matching_bytes(self):
        for statuses, seen in ((('created', 'created'), b'A'), (('exists', 'exists'), b'B'),
                               (('created', 'timeout'), b'A'), (('created', 'exists'), b'B')):
            with self.subTest(statuses=statuses, seen=seen), patch.dict(sys.modules, {'afs_sdk': sdk}):
                handles = [Mock(id='A'), Mock(id='B')]
                for handle, status in zip(handles, statuses):
                    handle.commands.run.return_value = SimpleNamespace(exit_code=0, stdout=status)
                    handle.files.read.return_value = seen * 4096
                with self.assertRaises(AssertionError):
                    special.race_exclusive_create(*handles)
                handles[0].files.remove.assert_not_called()

    def test_timeout_or_early_reader_exit_is_not_a_namespace_pass(self):
        for code, stdout in ((None, ''), (0, ''), (1, 'FD_OK')):
            with self.subTest(code=code, stdout=stdout):
                writer, reader = Mock(), Mock()
                worker = reader.commands.run.return_value
                worker.wait.return_value = SimpleNamespace(exit_code=code, stdout=stdout, stderr='')
                with patch.object(sdk, 'command'), self.assertRaisesRegex(AssertionError, 'shared descriptor'):
                    sdk.shared_descriptor(writer, reader)
                writer.files.remove.assert_not_called()

    def test_mutations_that_changed_the_source_while_reporting_denial_fail(self):
        writer, client = Mock(), Mock()
        writer.files.read.return_value = b'altered'
        with patch.object(sdk, 'command'), self.assertRaisesRegex(AssertionError, 'changed'):
            sdk.denied_mutations(writer, client, b'original', expected=13, uid=10001)

    def test_readonly_requires_an_actual_ro_mount_of_the_workspace(self):
        handle = Mock(id='client')
        config = {'mode': 'ownerfs', 'paths': {'B': '/remote'}, 'identities': {'B': [3, 7]}}
        lines = ['3 7', '1 2 0:1 / /afs rw - fuse afs-ownerfs rw']
        with patch.object(sdk, 'command', side_effect=lines), self.assertRaisesRegex(AssertionError, 'read-only'):
            sdk.verify_mount(handle, 'B', config, readonly=True)

    def test_waiting_for_retirement_is_scoped_to_the_actual_id(self):
        old = {'environment:old': {}, 'environment:left': {}}
        catalog = Mock(side_effect=[old, {'environment:left': {}}])
        with patch.object(sdk.time, 'sleep'):
            self.assertEqual(sdk.remaining_environments(catalog, ['old']), [])
        self.assertEqual(catalog.call_count, 2)
        with patch.object(sdk.time, 'monotonic', side_effect=[0, 31]):
            self.assertEqual(sdk.remaining_environments(Mock(return_value=old), ['old']), ['old'])

    def test_replacement_must_not_reuse_old_identity_or_mount_another_directory(self):
        cfg = {'mode': 'dfs', 'paths': {'B': '/source'}, 'identities': {'B': [3, 7]}}
        left, original = Mock(id='left'), Mock(id='old')
        left.files.read.return_value = b'old data'
        for bad_id, expected_error in (('old', 'identity'), ('new', 'mount')):
            with self.subTest(identity=bad_id):
                new = Mock(id=bad_id)
                create = Mock(return_value=new)
                with patch.object(sdk, 'command', return_value='3 8'), self.assertRaisesRegex(
                        AssertionError, expected_error):
                    sdk.replace_peer(left, original, create, cfg, b'old data')
                new.files.read.assert_not_called()

    def test_missing_publication_or_stale_peer_fails_after_recreation(self):
        left, original, new = Mock(id='left'), Mock(id='old'), Mock(id='new')
        cfg = {'mode': 'dfs', 'paths': {'B': '/source'}, 'identities': {'B': [3, 7]}}
        left.files.read.return_value = b'old'
        new.files.read.side_effect = [b'old', b'wrong generation']
        with patch.object(sdk, 'verify_mount'), patch.object(sdk, 'write_synced') as write, \
                self.assertRaisesRegex(AssertionError, 'lost confirmed content'):
            sdk.replace_peer(left, original, Mock(return_value=new), cfg, b'old')
        write.assert_called_once_with(left, '/afs/peer-lifecycle', b'survivor')
        new.files.remove.assert_not_called()

    def test_replacement_checks_both_directions_after_retirement(self):
        left, original, new = Mock(id='left'), Mock(id='old'), Mock(id='new')
        cfg = {'mode': 'dfs', 'paths': {'B': '/source'}, 'identities': {'B': [3, 7]}}
        records = {}
        order = []

        def write(instance, path, data):
            order.append(('write', instance.id))
            records[path] = data

        def read(path, **_kwargs):
            return records[path]

        records['/afs/published.bin'] = b'old data'
        left.files.read.side_effect = read
        new.files.read.side_effect = read

        def create(role):
            order.append(('create', role))
            return new

        lines = ['3 7', '1 2 0:1 / /afs rw - fuse afs-dfs rw']
        with patch.object(sdk, 'command', side_effect=lines), patch.object(sdk, 'write_synced', side_effect=write):
            peer, receipt = sdk.replace_peer(left, original, create, cfg, b'old data')
        self.assertIs(peer, new)
        self.assertEqual(order, [('write', 'left'), ('create', 'B'), ('write', 'new')])
        self.assertEqual((receipt['retired'], receipt['replacement']), ('old', 'new'))
        self.assertGreaterEqual(left.files.read.call_count, 2)
        self.assertGreaterEqual(new.files.read.call_count, 2)

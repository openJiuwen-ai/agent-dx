"""Temporary CI retention must preserve unrelated bucket rules."""

import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[3]
sys.path.append(str(ROOT / 'build/release'))
import ci_retention as retention
import ci_transfer as transfer


class LifecycleModel(dict):
    """OBS models return None for missing attributes, including pickle hooks."""

    def __getattr__(self, _name):
        return None


class RetentionTests(unittest.TestCase):
    def test_nightly_rejects_missing_retention_before_any_upload(self):
        client = SimpleNamespace(
            getBucketLifecycle=lambda _bucket: SimpleNamespace(
                status=404, errorCode='NoSuchLifecycleConfiguration',
            ),
            close=lambda: None,
        )
        environment = {
            'OBS_ACCESS_KEY_ID': 'fixture', 'OBS_SECRET_ACCESS_KEY': 'fixture',
            'BUILDKITE_BUILD_ID': 'build-1', 'BUILDKITE_COMMIT': 'a' * 40,
            'ADX_OBS_UPLOAD_CHANNEL': 'nightly',
        }
        with patch.dict('os.environ', environment), patch.object(transfer, 'obs_client', return_value=client):
            with patch.object(sys, 'argv', ['ci_transfer.py', 'upload', 'platform', 'unused.tar.gz']):
                with patch.object(transfer, 'upload') as upload:
                    with self.assertRaisesRegex(RuntimeError, 'retention'):
                        transfer.main()
                    upload.assert_not_called()

    def test_plan_preserves_unrelated_rules_and_replaces_only_its_rule(self):
        permanent = {'id': 'other', 'prefix': 'unrelated/', 'status': 'Enabled'}
        old = {'id': retention.RULE_ID, 'prefix': retention.PREFIX, 'status': 'Disabled'}
        rules = retention.plan([permanent, old], 3)
        self.assertEqual(rules[0], permanent)
        self.assertEqual(rules[1], {
            'id': retention.RULE_ID, 'prefix': 'adx/ci/', 'status': 'Enabled', 'expiration': {'days': 3},
        })
        self.assertEqual(old['status'], 'Disabled')
        self.assertEqual(retention.plan(rules, 3), rules)

    def test_plan_refuses_an_id_collision_on_another_prefix(self):
        with self.assertRaisesRegex(ValueError, 'prefix'):
            retention.plan([{'id': retention.RULE_ID, 'prefix': 'adx/release/'}], 3)

    def test_retention_requires_enabled_expiration_on_only_the_temporary_prefix(self):
        for update in (
            {'prefix': 'adx/'}, {'prefix': 'adx/release/'}, {'status': 'Disabled'},
            {'expiration': {'days': 30}}, {'expiration': {'date': '2030-01-01'}},
        ):
            rule = dict(retention.plan([], 3)[0], **update)
            with self.subTest(update=update), self.assertRaisesRegex(RuntimeError, 'retention'):
                retention.require_rule([rule])
        retention.require_rule(retention.plan([], 3))

    def test_permission_error_is_not_treated_as_an_empty_configuration(self):
        client = SimpleNamespace(getBucketLifecycle=lambda _bucket: SimpleNamespace(status=403))
        with self.assertRaisesRegex(RuntimeError, '403'):
            retention.read_rules(client, 'bucket')

    def test_only_missing_lifecycle_configuration_is_empty(self):
        client = SimpleNamespace(getBucketLifecycle=lambda _bucket: SimpleNamespace(
            status=404, errorCode='NoSuchLifecycleConfiguration',
        ))
        self.assertEqual(retention.read_rules(client, 'bucket'), [])
        client.getBucketLifecycle = Mock(return_value=SimpleNamespace(status=404, errorCode='NoSuchBucket'))
        with self.assertRaisesRegex(RuntimeError, '404'):
            retention.read_rules(client, 'bucket')

    def test_preview_is_read_only_and_apply_preserves_other_rules(self):
        unrelated = {'id': 'other', 'prefix': 'other/', 'status': 'Enabled'}
        state = {'rule': [unrelated]}
        writes = []

        def save(_bucket, value):
            writes.append(value)
            state.update(value)
            return SimpleNamespace(status=200)

        client = SimpleNamespace(
            getBucketVersioning=lambda _bucket: SimpleNamespace(status=200, body=None),
            getBucketLifecycle=lambda _bucket: SimpleNamespace(status=200, body={'lifecycleConfig': state}),
            setBucketLifecycle=save,
        )
        preview = retention.configure(client, 'bucket')
        self.assertFalse(preview['applied'])
        self.assertEqual(writes, [])
        applied = retention.configure(client, 'bucket', apply=True)
        self.assertTrue(applied['applied'])
        self.assertEqual(state['rule'][0], unrelated)
        retention.require_rule(state['rule'])

    def test_versioning_and_write_errors_stop_configuration(self):
        client = SimpleNamespace(getBucketVersioning=lambda _bucket: SimpleNamespace(status=200, body='Enabled'))
        with self.assertRaisesRegex(RuntimeError, 'versioning'):
            retention.configure(client, 'bucket', apply=True)
        client.getBucketVersioning = Mock(return_value=SimpleNamespace(status=200, body=None))
        client.getBucketLifecycle = Mock(return_value=SimpleNamespace(
            status=404, errorCode='NoSuchLifecycleConfiguration',
        ))
        client.setBucketLifecycle = Mock(return_value=SimpleNamespace(status=403))
        with self.assertRaisesRegex(RuntimeError, '403'):
            retention.configure(client, 'bucket', apply=True)

    def test_sdk_readback_unwraps_lifecycle_and_ignores_empty_transition_defaults(self):
        rules = retention.plan([])
        rules[0].update(transition=[], noncurrentVersionTransition=[])
        client = SimpleNamespace(getBucketLifecycle=lambda _bucket: SimpleNamespace(
            status=200, body={'lifecycleConfig': {'rule': rules}},
        ))
        self.assertEqual(retention.read_rules(client, 'bucket'), retention.plan([]))

    def test_sdk_mapping_rules_become_detached_plain_data(self):
        expiration = LifecycleModel(days=3)
        current = LifecycleModel(
            id=retention.RULE_ID, prefix=retention.PREFIX, status='Enabled', expiration=expiration,
            transition=[], noncurrentVersionTransition=[],
        )
        other = LifecycleModel(
            id='other', prefix='archive/', status='Enabled',
            expiration=LifecycleModel(date='2030-01-01T00:00:00Z'),
            transition=[LifecycleModel(days=30, storageClass='COLD')],
            noncurrentVersionExpiration=LifecycleModel(noncurrentDays=60),
            abortIncompleteMultipartUpload=LifecycleModel(daysAfterInitiation=1),
        )
        client = SimpleNamespace(getBucketLifecycle=Mock(return_value=SimpleNamespace(
            status=200, body={'lifecycleConfig': LifecycleModel(rule=[current, other])},
        )))
        rules = retention.read_rules(client, 'bucket')
        retention.require_rule(rules)
        self.assertNotIsInstance(rules[0], LifecycleModel)
        self.assertNotIsInstance(rules[0]['expiration'], LifecycleModel)
        self.assertNotIsInstance(rules[1]['transition'][0], LifecycleModel)
        self.assertEqual(rules[0], retention.plan([])[0])
        self.assertEqual(rules[1], other)
        rules[0]['expiration']['days'] = 1
        rules[1]['transition'][0]['storageClass'] = 'WARM'
        self.assertEqual(expiration['days'], 3)
        self.assertEqual(other['transition'][0]['storageClass'], 'COLD')
        self.assertEqual(current['transition'], [])

    def test_plan_preserves_and_detaches_nested_sdk_mapping_fields(self):
        other = LifecycleModel(id='other', prefix='archive/', transition=[LifecycleModel(days=30, storageClass='COLD')])
        rules = retention.plan([other])
        self.assertEqual(rules[0], other)
        self.assertNotIsInstance(rules[0], LifecycleModel)
        self.assertNotIsInstance(rules[0]['transition'][0], LifecycleModel)
        rules[0]['transition'][0]['days'] = 60
        self.assertEqual(other['transition'][0]['days'], 30)


if __name__ == '__main__':
    unittest.main()

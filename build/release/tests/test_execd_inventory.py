"""Check conservative inventory of live, derived, local and unknown references."""

import importlib.util
import json
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location('inventory', Path(__file__).parents[1] / 'execd_inventory.py')
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class InventoryTest(unittest.TestCase):
    def test_export_keeps_every_owner_and_blocks_ambiguous_records(self):
        digest = 'a' * 64
        root = '/opt/adx/runtime/execd/' + digest
        spec = {'id': 'owner', 'image': 'app', 'runtime_profile': {'bootstrap': {'type': 'bind', 'root': root}},
                'env': {'SECRET': 'never-copy-values'}}
        point = {'id': 'cp', 'artifact': {'storage': 's3', 'scope': 'cluster'},
                 'recovery_profile': {'ADX_RECOVERY_EXECD_BIND': root, 'ADX_RECOVERY_EXECD_SHA256': digest}}
        records = [
            {'spec': spec, 'assignment': {}, 'result': {'checkpoint': point, 'snapshot_source': point}},
            {'template': spec, **point},
            {'template': spec, **point, 'artifact': {'storage': 'local'}},
            {'template': spec, **point, 'recovery_profile': {}},
            {'unrecognized': True},
        ]
        result = MODULE.inventory(map(json.dumps, records), 'test', 'aarch64')
        groups = {group['action']: group['count'] for group in result['groups']}
        self.assertEqual(groups, {'verify archive': 3, 'retain deployment': 1, 'retain local tree': 1,
                                  'retain original pool': 1})
        self.assertFalse(result['delete_allowed'])
        self.assertEqual(len(result['unresolved']), 2)
        self.assertNotIn('never-copy-values', json.dumps(result))

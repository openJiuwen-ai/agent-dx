"""Local process identity and supervision without changing the test host network."""

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

TESTS = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(TESTS), *sys.path]):
    from fixtures.common import Case
    from fixtures.multivm import Cluster
    from fixtures.worker import LocalNetworks, Worker


class LocalNetworkTests(unittest.TestCase):
    def test_legacy_singlevm_uses_private_addresses_except_for_the_independent_fault_harness(self):
        config = json.loads((TESTS / 'fixtures/singlevm.example.json').read_text())
        for index, role in enumerate('MABC', 1):
            config['roles'][role]['address'] = f'127.0.0.{index}'
        case = Case('dfs.basic.namespace', ('local-basic',), 'dfs', (), None)
        local = Cluster(config, '.', '.', case, 'test')
        self.assertEqual([local.address(role) for role in 'MABC'], [f'198.18.0.{i}' for i in range(1, 5)])
        fault = Case('dfs.fault.disk_full_enospc', ('local-fault',), 'dfs', (), None)
        self.assertFalse(Cluster(config, '.', '.', fault, 'test').local_network)

    def test_product_and_probe_enter_the_same_network_before_dropping_uid(self):
        worker = Worker.__new__(Worker)
        worker.network = LocalNetworks()
        worker.network.nsenter = '/usr/bin/nsenter'
        worker.network.keepers['B'] = Mock(pid=502, poll=Mock(return_value=None))
        launch = worker.command_argv({'role': 'B', 'argv': ['afs-node']})
        probe = worker.command_argv({'net_role': 'B', 'argv': ['fuse_contract'], 'uid': 10000, 'gid': 10000})
        self.assertEqual(launch, ['/usr/bin/nsenter', '--net=/proc/502/ns/net', '--', 'afs-node'])
        self.assertEqual(probe[:3], launch[:3])
        self.assertEqual(probe[-3:], ['10000', '10000', 'fuse_contract'])
        worker.network.keepers['B'].poll.return_value = 1
        with self.assertRaisesRegex(RuntimeError, 'network namespace exited'):
            worker.command_argv({'role': 'B', 'argv': ['afs-node']})

    def test_listener_failure_still_reaps_the_network_keepers(self):
        networks = LocalNetworks()
        keeper = Mock(wait=Mock(return_value=0))
        networks.keepers['A'] = keeper
        errors = []
        with patch.object(networks, 'check_listeners', side_effect=OSError('busy')):
            networks.close(errors)
        self.assertIn('busy', errors[0])
        keeper.stdin.close.assert_called_once()
        keeper.wait.assert_called_once()
        self.assertFalse(networks.keepers)

import ast
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SDK = ROOT.parents[1] / 'platform/sdk/environment/python/adx_environment'
spec = importlib.util.spec_from_file_location('sdk_surface', ROOT / 'sdk_surface.py')
surface = importlib.util.module_from_spec(spec)
spec.loader.exec_module(surface)


class PublicSdkSurfaceTests(unittest.TestCase):
    SOURCES = {
        'Environment': 'environment_api.py',
        'CommandHandle': 'commands.py',
        'Commands': 'commands.py',
        'Filesystem': 'filesystem.py',
        'PtySession': 'pty.py',
        'Pty': 'pty.py',
        'Shells': 'shell/shells.py',
        'Shell': 'shell/shell.py',
    }

    @staticmethod
    def public_members(path, class_name):
        tree = ast.parse(path.read_text())
        node = next(item for item in tree.body if isinstance(item, ast.ClassDef) and item.name == class_name)
        return {
            item.name
            for item in node.body
            if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and not item.name.startswith('_')
        }

    def test_every_public_sdk_operation_has_an_e2e_disposition(self):
        for class_name, relative_path in self.SOURCES.items():
            self.assertEqual(
                self.public_members(SDK / relative_path, class_name),
                set(surface.SURFACE[class_name]),
                class_name,
            )
        init_tree = ast.parse((SDK / '__init__.py').read_text())
        exports = None
        for node in init_tree.body:
            if not isinstance(node, ast.Assign):
                continue
            if any(isinstance(target, ast.Name) and target.id == '__all__' for target in node.targets):
                exports = ast.literal_eval(node.value)
                break
        self.assertIsNotNone(exports, '__all__ assignment is missing')
        self.assertCountEqual(exports, [
            'CheckpointStorage', 'CommandConflict', 'CommandExpired', 'CommandHandle', 'CommandInfo',
            'CommandNotFound', 'CommandResult', 'CommandStatus', 'CommandSubmissionError',
            'CommandUnavailable', 'CommandWaitTimeout', 'ConnectionConfig', 'CreateOptions', 'DNSPolicy',
            'DNSRule', 'DataPlaneSecurityPolicy', 'DirectoryVolumeSource', 'EntryInfo', 'Environment',
            'EnvironmentError', 'EnvironmentFailure', 'EnvironmentInfo', 'EnvironmentNotFound',
            'HealthcheckProbe', 'IdleAction', 'LocalRootfs', 'Mount', 'NetworkPolicy', 'NetworkRule',
            'NodeInfo', 'PausePolicy', 'PauseResult', 'PermissionDenied', 'PortForwarding', 'PortRange',
            'ProcessUser', 'Pty', 'PtyError', 'PtySession', 'ReadinessProbe', 'ResourceExhausted',
            'RestartPolicy', 'ResumeResult', 'RetentionPolicy', 'S3Config', 'SDK_CAPABILITIES', 'Shell',
            'Shells', 'SnapshotInfo', 'TrafficPolicy', 'UnsupportedFeature', 'VolumeInfo', 'VolumeSpec',
            'resources',
        ])
        self.assertEqual(surface.SURFACE['<module>'], {'resources': 'standalone'})

    def test_documented_operation_counts_do_not_drift(self):
        self.assertEqual(
            surface.counts(),
            {
                'public_operations': 72,
                'standalone': 61,
                'firecracker': 11,
                'unsupported': 0,
            },
        )

    def test_reverse_tunnel_has_a_real_standalone_case_owner(self):
        self.assertEqual(
            surface.OPERATION_CASES['Environment.get_tunnel_url'],
            ('reverse-tunnel.sdk-upstream-roundtrip',),
        )

    def test_every_supported_operation_has_a_stable_e2e_case_owner(self):
        self.assertEqual(set(surface.OPERATION_CASES), surface.supported_operations())
        for operation, case_ids in surface.OPERATION_CASES.items():
            self.assertTrue(case_ids, operation)
            self.assertTrue(all(case_id.strip() for case_id in case_ids), operation)


if __name__ == '__main__':
    unittest.main()

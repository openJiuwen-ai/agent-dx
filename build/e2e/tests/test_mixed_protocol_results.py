"""Offline contracts for the mixed protocol runner and Buildkite case recorder."""

from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from e2e.kubernetes import afs_upgrade, manifest
from e2e.run import Run

with patch.object(sys, 'path', [str(afs_upgrade.ROOT / 'afs/tests'), *sys.path]):
    from tools import mixed_protocols as runner
    from tools import version_switch
    from tools.protocol_admission import rejection_reason


ADMISSION = ('same_protocol_baseline', 'reject_incompatible_b', 'healthy_a_read_write', 'recover_same_protocol_b')


def receipt(name, phases):
    return {'id': name, 'status': 'passed', 'phases': {key: {'status': 'passed'} for key in phases}}


class MixedProtocolResults(unittest.TestCase):
    def test_registration_and_rejection_match_the_selected_node(self):
        cluster = Mock()
        cluster.node_id.return_value = 'node-10-2-0-3'
        status = {'required': True, 'ready': True, 'session_id': 'test'}
        body = {'id': 'node-10-2-0-3', 'checks': {'node_registration': status}}
        cluster.health.return_value = json.dumps(body)
        self.assertEqual(runner.registration_status(cluster, 'B'), status)
        cluster.health.return_value = json.dumps(dict(body, id='node-b'))
        with self.assertRaisesRegex(AssertionError, 'registration not ready'):
            runner.registration_status(cluster, 'B')
        reason = ('ErrorCode(50659329) Node-Meta protocol from node "node-10-2-0-3": '
                  'unsupported format version 13, this binary supports version 14')
        for line in (reason, json.dumps({'message': reason})):
            self.assertEqual(rejection_reason(line, 13, 14, 'node-10-2-0-3'), line)
            self.assertEqual(rejection_reason(line, 13, 14, 'node-10-2-0-30'), '')

    def test_runner_rejects_missing_phases_preserves_first_failure_and_cleans_up(self):
        selection = runner.admission_cases('old-meta')
        for missing in (*ADMISSION, 'all', 'early failure'):
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                phases = {key: {'status': 'passed'} for key in ADMISSION if missing not in (key, 'all')}
                if missing == 'early failure':
                    phases = {ADMISSION[0]: {'status': 'failed', 'error': 'baseline failed'}}

                def replay(_cluster, recorded, _versions, result=phases):
                    recorded.update(result)

                cluster = Mock(role_versions={'M': 'old', 'A': 'old', 'B': 'old'})
                cluster.cleanup.return_value = {'status': 'PASS', 'errors': []}
                with patch.object(runner, 'artifact_pair', return_value=({}, {})), patch.object(runner, 'validate'), \
                        patch.object(runner, 'MixedCluster', return_value=cluster), \
                        patch.object(runner, 'exercise_admission_lane', side_effect=replay):
                    cases, errors = runner.exercise({}, root, root, root / 'out', selection, admission='old-meta',
                                                    admission_versions='11,12')
                self.assertEqual(errors, [])
                self.assertEqual(cluster.cleanup.call_count, len(selection))
                self.assertEqual([case['id'] for case in cases], list(selection))
                for case in cases:
                    self.assertEqual(case['status'], 'failed')
                    if missing == 'early failure':
                        self.assertEqual(case['phases'][ADMISSION[0]]['error'], 'baseline failed')
                    else:
                        self.assertIn(ADMISSION[0] if missing == 'all' else missing, case['error'])

    def check_gate(self, entries, expected, *, admission=None, requested=None, cleanup_errors=(), upgrade=None):
        """Retain scenarios(), selection and Run.case(). Replace only the external inputs and workload."""
        with tempfile.TemporaryDirectory() as directory:
            run = Mock(output=Path(directory), id='fixture', case_results=[])
            run.case = Run.case.__get__(run)
            run.redact.side_effect = str
            old = {'commit': 'a' * 40, 'target': 'linux'}
            new = dict(old, commit='b' * 40)
            target = afs_upgrade.TARGET if upgrade else afs_upgrade.PROTOCOL_TARGET
            module = version_switch if upgrade else runner
            component = Mock(run=run, check_name=target, package=new, registry_auth=False)

            def copy_identity(_node, _path, destination):
                destination.write_text(json.dumps(new))

            component.copy_from.side_effect = copy_identity
            env = {afs_upgrade.BUILD_ENV: 'fixture'}
            if upgrade:
                env[afs_upgrade.UPGRADE_CASE_ENV] = upgrade
            if admission:
                env.update({afs_upgrade.PROTOCOL_ADMISSION_ENV: admission, afs_upgrade.PROTOCOL_VERSIONS_ENV: '11,12'})
            if requested:
                env[afs_upgrade.PROTOCOL_CASES_ENV] = requested
            inputs = ({'architecture': 'amd64'}, {'references': {'node': 'fixture'}}, old)
            loader = Mock()
            loader.util.module_from_spec.return_value = module
            checks = []
            with patch.dict(os.environ, env, clear=True), patch.dict(sys.modules, manifest=manifest), \
                    patch.object(afs_upgrade, 'download_baseline', return_value=inputs), \
                    patch.object(afs_upgrade, 'collect'), patch.object(afs_upgrade, 'importlib', loader), \
                    patch.object(module, 'exercise', return_value=(entries, cleanup_errors)), \
                    redirect_stdout(StringIO()):
                if expected == 'passed':
                    afs_upgrade.scenarios(component, checks)
                else:
                    with self.assertRaisesRegex(ValueError, expected):
                        afs_upgrade.scenarios(component, checks)
            record, = run.case_results
            self.assertEqual(record['status'], 'passed' if expected == 'passed' else 'failed')
            self.assertEqual([item['id'] for item in record['subcases']], [entry['id'] for entry in entries])
            self.assertEqual(checks, [target] if expected == 'passed' else [])

    def test_meta_history_receipt_requires_recovery_even_with_a_passed_status(self):
        history = version_switch.meta_history
        self.check_gate([receipt(history.CASE, history.PHASES)], 'passed', upgrade=history.CASE)
        for missing in history.PHASES:
            phases = [key for key in history.PHASES if key != missing]
            with self.subTest(missing=missing):
                self.check_gate([receipt(history.CASE, phases)], 'history', upgrade=history.CASE)
        wrong = receipt("dfs.version.upgrade_rollback", history.PHASES)
        self.check_gate([wrong], 'history', upgrade=history.CASE)

    def test_admission_receipt_cannot_hide_skipped_work_or_wrong_ids(self):
        for direction in ('old-meta', 'new-meta'):
            entries = [receipt(name, ADMISSION) for name in runner.admission_cases(direction)]
            self.check_gate(entries, 'passed', admission=direction)
            for phases in ((), ADMISSION[:-1], ADMISSION[:1] + ADMISSION[2:]):
                with self.subTest(direction=direction, phases=phases):
                    bad = receipt(entries[0]['id'], phases)
                    self.check_gate([bad, entries[1]], 'missing', admission=direction)
            self.check_gate([entries[0], entries[0]], 'cases', admission=direction)
            self.check_gate(entries, 'failed', admission=direction, cleanup_errors=['mount remains'])
            entries[1]['phases']['recover_same_protocol_b']['status'] = 'failed'
            self.check_gate(entries, 'recover_same_protocol_b', admission=direction)

    def test_matrix_requires_only_applicable_phases(self):
        entries = []
        for name, (mode, operation, _) in runner.selected_cases(None).items():
            phases = ['startup', 'registration', operation]
            if not name.endswith(('old-source', 'new-source')):
                phases.append('heartbeat')
            if operation in ('files', 'peer-read'):
                phases.append('reconnect')
            if mode == 'ownerfs':
                phases.append('permissions')
            entries.append(receipt(name, phases))
        self.check_gate(entries, 'passed')
        self.check_gate(entries[:1], 'passed', requested=entries[0]['id'])
        self.check_gate(entries[:1], 'cases', requested=entries[1]['id'])
        for phase in ('startup', 'registration', 'heartbeat', 'files', 'peer-read',
                      'replica', 'reconnect', 'permissions'):
            with self.subTest(phase=phase):
                entry = next(item for item in entries if phase in item['phases'])
                phases = dict(entry['phases'])
                del phases[phase]
                with patch.dict(entry, phases=phases):
                    self.check_gate(entries, phase)

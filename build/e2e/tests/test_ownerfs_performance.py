"""Exercise real Kubernetes target selection and case accounting without a cluster."""

from contextlib import redirect_stdout
import importlib.util
from io import StringIO
import json
import os
from pathlib import Path
import signal
import tempfile
import unittest
from unittest.mock import Mock, call, patch

HERE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location('ownerfs_performance_run', HERE / 'kubernetes/run.py')
RUN = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUN)
import afs_upgrade

TARGET = 'afs-component-ownerfs-performance'
BUILD = '11111111-2222-3333-4444-555555555555'
BASELINE = {'AFS_E2E_BASELINE_BUILD': BUILD, 'AFS_E2E_BASELINE_COMMIT': 'a' * 40}
PACKAGE = {'commit': 'b' * 40, 'target': 'x86_64-unknown-linux-gnu', 'with_afs': True, 'dirty': False,
           'profile': 'release',
           'files': {'bin/afs-meta': '1' * 64, 'bin/afs-node': '2' * 64}}
OPTIONS = dict(pairs=3, files=128, workers=(1, 4), size=16777216, request=1048576,
               budget_pct=None, spread_pct=10, extended_seconds=0, watch=())


class OwnerFsPerformanceTests(unittest.TestCase):
    def test_only_explicit_full_target_selects_the_perf_runner(self):
        self.assertEqual(RUN.selected_checks('full', TARGET), (TARGET,))
        self.assertEqual(RUN.candidate_requirements('full', TARGET),
                         dict(afs_required=True, contracts_required=False))
        self.assertEqual(RUN.selected_checks('full', None), RUN.common.STANDARD)
        for profile in ('l0', 'k8s-basic'):
            with self.assertRaises(ValueError):
                RUN.selected_checks(profile, TARGET)
        for target in (afs_upgrade.TARGET, afs_upgrade.PROTOCOL_TARGET):
            self.assertEqual(RUN.selected_checks('full', target), (target,))
        self.assertNotIn(TARGET, [item[2] for item in RUN.category_plan('full', 'reliability')])

    def test_invalid_parameters_rejected_before_kubernetes_access(self):
        bad = {'PAIRS': ('2', '11', '3.0'), 'FILES': ('31', '4097'), 'WORKERS': ('', '2', '1,1', '1,'),
               'BUDGET_PCT': ('nan', '-0.1', ''), 'SPREAD_PCT': ('inf', '-1'),
               'EXTENDED_SECONDS': ('-1', '601', '300'), 'WATCH': ('', 'missing-budget'),
               'NFS': ('1',), 'PATHS': ('remote-fuse,nfs',)}
        component = RUN.AfsComponent.for_target(Mock(), TARGET)
        for name, values in bad.items():
            for value in values:
                env = {**BASELINE, 'AFS_E2E_OWNERFS_' + name: value}
                with self.subTest(name=name, value=value), patch.dict(os.environ, env, clear=True), \
                        self.assertRaisesRegex(ValueError, name):
                    component.deploy({'package': PACKAGE}, {}, None, (), True, 'c' * 40)
        for env in ({}, dict(BASELINE, AFS_E2E_BASELINE_COMMIT=PACKAGE['commit']),
                    dict(BASELINE, AFS_E2E_BASELINE_BUILD='123'), dict(BASELINE, AFS_E2E_NFS_SOURCE='nfs'),
                    dict(BASELINE, AFS_E2E_OWNERFS_WATCH='metric,metric', AFS_E2E_OWNERFS_BUDGET_PCT='3'),
                    dict(BASELINE, AFS_E2E_OWNERFS_WATCH='metric, ', AFS_E2E_OWNERFS_BUDGET_PCT='3')):
            with self.subTest(env=env), patch.dict(os.environ, env, clear=True), self.assertRaises(ValueError):
                component.deploy({'package': PACKAGE}, {}, None, (), True, 'c' * 40)
        component.run.kube.assert_not_called()
        component.run.apply.assert_not_called()

    def run_case(self, *, env=None, status='MEASURED', cleanup='PASS', skip='', wrong_target=False):
        if env is None:
            env = BASELINE.copy()
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, env, clear=True), \
                redirect_stdout(StringIO()):
            output = Path(directory)
            run = RUN.KubernetesRun(output, output / 'kubeconfig', profile='full', selected_case=TARGET)
            component = run.afs_component
            run.apply = Mock()
            run.sync_harness = Mock()
            run.execute = Mock()
            pods = [{'metadata': {'name': 'afs-' + role.lower(), 'uid': role},
                     'spec': {'nodeName': 'worker-' + role}, 'status': {'podIP': '10.1.0.' + str(i)}}
                    for i, role in enumerate('MAB', 1)]

            def kube(*args, **_kwargs):
                if args[:2] == ('get', 'namespace'):
                    return json.dumps({'metadata': {'uid': 'namespace-uid'}})
                if 'pods' in args:
                    return json.dumps({'items': pods})
                return '{}'

            run.kube = Mock(side_effect=kube)
            refs = {'node': 'registry/node@sha256:' + 'e' * 64}
            run.deploy({'package': PACKAGE, 'architecture': 'amd64'}, refs, {}, require_distinct_workers=True,
                       harness_commit='f' * 40)
            candidate = RUN.common.afs_handoff.artifact_identity(PACKAGE, 'f' * 40)
            old = dict(candidate, commit=BASELINE['AFS_E2E_BASELINE_COMMIT'],
                       binaries={'afs-meta': '8' * 64, 'afs-node': '9' * 64})
            if wrong_target:
                old['target'] = 'aarch64-unknown-linux-gnu'

            def copy_from(node, source, destination):
                if source.endswith('.json'):
                    self.assertEqual(node, 'afs-m')
                    identity = dict(candidate, binaries={}) if skip == 'binary' else candidate
                    destination.write_text(json.dumps(identity))
                else:
                    destination.write_bytes(node.encode())

            def exercise(config, baseline, current, evidence, **_options):
                self.assertEqual(set(config['roles']), set('MAB'))
                self.assertEqual((baseline / 'afs-meta').read_text(), afs_upgrade.BASELINE_POD)
                self.assertEqual((current / 'afs-node').read_text(), 'afs-m')
                evidence.mkdir()
                if skip != 'cleanup':
                    receipt = ['bad'] if skip == 'bad-cleanup' else {'status': cleanup, 'errors': []}
                    (evidence / 'cleanup.json').write_text(json.dumps(receipt))
                if skip == 'timeout':
                    raise TimeoutError('test deadline')
                summary = {'metrics': {'bind': {'delta_pct': 5}}, 'suspected_slowdowns': ['bind']}
                report = {'status': status, 'comparison': summary}
                if skip != 'result':
                    saved = dict(report, status='different') if skip == 'tampered' else report
                    (evidence / 'result.json').write_text(json.dumps(saved))
                return report

            runner = Mock()
            runner.exercise.side_effect = exercise
            if skip == 'phase':
                runner.validate_report.side_effect = ValueError('missing phase')
            component.copy_from = copy_from
            baseline_package = dict(PACKAGE, commit=old['commit'], profile='dev' if skip == 'profile' else 'release')
            baseline = ({'architecture': 'amd64', 'package': baseline_package}, {'references': refs}, old)
            checks = []
            restored = signal.getsignal(signal.SIGALRM)
            loader = ({'wraps': afs_upgrade.load_runner} if skip == 'actual-runner' else {'return_value': runner})
            with patch.object(afs_upgrade, 'download_baseline', return_value=baseline), \
                    patch.object(afs_upgrade, 'load_runner', **loader) as load, \
                    patch.object(signal, 'alarm') as alarm:
                try:
                    run.scenarios(checks, (TARGET,))
                except (ValueError, TimeoutError) as error:
                    self.assertEqual(checks, [])
                    self.assertEqual(run.case_results[0]['status'], 'failed')
                    self.assertIs(signal.getsignal(signal.SIGALRM), restored)
                    if wrong_target or skip == 'binary':
                        runner.exercise.assert_not_called()
                    if skip == 'actual-runner':
                        self.assertEqual(component.normal_cleanup, {'status': 'PASS', 'errors': []})
                        self.assertEqual(json.loads((output / 'afs/result.json').read_text())['status'], 'FAILED')
                    if skip == 'timeout':
                        self.assertEqual(alarm.call_args_list, [call(5400), call(0)])
                    raise error
            self.assertIs(signal.getsignal(signal.SIGALRM), restored)
            self.assertEqual(alarm.call_args_list, [call(5400), call(0)])
            self.assertEqual(checks, [TARGET])
            summary = run.case_results[0]['performance']
            self.assertEqual(summary['status'], status)
            self.assertEqual(summary['report'], 'afs/report.md')
            self.assertNotIn('comparison', summary)
            self.assertEqual(summary['suspected_slowdowns'], ['bind'])
            self.assertEqual(component.normal_cleanup['status'], 'PASS')
            load.assert_called_once_with('ownerfs_perf')
            options = runner.exercise.call_args.kwargs
            runner.validate_report.assert_called_once_with(
                json.loads((output / 'afs/result.json').read_text()), dict(old, profile='release'),
                dict(candidate, profile='release'), **options,
            )
            self.assertEqual(json.loads((output / 'baseline.json').read_text())['build'], BUILD)
            return options

    def test_default_and_custom_parameters_reach_execution_and_validation(self):
        self.assertEqual(self.run_case(), OPTIONS)
        config = dict(BASELINE, AFS_E2E_OWNERFS_PAIRS='4', AFS_E2E_OWNERFS_FILES='4096',
                      AFS_E2E_OWNERFS_WORKERS='16,32', AFS_E2E_OWNERFS_BUDGET_PCT='2.5',
                      AFS_E2E_OWNERFS_SPREAD_PCT='0', AFS_E2E_OWNERFS_EXTENDED_SECONDS='15',
                      AFS_E2E_OWNERFS_WATCH='bind.w16.first.open.p95_ns,remote-fuse.from-home.w32.publish.total_ns')
        self.assertEqual(self.run_case(env=config, status='WITHIN_BUDGET'),
                         dict(OPTIONS, pairs=4, files=4096, workers=(16, 32), budget_pct=2.5,
                              spread_pct=0, extended_seconds=15,
                              watch=('bind.w16.first.open.p95_ns', 'remote-fuse.from-home.w32.publish.total_ns')))

    def test_summary_bounds_the_number_of_metric_names(self):
        metrics = {f'metric{index}': {'status': 'REGRESSION', 'delta_pct': index} for index in range(1000)}
        report = {'status': 'REGRESSION', 'comparison': {'suspected_slowdowns': list(metrics), 'metrics': metrics},
                  'gate': {'metrics': metrics}}
        summary = afs_upgrade.performance_summary(report)
        self.assertEqual(summary['regression_count'], 1000)
        self.assertEqual(summary['suspected_count'], 1000)
        worst = ['metric999', 'metric998', 'metric997', 'metric996']
        self.assertEqual(summary['regressions'], worst)
        self.assertEqual(summary['suspected_slowdowns'], worst)
        self.assertLess(len(json.dumps(summary)), 500)

    def test_actual_runner_rejects_tampered_product_bytes_before_startup(self):
        with self.assertRaisesRegex(ValueError, 'binary differs from pinned package'):
            self.run_case(skip='actual-runner')

    def test_failure_or_missing_work_never_enters_the_pass_list(self):
        for status in ('INCONCLUSIVE', 'REGRESSION', 'FAILED', 'BLOCKED', 'unknown'):
            with self.subTest(status=status), self.assertRaises(ValueError):
                self.run_case(status=status)
        for skip in ('phase', 'result', 'cleanup', 'bad-cleanup', 'tampered', 'binary', 'timeout', 'profile'):
            with self.subTest(skip=skip), self.assertRaises(TimeoutError if skip == 'timeout' else ValueError):
                self.run_case(skip=skip)
        with self.assertRaises(ValueError):
            self.run_case(cleanup='FAIL')
        with self.assertRaisesRegex(ValueError, 'target'):
            self.run_case(wrong_target=True)

"""Buildkite binding for AFS tests that require two fixed releases."""

import importlib.util
import json
import math
import os
from pathlib import Path
from posixpath import join as remote_join
import re
import shutil
import signal
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
BUILD_ENV = 'AFS_E2E_BASELINE_BUILD'
COMMIT_ENV = 'AFS_E2E_BASELINE_COMMIT'
TARGET = 'afs-component-upgrade-rollback'
PERFORMANCE_TARGET = 'afs-component-ownerfs-performance'
PERFORMANCE_PREFIX = 'AFS_E2E_OWNERFS_'
PERFORMANCE_TIMEOUT = 5400
UPGRADE_CASE_ENV = 'AFS_E2E_UPGRADE_CASE'
PROTOCOL_TARGET = 'afs-component-mixed-protocols'
PROTOCOL_CASES_ENV = 'AFS_E2E_PROTOCOL_CASES'
PROTOCOL_ADMISSION_ENV = 'AFS_E2E_PROTOCOL_ADMISSION'
PROTOCOL_VERSIONS_ENV = 'AFS_E2E_PROTOCOL_VERSIONS'
BASELINE_POD = 'afs-baseline-input'


def baseline_requested():
    return bool(os.getenv(BUILD_ENV) or os.getenv(COMMIT_ENV))


def baseline_selection():
    build_id = os.environ.get(BUILD_ENV, '')
    commit = os.environ.get(COMMIT_ENV, '')
    if not re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', build_id):
        raise ValueError(BUILD_ENV + ' must be a Buildkite build UUID')
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ValueError(COMMIT_ENV + ' must be the full baseline SHA')
    return build_id, commit


def performance_options(package):
    build, commit = baseline_selection()
    if package.get('dirty') is not False or not re.fullmatch('[0-9a-f]{40}', package.get('commit', '')):
        raise ValueError('OwnerFs performance requires a clean, pinned candidate')
    if commit == package['commit'] or build == os.getenv('ADX_E2E_ARTIFACT_BUILD'):
        raise ValueError('OwnerFs performance requires two distinct product commits')

    parameters = ('PAIRS', 'FILES', 'WORKERS', 'BUDGET_PCT', 'SPREAD_PCT', 'EXTENDED_SECONDS', 'WATCH')
    supported = {PERFORMANCE_PREFIX + name for name in parameters}
    for name in os.environ:
        if name.startswith(PERFORMANCE_PREFIX) and name not in supported:
            raise ValueError(f'{name} is not supported by the Kubernetes OwnerFs performance case')
        if name.startswith('AFS_E2E_') and 'NFS' in name:
            raise ValueError(f'{name} requires a separate NFS deployment')

    def integer(key, default, low, high):
        name = PERFORMANCE_PREFIX + key
        raw = os.getenv(name, str(default))
        if not re.fullmatch('[0-9]{1,4}', raw) or not low <= int(raw) <= high:
            raise ValueError(f'{name} must be an integer in {low}..{high}')
        return int(raw)

    def percent(key, default):
        name = PERFORMANCE_PREFIX + key
        if name not in os.environ:
            return default
        try:
            value = float(os.environ[name])
        except ValueError as exc:
            raise ValueError(f'{name} must be a percentage') from exc
        if not math.isfinite(value) or value < 0:
            raise ValueError(f'{name} must be finite and nonnegative')
        return value

    raw_workers = os.getenv(PERFORMANCE_PREFIX + 'WORKERS', '1,4').split(',')
    if len(set(raw_workers)) != len(raw_workers) or not set(raw_workers) <= {'1', '4', '16', '32'}:
        raise ValueError(PERFORMANCE_PREFIX + 'WORKERS must be a nonempty, distinct subset of 1,4,16,32')
    pairs = integer('PAIRS', 3, 3, 10)
    seconds = integer('EXTENDED_SECONDS', 0, 0, 600)
    # The project workload runs on three paths for both products of every pair.
    if pairs * 2 * 3 * seconds >= PERFORMANCE_TIMEOUT:
        raise ValueError('AFS_E2E_OWNERFS_EXTENDED_SECONDS alone would exhaust the 90 minute case budget')
    budget = percent('BUDGET_PCT', None)
    names = os.getenv(PERFORMANCE_PREFIX + 'WATCH')
    watch = ()
    if names is not None:
        watch = tuple(name.strip() for name in names.split(','))
        if not all(watch) or len(set(watch)) != len(watch) or budget is None:
            raise ValueError('AFS_E2E_OWNERFS_WATCH requires distinct metric names and AFS_E2E_OWNERFS_BUDGET_PCT')
    return dict(pairs=pairs, files=integer('FILES', 128, 32, 4096), workers=tuple(map(int, raw_workers)),
                size=16777216, request=1048576, budget_pct=budget, spread_pct=percent('SPREAD_PCT', 10),
                extended_seconds=seconds, watch=watch)


def download_baseline(directory):
    build_id, commit = baseline_selection()
    agent = shutil.which('buildkite-agent')
    if not agent:
        raise ValueError('baseline download requires buildkite-agent')
    subprocess.run(
        [str(Path(agent).resolve()), 'artifact', 'download', 'out/buildkite/bundle/*.json', '.',
         '--step', 'platform-images', '--build', build_id],
        cwd=directory, check=True, timeout=150,
    )
    bundle = directory / 'out/buildkite/bundle'
    spec = importlib.util.spec_from_file_location('afs_upgrade_candidate', HERE.parent / 'candidate.py')
    candidate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(candidate)
    manifest, registry = candidate.identity(bundle / 'bundle.json', bundle / 'registry-images.json', commit, True)
    if not candidate.afs_handoff.enabled(manifest['package']):
        raise ValueError('baseline must be an AFS ON build')
    return manifest, registry, candidate.afs_handoff.artifact_identity(manifest['package'], commit)


def collect(component, node, directory, identity):
    directory.mkdir()
    for name in ('afs-meta', 'afs-node'):
        component.copy_from(node, remote_join('/opt/adx/package/bin', name), directory / name)
        (directory / name).chmod(0o755)
    (directory / 'artifact-identity.json').write_text(json.dumps(identity, indent=2) + '\n')


def load_runner(module):
    path = ROOT / 'afs/tests/tools' / (module + '.py')
    spec = importlib.util.spec_from_file_location('afs_' + module, path)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    return runner


def performance_summary(report):
    comparison = report['comparison']

    def largest(names):
        return sorted(names, key=lambda key: comparison['metrics'][key]['delta_pct'], reverse=True)[:4]

    suspected = comparison['suspected_slowdowns']
    watched = (report.get('gate') or {}).get('metrics', {})
    over = [name for name, item in watched.items() if item['status'] == 'REGRESSION']
    return {
        'status': report['status'], 'report': 'afs/report.md', 'result': 'afs/result.json',
        'metric_count': len(comparison['metrics']), 'watched_count': len(watched),
        'suspected_count': len(suspected), 'suspected_slowdowns': largest(suspected),
        'regression_count': len(over), 'regressions': largest(over),
    }


def performance_case(component, inputs, old, new, output, record):
    options = component.performance_options
    runner = load_runner('ownerfs_perf')
    signal.alarm(PERFORMANCE_TIMEOUT)
    try:
        report = runner.exercise(component.config, inputs / 'baseline', inputs / 'current', output, **options)
        if not isinstance(report, dict):
            raise ValueError('OwnerFs performance report missing')
        runner.validate_report(report, old, new, **options)
        record['performance'] = performance_summary(report)
        if report.get('status') not in ('MEASURED', 'WITHIN_BUDGET'):
            raise ValueError(f"OwnerFs performance {report.get('status')}; see afs/result.json")
        saved = output / 'result.json'
        if not saved.is_file() or json.loads(saved.read_text()) != json.loads(json.dumps(report)):
            raise ValueError('saved OwnerFs performance result is missing or differs from the validated report')
    finally:
        signal.alarm(0)


def scenarios(component, checks):
    from manifest import LABEL

    run = component.run
    mixed = component.check_name == PROTOCOL_TARGET
    performance = component.check_name == PERFORMANCE_TARGET
    with run.case(component.check_name, checks) as record, tempfile.TemporaryDirectory(prefix='afs-upgrade-') as temp:
        inputs = Path(temp)
        baseline, registry, old = download_baseline(inputs)
        same_commit = old['commit'] == component.package['commit']
        if old['target'] != component.package['target']:
            raise ValueError('AFS baseline and current package require the same target')
        if same_commit and (mixed or performance):
            raise ValueError('selected AFS comparison requires distinct product commits')
        if performance:
            profile = component.package.get('profile')
            if not profile or baseline['package'].get('profile') != profile:
                raise ValueError('OwnerFs baseline and current build profiles must match')
            old = dict(old, profile=profile)
        image = registry['references']['node']
        pod = {
            'apiVersion': 'v1', 'kind': 'Pod',
            'metadata': {'name': BASELINE_POD, 'namespace': run.id, 'labels': {LABEL: run.id}},
            'spec': {
                'restartPolicy': 'Never', 'automountServiceAccountToken': False,
                'nodeSelector': {'kubernetes.io/os': 'linux', 'kubernetes.io/arch': baseline['architecture']},
                'containers': [{
                    'name': 'platform', 'image': image, 'command': ['sleep', '3600'],
                    'resources': {'requests': {'cpu': '50m', 'memory': '64Mi'},
                                  'limits': {'cpu': '250m', 'memory': '256Mi'}},
                }],
            },
        }
        if component.registry_auth:
            pod['spec']['imagePullSecrets'] = [{'name': 'adx-test-registry'}]
        run.apply(pod)
        run.kube('-n', run.id, 'wait', 'pod/' + BASELINE_POD, '--for=condition=Ready',
                 '--timeout=180s', timeout=200)
        old_inputs = inputs / 'baseline'
        collect(component, BASELINE_POD, old_inputs, old)
        new_inputs = inputs / 'current'
        identity_path = inputs / 'new-identity.json'
        component.copy_from('afs-m', '/opt/adx/e2e/afs-tests/inputs/artifact-identity.json', identity_path)
        new = json.loads(identity_path.read_text())
        if new['commit'] != component.package['commit'] or new['target'] != old['target']:
            raise ValueError('current executable identity differs from its bundle')
        if performance:
            new = dict(new, profile=profile)
            files = component.package['files']
            expected = {name: files[remote_join('bin', name)] for name in ('afs-meta', 'afs-node')}
            if new.get('binaries') != expected:
                raise ValueError('OwnerFs current executable digests differ from the bundle')
        collect(component, 'afs-m', new_inputs, new)
        (run.output / 'baseline.json').write_text(json.dumps({
            'build': os.environ[BUILD_ENV], 'image': image, 'commit': old['commit'], 'target': old['target'],
        }, indent=2) + '\n')

        test_root = ROOT / 'afs/tests'
        path = str(test_root)
        path_added = path not in sys.path
        if path_added:
            sys.path.append(path)
        handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGALRM, signal.SIGTERM, signal.SIGINT)}
        output = run.output / 'afs'
        component.attempted_cases = True
        try:
            signal.signal(signal.SIGALRM, _timeout)
            if performance:
                performance_case(component, inputs, old, new, output, record)
            elif mixed:
                runner = load_runner('mixed_protocols')
                admission = os.getenv(PROTOCOL_ADMISSION_ENV)
                versions = os.getenv(PROTOCOL_VERSIONS_ENV)
                requested = os.getenv(PROTOCOL_CASES_ENV)
                if admission is not None and requested is not None:
                    raise ValueError('choose the protocol matrix or one admission direction')
                if (admission is None) != (versions is None):
                    raise ValueError(f'specify {PROTOCOL_ADMISSION_ENV} and {PROTOCOL_VERSIONS_ENV} together')
                selection = (runner.selected_cases(requested) if admission is None
                             else runner.admission_cases(admission))
                expected = len(selection)
                entries, cleanup_errors = runner.exercise(
                    component.config, old_inputs, new_inputs, output, selection,
                    admission=admission, admission_versions=versions,
                )
            else:
                runner = load_runner('version_switch')
                selection = runner.selected_cases(os.getenv(UPGRADE_CASE_ENV), same_commit=same_commit)
                expected = len(selection)
                entries, cleanup_errors = runner.exercise(
                    component.config, old_inputs, new_inputs, output, selection=selection,
                )
        finally:
            for sig, handler in handlers.items():
                signal.signal(sig, handler)
            if path_added:
                sys.path.remove(path)
            cleanup = output / 'cleanup.json'
            if cleanup.is_file():
                receipt = json.loads(cleanup.read_text())
                if isinstance(receipt, dict):
                    component.normal_cleanup = receipt
        if performance:
            receipt = component.normal_cleanup
            if not isinstance(receipt, dict) or receipt.get('status') != 'PASS' or receipt.get('errors') != []:
                raise ValueError('OwnerFs performance normal cleanup failed or is unconfirmed')
            return
        record['subcases'] = [
            {'id': entry['id'], 'status': entry['status'], 'error': entry.get('error'),
             'phases': entry['phases']}
            for entry in entries
        ]
        if len(entries) != expected or cleanup_errors or any(item['status'] != 'passed' for item in entries):
            if mixed:
                raise ValueError('AFS mixed-protocol assertions failed; see afs/result.json and per-case logs')
            raise ValueError('AFS upgrade/rollback assertions failed; see afs/result.json and per-case logs')


def _timeout(_signum, _frame):
    raise TimeoutError('AFS comparison exceeded its time budget')

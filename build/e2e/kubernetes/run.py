#!/usr/bin/env python3
"""Buildkite Kubernetes acceptance, sharing business scenarios with local E2E."""

import argparse
import base64
import importlib.util
import ipaddress
import json
import logging
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path


def _executable(name, environment=None, cwd=None):
    """Resolve an external command using the child's execution environment."""
    directory = os.getcwd() if cwd is None else os.path.abspath(cwd)
    search_path = os.pathsep.join(
        os.path.abspath(os.path.join(directory, entry)) for entry in os.get_exec_path(environment)
    )
    executable = shutil.which(name, path=search_path)
    if executable is None:
        raise FileNotFoundError(f"required executable not found: {name}")
    return os.path.abspath(executable)


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
spec = importlib.util.spec_from_file_location('e2e_common', HERE.parent / 'run.py')
common = importlib.util.module_from_spec(spec)
spec.loader.exec_module(common)
sys.path.insert(0, str(HERE))
from manifest import LABEL, resources
from adx_targets import CATEGORY_STAGES as ADX_CATEGORY_STAGES
import afs_upgrade
from afs_component import CATEGORY_STAGES as AFS_CATEGORY_STAGES
from afs_component import COMPONENT_TARGETS as AFS_COMPONENT_TARGETS
from afs_component import Component as AfsComponent
from afs_gate import execute_plan, finish_plan, plan_report, write_stdout
from afs_product import Product as AfsProduct, resources as afs_product_resources


def validate_physical_placement(placement, required):
    hosts = {item['host'] for item in placement}
    if required and len(hosts) < 2:
        raise RuntimeError('full profile requires two distinct Kubernetes workers')


_harness_spec = importlib.util.spec_from_file_location('shared_e2e_harness', HERE.parent / 'harness.py')
shared_harness = importlib.util.module_from_spec(_harness_spec)
_harness_spec.loader.exec_module(shared_harness)
_candidate_spec = importlib.util.spec_from_file_location('shared_e2e_candidate', HERE.parent / 'candidate.py')
candidate = importlib.util.module_from_spec(_candidate_spec)
_candidate_spec.loader.exec_module(candidate)


def source_commit():
    return shared_harness.source_commit()


def stage_harness(destination, package_manifest=None, harness_commit=None):
    return shared_harness.stage_harness(destination, package_manifest, harness_commit)


def identity(bundle, registry, commit=None, ci=False):
    return candidate.identity(bundle, registry, commit, ci)


def fixed_candidate(bundle, registry, commit, afs_required=False, contracts_required=False):
    return candidate.fixed_candidate(bundle, registry, commit, afs_required, contracts_required)


def category_plan(profile, case):
    registries = (ADX_CATEGORY_STAGES, AFS_CATEGORY_STAGES)
    if not any(case in registry for registry in registries):
        return ()
    if profile != 'full':
        raise ValueError(f'{case} requires the full Kubernetes profile as a targeted category')
    plan = tuple(stage for registry in registries for stage in registry.get(case, ()))
    names = [name for name, _, _ in plan]
    valid_names = all(re.fullmatch('[a-z0-9][a-z0-9-]*', name) for name in names)
    if not names or len(names) != len(set(names)) or not valid_names:
        raise ValueError(f'{case} requires nonempty, distinct phase names')
    category_names = ADX_CATEGORY_STAGES.keys() | AFS_CATEGORY_STAGES.keys()
    if any(not target or target in category_names for _, _, target in plan):
        raise ValueError(f'{case} phases require concrete targets')
    return plan


def candidate_requirements(profile, case):
    plan = category_plan(profile, case)
    targets = tuple(target for _, _, target in plan) if plan else (case,)
    return {
        'afs_required': any(target and target.startswith('afs-') for target in targets),
        'contracts_required': any(AFS_COMPONENT_TARGETS.get(target, False) for target in targets),
    }


def verify_only(args, output):
    """Write input admission evidence without accessing Kubernetes or registry APIs."""
    report = {'scope': 'fixed-candidate-inputs', 'deployment_performed': False, 'status': 'failed'}
    try:
        manifest, published = fixed_candidate(
            args.bundle, args.registry_images, args.artifact_commit,
            **candidate_requirements(args.profile, args.case),
        )
        if args.case == afs_upgrade.PERFORMANCE_TARGET:
            report['performance_options'] = afs_upgrade.performance_options(manifest['package'])
        report.update(status='passed', product_commit=manifest['package']['commit'],
                      target=manifest['package']['target'], architecture=manifest['architecture'],
                      with_afs=common.afs_handoff.enabled(manifest['package']),
                      sdk=manifest['sdk'], backend=manifest['backend'],
                      bundle_sha256=common.sha(args.bundle), references=published['references'])
    except (OSError, ValueError, KeyError, TypeError) as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'
    (output / 'inputs.json').write_text(json.dumps(report, indent=2) + '\n')
    write_stdout(json.dumps(report))
    return 0 if report['status'] == 'passed' else 1


def credentials(directory, image, runtime_image):
    subprocess.run([sys.executable, str(ROOT / 'build/ci/rpc_certificates.py'), str(directory / 'tls')], check=True)
    tls = directory / 'tls'

    def openssl(*args):
        subprocess.run(
            [_executable('openssl'), *map(str, args)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )

    openssl(
        'req',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-keyout',
        tls / 'node2.key',
        '-out',
        tls / 'node2.csr',
        '-subj',
        '/CN=ADX test node2',
    )
    openssl(
        'x509',
        '-req',
        '-in',
        tls / 'node2.csr',
        '-CA',
        tls / 'ca.pem',
        '-CAkey',
        tls / 'ca.key',
        '-CAcreateserial',
        '-out',
        tls / 'node2.pem',
        '-days',
        '2',
        '-extfile',
        tls / 'extensions.cnf',
    )
    openssl('x509', '-in', tls / 'node2.pem', '-outform', 'DER', '-out', tls / 'node2.der')
    for name in ('api-key', 'other-key', 'admin-key', 'redis-key'):
        path = directory / name
        path.write_text(secrets.token_hex(32))
        path.chmod(0o600)
    (directory / 'redis-acl').write_text('user default on >' + (directory / 'redis-key').read_text() + ' ~* &* +@all\n')
    (directory / 'redis-acl').chmod(0o600)
    (directory / 'image').write_text(image)
    (directory / 'runtime-image').write_text(runtime_image)
    data = {
        p.name: base64.b64encode(p.read_bytes()).decode()
        for p in tls.iterdir()
        if p.suffix in ('.pem', '.key', '.der') and p.name != 'ca.key'
    }
    data.update(
        {
            name: base64.b64encode((directory / name).read_bytes()).decode()
            for name in ('api-key', 'other-key', 'admin-key', 'redis-key', 'redis-acl', 'image', 'runtime-image')
        }
    )
    return data


def selected_checks(profile, selected_case):
    plan = category_plan(profile, selected_case)
    if plan:
        return tuple(name for name, _, _ in plan)
    if selected_case in ('afs-sdk', 'afs-sdk-full'):
        if profile != 'full':
            raise ValueError('afs-sdk requires the full Kubernetes profile')
        suffix = '-full' if selected_case.endswith('-full') else ''
        return ('afs-sdk-ownerfs' + suffix, 'afs-sdk-dfs' + suffix)
    if selected_case in AFS_COMPONENT_TARGETS:
        if profile != 'full':
            raise ValueError(f'{selected_case} requires the full Kubernetes profile as a targeted case')
        return (selected_case,)
    if selected_case == 'redis-pod-restart':
        if profile != 'full':
            raise ValueError('redis-pod-restart requires the full Kubernetes profile')
        return ('redis-pod-restart',)
    return common.selected_checks(profile, selected_case)


def default_redis_storage_class(value):
    """Choose one cluster-default dynamic class before creating test resources."""
    classes = value.get('items') if isinstance(value, dict) else None
    if not isinstance(classes, list):
        raise ValueError('Kubernetes StorageClass list is invalid')
    defaults = []
    for item in classes:
        if item.get('provisioner') in (None, 'kubernetes.io/no-provisioner'):
            continue
        annotations = item.get('metadata', {}).get('annotations', {})
        is_default = annotations.get(
            'storageclass.kubernetes.io/is-default-class',
            annotations.get('storageclass.beta.kubernetes.io/is-default-class', 'false'),
        )
        if is_default == 'true':
            defaults.append(item['metadata']['name'])
    if len(defaults) != 1:
        raise ValueError(
            ('redis-pod-restart requires one default dynamic StorageClass or an explicit --redis-storage-class')
        )
    return defaults[0]


def storage_class_inventory(value):
    """Record public selection fields without copying arbitrary annotations."""
    classes = value.get('items') if isinstance(value, dict) else None
    if not isinstance(classes, list):
        raise ValueError('Kubernetes StorageClass list is invalid')
    inventory = []
    for item in classes:
        metadata = item.get('metadata', {})
        annotations = metadata.get('annotations', {})
        provisioner = item.get('provisioner')
        inventory.append(
            {
                'name': metadata.get('name'),
                'provisioner': provisioner,
                'volume_binding_mode': item.get('volumeBindingMode'),
                'reclaim_policy': item.get('reclaimPolicy'),
                'default': annotations.get(
                    'storageclass.kubernetes.io/is-default-class',
                    annotations.get('storageclass.beta.kubernetes.io/is-default-class'),
                )
                == 'true',
                'dynamic': provisioner not in (None, 'kubernetes.io/no-provisioner'),
            }
        )
    return sorted(inventory, key=lambda item: item['name'] or '')


class KubernetesRun(common.Run):
    def __init__(
        self, output, kubeconfig, context=None, profile="k8s-basic", selected_case=None, redis_storage_class=None
    ):
        super().__init__(output)
        self.kubectl = ['kubectl', '--kubeconfig', str(kubeconfig.resolve())]
        if context:
            self.kubectl += ['--context', context]
        self.namespace_uid = None
        self.namespace_attempted = False
        self.harness = None
        self.profile = profile
        self.selected_case = selected_case
        self.redis_storage_class = redis_storage_class
        self.redis_pod_manifest = None
        self.afs_component = AfsComponent.for_target(self, selected_case)
        self.afs_product = (AfsProduct(self, full=selected_case.endswith('-full'))
                            if selected_case in ('afs-sdk', 'afs-sdk-full') else None)
        self.stop_evidence = 'stop' in selected_checks(profile, selected_case)

    def kube(self, *args, timeout=180):
        return self.command(
            [*self.kubectl, *args],
            timeout,
            stream=not any(pair == ('-o', 'json') for pair in zip(args, args[1:])),
        )

    def apply(self, value):
        # Secret bodies stay on stdin; redact any API validation error that echoes values.
        if value['kind'] == 'Secret':
            for encoded in value.get('data', {}).values():
                self.redactions.add(encoded)
                decoded = base64.b64decode(encoded).decode(errors='replace')
                self.redactions.update(line for line in decoded.splitlines() if len(line) >= 8)
                self.redactions.add(decoded)
            self.redactions.discard('')
        self.command(
            [*self.kubectl, 'create', '-f', '-'],
            timeout=60,
            input_data=json.dumps(value),
            label='kubectl create ' + value['kind'] + '/' + value['metadata']['name'],
        )

    def execute(self, node, *args, timeout=180):
        return self.kube('-n', self.id, 'exec', node, '-c', 'platform', '--', *args, timeout=timeout)

    def sdk_instances(self):
        return json.loads(self.execute('node1', 'cat', '/evidence/sdk/sdk-result.json'))['instances']

    def sync_harness(self, commit, product_commit=None, package_manifest=None, nodes=None):
        with tempfile.TemporaryDirectory(prefix='adx-e2e-harness-') as directory:
            harness = Path(directory) / 'e2e'
            files = stage_harness(harness, package_manifest, commit)
            with_afs = package_manifest is not None and common.afs_handoff.enabled(package_manifest)
            if with_afs:
                shutil.copyfile(harness / 'afs-tests/manifest.json', self.output / 'afs-tests.json')
            self.harness = {
                'schema_version': 1,
                'commit': commit,
                'product_commit': product_commit,
                'files': files,
            }
            manifest = json.dumps(self.harness, indent=2) + '\n'
            (harness / 'harness.json').write_text(manifest)
            (self.output / 'harness.json').write_text(manifest)
            self.event('[DEPLOY] Syncing E2E harness commit=' + commit)
            verify = (
                "import hashlib,json,pathlib;"
                "root=pathlib.Path('/opt/adx/e2e');"
                "manifest=json.loads((root/'harness.json').read_text());"
                "bad=[name for name,digest in manifest['files'].items() "
                "if hashlib.sha256((root/name).read_bytes()).hexdigest()!=digest];"
                "assert not bad,bad"
            )
            for node in self.nodes if nodes is None else nodes:
                if with_afs:
                    # Replace only test-owned assets from the image; product bytes remain immutable.
                    self.execute(node, 'rm', '-rf', '/opt/adx/e2e/afs-tests', timeout=30)
                self.kube(
                    '-n', self.id, 'cp', str(harness) + '/.', node + ':/opt/adx/e2e', '-c', 'platform', timeout=60
                )
                self.execute(node, 'python3', '-c', verify, timeout=30)
                if with_afs:
                    self.execute(
                        node, 'python3', '/opt/adx/e2e/afs_handoff.py', 'materialize',
                        '--assets', '/opt/adx/e2e/afs-tests', '--package', '/opt/adx/package',
                        '--harness-commit', commit, '--product-commit', product_commit,
                        '--target', package_manifest['target'], timeout=60,
                    )
            self.event('[PASS] Current E2E harness synchronized and verified')

    def deploy(
        self, m, refs, data, registry_auth=None, node_names=(), require_distinct_workers=False, harness_commit=None
    ):
        if self.afs_component:
            self.afs_component.deploy(m, refs, registry_auth, node_names, require_distinct_workers,
                                      harness_commit or source_commit())
            return
        if self.afs_product and not m['package'].get('with_afs'):
            raise ValueError('SDK-on-AFS requires an AFS ON candidate')
        write_stdout('--- Kubernetes deployment')
        self.event('[DEPLOY] namespace=' + self.id + '; eligible nodes=' + ','.join(node_names))
        # Check credentials/connectivity before creating any test resource.
        self.kube('version', '-o', 'json', timeout=30)
        if self.selected_case == 'redis-pod-restart' and self.redis_storage_class is None:
            classes = json.loads(self.kube('get', 'storageclasses', '-o', 'json', timeout=30))
            (self.output / 'storage-classes.json').write_text(
                json.dumps(storage_class_inventory(classes), indent=2) + '\n'
            )
            self.redis_storage_class = default_redis_storage_class(classes)
        if self.redis_storage_class is not None:
            (self.output / 'redis-storage-class.json').write_text(
                json.dumps({'name': self.redis_storage_class}, indent=2) + '\n'
            )
            self.event('[DEPLOY] Redis StorageClass=' + self.redis_storage_class)
        self.namespace_attempted = True
        self.apply(
            {
                'apiVersion': 'v1',
                'kind': 'Namespace',
                'metadata': {
                    'name': self.id,
                    'labels': {LABEL: self.id, 'pod-security.kubernetes.io/enforce': 'privileged'},
                },
            }
        )
        namespace = json.loads(self.kube('get', 'namespace', self.id, '-o', 'json'))
        self.namespace_uid = namespace['metadata']['uid']
        self.apply(
            {
                'apiVersion': 'v1',
                'kind': 'Secret',
                'type': 'Opaque',
                'metadata': {'name': 'adx-test-credentials', 'namespace': self.id},
                'data': data,
            }
        )
        if registry_auth:
            auth = json.loads(registry_auth.read_text())
            if not isinstance(auth.get('auths'), dict):
                raise ValueError('registry auth must be a Docker config with auths')
            self.apply(
                {
                    'apiVersion': 'v1',
                    'kind': 'Secret',
                    'type': 'kubernetes.io/dockerconfigjson',
                    'metadata': {'name': 'adx-test-registry', 'namespace': self.id},
                    'data': {'.dockerconfigjson': base64.b64encode(registry_auth.read_bytes()).decode()},
                }
            )
        objects = resources(
            self.id, refs['node'], m['architecture'], registry_auth is not None, node_names, self.redis_storage_class
        )
        if self.afs_product:
            objects = afs_product_resources(objects, self.id, refs['node'], m['architecture'],
                                            registry_auth is not None, node_names)
        # Public manifest contains Secret references, never Secret contents.
        (self.output / 'resources.json').write_text(
            json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': objects}, indent=2)
        )
        for obj in objects:
            self.apply(obj)
            if obj['kind'] == 'Pod' and obj['metadata']['name'] in ('node1', 'node2'):
                self.nodes.append(obj['metadata']['name'])
            if obj['kind'] == 'Pod' and obj['metadata']['name'] == 'redis':
                self.redis_pod_manifest = obj
        self.kube('-n', self.id, 'get', 'pods', '-o', 'wide')
        self.event('[DEPLOY] Waiting for Pod readiness and image pulls')
        self.kube('-n', self.id, 'wait', 'pod', '--all', '--for=condition=Ready', '--timeout=300s', timeout=320)
        pods = json.loads(self.kube('-n', self.id, 'get', 'pods', '-o', 'json'))['items']
        placement = [
            {'pod': p['metadata']['name'], 'host': p['spec']['nodeName'], 'ip': p['status']['podIP']} for p in pods
        ]
        validate_physical_placement(
            [item for item in placement if item['pod'] in self.nodes],
            require_distinct_workers,
        )
        (self.output / 'placement.json').write_text(json.dumps(placement, indent=2) + '\n')
        write_stdout('Kubernetes placement: ' + json.dumps(placement))
        ingress_pod = next(p for p in pods if p['metadata']['name'] == 'node1')
        ingress_ip = str(ipaddress.ip_address(ingress_pod['status']['podIP']))
        api_clients = ['127.0.0.1/32'] + [
            str(ipaddress.ip_network(pod['status']['podIP']))
            for pod in pods if pod['metadata']['name'] in self.nodes
        ]
        self.sync_harness(harness_commit or source_commit(), m['package']['commit'], m['package'])
        if self.afs_product:
            self.afs_product.configure(m['package'], pods, harness_commit or source_commit())
        self.event('[DEPLOY] Checking OCI runtime and bridge netfilter prerequisites')
        for node in self.nodes:
            self.execute(node, 'python3', '-u', '/opt/adx/e2e/preflight.py', '--runtime-source', 'image')
        self.event('[DEPLOY] Configuring nodes and starting sandboxd')
        for node in self.nodes:
            self.execute(
                node,
                'env',
                'ADX_E2E_INGRESS_IP=' + ingress_ip,
                'ADX_E2E_API_CLIENT_CIDRS=' + ','.join(api_clients),
                *common.setup_environment(self.selected_case),
                'python3',
                '/opt/adx/e2e/node.py',
                'setup',
                node,
            )
            if self.afs_product:
                self.afs_product.configure_runtime(node)
            self.execute(
                node,
                'sh',
                '-c',
                'python3 /opt/adx/e2e/node.py services ' + node + ' > /evidence/services-' + node + '.log 2>&1 &',
            )
        self.event('[DEPLOY] Waiting for sandboxd; starting ADX supervisor and services')
        for node in self.nodes:
            self.helper(node, 'backend-ready', timeout=40)
            self.execute(
                node,
                'sh',
                '-c',
                '/opt/adx/package/bin/adxctl run --config /tmp/adx-e2e/deployment.yaml'
                ' > /evidence/supervisor-' + node + '.log 2>&1 &',
            )
        # Pod Ready only means the fixture is available; platform readiness is a separate gate.
        self.event('[DEPLOY] Waiting for Coordinator registration, reconciliation and routes')
        self.helper('node1', 'ready', timeout=150)
        self.event('[PASS] Kubernetes deployment and platform readiness')
        self.kube('-n', self.id, 'get', 'pods', '-o', 'wide')

    def restart_redis_pod(self):
        if self.redis_pod_manifest is None:
            raise ValueError('persistent Redis Pod is not deployed')
        old = json.loads(self.kube('-n', self.id, 'get', 'pod', 'redis', '-o', 'json'))
        claim = json.loads(self.kube('-n', self.id, 'get', 'pvc', 'redis-data', '-o', 'json'))
        pod_uid = old['metadata']['uid']
        claim_uid = claim['metadata']['uid']
        (self.output / 'redis-pod-before.log').write_text(
            self.kube('-n', self.id, 'logs', 'redis', '-c', 'redis', timeout=20)
        )
        self.kube('-n', self.id, 'delete', 'pod', 'redis', '--wait=true', '--timeout=180s', timeout=200)
        self.apply(self.redis_pod_manifest)
        self.kube('-n', self.id, 'wait', 'pod/redis', '--for=condition=Ready', '--timeout=300s', timeout=320)
        new = json.loads(self.kube('-n', self.id, 'get', 'pod', 'redis', '-o', 'json'))
        retained = json.loads(self.kube('-n', self.id, 'get', 'pvc', 'redis-data', '-o', 'json'))
        if not (new['metadata']['uid'] != pod_uid):
            raise AssertionError('Redis Pod was not replaced')
        if not (retained['metadata']['uid'] == claim_uid):
            raise AssertionError('Redis PVC identity changed')
        evidence = {'pod_before': pod_uid, 'pod_after': new['metadata']['uid'], 'pvc_uid': claim_uid}
        (self.output / 'redis-pod-identity.json').write_text(json.dumps(evidence, indent=2) + '\n')
        return evidence

    def scenarios(self, checks, required):
        if self.afs_component:
            self.afs_component.scenarios(checks)
            return
        if self.afs_product:
            self.afs_product.scenarios(checks)
            return
        if required != ('redis-pod-restart',):
            super().scenarios(checks, required)
            return
        with self.case('redis-pod-restart', checks) as record:
            self.event(
                'Create live instances on both workers, replace only the Redis Pod, '
                'and verify PVC, ownership, backend identities and public SDK access'
            )
            self.execute(
                'node1', '/opt/adx/client/bin/python', '-u', '/opt/adx/e2e/scenarios.py', 'create-marker', timeout=300
            )
            for node in self.nodes:
                self.helper(node, 'capture-backend', node)
            self.helper('node1', 'redis-pod-before', timeout=20)
            self.restart_redis_pod()
            self.helper('node1', 'ready', timeout=150)
            self.helper('node1', 'redis-pod-after', timeout=45)
            for node in self.nodes:
                self.helper(node, 'unchanged', node)
            output = self.execute(
                'node1', '/opt/adx/client/bin/python', '-u', '/opt/adx/e2e/scenarios.py', 'recovered-marker', timeout=90
            )
            record['subcases'] = common.sdk_subcases_from_output(output)
            self.execute(
                'node1',
                '/opt/adx/client/bin/python',
                '-u',
                '/opt/adx/e2e/scenarios.py',
                'cleanup-live-redis',
                timeout=90,
            )
            for node in self.nodes:
                self.helper(node, 'empty', node)

    def cleanup(self):
        if self.afs_component:
            return self.afs_component.cleanup()
        write_stdout('--- Kubernetes cleanup')
        self.event('[CLEANUP] Collect diagnostics, stop services and delete ' + self.id)
        errors = []
        if self.afs_product:
            errors += self.afs_product.cleanup()
        if not self.namespace_attempted:
            return errors
        try:
            text = self.kube('get', 'namespace', self.id, '--ignore-not-found', '-o', 'json', timeout=30)
            if not text.strip():
                return errors
            namespace = json.loads(text)
            meta = namespace['metadata']
            if meta.get('labels', {}).get(LABEL) != self.id or (
                self.namespace_uid and meta['uid'] != self.namespace_uid
            ):
                raise RuntimeError('namespace ownership changed; refusing cleanup')
            # Collect before deleting pods, even when only part of deployment succeeded.
            for args in [('get', 'pods,services', '-o', 'wide'), ('get', 'events', '--sort-by=.lastTimestamp')]:
                try:
                    self.kube('-n', self.id, *args, timeout=20)
                except Exception:
                    logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
            for node in reversed(self.nodes):
                try:
                    # If the scenario already stopped it, skip the unavailable supervisor.
                    action = 'stop' if self.stop_evidence else 'cleanup'
                    self.execute(
                        node,
                        'sh',
                        '-c',
                        'test -f /evidence/stop-' + node + '.json || '
                        'python3 /opt/adx/e2e/node.py ' + action + ' ' + node,
                        timeout=180,
                    )
                except Exception as e:
                    errors.append(f'{node} stop: {e}')
                try:
                    # The selected stop case writes final observability evidence.
                    # Always copy after teardown so the summary sees final diagnostics.
                    self.helper(node, 'collect', node, timeout=20)
                    self.kube(
                        '-n',
                        self.id,
                        'cp',
                        node + ':/evidence/.',
                        str(self.output / node),
                        '-c',
                        'platform',
                        timeout=60,
                    )
                except Exception as e:
                    errors.append(f'{node} diagnostics: {e}')
            if self.redis_pod_manifest is not None:
                try:
                    (self.output / 'redis-pod-after.log').write_text(
                        self.kube('-n', self.id, 'logs', 'redis', '-c', 'redis', timeout=20)
                    )
                except Exception as e:
                    errors.append(f'redis diagnostics: {e}')
            self.kube('delete', 'namespace', self.id, '--wait=true', '--timeout=180s', timeout=200)
            if self.kube('get', 'namespace', self.id, '--ignore-not-found', '-o', 'name').strip():
                raise RuntimeError('test namespace remains')
            self.event('[CLEANUP] Namespace deletion verified')
        except Exception as e:
            errors.append(str(e))
        self.event('[FAIL] cleanup: ' + '; '.join(errors) if errors else '[PASS] Kubernetes cleanup')
        return errors


def write_junit(path, report):
    common.write_junit(path, report, 'platform-kubernetes-e2e')


def run_category(args, output, plan):
    report = plan_report('targeted-category', args.profile, plan)
    report.update(deployment='kubernetes', selected_case=args.case)
    requirements = candidate_requirements(args.profile, args.case)
    commit = args.artifact_commit or os.getenv('ADX_E2E_ARTIFACT_COMMIT') or os.getenv('BUILDKITE_COMMIT')
    try:
        if commit:
            fixed_candidate(args.bundle, args.registry_images, commit, **requirements)
        else:
            manifest, _ = identity(args.bundle, args.registry_images)
            common.afs_handoff.verify_bundle(args.bundle.parent, manifest,
                                             expected_mode=True if requirements['afs_required'] else None)
            common.afs_contracts.verify_bundle(args.bundle.parent, manifest,
                                               required=requirements['contracts_required'])
    except (OSError, ValueError, KeyError, TypeError) as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'
        return finish_plan(output, report, write_junit)
    return execute_plan(args, output, plan, report, source_commit(), selected_checks, write_junit)


def main():
    p = argparse.ArgumentParser()
    for arg in ('bundle', 'registry-images', 'output'):
        p.add_argument('--' + arg, type=Path, required=True)
    p.add_argument('--kubeconfig', type=Path)
    p.add_argument('--artifact-commit', help='require this exact clean product commit, including outside CI')
    p.add_argument('--verify-only', action='store_true', help='verify fixed input manifests; do not deploy')
    p.add_argument('--context')
    p.add_argument('--node-name', action='append', default=[], help='eligible Kubernetes node; repeat for a pool')
    p.add_argument('--registry-auth', type=Path)
    p.add_argument('--profile', choices=('l0', 'k8s-basic', 'full'), default='k8s-basic')
    p.add_argument('--case', help='run one case as a targeted diagnostic, not a Full gate')
    p.add_argument('--redis-storage-class', help='StorageClass for the targeted Redis Pod/PVC recovery case')
    a = p.parse_args()
    required = selected_checks(a.profile, a.case)
    if a.verify_only and not a.artifact_commit:
        p.error('--verify-only requires --artifact-commit')
    if not a.verify_only and a.kubeconfig is None:
        p.error('--kubeconfig is required for deployment')
    if a.redis_storage_class and a.case != 'redis-pod-restart':
        p.error('--redis-storage-class is only used by --case redis-pod-restart')
    output = a.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    if a.verify_only:
        return verify_only(a, output)
    plan = category_plan(a.profile, a.case)
    if plan:
        return run_category(a, output, plan)
    checks = []
    run = KubernetesRun(
        output,
        a.kubeconfig,
        a.context,
        a.profile,
        a.case,
        a.redis_storage_class if a.case == 'redis-pod-restart' else None,
    )
    error = None

    def cancel(signum, frame):
        raise InterruptedError(f'canceled by signal {signum}')

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, cancel)
    with tempfile.TemporaryDirectory(prefix='adx-k8s-secrets-') as private:
        try:
            if not a.kubeconfig.is_file():
                raise ValueError('target kubeconfig does not exist')
            expected_commit = os.getenv('ADX_E2E_ARTIFACT_COMMIT', os.getenv('BUILDKITE_COMMIT'))
            m, published = identity(a.bundle, a.registry_images, expected_commit, bool(os.getenv('BUILDKITE')))
            if a.artifact_commit:
                m, published = fixed_candidate(
                    a.bundle, a.registry_images, a.artifact_commit,
                    **candidate_requirements(a.profile, a.case),
                )
            (output / 'bundle.json').write_text(json.dumps(m, indent=2))
            (output / 'registry-images.json').write_text(json.dumps(published, indent=2))
            user_image = m['base_images']['execd']
            if not re.fullmatch(r'[^\s]+@sha256:[0-9a-f]{64}', user_image):
                raise ValueError('immutable custom user image required')
            data = credentials(Path(private), user_image, published['references']['execd'])
            run.deploy(
                m,
                published['references'],
                data,
                a.registry_auth,
                a.node_name,
                require_distinct_workers=a.profile == 'full',
                harness_commit=source_commit(),
            )
            run.scenarios(checks, required)
        except Exception as e:
            error = f'{type(e).__name__}: {e}'
            run.event('[FAIL] Kubernetes acceptance: ' + error)
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                signal.signal(sig, signal.SIG_IGN)
            cleanup_errors = run.cleanup()
            if not run.afs_component:
                (output / 'kubernetes-cleanup.json').write_text(json.dumps({
                    'status': 'FAIL' if cleanup_errors else 'PASS', 'errors': cleanup_errors,
                }, indent=2))
    report = common.finish_report(error, cleanup_errors, checks, required)
    report.update(
        run_id=run.id,
        deployment='kubernetes',
        profile='targeted' if a.case else a.profile,
        source_profile=a.profile,
        selected_case=a.case,
        harness=run.harness,
        cases=run.case_results,
    )
    (output / 'result.json').write_text(json.dumps(report, indent=2) + '\n')
    write_junit(output / 'junit.xml', report)
    write_stdout('--- Kubernetes acceptance result')
    for case in run.case_results:
        run.event(f"[{'PASS' if case['status'] == 'passed' else 'FAIL'}] {case['name']} ({case['seconds']:.3f}s)")
    for name in report['missing_checks']:
        run.event('[NOT RUN] ' + name)
    run.event(
        (
            f"[RESULT] "
            f"{report['status'].upper()}"
            f": "
            f"{len(checks)}"
            f"/"
            f"{len(required)}"
            f" cases passed; cleanup_errors="
            f"{len(cleanup_errors)}"
        )
    )
    write_stdout(json.dumps(report))
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())

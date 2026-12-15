#!/usr/bin/env python3
"""Read-only inventory of exported StoredEnvironment and Snapshot JSON lines."""

import argparse
import json
from pathlib import Path
import re
import sys


def inventory(lines, domain, arch):
    groups = {}
    unresolved = []

    def track(owner, spec, capture=None):
        bootstrap = (spec.get('runtime_profile') or {}).get('bootstrap', {})
        root = bootstrap.get('root', '')
        profile = (capture or {}).get('recovery_profile', {})
        if bootstrap.get('type') != 'bind':
            unresolved.append([owner, 'legacy layout or missing profile'])
            return
        split = bootstrap.get('entrypoint') == ['/__adx_init/adx-init']
        custom = bool(spec.get('image') or spec.get('execution', {}).get('rootfs'))
        if not custom and not split:
            unresolved.append([owner, 'embedded default root'])
            return
        digest = root.rsplit('/', 1)[-1]
        if (not re.fullmatch('[0-9a-f]{64}', digest) or not root.startswith('/')
                or not root.endswith('/execd/' + digest)):
            unresolved.append([owner, 'unrecognized bind root'])
            return
        artifact = (capture or {}).get('artifact', {})
        storage = artifact.get('storage', '')
        scope = artifact.get('scope', '')
        state = 'retain deployment'
        if capture is not None:
            if (profile.get('ADX_RECOVERY_EXECD_SHA256') != digest
                    or profile.get('ADX_RECOVERY_EXECD_BIND') != root
                    or split != (profile.get('ADX_RECOVERY_SPLIT_INIT') == '1')):
                unresolved.append([owner, 'missing or inconsistent capture evidence'])
                state = 'retain original pool'
            elif not scope or not storage or storage == 'local':
                state = 'retain local tree'
            else:
                state = 'verify archive'
        groups.setdefault((digest, root, storage, scope, state), []).append(owner)

    for line, raw in enumerate(lines, 1):
        value = json.loads(raw)
        if 'template' in value and 'artifact' in value:
            track('snapshot/' + value['id'], value['template'], value)
        elif 'spec' in value and 'assignment' in value:
            spec = value['spec']
            owner = 'environment/' + spec['id']
            track(owner, spec)
            result = value.get('result') or {}
            for field in ('checkpoint', 'snapshot_source'):
                point = result.get(field)
                if point:
                    track(owner + '/' + field + '/' + point['id'], result.get('spec', spec), point)
        else:
            unresolved.append([f'line {line}', 'unknown record'])
    return {
        'domain': domain, 'arch': arch, 'delete_allowed': False, 'unresolved': unresolved,
        'groups': [
            {'sha256': digest, 'root': root, 'storage': storage, 'scope': scope, 'action': state,
             'count': len(owners), 'owners': sorted(owners)}
            for (digest, root, storage, scope, state), owners in sorted(groups.items())
        ],
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('export', type=Path)
    parser.add_argument('--domain', required=True)
    parser.add_argument('--arch', required=True, choices=['x86_64', 'aarch64'])
    args = parser.parse_args()
    with args.export.open(encoding='utf-8') as records:
        json.dump(inventory(records, args.domain, args.arch), sys.stdout, indent=2)
    sys.stdout.write('\n')

#!/usr/bin/env python3
"""Public, installed SDK acceptance against a real provisioned ADX platform."""

# CLI progress and the JSON result are part of the acceptance driver output.
# ruff: noqa: T201

import argparse
import importlib.metadata
import json
import logging
import os
import pathlib
import time
import traceback

parser = argparse.ArgumentParser()
parser.add_argument('--endpoint', required=True)
parser.add_argument('--token-file', type=pathlib.Path, required=True)
parser.add_argument('--image', required=True)
parser.add_argument('--ca', type=pathlib.Path, required=True)
parser.add_argument('--output', type=pathlib.Path, required=True)
parser.add_argument('--runtime', default='runc')
parser.add_argument('--require-access', action='store_true', help='Require a schedulable inline Access v1 node')
args = parser.parse_args()
os.environ['SSL_CERT_FILE'] = str(args.ca.resolve())
from adx_environment import ConnectionConfig, Environment
from node import catalog

out = args.output.resolve()
out.mkdir(parents=True, exist_ok=True)
result = {
    'status': 'failed',
    'sdk_version': importlib.metadata.version('adx-environment'),
    'instances': [],
    'placements': [],
    'checks': [],
    'cases': [],
}
connection = ConnectionConfig(
    server_address=args.endpoint, token=args.token_file.read_text().strip(), use_tls=True, verify_tls=True
)
instances = []
try:
    if args.require_access:
        from adx_environment import resources
        from egress_ready import wait_for_access

        start = time.monotonic()
        result['access_node'] = wait_for_access(lambda: resources(connection=connection), runtime=args.runtime)
        result['cases'].append({'id': 'access.ready', 'status': 'passed', 'seconds': time.monotonic() - start})
    for i in range(2):
        start = time.monotonic()
        s = Environment(
            image=args.image,
            runtime=args.runtime,
            cpu=500,
            memory=512,
            idle_timeout=0,
            connection=connection,
            create_timeout=150,
        )
        instances.append(s)
        result['instances'].append(s.id)
        if not (s.is_running()):
            raise AssertionError()
        record = json.loads(catalog()['environment:' + s.id])
        result['placements'].append(
            {'id': s.id, 'node_id': record['assignment']['node_id'], 'generation': record['assignment']['generation']}
        )
        print('CREATED', s.id, 'seconds', round(time.monotonic() - start, 3), flush=True)
    result['cases'].append({'id': 'environment.create-query-two-nodes', 'status': 'passed', 'seconds': 0})
    for s in instances:
        r = s.commands.run("printf 'adx-e2e'; printf 'stderr-e2e' >&2; exit 7")
        if not (r.stdout == 'adx-e2e' and r.stderr == 'stderr-e2e' and r.exit_code == 7):
            raise AssertionError(repr(r))
        payload = b'adx-binary\x00\xff\n' * 10000
        s.files.write('/tmp/adx-e2e.bin', payload)
        if not (s.files.read('/tmp/adx-e2e.bin', format='bytes') == payload):
            raise AssertionError()
        matches = s.files.search('/tmp', 'adx-e2e.bin', depth=1, max_results=1)
        if len(matches) != 1 or matches[0].path != '/tmp/adx-e2e.bin' or matches[0].size != len(payload):
            raise AssertionError(matches)
        excluded = s.files.search('/tmp', 'adx-e2e.bin', exclude_patterns=['adx-e2e.bin'], depth=1)
        if excluded:
            raise AssertionError(excluded)
        result['checks'].append({'id': s.id, 'command': True, 'binary_file': True, 'file_search': True})
        print('COMMAND_AND_FILE_OK', s.id, flush=True)
    result['cases'].extend(
        [
            {'id': 'command.stdout-stderr-exit', 'status': 'passed', 'seconds': 0},
            {'id': 'filesystem.binary-roundtrip', 'status': 'passed', 'seconds': 0},
            {'id': 'filesystem.native-search', 'status': 'passed', 'seconds': 0},
        ]
    )
    for s in instances:
        s.kill()
        print('DELETED', s.id, flush=True)
    result['status'] = 'passed'
except Exception as e:
    result['error'] = f'{type(e).__name__}: {e}'
    traceback.print_exc()
finally:
    for s in instances:
        try:
            s.kill()
        except Exception:
            logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
        s.close()
    (out / 'sdk-result.json').write_text(json.dumps(result, indent=2) + '\n')
print(json.dumps(result), flush=True)
raise SystemExit(0 if result['status'] == 'passed' else 1)

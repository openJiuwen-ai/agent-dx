"""Process-level checks against an isolated, installed Environment CLI."""

import json
import os
import subprocess
import sys
import time
import uuid
from dataclasses import replace
from pathlib import Path

import cli_pagination
import cli_terminal


class Client:
    def __init__(self, connection, ca, executable=None):
        self.executable = executable or str(Path(sys.executable).with_name('adx-environment'))
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith('ADX_') and key != 'PYTHONPATH'}
        self.env.update(ADX_SERVER_ADDRESS=connection.server_address, ADX_TOKEN=connection.token,
                        ADX_TLS=str(int(connection.use_tls)), ADX_VERIFY_TLS='1', SSL_CERT_FILE=str(ca))

    def call(self, *args, code=0, data=b''):
        proc = subprocess.run([self.executable, *args], env=self.env, capture_output=True, input=data, timeout=180)
        if self.env['ADX_TOKEN'].encode() in proc.stdout + proc.stderr:
            raise AssertionError('credential appeared in CLI output')
        if proc.returncode != code:
            raise AssertionError((args[0], proc.returncode, proc.stderr[-500:]))
        return proc.stdout, proc.stderr

    def text(self, *args):
        return self.call(*args)[0].decode().strip()


def check_execution(cli, env_id):
    if cli.call('exec', env_id, 'printf OUT; printf ERR >&2; exit 9', '--timeout', '10', code=9) != (b'OUT', b'ERR'):
        raise AssertionError('ordinary exec lost output or exit status')
    out, err = cli.call('exec', '-it', env_id, '--', '/bin/sh', '-c',
                        'test -t 0 && printf "PTY:%s" "$1"; exit 17', 'sh', 'a b', code=17)
    if b'PTY:a b' not in out or b'Connecting to' not in err:
        raise AssertionError(('PTY argv or stream mismatch', out, err))
    # ASCII GS is a local escape only when stdin is a terminal.
    payload = b'cli-\x1dinput'
    out, _ = cli.call('exec', '-it', env_id, '--', '/bin/sh', '-c',
                      'input=$(cat); printf "tail:%s" "$input"; exit 17', data=payload, code=17)
    if b'tail:' + payload not in out:
        raise AssertionError(('missing output after EOF', out))
    marker = 'cli-' + uuid.uuid4().hex
    cli.call('exec', env_id, f'umask 022 && printf cli > /tmp/{marker}')
    entries = [line.split('\t') for line in cli.text('ls', env_id, '/tmp').splitlines()]
    if not any(row == ['644', '3', marker] for row in entries):
        raise AssertionError('ls did not report marker permissions, size and name')


def check_arguments(cli, env_id, forbidden):
    cli.call('exec', env_id, 'test ! -t 0')
    for argv in (['tty'], ['--', 'tty'], ['test', '1', '=', '1']):
        output, _ = cli.call('exec', '-it', env_id, *argv)
        if argv[-1] == 'tty' and b'/dev/' not in output:
            raise AssertionError('piped stdin did not allocate a PTY')
    args = ['a b', "quo'te", '-it', '--timeout']
    output, _ = cli.call('exec', '-it', env_id, '--', 'sh', '-c', 'printf "<%s>" "$@"', 'sh', *args)
    if output.strip() != ''.join('<' + arg + '>' for arg in args).encode():
        raise AssertionError(('lost argv boundaries', output))
    _, error = cli.call('exec', env_id, 'tail -f /dev/null', '--timeout', '1', code=1)
    if b'504' not in error or b'deadline exceeded' not in error:
        raise AssertionError(('unexpected timeout failure', error))
    for target in (forbidden, 'missing-' + uuid.uuid4().hex):
        for argv in ([target, 'printf denied'], ['-it', target, '--', 'sh', '-c', 'printf denied']):
            out, err = cli.call('exec', *argv, code=1)
            if out or not any(msg in err.lower() for msg in (b'403', b'404', b'not found', b'permission denied')):
                raise AssertionError('incorrect cross-tenant or missing environment result')


def create(cli, *args):
    env_id = cli.text('create', '--cpu', '500', '--memory', '512', *args)
    if not env_id or len(env_id.split()) != 1:
        raise AssertionError('CLI create returned no usable ID')
    return env_id


def cleanup(connection, ids):
    from adx_environment import Environment

    for env_id in ids:
        Environment.delete(env_id, connection=connection)


def image_case(connection, ca, image):
    cli = Client(connection, ca)
    env_id = create(cli, '--image', image)
    try:
        from adx_environment import Environment

        handle = Environment.from_id(env_id, connection=connection)
        try:
            check_execution(cli, env_id)
            handle.pause(timeout_seconds=120)
            if env_id in cli.text('list', '--quiet').splitlines():
                raise AssertionError('paused environment listed as running')
        finally:
            handle.close()
        cli.call('delete', env_id)
    finally:
        cleanup(connection, [env_id])


def run(connection, ca, other_key):
    """Run after SDK cleanup. Never delete a directory entry without proving ownership."""
    from adx_environment import Environment, resources

    cli = Client(connection, ca)
    cases = []

    def passed(name):
        cases.append({'id': 'cli.' + name, 'status': 'passed', 'seconds': round(time.monotonic() - start, 3)})

    start = time.monotonic()
    cli.call('--help')
    cli.call('exec', 'missing-command', code=2)
    for seconds in ('-1', '0', '86401'):
        _, err = cli.call('exec', 'unused', 'true', '--timeout', seconds, code=2)
        if b'--timeout must be between 1 and 86400' not in err:
            raise AssertionError('missing CLI timeout validation')
    cli.call('--no-verify-tls', '--ca-file', str(ca), 'list', code=2)
    if cli.call('list', '-q') != (b'', b''):
        raise AssertionError('expected an isolated, empty CLI tenant')
    passed('entry')
    start = time.monotonic()
    before = {n.id: n.allocatable['CPU'] for n in resources(connection=connection)}
    other_connection = replace(connection, token=other_key.read_text().strip())
    other = Client(other_connection, ca)
    owned, foreign = [], []
    try:
        owned.append(create(cli))
        owned.append(create(cli))
        report = cli.text('--ca-file', str(ca), 'resources', '--debug')
        raw, summary = report.split('=== Cluster Resource Summary ===')
        items = json.loads(raw.split('=== Raw JSON Response ===')[1])['items']
        if not items or not all(node['id'] in summary for node in items if node['capacity'].get('CPU', 0) >= 1000):
            raise AssertionError('resource summary differs from the raw response')
        if sum(before.values()) - sum(n['allocatable']['CPU'] for n in items) != 1000:
            raise AssertionError('resource view does not reflect both allocations')
        passed('resources')
        start = time.monotonic()
        ids = cli.text('list', '--quiet').splitlines()
        if sorted(ids) != sorted(owned):
            raise AssertionError('unexpected or missing IDs in CLI directory')
        rows = [line.split() for line in cli.text('list').splitlines()[2:]]
        if sorted(rows) != sorted([[item, 'e2e', 'running'] for item in owned]):
            raise AssertionError(('wrong tenant, state or ID', rows))
        if other.text('list', '-q'):
            raise AssertionError('other tenant saw the CLI environments')
        foreign.append(create(other))
        name = f'cli {uuid.uuid4().hex}+v1'
        named = Environment(connection=connection, name=name, cpu=500, memory=512)
        owned.append(named.id)
        named.close()
        if owned[-1] != f'default-{name}':
            raise AssertionError('SDK did not preserve the named environment ID')
        cli_pagination.check(cli, connection, owned)
        check_execution(cli, owned[-1])
        cli.call('delete', owned[-1])
        if sorted(cli.text('list', '-q').splitlines()) != sorted(ids):
            raise AssertionError('deleted or cross-tenant environment in running directory')
        passed('list')
        start = time.monotonic()
        check_execution(cli, ids[0])
        check_arguments(cli, ids[0], foreign[0])
        passed('exec')
        start = time.monotonic()
        cli_terminal.terminal_cases(cli, ids[0])
        cli_terminal.disconnect(cli, ids[0])
        cli_terminal.concurrency(cli, ids[0])
        passed('terminal')
        start = time.monotonic()
        ids = cli.text('list', '-q').splitlines()
        if sorted(ids) != sorted(owned[:2]):
            raise AssertionError('refusing to delete unowned IDs')
        batch = [ids[0], owned[-1], ids[0], ids[1]]
        lines = cli.text('delete', *batch).splitlines()
        if lines != ['deleted: ' + item for item in batch]:
            raise AssertionError('batch delete did not preserve success order')
        if other.text('exec', foreign[0], 'printf alive') != 'alive':
            raise AssertionError('other tenant affected by batch delete')
        other.call('delete', *foreign)
        deadline = time.monotonic() + 60
        while True:
            page, _ = Environment.list(connection=connection)
            available = {n.id: n.allocatable['CPU'] for n in resources(connection=connection)}
            if not page and available == before:
                break
            if time.monotonic() >= deadline:
                raise AssertionError('directory entries or allocations remain after CLI delete')
            time.sleep(0.25)
        if cli.call('list', '-q') != (b'', b''):
            raise AssertionError('quiet list must emit zero bytes when empty')
        owned.clear()
        foreign.clear()
        passed('delete')
    finally:
        try:
            cleanup(connection, owned)
        finally:
            cleanup(other_connection, foreign)
    return cases

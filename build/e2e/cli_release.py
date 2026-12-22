"""Compare isolated release installations against an otherwise idle, private loopback fixture."""

import argparse
import os
import select
import socket
import subprocess
from dataclasses import replace
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

from adx_environment import ConnectionConfig, Environment
from cli_acceptance import Client, cleanup, create


def baseline(executable, cli, *args, code=0):
    env = cli.env.copy()
    if executable.name == 'ak':
        env = {key.replace('ADX_', 'AKERNEL_', 1): value for key, value in env.items()}
    result = subprocess.run([executable, *args], env=env, input=b'', capture_output=True, timeout=180)
    if cli.env['ADX_TOKEN'].encode() in result.stdout + result.stderr:
        raise AssertionError('credential in baseline output')
    if result.returncode != code:
        raise AssertionError((executable.name, args[0], result.returncode))
    return result.stdout, result.stderr


def check_tls(connection, ca, *cmd):
    """A localhost-only certificate must fail against 127.0.0.1 and without the private CA."""
    port = urlsplit(urlunsplit(('https', connection.server_address, '', '', ''))).port
    with socket.create_server(('127.0.0.1', 0)) as gateway:
        cli = Client(connection, ca)
        cli.env.update(ADX_GATEWAY_ADDRESS=f'127.0.0.1:{gateway.getsockname()[1]}', ADX_GATEWAY_TLS='1')
        trusted = cli.call(*cmd)
        cli.env['ADX_SERVER_ADDRESS'] = f'127.0.0.1:{port}'
        out, error = cli.call(*cmd, code=1)
        if out or b'mismatch' not in error:
            raise AssertionError('missing hostname rejection')
        cli.env['ADX_SERVER_ADDRESS'] = connection.server_address
        cli.env.pop('SSL_CERT_FILE')
        for verify, flags in [('1', []), ('0', ['--verify-tls'])]:
            cli.env['ADX_VERIFY_TLS'] = verify
            out, error = cli.call(*flags, *cmd, code=1)
            if out or b'CERTIFICATE_VERIFY_FAILED' not in error:
                raise AssertionError('missing private CA rejection')
        for verify, flags in [('0', ['--ca-file', str(ca)]), ('1', ['--no-verify-tls']), ('0', [])]:
            cli.env['ADX_VERIFY_TLS'] = verify
            if cli.call(*flags, *cmd) != trusted:
                raise AssertionError('TLS override changed the command result')
        if select.select([gateway], [], [], 0)[0]:
            raise AssertionError('unexpected connection to the tunnel gateway')


def compare(args, control, direct, record):
    cli = Client(control, args.ca)
    data = Client(direct, args.ca)
    for cmd in [('resources', '--debug'), ('list', '--quiet')]:
        if cli.call(*cmd) != baseline(args.ak, cli, *cmd):
            raise AssertionError(('AKernel output mismatch', cmd))
    check_tls(control, args.ca, 'resources')
    for executable in (args.ak, Path(cli.executable)):
        owned = []
        try:
            for _ in range(2):
                env_id = create(cli)
                owned.append(env_id)
                record.write(env_id + '\n')
                record.flush()
                Environment.from_id(env_id, connection=control).close()
            env_id = owned[0]
            command = [env_id, '--', '/bin/sh', '-c', 'printf "%s" "$1"; exit 17', 'sh', 'a b']
            if data.call('exec', '-it', *command, code=17) != baseline(args.ak, data, 'exec', *command, code=17):
                raise AssertionError('migrated PTY stream mismatch')
            plain = ['exec', env_id, 'printf OUT; printf ERR >&2; exit 9']
            if data.call(*plain, code=9) != baseline(args.old_adx, data, *plain, code=9):
                raise AssertionError('existing command-string script changed')
            if executable.name == 'ak':
                check_tls(direct, args.ca, 'exec', '-it', env_id, '--', '/bin/sh', '-c', 'printf ready')
            result = baseline(executable, cli, 'delete', *owned)
            if result != (''.join(f'deleted: {item}\n' for item in owned).encode(), b''):
                raise AssertionError('batch delete stream mismatch')
            page, token = Environment.list(connection=control)
            if token or any(item.id in owned for item in page):
                raise AssertionError('expected an isolated, single-page tenant after reclamation')
            owned.clear()
        finally:
            cleanup(control, owned)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ak', type=Path, required=True)
    parser.add_argument('--old-adx', type=Path, required=True)
    parser.add_argument('--ca', type=Path, required=True)
    parser.add_argument('--record', type=Path, required=True)
    parser.add_argument('--api-port', type=int, required=True)
    parser.add_argument('--direct-port', type=int, required=True)
    args = parser.parse_args()
    if args.ak.name != 'ak' or not args.ak.is_absolute() or not args.old_adx.is_absolute():
        parser.error('provide absolute paths to ak and the previous adx-environment')
    os.environ['SSL_CERT_FILE'] = str(args.ca)
    control = ConnectionConfig(server_address=f'localhost:{args.api_port}', token=os.environ['ADX_TOKEN'],
                               use_tls=True, verify_tls=True)
    direct = replace(control, server_address=f'localhost:{args.direct_port}')
    with args.record.open('x', encoding='utf-8') as record:
        compare(args, control, direct, record)


if __name__ == '__main__':
    main()

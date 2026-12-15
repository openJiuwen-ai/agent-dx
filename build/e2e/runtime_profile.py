"""Default EROFS/OCI runtime and user-image bootstrap through the installed SDK."""

import json
from pathlib import Path

from adx_environment import Environment


def run(connection, image, output):
    results = []
    for name, options in [('default', {}), ('runtime-only', {'runtime': 'runc'}), ('custom', {'image': image})]:
        s = Environment(cpu=500, memory=512, idle_timeout=0, connection=connection, create_timeout=150, **options)
        try:
            command = "test -x /__adx/usr/local/bin/adx-execd && printf 'runtime_profile-ready'"
            if name == 'custom' and Path('/secrets/runtime-image').is_file():
                command = "test ! -e /usr/local/bin/adx-execd && " + command
            result = s.commands.run(command)
            if not (result.exit_code == 0 and result.stdout == 'runtime_profile-ready'):
                raise AssertionError((name, result))
            results.append({'mode': name, 'id': s.id, 'command': True})
            print('PASS runtime profile: ' + name, flush=True)  # noqa: T201 - SDK scenario progress
        finally:
            try:
                s.kill()
            finally:
                s.close()
    output.write_text(json.dumps({'status': 'passed', 'checks': results}, indent=2))


def run_bind(connection, image, output):
    """Exercise only the node prepared with a runsc bind profile."""
    import shlex
    from adx_environment import ProcessUser
    from node import catalog

    manifest = json.loads(Path('/opt/adx/package/manifest.json').read_text())
    digest = manifest['files']['runtime/adx-execd']
    probe = Path(__file__).with_name('execd_tree.py').read_text()
    cases = []
    default = {'process_user': ProcessUser(uid=1000, gid=1000)}
    for name, options in [('default', default), ('custom', {'image': image})]:
        with Environment(cpu=500, memory=512, idle_timeout=0, connection=connection,
                         create_timeout=150, runtime='runsc', **options) as env:
            record = json.loads(catalog()['environment:' + env.id])
            spec = record['spec']
            bootstrap = spec['runtime_profile']['bootstrap']
            if (spec['runtime_class'] != 'runsc' or record['assignment']['node_id'] != 'node1'
                    or bootstrap['type'] != 'bind' or bootstrap['root'] != '/opt/adx/runtime/execd/' + digest):
                raise AssertionError('unexpected runtime or Execd placement')
            split = bootstrap['entrypoint'] == ['/__adx_init/adx-init']
            if name == 'default':
                command = (
                    "test -x /__adx/usr/local/bin/adx-execd && test $(stat -c %a /tmp) = 1777 && "
                    "python3 -c 'import os,tempfile; assert (os.getuid(),os.getgid())==(1000,1000); "
                    "tempfile.TemporaryFile(dir=\"/tmp\").close()'"
                )
            else:
                command = 'python3 -c ' + shlex.quote(probe) + ' bind ' + digest
            if split:
                command += (" && grep -q ' /__adx ' /proc/self/mountinfo"
                            " && grep -q ' /__adx_init ' /proc/self/mountinfo"
                            " && test -x /__adx_init/adx-init")
                if name == 'default':
                    command += " && test ! -e /usr/local/bin/adx-execd"
            elif name == 'default':
                command += " && ! grep -q ' /__adx ' /proc/self/mountinfo"
            result = env.commands.run(command)
            if result.exit_code != 0:
                raise AssertionError((name, result))
            if name == 'custom' or split:
                _exercise_bind(env, connection)
            cases.append({'id': 'execd-bind.' + name, 'status': 'passed', 'evidence': result.stdout})
    output.write_text(json.dumps({'status': 'passed', 'cases': cases}, indent=2))


def _exercise_bind(env, connection):
    payload = b'bind\x00checkpoint'
    path = '/tmp/bind-roundtrip'
    env.files.write(path, payload)
    handle = env.commands.run('printf bind-watch', background=True)
    if handle.wait(timeout=20).stdout != 'bind-watch':
        raise AssertionError('command output mismatch')
    data = bytearray()
    terminal = env.pty.create(['/bin/sh', '-c', 'printf bind-pty'], rows=24, cols=80, on_data=data.extend, timeout=20)
    try:
        if terminal.wait(20) != 0 or b'bind-pty' not in data:
            raise AssertionError('PTY mismatch')
    finally:
        terminal.close()
    paused = env.pause(timeout_seconds=120)
    if not paused.size or env.resume().node_id != 'node1' or env.files.read(path, format='bytes') != payload:
        raise AssertionError('local resume mismatch')
    snapshot = env.create_snapshot(timeout_seconds=120)
    try:
        with Environment.create(snapshot, connection=connection, idle_timeout=0, create_timeout=180) as clone:
            if clone.files.read(path, format='bytes') != payload:
                raise AssertionError('clone file mismatch')
    finally:
        Environment.delete_snapshot(snapshot.snapshot_id, connection=connection)

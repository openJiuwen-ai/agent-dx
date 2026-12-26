"""Installed SDK -> Environment -> real AFS mount acceptance."""

import argparse
import hashlib
import importlib.metadata
import json
import logging
import os
from pathlib import Path, PurePosixPath
import shlex
import sys
import time
import uuid

SDK_CASES = ('mount-identity', 'bidirectional-publish', 'permissions', 'readonly', 'remove', 'environment-cleanup')


def perl(code, *arguments, uid=10000):
    identity = (f'defined(POSIX::setgid({uid})) or die "setgid: $!";$)="{uid} {uid}";'
                f'defined(POSIX::setuid({uid})) or die "setuid: $!";'
                f'die "wrong UID real=$< effective=$> expected={uid}" unless $<=={uid} && $>=={uid};')
    if uid != 0:
        identity += ('open(my $s,"<","/proc/self/status") or die $!;'
                     'my $caps=0;while(<$s>){if(/^Cap(?:Eff|Prm|Amb):\\s+(\\S+)/){'
                     'die "workload retains capabilities $_" unless hex($1)==0;$caps++;}}'
                     'close($s);die "missing capability evidence" unless $caps==3;')
    return ' '.join(shlex.quote(str(v)) for v in ('perl', '-MIO::Handle', '-MPOSIX', '-e', identity + code, *arguments))


def command(instance, code):
    result = instance.commands.run(code, timeout=60)
    if result.exit_code != 0:
        raise AssertionError((instance.id, result.exit_code, result.stdout, result.stderr))
    return result.stdout


def write_synced(instance, path, data):
    command(instance, perl(
        'open(my $f, ">", shift) or die $!;binmode($f);print $f pack("H*",shift) or die $!;'
        '$f->flush() or die $!;$f->sync() or die $!;close($f) or die $!;', path, data.hex(),
    ))


def denied(instance, path, expected, write=False, uid=10000):
    mode = '>' if write else '<'
    command(instance, perl(
        'my $p=shift;my $ok=open(my $f,"' + mode + '",$p);'
        'my $e=0+$!;if($ok){close($f);die "unexpected access";}die "wrong errno $e" unless $e==shift;',
        path, expected, uid=uid,
    ))


def verify_mount(handle, role, config, *, readonly=False):
    stat = command(handle, perl('my @s=stat(shift);die $! unless @s;print "$s[0] $s[1]";', '/afs'))
    if [int(v) for v in stat.split()] != config['identities'][role]:
        raise AssertionError(('mount identity differs', handle.id, role, stat))
    mountinfo = command(handle, 'cat /proc/self/mountinfo')
    lines = [line for line in mountinfo.splitlines() if line.split()[4] == '/afs']
    expected_fs = 'ext4' if config['mode'] == 'ownerfs' and role == 'A' else 'fuse'
    if len(lines) != 1 or lines[0].split(' - ', 1)[1].split()[0] != expected_fs:
        raise AssertionError(('wrong mount', handle.id, lines))
    if readonly and 'ro' not in lines[0].split()[5].split(','):
        raise AssertionError(('expected read-only mount', handle.id, lines[0]))
    return {'source': config['paths'][role], 'stat': stat, 'mountinfo': lines[0]}


def shared_descriptor(writer, reader):
    """Hold a file on B while A replaces its name. Only B touches the two readiness files."""
    path = '/afs/peer-name'
    write_synced(writer, path, b'original')
    ready = PurePosixPath('/afs') / f'descriptor-{uuid.uuid4().hex}'
    holder = reader.commands.run(perl(
        'my ($path,$ready)=@ARGV;open(my $old,"<",$path) or die $!;'
        'my $ino=(stat($old))[1];defined($ino) or die $!;open(my $signal,">",$ready) or die $!;'
        'close($signal) or die $!;'
        'my $end=time()+90;while(!-e "$ready.go"){die "writer timeout" if time()>$end;select(undef,undef,undef,.05);}'
        'unlink($ready,"$ready.go")==2 or die $!;'
        'open(my $new,"<",$path) or die $!;local $/;'
        'die "old descriptor changed" unless <$old> eq "original" && (stat($old))[1]==$ino;'
        'die "new open returned stale data" unless <$new> eq "replacement";'
        'close($old) or die $!;close($new) or die $!;print "FD_OK";', path, ready,
    ), background=True, timeout=120)
    command(reader, perl(
        'my $p=shift;my $end=time()+20;while(!-e $p){die "open timeout" if time()>$end;select(undef,undef,undef,.05);}',
        ready,
    ))
    command(writer, perl(
        'my $p=shift;rename($p,"$p.moved") or die $!;'
        'open(my $f,">",$p) or die $!;print $f "replacement" or die $!;'
        '$f->flush() or die $!;$f->sync() or die $!;close($f) or die $!;unlink("$p.moved") or die $!;', path,
    ))
    command(reader, perl('open(my $go,">",shift) or die $!;close($go) or die $!;', ready.with_suffix('.go')))
    result = holder.wait(timeout=30)
    if result.exit_code != 0 or result.stdout != 'FD_OK':
        raise AssertionError(('shared descriptor check failed', result.exit_code, result.stdout, result.stderr))
    writer.files.remove(path)
    return {'writer': writer.id, 'reader': reader.id, 'old_fd': 'original', 'new_open': 'replacement'}


def denied_mutations(writer, client, payload, *, expected, uid):
    path = '/afs/published.bin'
    renamed = '/afs/forbidden-move'
    if expected == 30:
        command(client, perl(
            'my ($path,$hex)=@ARGV;open(my $f,"<",$path) or die $!;local $/;'
            'die "read-only data mismatch" unless <$f> eq pack("H*",$hex);close($f) or die $!;',
            path, payload.hex(), uid=uid,
        ))
    denied(client, path, expected, write=True, uid=uid)
    command(client, perl(
        'use Fcntl qw(O_WRONLY);my ($path,$dst,$expected)=@ARGV;'
        'sysopen(my $f,$path,O_WRONLY) and die "unexpected write access";'
        'die "write errno $!" unless 0+$! == $expected;'
        'rename($path,$dst) and die "unexpected rename";die "rename errno $!" unless 0+$! == $expected;'
        'unlink($path) and die "unexpected unlink";die "unlink errno $!" unless 0+$! == $expected;',
        path, renamed, expected, uid=uid,
    ))
    if writer.files.read(path, format='bytes') != payload:
        raise AssertionError('denied mutation changed published content')
    denied(writer, renamed, 2)
    denied(writer, '/afs/forbidden.bin', 2)
    return {'client': client.id, 'uid': uid, 'errno': expected, 'sha256': hashlib.sha256(payload).hexdigest()}


def remaining_environments(catalog, identities):
    deadline = time.monotonic() + 30
    while True:
        records = catalog()
        remaining = [identity for identity in identities if 'environment:' + identity in records]
        if not remaining or time.monotonic() >= deadline:
            return remaining
        time.sleep(0.1)


def replace_peer(left, original, create, config, payload):
    """Exercise the surviving mount before creating a fresh peer on its original node."""
    if left.files.read('/afs/published.bin', format='bytes') != payload:
        raise AssertionError('surviving mount lost published content')
    path = '/afs/peer-lifecycle'
    write_synced(left, path, b'survivor')
    peer = create('B')
    if peer.id in (original.id, left.id):
        raise AssertionError('replacement Environment reused an active or retired identity')
    mount = verify_mount(peer, 'B', config)
    if (peer.files.read('/afs/published.bin', format='bytes') != payload
            or peer.files.read(path, format='bytes') != b'survivor'):
        raise AssertionError('replacement mount lost confirmed content')
    write_synced(peer, path, b'replacement')
    if left.files.read(path, format='bytes') != b'replacement':
        raise AssertionError('surviving mount did not see replacement write')
    peer.files.remove(path)
    return peer, {'retired': original.id, 'replacement': peer.id, 'survivor': left.id, 'mount': mount}


def run(connection, image, config, output):
    import adx_environment
    from adx_environment import Environment, Mount
    from node import catalog

    mode = config['mode']
    report = {'status': 'failed', 'mode': mode, 'cases': [], 'instances': [], 'placements': [],
              'cleanup_errors': [], 'sdk_version': importlib.metadata.version('adx-environment'),
              'sdk_source': adx_environment.__file__, 'mounts': {}, 'versions': [],
              'full': config.get('full', False),
              'identity_mode': 'SDK default backend identity; commands explicitly drop workload UID/GID'}
    if not str(Path(adx_environment.__file__).resolve()).startswith('/opt/adx/client/'):
        raise ValueError('acceptance requires the installed candidate SDK')
    handles, killed = [], set()
    error = None

    def create(role, uid=10000, readonly=False):
        mounts = [] if mode == 'warm' else [Mount(
            target='/afs', host_path=config['paths'][role], options=('ro',) if readonly else ('rw',),
        )]
        handle = Environment(
            image=image, runtime='runc', node_id='node1' if role == 'A' else 'node2',
            cpu=250, memory=128, idle_timeout=0, create_timeout=150, connection=connection,
            mounts=mounts,
        )
        handles.append(handle)
        report['instances'].append(handle.id)
        record = json.loads(catalog()['environment:' + handle.id])
        actual = record['assignment']['node_id']
        assert actual == ('node1' if role == 'A' else 'node2'), record['assignment']
        backend_uid = int(command(handle, 'id -u').strip())
        assert command(handle, perl('print $>;', uid=uid)).strip() == str(uid)
        report['placements'].append({'id': handle.id, 'node': actual,
                                     'backend_uid': backend_uid, 'workload_uid': uid})
        return handle

    def passed(name):
        report['cases'].append({'id': name, 'status': 'passed', 'seconds': 0})

    try:
        left, right = create('A'), create('B')
        if mode == 'warm':
            for handle in (left, right):
                assert command(handle, perl('print "SDK-WARM"')) == 'SDK-WARM'
            passed('runtime-warmup')
        else:
            for role, handle in (('A', left), ('B', right)):
                report['mounts'][role] = verify_mount(handle, role, config)
            passed('mount-identity')
            for generation in range(3):
                data = bytes((i + generation) % 251 for i in range(16384))
                write_synced(left, '/afs/published.bin', data)
                actual = right.files.read('/afs/published.bin', format='bytes')
                assert actual == data
                reverse = data[::-1]
                write_synced(right, '/afs/reverse.bin', reverse)
                assert left.files.read('/afs/reverse.bin', format='bytes') == reverse
                report['versions'].append({'generation': generation, 'bytes': len(actual),
                                           'sha256': hashlib.sha256(actual).hexdigest()})
            published = data
            left.files.write('/afs/sdk-api.bin', b'sdk-files-api\x00\xff')
            command(left, perl('open(my $f,"+<",shift) or die $!;$f->sync() or die $!;', '/afs/sdk-api.bin', uid=0))
            assert right.files.read('/afs/sdk-api.bin', format='bytes') == b'sdk-files-api\x00\xff'
            passed('bidirectional-publish')
            if config.get('full', False):
                # One live FD survives rename/name reuse and unlink inside the real mounted namespace.
                command(right, perl(
                    'my $p="/afs/fd-old";open(my $w,">",$p) or die $!;print $w "original";'
                    '$w->flush() or die $!;$w->sync() or die $!;close($w) or die $!;'
                    'open(my $f,"<",$p) or die $!;my $ino=(stat($f))[1];'
                    'rename($p,"/afs/fd-moved") or die $!;'
                    'open(my $n,">",$p) or die $!;print $n "replacement";close($n) or die $!;'
                    'local $/;my $v=<$f>;die "old fd changed" unless $v eq "original";'
                    'unlink("/afs/fd-moved") or die $!;seek($f,0,0) or die $!;'
                    'die "unlinked fd changed" unless <$f> eq "original";'
                    'die "old inode changed" unless (stat($f))[1]==$ino;'
                    'close($f) or die $!;unlink($p) or die $!;',
                ))
                report['shared_descriptor'] = shared_descriptor(left, right)
                passed('namespace-identity')
                lengths = []
                for length in (65537, 7, 131073, 0):
                    data = bytes(i % 251 for i in range(length))
                    command(left, perl(
                        'my $p=shift;my $n=shift;my $d=join("",map {chr($_%251)} (0..$n-1));'
                        'open(my $f,">",$p) or die $!;binmode($f);print $f $d or die $!;'
                        '$f->flush() or die $!;$f->sync() or die $!;close($f) or die $!;',
                        '/afs/size-change', length,
                    ))
                    actual = right.files.read('/afs/size-change', format='bytes')
                    assert actual == data, (length, len(actual))
                    lengths.append({'bytes': length, 'sha256': hashlib.sha256(actual).hexdigest()})
                report['truncation_versions'] = lengths
                right.files.remove('/afs/size-change')
                passed('truncate-visibility')
            other = create('B', uid=10001)
            denied(other, '/afs/published.bin', 13, uid=10001)
            if report['full']:
                report['mounts']['other'] = verify_mount(other, 'B', config)
                report['denied_other'] = denied_mutations(left, other, published, expected=13, uid=10001)
            other.kill()
            killed.add(other.id)
            passed('permissions')
            readonly = create('B', readonly=True)
            denied(readonly, '/afs/forbidden.bin', 30, write=True)
            if report['full']:
                report['mounts']['readonly'] = verify_mount(readonly, 'B', config, readonly=True)
                report['denied_readonly'] = denied_mutations(left, readonly, published, expected=30, uid=10000)
            readonly.kill()
            killed.add(readonly.id)
            passed('readonly')
            if report['full']:
                right.kill()
                killed.add(right.id)
                if remaining_environments(catalog, [right.id]):
                    raise AssertionError('retired Environment record remains: ' + right.id)
                right, report['replacement'] = replace_peer(left, right, create, config, published)
            left.files.remove('/afs/published.bin')
            denied(right, '/afs/published.bin', 2)
            right.files.remove('/afs/reverse.bin')
            left.files.remove('/afs/sdk-api.bin')
            passed('remove')
    except Exception as exc:
        error = f'{type(exc).__name__}: {exc}'
    finally:
        for handle in reversed(handles):
            try:
                if handle.id not in killed:
                    handle.kill()
                    killed.add(handle.id)
            except Exception as exc:
                report['cleanup_errors'].append(f'{handle.id}: {exc}')
            finally:
                try:
                    handle.close()
                except Exception as exc:
                    report['cleanup_errors'].append(f'{handle.id} close: {exc}')
        for identity in remaining_environments(catalog, report['instances']):
            report['cleanup_errors'].append('Environment record remains: ' + identity)
        if not report['cleanup_errors'] and mode != 'warm':
            passed('environment-cleanup')
        report['error'] = error
        report['status'] = 'passed' if not error and not report['cleanup_errors'] else 'failed'
        output.write_text(json.dumps(report, indent=2) + '\n')
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    secrets = Path('/secrets')
    os.environ['SSL_CERT_FILE'] = str(secrets / 'tls/ca.pem')
    from adx_environment import ConnectionConfig

    connection = ConnectionConfig(server_address='127.0.0.1:8443', token=(secrets / 'api-key').read_text().strip(),
                                  use_tls=True, verify_tls=True)
    report = run(connection, (secrets / 'image').read_text().strip(), json.loads(args.input.read_text()), args.output)
    logging.basicConfig(level=logging.INFO, format='%(message)s', stream=sys.stdout, force=True)
    logging.info('%s', json.dumps(report))
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())

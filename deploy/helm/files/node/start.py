"""Bind Node's Pod-local settings and manage the sandboxd/supervisor lifecycle."""
from ipaddress import ip_address
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from urllib.parse import quote

BOOTSTRAP = Path('/etc/adx-iac')
C = json.loads((BOOTSTRAP / 'config.json').read_text())
N = C['node']
W = Path('/work')
B = Path('/opt/adx/backend')
R = W / 'sandboxd'
OBS_KEYS = ('AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY')


def executable(command_name):
    command_path = shutil.which(command_name)
    if command_path is None:
        raise FileNotFoundError(f'required executable not found: {command_name}')
    return os.path.abspath(command_path)


def verify_sfs_mount(sfs):
    """Fail before sandboxd starts if Kubernetes did not provide the intended rw NFS mount."""
    target = sfs['mount_path']
    if str(Path(target).resolve()) != target:
        raise RuntimeError('SFS mount target must not traverse a symlink')
    result = subprocess.run([executable('findmnt'), '--json', '--mountpoint', target,
                             '--output', 'TARGET,FSTYPE,SOURCE,OPTIONS'],
                            check=False, capture_output=True, text=True, timeout=15)
    if result.returncode:
        raise RuntimeError('SFS mount is missing; refusing a local-directory fallback')
    try:
        rows = json.loads(result.stdout)['filesystems']
        mount = rows[0] if len(rows) == 1 else {}
        options = set(mount.get('options', '').split(','))
        expected = sfs['server'] + ':' + sfs['export_path']
        forbidden = {'ro', 'soft', 'softerr', 'softreval', 'lookupcache=all', 'lookupcache=none'}
        mount_matches = (
            mount.get('target') == target and mount.get('fstype') in ('nfs', 'nfs4') and mount.get('source') == expected
        )
        options_match = (
            {'rw', 'hard', 'vers=3', 'proto=tcp'}.issubset(options)
            and bool(options.intersection({'lookupcache=pos', 'lookupcache=positive'}))
            and not options.intersection(forbidden)
        )
        valid = mount_matches and options_match
    except (ValueError, KeyError, TypeError):
        valid = False
    if not valid:
        raise RuntimeError('SFS mount requires configured source and rw/hard NFSv3 TCP with lookupcache=pos')


def checkpoint_environment(directory):
    """Read only at startup; values are passed to the supervisor, not written into its config."""
    # AmazonS3Builder::from_env reads this; only the supervisor/adxlet receives it.
    result = {'AWS_VIRTUAL_HOSTED_STYLE_REQUEST': 'true'}
    for key in OBS_KEYS:
        value = (Path(directory) / key).read_text().strip()
        if not value or any(ord(c) < 32 or ord(c) == 127 for c in value):
            raise ValueError('Invalid OBS credential file: ' + key)
        result[key] = value
    return result


def relax_node_rp_filter(conf_root=Path('/proc/sys/net/ipv4/conf')):
    if 'egress' not in N:
        return
    for name in ('all', 'default'):
        (conf_root / name / 'rp_filter').write_text('0\n')


def relax_sandbox_rp_filter(conf_root=Path('/proc/sys/net/ipv4/conf')):
    if 'egress' not in N:
        return
    for conf in conf_root.iterdir():
        if conf.name.startswith(('sandbox', 'tap.')):
            try:
                (conf / 'rp_filter').write_text('0\n')
            except FileNotFoundError:
                pass


def prepare_sandboxd_config():
    R.mkdir(exist_ok=True)
    config = (BOOTSTRAP / 'config.toml').read_text()
    if '${ADX_NODE_HOST}' in config:
        address = ip_address(os.environ['POD_IP'])
        if address.version != 4:
            raise RuntimeError('selective egress requires an IPv4 Pod address')
        config = config.replace('${ADX_NODE_HOST}', str(address))
    (R / 'config.toml').write_text(config)
    for filename in ('registry.json', 'oss.json', 'oss_auths.json'):
        shutil.copyfile(BOOTSTRAP / filename, R / filename)
    resolver = (BOOTSTRAP / 'resolv.conf').read_text()
    if not N.get('dns_address'):
        pod_resolver = Path('/etc/resolv.conf').read_text()
        nameserver = re.search(r'(?m)^nameserver[ \t]+((?:[0-9]{1,3}\.){3}[0-9]{1,3})(?=[ \t]|$)', pod_resolver)
        if nameserver is None:
            raise RuntimeError('Pod resolver configuration has no IPv4 nameserver')
        resolver = f'nameserver {ip_address(nameserver[1])}\n{resolver}'
    (W / 'resolv.conf').write_text(resolver)


def supervisor_environment():
    pod_ip = ip_address(os.environ['POD_IP'])
    redis_password = (Path('/secrets') / 'redis-key').read_bytes().decode().rstrip('\r\n')
    redis_host = C['dependencies']['redis_host']
    return {
        'ADX_NODE_HOST': f'[{pod_ip}]' if pod_ip.version == 6 else str(pod_ip),
        'ADX_NODE_REDIS_URL': f'redis://:{quote(redis_password, safe="")}@{redis_host}/',
        'ADX_NODE_EXECD_TOKEN': (Path('/secrets') / 'execd-token').read_bytes().decode().rstrip('\r\n'),
    }


def write_deployment(supervisor_env):
    """Publish a complete private config for the supervisor and independent adxctl calls."""
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=W, prefix='.deployment-', delete=False) as stream:
            temporary = Path(stream.name)
            subprocess.run(
                ['/opt/adx/bin/adxctl', '--config', str(BOOTSTRAP / 'deployment.yaml'), 'config', 'dump'],
                env=supervisor_env, stdout=stream, check=True,
            )
            stream.flush()
            os.fsync(stream.fileno())
        path = W / 'deployment.yaml'
        os.replace(temporary, path)
        return path
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main():
    node_match = re.fullmatch(r'adx-node-(0|[1-9][0-9]*)', os.environ['POD_NAME'])
    if node_match is None or int(node_match[1]) >= C['node_identities']['capacity']:
        raise RuntimeError('POD_NAME is outside the provisioned identity pool')
    if os.geteuid() != 0:
        raise RuntimeError('runtime node requires root in its container')
    if len(sys.argv) == 1:
        os.execv(
            executable('unshare'),
            ['unshare', '--mount', '--cgroup', executable('python3'), __file__, 'private'],
        )
    deployment_path = W / 'deployment.yaml'
    deployment_path.unlink(missing_ok=True)
    for temporary in W.glob('.deployment-*'):
        temporary.unlink(missing_ok=True)
    lines = Path('/proc/self/cgroup').read_text().splitlines()
    if any(line.split(':', 2)[2] != '/' for line in lines):
        raise RuntimeError('private cgroup namespace not established')
    mount_command = executable('mount')
    subprocess.run([mount_command, '--make-rprivate', '/'], check=True)
    if N.get('sfs', {}).get('enabled', bool(N.get('sfs'))):
        verify_sfs_mount(N['sfs'])
    cg = Path('/sys/fs/cgroup')
    if (cg / 'cgroup.controllers').exists():
        subprocess.run([mount_command, '-t', 'cgroup2', 'none', str(cg)], check=True)
        leaf = cg / 'adx-supervisor'
        leaf.mkdir(exist_ok=True)
        for pid in (cg / 'cgroup.procs').read_text().split():
            try:
                (leaf / 'cgroup.procs').write_text(pid)
            except ProcessLookupError:
                pass
        (cg / 'cgroup.subtree_control').write_text('+cpu +memory +pids')
    else:
        subprocess.run([mount_command, '-t', 'tmpfs', '-o', 'mode=755', 'tmpfs', str(cg)], check=True)
        for line in lines:
            _, controllers, _ = line.split(':', 2)
            if not controllers:
                continue
            name = controllers.removeprefix('name=')
            path = cg / name
            path.mkdir()
            subprocess.run([mount_command, '-t', 'cgroup', '-o', controllers, 'cgroup', str(path)], check=True)
            for alias in controllers.split(','):
                if alias != name and not alias.startswith('name='):
                    (cg / alias).symlink_to(name)
    if Path('/proc/sys/net/bridge/bridge-nf-call-iptables').read_text().strip() != '1':
        raise RuntimeError('bridge netfilter is not enabled; no sysctl changes performed')
    # Selective egress returns sandbox traffic through the node interface; strict
    # reverse-path filtering on the node or new sandbox links drops those replies.
    relax_node_rp_filter()
    (W / 'proxy').mkdir(exist_ok=True)
    prepare_sandboxd_config()
    supervisor_env = supervisor_environment()
    if N.get('checkpoint_storage', {}).get('enabled', bool(N.get('checkpoint_storage'))):
        supervisor_env.update(checkpoint_environment('/obs-credentials'))
    os.environ['RUNSC_AKERNEL'] = '1'
    default_path = '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin'
    os.environ['PATH'] = str(B) + os.pathsep + os.environ.get('PATH', default_path)
    backend = supervisor = None
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True
        if supervisor is not None and supervisor.poll() is None:
            supervisor.terminate()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        supervisor_env = {**os.environ, **supervisor_env}
        write_deployment(supervisor_env)
        if stopping:
            return 0
        backend = subprocess.Popen([
            str(B / 'sandboxd'), '--root', str(R / 'root'), '--config', str(R / 'config.toml'),
            '--socket', str(R / 'sandboxd.sock'), '--http-address', '127.0.0.1:18081',
            '--pprof-address', '127.0.0.1:16061', '--log-file', str(W / 'sandboxd.log'),
        ])
        for _ in range(60):
            if stopping:
                return 0
            if backend.poll() is not None:
                raise RuntimeError('sandboxd exited during startup')
            if (R / 'sandboxd.sock').exists():
                break
            time.sleep(1)
        else:
            raise RuntimeError('sandboxd startup timeout')
        relax_sandbox_rp_filter()
        supervisor = subprocess.Popen(
            ['/opt/adx/bin/adxctl', 'run', '--config', str(deployment_path)],
            env=supervisor_env,
        )

        if stopping:
            supervisor.terminate()
        return supervisor.wait()
    finally:
        try:
            if supervisor and supervisor.poll() is None:
                supervisor.terminate()
                supervisor.wait(timeout=105)
        finally:
            try:
                if backend is not None and backend.poll() is None:
                    backend.terminate()
                    backend.wait(timeout=30)
            finally:
                deployment_path.unlink(missing_ok=True)


if __name__ == '__main__':
    sys.exit(main())

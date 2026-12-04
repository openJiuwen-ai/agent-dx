"""Private fixture configuration and process control for real Activator deployments."""

import json
import os
import secrets
import shutil
import signal
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path

MODES = ('standalone',)


def configure(mode, node, services, redis_url, private, state, ingress_control=None, ingress_env=None):
    if mode not in MODES:
        raise ValueError('invalid Activator E2E mode')
    del services
    namespace = 'acceptance-agent'
    egress_isolation = {
        'template_priority': 200,
        'egress': {'deny': [
            {'cidr': '10.231.16.0/20', 'protocol': 'any', 'priority': 300},
            {'cidr': '10.231.32.0/20', 'protocol': 'any', 'priority': 300},
            {'cidr': '0.0.0.0/0', 'protocol': 'any', 'priority': 100},
        ]},
    }
    token_file = private / 'activator-key'
    if not token_file.exists():
        token_file.write_text(secrets.token_hex(32))
        token_file.chmod(0o600)
    agent = {'activator': {
        'urls': ['http://coordinator:18091', 'http://node2:18091'],
        'token_env': 'ADX_ACTIVATOR_SERVICE_TOKEN', 'allow_plaintext': True,
    }}
    activator = {
        'listen': '0.0.0.0:18091', 'redis_url': redis_url, 'namespace': namespace,
        'egress_isolation': egress_isolation,
        'environment_url': 'http://127.0.0.1:8888',
        'environment_ca_file': None, 'allow_plaintext_transport': True, 'request_timeout_seconds': 120,
        'registration': {
            'instance_id': node, 'advertise_url': f'http://{"coordinator" if node == "node1" else "node2"}:18091',
            'lease_seconds': 15, 'heartbeat_seconds': 5,
        },
    }
    path = state / 'activator.json'
    path.write_text(json.dumps(activator))
    path.chmod(0o600)
    agent['timeout_seconds'] = 120
    agent_path = state / 'agent.json'
    agent_path.write_text(json.dumps(agent))
    agent_path.chmod(0o600)
    if ingress_control is not None:
        control_path = state / 'ingress-control.json'
        control_path.write_text(json.dumps(ingress_control))
        control_path.chmod(0o600)
    if ingress_env is not None:
        env_payload = dict(ingress_env)
        env_payload['ADX_AGENT_CONFIG'] = str(agent_path)
        if ingress_control is not None:
            env_payload['ADX_INGRESS_CONTROL_CONFIG'] = str(state / 'ingress-control.json')
        env_path = state / 'agent-ingress-env.json'
        env_path.write_text(json.dumps(env_payload))
        env_path.chmod(0o600)


def provision_redis_notifications(redis_cli, host, port, redis_env, timeout_seconds=30):
    """Wait for Redis to accept connections and enable keyspace notifications."""
    deadline = time.monotonic() + timeout_seconds
    last_error = None
    while True:
        try:
            result = subprocess.check_output(
                [redis_cli, '-h', str(host), '-p', str(port), 'CONFIG', 'SET', 'notify-keyspace-events', 'K$g'],
                env=redis_env,
                text=True,
                timeout=10,
            )
            if result.strip() == 'OK':
                return
            last_error = RuntimeError(f'unexpected Redis CONFIG SET reply: {result.strip()}')
        except (subprocess.SubprocessError, OSError) as error:
            last_error = error
        if time.monotonic() >= deadline:
            raise RuntimeError('failed to provision Redis notifications for Activator acceptance') from last_error
        time.sleep(0.2)


def start(node, restart=False):
    state, private = Path('/tmp/adx-e2e'), Path('/secrets')
    marker = state / 'activator-process.json'
    previous = None
    # The fixture provisions Redis notifications before registration starts coordination.
    redis = urllib.parse.urlsplit(json.loads((state / 'activator.json').read_text())['redis_url'])
    redis_env = {**os.environ, 'REDISCLI_AUTH': (private / 'redis-key').read_text().strip()}
    redis_cli = shutil.which('redis-cli')
    if redis_cli is None:
        raise RuntimeError('redis-cli is required for Activator acceptance')
    provision_redis_notifications(redis_cli, redis.hostname, redis.port or 6379, redis_env)
    if restart:
        previous = json.loads(marker.read_text())
        if Path(f'/proc/{previous["pid"]}/stat').read_text().split()[21] != previous['start_ticks']:
            raise RuntimeError('Activator process identity changed before restart')
        os.kill(previous['pid'], signal.SIGTERM)
        deadline = time.monotonic() + 20
        while Path(f'/proc/{previous["pid"]}').exists():
            stat = Path(f'/proc/{previous["pid"]}/stat')
            if not stat.exists() or stat.read_text().split()[2] == 'Z':
                break
            if time.monotonic() >= deadline:
                raise TimeoutError('Activator did not stop')
            time.sleep(0.2)
    env = {**os.environ, 'ADX_ACTIVATOR_CONFIG': str(state / 'activator.json'),
           'ADX_ACTIVATOR_SERVICE_TOKEN': (private / 'activator-key').read_text().strip()}
    with (Path('/evidence') / f'activator-{node}.log').open('a') as log:
        child = subprocess.Popen(
            ['/opt/adx/package/bin/adx-activator'], env=env, stdout=log,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
    process = {'pid': child.pid, 'start_ticks': Path(f'/proc/{child.pid}/stat').read_text().split()[21]}
    marker.write_text(json.dumps(process))
    deadline = time.monotonic() + 30
    while True:
        if child.poll() is not None:
            raise RuntimeError('Activator exited; inspect its log')
        try:
            with urllib.request.urlopen('http://127.0.0.1:18091/health/ready', timeout=1) as response:
                if response.status == 204:
                    break
        except OSError:
            pass
        if time.monotonic() >= deadline:
            raise TimeoutError('Activator readiness timeout')
        time.sleep(0.2)
    if not restart and (state / 'agent-ingress-env.json').is_file():
        ingress_env = {
            **os.environ,
            **json.loads((state / 'agent-ingress-env.json').read_text()),
            'ADX_ACTIVATOR_SERVICE_TOKEN': (private / 'activator-key').read_text().strip(),
        }
        with (Path('/evidence') / f'agent-ingress-{node}.log').open('a') as ingress_log:
            ingress_child = subprocess.Popen(
                ['/opt/adx/package/bin/adx-run-ingress'],
                env=ingress_env,
                stdout=ingress_log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        ingress_process = {
            'pid': ingress_child.pid,
            'start_ticks': Path(f'/proc/{ingress_child.pid}/stat').read_text().split()[21],
        }
        (state / 'agent-ingress-process.json').write_text(json.dumps(ingress_process))
        deadline = time.monotonic() + 30
        while True:
            if ingress_child.poll() is not None:
                raise RuntimeError('Agent Ingress exited; inspect its log')
            try:
                with urllib.request.urlopen('http://127.0.0.1:18080/readyz', timeout=1) as response:
                    if response.status == 200:
                        break
            except OSError:
                pass
            if time.monotonic() >= deadline:
                raise TimeoutError('Agent Ingress readiness timeout')
            time.sleep(0.2)
    if previous:
        process['previous_pid'] = previous['pid']
        (Path('/evidence') / f'activator-restart-{node}.json').write_text(json.dumps(process))
    return process

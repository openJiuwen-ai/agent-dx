#!/usr/bin/env python3
"""Installed SDK functional acceptance for the complete data-plane surface."""

import asyncio
import importlib.metadata
import json
import logging
import re
import ssl
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from socketserver import ThreadingMixIn
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

PORT = 18081
TLS_PORT = 18082
EXPECTED_BODY = "ADX-FORWARDED-PORT-OK"
HOST_EXPECTED_BODY = "ADX-HOST-PATH-OK"
TUNNEL_BODY = "ADX-REVERSE-TUNNEL-OK"
SERVER_COMMAND = (
    rf'''perl -MSocket -e '$|=1; '''
    rf'''socket(S,PF_INET,SOCK_STREAM,getprotobyname("tcp")); '''
    rf'''setsockopt(S,SOL_SOCKET,SO_REUSEADDR,1); bind(S,sockaddr_in('''
    rf'''{PORT}'''
    rf''',INADDR_ANY)) or die $!; listen(S,10); while(accept(C,S)){{ '''
    rf'''$request=<C>; '''
    rf'''$body=index($request,"/functional/host?x=1")>=0?"'''
    rf'''{HOST_EXPECTED_BODY}'''
    rf'''":"'''
    rf'''{EXPECTED_BODY}'''
    rf'''"; print C "HTTP/1.1 200 OK\r\nContent-Length: '''
    rf'''".length($body)."\r\nConnection: close\r\n\r\n".$body; '''
    rf'''close C; }}' '''
)


class TunnelUpstreamServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True


class TunnelUpstreamHandler(WSGIRequestHandler):
    def get_environ(self):
        environ = super().get_environ()
        # PATH_INFO is decoded by WSGI; retain the exact request target for the
        # tunnel fidelity assertion, including escapes and query parameters.
        environ['RAW_URI'] = self.path
        return environ

    def log_message(self, _format, *_args):
        pass


def tunnel_upstream_application(environ, start_response):
    body = f"{TUNNEL_BODY}:{environ.get('RAW_URI', '/')}".encode()
    start_response('200 OK', [('Content-Length', str(len(body))), ('Content-Type', 'text/plain')])
    return [body]


def make_tunnel_upstream():
    return make_server(
        '127.0.0.1', 0, tunnel_upstream_application,
        server_class=TunnelUpstreamServer, handler_class=TunnelUpstreamHandler,
    )


def tunnel_fetch_command(url):
    target = urllib.parse.urlsplit(url.rstrip('/') + '/functional')
    if target.scheme != 'http' or target.hostname != '127.0.0.1' or not target.port:
        raise ValueError(f'invalid environment-side tunnel URL: {url}')
    path = target.path or '/'
    return (
        rf'''perl -MSocket -e '$|=1; '''
        rf'''socket(S,PF_INET,SOCK_STREAM,getprotobyname("tcp")); '''
        rf'''connect(S,sockaddr_in('''
        rf'''{target.port}'''
        rf''',inet_aton("127.0.0.1"))) or die $!; $r="GET '''
        rf'''{path}'''
        rf''' HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"; '''
        rf'''syswrite(S,$r)==length($r) or die $!; '''
        rf'''while(($n=sysread(S,$b,8192))>0){{print $b;}} defined($n) '''
        rf'''or die $!;' '''
    )


def _fetch_forwarded(environment, ca_path, port=PORT, authenticated=True):
    request = urllib.request.Request(
        environment.get_port_url(port),
        headers=environment.get_port_auth_headers() if authenticated else {},
    )
    return _fetch_request(request, ca_path)


def _fetch_host_forwarded(environment, ca_path, port=PORT, authenticated=True):
    gateway = urllib.parse.urlsplit(environment.get_port_url(port))
    request = urllib.request.Request(
        f'{gateway.scheme}://{gateway.netloc}/functional/host?x=1',
        headers={
            'Host': f'{environment.id}-{port}.example.test',
            **(environment.get_port_auth_headers() if authenticated else {}),
        },
    )
    return _fetch_request(request, ca_path)


def _fetch_request(request, ca_path):
    context = ssl.create_default_context(cafile=str(ca_path))
    deadline = time.monotonic() + 45
    last_error = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(request, context=context, timeout=5) as response:
                return response.read().decode()
        except urllib.error.HTTPError as error:
            # Authentication failures are a terminal response from a ready Ingress.
            # Retrying them hides the policy result and turns the negative check
            # into a misleading readiness timeout.
            if error.code in (401, 403):
                raise
            last_error = error
            time.sleep(1)
        except (urllib.error.URLError, TimeoutError) as error:
            last_error = error
            time.sleep(1)
    raise TimeoutError(f"forwarded port was not ready: {last_error}")


def run(connection, image, output, ca_path, *, runtime='runc', node_ids=('node1', 'node2')):
    # Keep module-level protocol helpers dependency-free so the CI driver
    # contract suite does not depend on an installed public SDK. The real
    # functional case runs inside the packaged client environment and imports
    # the SDK at execution time.
    from adx_environment import (
        CommandConflict,
        CommandNotFound,
        CommandStatus,
        DataPlaneSecurityPolicy,
        Environment,
        resources,
    )

    case_log = logging.Logger(__name__, level=logging.INFO)
    case_log.addHandler(logging.StreamHandler(sys.stdout))
    checks = {}
    cases = []
    environment = None
    server = None
    security_environment = None
    security_server = None
    tunnel_environment = None
    tunnel_upstream = None
    tunnel_thread = None

    def passed(case_id, started):
        seconds = round(time.monotonic() - started, 3)
        cases.append({'id': case_id, 'status': 'passed', 'seconds': seconds})
        case_log.info('[SDK CASE PASS] %s (%.3fs)', case_id, seconds)

    def begin(case_id):
        case_log.info('[SDK CASE RUN] %s', case_id)
        return time.monotonic()

    try:
        started = begin('resources.current-capacity')
        discovered = resources(connection=connection)
        by_id = {node.id: node for node in discovered}
        if not set(node_ids).issubset(by_id):
            raise AssertionError(by_id)
        for node_id in node_ids:
            node = by_id[node_id]
            if not (node.status == 0):
                raise AssertionError(node)  # Public resources contract: 0 is accepting allocations.
            if not (all(node.capacity.get(name, 0) > 0 for name in ('CPU', 'Memory', 'Disk'))):
                raise AssertionError()
            if not (
                all(0 <= node.allocatable.get(name, -1) <= node.capacity[name] for name in ('CPU', 'Memory', 'Disk'))
            ):
                raise AssertionError(node)
            if not (isinstance(node.labels, dict)):
                raise AssertionError(node)
        checks['resource_discovery'] = sorted(by_id)
        passed('resources.current-capacity', started)

        started = begin('environment.create-query-reattach')
        environment = Environment(
            image=image,
            runtime=runtime,
            cpu=500,
            memory=512,
            idle_timeout=0,
            env={'E2E_FUNCTIONAL_ENV': 'functional'},
            cwd='/tmp',
            labels={'adx.e2e': 'data-plane'},
            node_id=node_ids[0],
            port_forwardings=[PORT],
            data_plane_security=DataPlaneSecurityPolicy(port_forward_mode='tls-token'),
            connection=connection,
            create_timeout=150,
        )
        if not environment.newly_created:
            raise AssertionError('new Environment must confirm creation ownership')
        if not (environment.environment_id == environment.id):
            raise AssertionError()
        info = environment.get_info()
        if not (info.id == environment.id and info.state == 'running'):
            raise AssertionError()
        page_token = None
        listed_ids = set()
        while True:
            page, page_token = Environment.list(connection=connection, page_size=100, page_token=page_token)
            listed_ids.update(item.id for item in page)
            if not page_token:
                break
        if environment.id not in listed_ids:
            raise AssertionError('created Environment is missing from the paginated directory')
        attached = Environment.from_id(environment.id, connection=connection)
        try:
            if attached.newly_created:
                raise AssertionError('attachment must not acquire creation ownership')
            result = attached.commands.run(
                "printf '%s:%s' \"$PWD\" \"$E2E_FUNCTIONAL_ENV\"", cwd='/tmp', envs={'E2E_FUNCTIONAL_ENV': 'functional'}
            )
            if not (result.exit_code == 0 and result.stdout == '/tmp:functional'):
                raise AssertionError(result)
        finally:
            attached.close()
        checks['query_and_reattach'] = True
        passed('environment.create-query-reattach', started)

        started = begin('command.stdin-handle-recovery')
        stdin_handle = environment.commands.run('cat', background=True, stdin=True, command_id='functional-stdin')
        stdin_handle.send_stdin('line-one\nline-two\n')
        stdin_handle.close_stdin()
        stdin_result = stdin_handle.wait(timeout=20)
        if not (stdin_result.exit_code == 0 and stdin_result.stdout == 'line-one\nline-two\n'):
            raise AssertionError()
        recovered_handle = environment.commands.get('functional-stdin')
        recovered = recovered_handle.wait(timeout=2)
        if not (recovered.stdout == stdin_result.stdout):
            raise AssertionError()
        # A current harness can replay immutable images built before rc26.
        if hasattr(recovered_handle, 'wait_for_final_result'):
            final_result = recovered_handle.wait_for_final_result()
            if final_result.status != CommandStatus.SUCCEEDED or final_result.exit_code != 0:
                raise AssertionError('recovered command did not return a successful terminal result')
            if final_result.stdout != stdin_result.stdout:
                raise AssertionError('recovered command output changed during the final wait')
        else:
            sdk_version = importlib.metadata.version('adx-environment')
            release = re.fullmatch(r'0\.1\.0rc(\d+)', sdk_version)
            if release is None or int(release.group(1)) >= 26:
                raise AssertionError(f'adx-environment {sdk_version} lacks wait_for_final_result')
            checks['wait_for_final_result'] = f'not available in {sdk_version}'
            case_log.info('[SDK OP SKIP] wait_for_final_result unavailable in %s', sdk_version)
        if not (any(command.id == 'functional-stdin' for command in environment.commands.list())):
            raise AssertionError()
        if not (stdin_handle.id == 'functional-stdin'):
            raise AssertionError()
        if not (stdin_handle.environment_id == environment.id):
            raise AssertionError()
        passed('command.stdin-handle-recovery', started)

        started = begin('command.collection-stdin-async-wait')
        collection_stdin = environment.commands.run(
            'cat', background=True, stdin=True, command_id='functional-collection-stdin'
        )
        if collection_stdin.poll() not in (CommandStatus.PENDING, CommandStatus.RUNNING):
            raise AssertionError()
        environment.commands.send_stdin(collection_stdin.id, 'collection-api\n')
        environment.commands.close_stdin(collection_stdin.id)
        collection_result = asyncio.run(collection_stdin.wait_async(timeout=20))
        if not (collection_result.exit_code == 0):
            raise AssertionError()
        if not (collection_result.stdout == 'collection-api\n'):
            raise AssertionError()
        passed('command.collection-stdin-async-wait', started)

        started = begin('command.idempotent-replay-and-conflict')
        stable = environment.commands.run(
            'sleep 0.2; printf stable-command',
            background=True,
            command_id='functional-stable-command',
        )
        replay = environment.commands.run(
            'sleep 0.2; printf stable-command',
            background=True,
            command_id='functional-stable-command',
        )
        if not (replay.id == stable.id):
            raise AssertionError()
        try:
            environment.commands.run(
                'printf changed-command',
                background=True,
                command_id='functional-stable-command',
            )
        except CommandConflict:
            logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
        else:
            raise AssertionError('changed command reused an existing command ID')
        stable_result = stable.wait(timeout=20)
        if not (stable_result.exit_code == 0 and stable_result.stdout == 'stable-command'):
            raise AssertionError()
        passed('command.idempotent-replay-and-conflict', started)

        started = begin('command.not-found-and-wait-timeout')
        try:
            environment.commands.get('functional-command-does-not-exist')
        except CommandNotFound:
            logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
        else:
            raise AssertionError('missing command did not raise CommandNotFound')
        waiting = environment.commands.run('sleep 120', background=True, command_id='functional-wait-timeout')
        timeout_result = waiting.wait(timeout=0.05)
        if not (timeout_result.status == CommandStatus.RUNNING):
            raise AssertionError()
        if not (timeout_result.error_code == 'WAIT_TIMEOUT'):
            raise AssertionError()
        if not (waiting.kill()):
            raise AssertionError()
        if not (waiting.wait(timeout=20).status == CommandStatus.KILLED):
            raise AssertionError()
        passed('command.not-found-and-wait-timeout', started)

        started = begin('command.collection-kill')
        killed = environment.commands.run('sleep 120', background=True, command_id='functional-kill')
        if not (environment.commands.kill(killed.id)):
            raise AssertionError()
        killed_result = killed.wait(timeout=20)
        if not (killed_result.status.value == 'KILLED'):
            raise AssertionError(killed_result)
        checks['recoverable_commands'] = True
        passed('command.collection-kill', started)

        async def shell_roundtrip():
            shell = await environment.shells.create(cwd='/tmp', envs={'ADX_SHELL_VALUE': 'seeded'})
            try:
                if not (shell.session_id):
                    raise AssertionError()
                initial = await shell.run('printf "%s:%s" "$PWD" "$ADX_SHELL_VALUE"')
                first = await shell.run('export ADX_SHELL_VALUE=persisted')
                second = await shell.run('printf "%s:%s" "$PWD" "$ADX_SHELL_VALUE"')
                failed = await shell.run("sh -c 'printf shell-failed; exit 7'")
                if not (initial.exit_code == 0 and initial.stdout == '/tmp:seeded'):
                    raise AssertionError(initial)
                if not (first.exit_code == 0):
                    raise AssertionError()
                if not (second.exit_code == 0 and second.stdout == '/tmp:persisted'):
                    raise AssertionError(second)
                if not (failed.exit_code == 7 and failed.stdout == 'shell-failed'):
                    raise AssertionError(failed)
            finally:
                shell.close()
            disposable = await environment.shells.create()
            await disposable.kill()

        started = begin('shell.state-env-cwd-and-exit')
        asyncio.run(shell_roundtrip())
        passed('shell.state-env-cwd-and-exit', started)

        async def terminal_shell_exit():
            shell = await environment.shells.create()
            try:
                result = await shell.run('printf shell-ended; exit 9', timeout=5)
                if not (result.exit_code == 9):
                    raise AssertionError(result)
                if 'shell-ended' not in result.stdout:
                    raise AssertionError(result)
            finally:
                shell.close()

        started = begin('shell.terminal-exit-does-not-hang')
        asyncio.run(terminal_shell_exit())
        environment.shells.close()
        checks['stateful_shell'] = True
        passed('shell.terminal-exit-does-not-hang', started)

        started = begin('filesystem.text-crud')
        environment.files.make_dir('/tmp/adx-functional')
        environment.files.write('/tmp/adx-functional/source.txt', 'file-api')
        info = environment.files.get_info('/tmp/adx-functional/source.txt')
        if not (info.type == 'file' and info.size == len('file-api')):
            raise AssertionError()
        environment.files.rename('/tmp/adx-functional/source.txt', '/tmp/adx-functional/renamed.txt')
        if not (environment.files.read('/tmp/adx-functional/renamed.txt') == 'file-api'):
            raise AssertionError()
        if not (any(entry.name == 'renamed.txt' for entry in environment.files.list('/tmp/adx-functional'))):
            raise AssertionError()
        environment.files.remove('/tmp/adx-functional/renamed.txt')
        if not (not environment.files.exists('/tmp/adx-functional/renamed.txt')):
            raise AssertionError()
        passed('filesystem.text-crud', started)

        started = begin('filesystem.binary-read-write')
        binary = b'functional-binary\x00\xff\n' * 8192
        written = environment.files.write('/tmp/adx-functional/binary.bin', binary)
        if not (written.size == len(binary)):
            raise AssertionError(written)
        if not (environment.files.read('/tmp/adx-functional/binary.bin', format='bytes') == binary):
            raise AssertionError()
        with environment.files.stream_file('/tmp/adx-functional/binary.bin', chunk_size=4096) as stream:
            if b''.join(stream) != binary or not stream.completed:
                raise AssertionError('stream_file did not deliver the complete binary payload')
        passed('filesystem.binary-read-write', started)

        started = begin('filesystem.directory-copy-and-depth')
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / 'source'
            target = Path(temporary) / 'target'
            source.mkdir()
            (source / 'nested').mkdir()
            payload = b'copy-roundtrip\x00\xff' * 131072
            (source / 'nested' / 'payload.bin').write_bytes(payload)
            environment.files.copy_from_local(str(source), '/tmp/adx-functional/copied')
            entries = environment.files.list('/tmp/adx-functional/copied', depth=3)
            if not (any(entry.path.endswith('/nested/payload.bin') for entry in entries)):
                raise AssertionError(entries)
            environment.files.copy_to_local('/tmp/adx-functional/copied', str(target))
            if not ((target / 'nested' / 'payload.bin').read_bytes() == payload):
                raise AssertionError()
        checks['filesystem_crud_and_copy'] = True
        passed('filesystem.directory-copy-and-depth', started)

        started = begin('pty.output-resize')
        pty_output = bytearray()
        session = environment.pty.create(
            ['/bin/sh', '-lc', 'sleep 0.2; printf pty-functional'],
            rows=24,
            cols=80,
            on_data=pty_output.extend,
            timeout=20,
        )
        try:
            session.resize(rows=40, cols=100)
            if not (session.wait(20) == 0):
                raise AssertionError()
        finally:
            session.close()
        if b'pty-functional' not in pty_output:
            raise AssertionError(bytes(pty_output))
        if not (session.done and session.exit_code == 0):
            raise AssertionError()
        checks['pty'] = True
        passed('pty.output-resize', started)

        started = begin('pty.stdin-eof-and-session-state')
        interactive_output = bytearray()
        interactive = environment.pty.create(
            ['/bin/sh', '-lc', 'value=$(cat); printf "pty-input:%s" "$value"'],
            on_data=interactive_output.extend,
            timeout=20,
        )
        try:
            if not (interactive.session_id and not interactive.done):
                raise AssertionError()
            interactive.send_stdin(b'from-sdk')
            interactive.close_stdin()
            if not (interactive.wait(20) == 0):
                raise AssertionError()
            if not (interactive.done and interactive.exit_code == 0):
                raise AssertionError()
        finally:
            interactive.close()
        if b'pty-input:from-sdk' not in interactive_output:
            raise AssertionError(bytes(interactive_output))
        passed('pty.stdin-eof-and-session-state', started)

        started = begin('port-forward.tls-token-route')
        server = environment.commands.run(SERVER_COMMAND, background=True, command_id='functional-http')
        try:
            _fetch_forwarded(environment, ca_path, authenticated=False)
        except urllib.error.HTTPError as error:
            if error.code not in (401, 403):
                raise AssertionError(error) from error
        else:
            raise AssertionError('tls-token forwarded port accepted a request without a token')
        if not (_fetch_forwarded(environment, ca_path) == EXPECTED_BODY):
            raise AssertionError()
        checks['forwarded_port'] = True
        passed('port-forward.tls-token-route', started)

        started = begin('port-forward.host-subdomain-route')
        try:
            _fetch_host_forwarded(environment, ca_path, authenticated=False)
        except urllib.error.HTTPError as error:
            if error.code not in (401, 403):
                raise AssertionError(error) from error
        else:
            raise AssertionError('Host forwarded port accepted a request without a token')
        if not (_fetch_host_forwarded(environment, ca_path) == HOST_EXPECTED_BODY):
            raise AssertionError()
        checks['host_subdomain_forwarding'] = True
        passed('port-forward.host-subdomain-route', started)

        started = begin('port-forward.per-instance-tls-route')
        security_environment = Environment(
            image=image,
            runtime=runtime,
            cpu=500,
            memory=512,
            idle_timeout=0,
            node_id=node_ids[0],
            port_forwardings=[TLS_PORT],
            data_plane_security=DataPlaneSecurityPolicy(port_forward_mode='tls'),
            connection=connection,
            create_timeout=150,
        )
        tls_command = SERVER_COMMAND.replace(str(PORT), str(TLS_PORT))
        security_server = security_environment.commands.run(
            tls_command, background=True, command_id='functional-http-tls'
        )
        if not (_fetch_forwarded(security_environment, ca_path, port=TLS_PORT, authenticated=False) == EXPECTED_BODY):
            raise AssertionError()
        checks['per_instance_data_plane_security'] = True
        passed('port-forward.per-instance-tls-route', started)

        started = begin('reverse-tunnel.sdk-upstream-roundtrip')
        tunnel_upstream = make_tunnel_upstream()
        tunnel_thread = threading.Thread(
            target=tunnel_upstream.serve_forever,
            name='adx-e2e-reverse-tunnel-upstream',
            daemon=True,
        )
        tunnel_thread.start()
        upstream_port = tunnel_upstream.server_address[1]
        tunnel_environment = Environment(
            image=image,
            runtime=runtime,
            cpu=500,
            memory=512,
            idle_timeout=0,
            node_id=node_ids[0],
            upstream=f'http://127.0.0.1:{upstream_port}',
            connection=connection,
            create_timeout=150,
            tunnel_connect_timeout=30,
        )
        tunnel_url = tunnel_environment.get_tunnel_url()
        command = tunnel_fetch_command(tunnel_url)
        tunnel_result = None
        for attempt in range(3):
            tunnel_result = tunnel_environment.commands.run(command)
            if tunnel_result.exit_code == 0 and f'{TUNNEL_BODY}:/functional' in tunnel_result.stdout:
                break
            if attempt < 2:
                time.sleep(1)
        if not (tunnel_result is not None):
            raise AssertionError()
        if not (tunnel_result.exit_code == 0):
            raise AssertionError(tunnel_result)
        if f'{TUNNEL_BODY}:/functional' not in tunnel_result.stdout:
            raise AssertionError(tunnel_result)
        checks['reverse_tunnel'] = True
        passed('reverse-tunnel.sdk-upstream-roundtrip', started)

        result = {
            'status': 'passed',
            'instance_id': environment.id,
            'checks': checks,
            'cases': cases,
        }
        Path(output).write_text(json.dumps(result, indent=2) + '\n')
        case_log.info('%s', json.dumps(result))
    finally:
        if server is not None:
            try:
                server.kill()
            except Exception:
                logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
        if security_server is not None:
            try:
                security_server.kill()
            except Exception:
                logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)
        if security_environment is not None:
            try:
                security_environment.kill()
            finally:
                security_environment.close()
        if tunnel_environment is not None:
            try:
                tunnel_environment.kill()
            finally:
                tunnel_environment.close()
        if tunnel_upstream is not None:
            tunnel_upstream.shutdown()
            tunnel_upstream.server_close()
        if tunnel_thread is not None:
            tunnel_thread.join(timeout=5)
        if environment is not None:
            try:
                environment.kill()
            finally:
                environment.close()

import importlib.util
import json
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock
import urllib.request
from pathlib import Path
from wsgiref.simple_server import make_server

ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[4]

spec = importlib.util.spec_from_file_location('activator_acceptance', ROOT / 'activator.py')
acceptance = importlib.util.module_from_spec(spec)

fixture_spec = importlib.util.spec_from_file_location('activator_fixture', ROOT / 'activator_fixture.py')
fixture = importlib.util.module_from_spec(fixture_spec)


class ActivatorAcceptanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec.loader.exec_module(acceptance)
        fixture_spec.loader.exec_module(fixture)

    def test_publish_uses_assigned_version_and_does_not_replay_writes(self):
        class PublicationRecorded(Exception):
            pass

        with tempfile.TemporaryDirectory() as directory:
            private = Path(directory)
            (private / 'activator-image').write_text('image@sha256:synthetic')
            case = acceptance.Acceptance.__new__(acceptance.Acceptance)
            case.private, case.endpoints, case.result = private, ('one', 'two'), {}
            calls = []

            def success(endpoint, path, method='GET', payload=None):
                calls.append((endpoint, path, method, payload))
                if method == 'POST':
                    self.assertNotIn('version', payload)
                    return {}, {'template': {**payload, 'version': '7'}}
                self.assertEqual(path, '/api/agent/v2/templates/activator-e2e/versions/7')
                return {}, {'template': {**calls[0][3], 'version': '7'}}

            case.success = success

            def passed(*args, **kwargs):
                raise PublicationRecorded()

            case.passed = passed

            def unexpected_retry(*args):
                self.fail('publication must not retry an ambiguous write')

            case.wait = unexpected_retry
            with self.assertRaises(PublicationRecorded):
                case.create()
            self.assertEqual(sum(call[2] == 'POST' for call in calls), 1)
            self.assertEqual(case.result['template_version'], '7')
            self.assertIn('/versions/7/bindings', case.base)
            self.assertEqual(
                urllib.parse.parse_qs(urllib.parse.urlsplit(case.data_path).query),
                {'target': ['urn:adx:template:activator-e2e:7']},
            )

    def test_missing_physical_cleanup_cannot_pass(self):
        result = {
            'mode': 'standalone',
            'status': 'passed',
            'cases': [{'id': case, 'status': 'passed'} for case in acceptance.CASES],
            'cleanup_errors': [],
            'environment_ids': ['adx-first', 'adx-second'],
            'backend_counts': [0, 1],
            'remaining_bindings': 0,
            'remaining_environments': 0,
        }
        with self.assertRaisesRegex(ValueError, 'incomplete'):
            acceptance.verify(result)
        result['backend_counts'] = [0, 0]
        acceptance.verify(result)
        result['environment_ids'] = ['adx-first', 'adx-first']
        with self.assertRaises(ValueError):
            acceptance.verify(result)

    def test_activator_fixture_retries_redis_notifications_before_failing(self):
        attempts = {'count': 0}

        def fake_check_output(*_args, **_kwargs):
            attempts['count'] += 1
            if attempts['count'] < 3:
                raise subprocess.CalledProcessError(1, 'redis-cli')
            return 'OK\n'

        with mock.patch.object(fixture.subprocess, 'check_output', side_effect=fake_check_output), \
             mock.patch.object(fixture.time, 'sleep'):
            fixture.provision_redis_notifications('redis-cli', 'coordinator', 6379, {}, timeout_seconds=5)
        self.assertEqual(attempts['count'], 3)

    def test_configured_mode_keeps_credentials_private_and_omits_static_tenant(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            private = root / 'private'
            private.mkdir()
            state = root / 'standalone'
            state.mkdir()
            services = [{'role': 'apiserver', 'env': {}}]
            ingress_control = {'redis_url': 'redis://:secret@coordinator:6379/', 'namespace': 'acceptance'}
            ingress_env = {'ADX_DATA_PLANE_INGRESS_TLS_BIND': '0.0.0.0:8443'}
            fixture.configure(
                'standalone',
                'node2',
                services,
                'redis://:secret@coordinator:6379/',
                private,
                state,
                ingress_control=ingress_control,
                ingress_env=ingress_env,
            )
            agent = json.loads((state / 'agent.json').read_text())
            self.assertEqual(agent['timeout_seconds'], 120)
            self.assertNotIn('secret', (state / 'agent.json').read_text())
            self.assertEqual((state / 'agent.json').stat().st_mode & 0o777, 0o600)
            self.assertEqual((state / 'ingress-control.json').stat().st_mode & 0o777, 0o600)
            self.assertEqual((state / 'agent-ingress-env.json').stat().st_mode & 0o777, 0o600)
            self.assertNotIn('ADX_AGENT_CONFIG', services[0]['env'])
            self.assertNotIn('ADX_ACTIVATOR_SERVICE_TOKEN', (state / 'agent-ingress-env.json').read_text())
            rendered_env = json.loads((state / 'agent-ingress-env.json').read_text())
            self.assertEqual(rendered_env['ADX_AGENT_CONFIG'], str(state / 'agent.json'))
            self.assertEqual(rendered_env['ADX_INGRESS_CONTROL_CONFIG'], str(state / 'ingress-control.json'))
            activator = json.loads((state / 'activator.json').read_text())
            self.assertEqual(activator['redis_url'], 'redis://:secret@coordinator:6379/')
            self.assertEqual(activator['environment_url'], 'http://127.0.0.1:8888')
            self.assertNotIn('environment_api_key_envs', activator)
            self.assertEqual(len(agent['activator']['urls']), 2)

    def test_fixture_certificate_verifies_second_public_entrypoint(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'tls'
            generator = REPO_ROOT / 'build/ci/rpc_certificates.py'
            subprocess.run([sys.executable, str(generator), str(root)], check=True, capture_output=True)
            listener = socket.socket()
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            address = listener.getsockname()
            server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_context.load_cert_chain(root / 'ingress.pem', root / 'ingress.key')

            def serve():
                try:
                    connection, _ = listener.accept()
                    with connection:
                        with server_context.wrap_socket(connection, server_side=True) as stream:
                            stream.sendall(b'tls-ok')
                except ssl.SSLError:
                    pass
                finally:
                    listener.close()

            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            try:
                context = ssl.create_default_context(cafile=str(root / 'ca.pem'))
                with socket.create_connection(address, timeout=3) as connection:
                    with context.wrap_socket(connection, server_hostname='node2') as stream:
                        self.assertEqual(stream.recv(6), b'tls-ok')
            finally:
                thread.join(timeout=3)

    def test_non_json_auth_rejection_keeps_http_status(self):
        def reject(environ, start_response):
            self.assertEqual(environ['HTTP_X_ADX_BINDING_ID'], 'shared')
            self.assertEqual(environ['HTTP_X_ADX_AUTH'], 'Bearer invalid-test-key')
            self.assertNotIn('HTTP_AUTHORIZATION', environ)
            start_response('401 Unauthorized', [('Content-Type', 'text/plain'), ('Content-Length', '12')])
            return [b'Unauthorized']

        server = make_server('127.0.0.1', 0, reject)
        thread = threading.Thread(target=server.handle_request, daemon=True)
        thread.start()
        client = acceptance.Acceptance.__new__(acceptance.Acceptance)
        client.token = 'invalid-test-key'
        client.data_path = '/agent/http/echo'
        client.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            status, _, body = client.request(f'http://127.0.0.1:{server.server_port}', '/agent/http/echo')
            self.assertEqual(status, 401)
            self.assertEqual(body, 'Unauthorized')
        finally:
            thread.join(timeout=3)
            server.server_close()

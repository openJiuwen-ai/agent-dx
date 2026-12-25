import asyncio
import unittest

from aiohttp import WSMsgType, web
from aiohttp.test_utils import TestClient, TestServer

from gateway import create_gateway

TARGET = 'urn:adx:template:dsh-sdk-agent:1'
CREDENTIALS = {'username': 'alice', 'password': 'demo-password'}


def lower_headers(headers):
    result = {}
    for name, value in headers.items():
        result[name.lower()] = value
    return result


class GatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.seen = []

        async def http_handler(request):
            self.seen.append({
                'method': request.method,
                'path': request.path,
                'raw_path': request.rel_url.raw_path,
                'query': list(request.query.items()),
                'raw_query': request.rel_url.raw_query_string,
                'headers': lower_headers(request.headers),
                'body': await request.read(),
            })
            if request.path.endswith('/sse'):
                response = web.StreamResponse(headers={'Content-Type': 'text/event-stream'})
                await response.prepare(request)
                await response.write(b'data: one\n\n')
                await response.write(b'data: two\n\n')
                await response.write_eof()
                return response
            return web.json_response({'path': request.path})

        async def ws_handler(request):
            self.seen.append({
                'method': request.method,
                'path': request.path,
                'raw_path': request.rel_url.raw_path,
                'query': list(request.query.items()),
                'raw_query': request.rel_url.raw_query_string,
                'headers': lower_headers(request.headers),
                'body': b'',
            })
            websocket = web.WebSocketResponse()
            await websocket.prepare(request)
            async for message in websocket:
                if message.type == WSMsgType.TEXT:
                    await websocket.send_str('echo:' + message.data)
            return websocket

        ingress = web.Application()
        ingress.router.add_route('*', '/agent/http/{tail:.*}', http_handler)
        ingress.router.add_get('/agent/ws/{tail:.*}', ws_handler)
        self.ingress = TestClient(TestServer(ingress))
        await self.ingress.start_server()
        ingress_url = f'http://{self.ingress.host}:{self.ingress.port}'

        self.gateway = TestClient(TestServer(create_gateway(
            ingress_url,
            TARGET,
            'tenant-key',
            'sk-test',
            'https://model.example/anthropic',
        )))
        await self.gateway.start_server()

    async def asyncTearDown(self):
        await self.gateway.close()
        await self.ingress.close()

    async def register(self):
        response = await self.gateway.post('/__portal/register', json=CREDENTIALS)
        self.assertEqual(response.status, 201)
        payload = await response.json()
        self.assertEqual(payload['username'], 'alice')
        self.assertTrue(payload['binding_id'].startswith('example-'))
        return payload['binding_id']

    async def test_login_page_portal_and_logout(self):
        page = await self.gateway.get('/', allow_redirects=False)
        self.assertEqual(page.status, 200)
        text = await page.text()
        self.assertIn('login-form', text)
        self.assertNotIn('<iframe', text)

        redirect = await self.gateway.get('/app/hello', allow_redirects=False)
        self.assertEqual(redirect.status, 302)
        self.assertEqual(redirect.headers['Location'], '/')
        api = await self.gateway.get('/app/api/session', allow_redirects=False)
        self.assertEqual(api.status, 401)

        binding_id = await self.register()
        page = await self.gateway.get('/')
        self.assertEqual(page.status, 200)
        text = await page.text()
        self.assertIn('id="chat-form"', text)
        self.assertIn('data-binding="' + binding_id + '"', text)
        self.assertIn(binding_id, text)

        logout = await self.gateway.post('/__portal/logout')
        self.assertEqual(logout.status, 204)
        page = await self.gateway.get('/')
        self.assertIn('login-form', await page.text())

    async def test_login_rejects_wrong_password(self):
        await self.register()
        await self.gateway.post('/__portal/logout')
        wrong = await self.gateway.post('/__portal/login', json={**CREDENTIALS, 'password': 'wrong'})
        self.assertEqual(wrong.status, 401)
        login = await self.gateway.post('/__portal/login', json=CREDENTIALS)
        self.assertEqual(login.status, 200)
        self.assertEqual((await login.json())['username'], 'alice')

    async def test_concurrent_duplicate_registration_rejected(self):
        responses = await asyncio.gather(
            self.gateway.post('/__portal/register', json={'username': 'dupe', 'password': 'one'}),
            self.gateway.post('/__portal/register', json={'username': 'dupe', 'password': 'two'}),
        )
        statuses = []
        for response in responses:
            statuses.append(response.status)
        self.assertEqual(sorted(statuses), [201, 409])

    async def test_proxy_overrides_target_and_injects_binding(self):
        binding_id = await self.register()
        response = await self.gateway.get(
            '/app/hello?x=1&target=urn:adx:template:evil:1&port=9999',
            allow_redirects=False,
        )
        self.assertEqual(response.status, 200)
        self.assertEqual((await response.json())['path'], '/agent/http/hello')

        seen = self.seen[-1]
        self.assertEqual(seen['path'], '/agent/http/hello')
        query = dict(seen['query'])
        self.assertEqual(query['x'], '1')
        self.assertEqual(query['target'], TARGET)
        self.assertNotIn('port', query)
        self.assertEqual(seen['headers']['x-adx-binding-id'], binding_id)
        self.assertEqual(seen['headers']['x-adx-auth'], 'tenant-key')
        parameters = seen['headers']['x-adx-parameters']
        self.assertIn('model_api_key=sk-test', parameters)
        self.assertIn('model_api_base=https%3A%2F%2Fmodel.example%2Fanthropic', parameters)
        self.assertNotIn('adx_dsh_portal', seen['headers'].get('cookie', ''))

        posted = await self.gateway.post('/app/api/echo?trace=abc', data=b'hello')
        self.assertEqual(posted.status, 200)
        self.assertEqual(self.seen[-1]['method'], 'POST')
        self.assertEqual(self.seen[-1]['path'], '/agent/http/api/echo')
        self.assertEqual(self.seen[-1]['body'], b'hello')
        self.assertEqual(dict(self.seen[-1]['query'])['trace'], 'abc')

    async def test_preserves_raw_combo_query(self):
        await self.register()
        response = await self.gateway.get(
            '/app/plugins/??@deepseek-ai/demo/client.js&rev=1&target=evil',
            allow_redirects=False,
        )
        self.assertEqual(response.status, 200)
        seen = self.seen[-1]
        self.assertEqual(seen['path'], '/agent/http/plugins/')
        self.assertEqual(
            seen['raw_query'],
            '?@deepseek-ai/demo/client.js&rev=1&target=' + TARGET,
        )

    async def test_preserves_encoded_path(self):
        await self.register()
        response = await self.gateway.get('/app/plugins/a%3Fb%23c%25d.js', allow_redirects=False)
        self.assertEqual(response.status, 200)
        self.assertEqual(self.seen[-1]['raw_path'], '/agent/http/plugins/a%3Fb%23c%25d.js')

    async def test_streams_responses_and_websockets(self):
        await self.register()
        response = await self.gateway.get('/app/sse')
        self.assertEqual(response.status, 200)
        self.assertEqual(response.headers['Content-Type'], 'text/event-stream')
        self.assertEqual(await response.read(), b'data: one\n\ndata: two\n\n')

        async with self.gateway.ws_connect('/app/api/remote.mux?trace=ws') as websocket:
            await websocket.send_str('hello')
            message = await websocket.receive()
            self.assertEqual(message.type, WSMsgType.TEXT)
            self.assertEqual(message.data, 'echo:hello')

        seen = self.seen[-1]
        self.assertEqual(seen['path'], '/agent/ws/api/remote.mux')
        self.assertEqual(dict(seen['query'])['trace'], 'ws')
        self.assertEqual(dict(seen['query'])['target'], TARGET)


if __name__ == '__main__':
    unittest.main()

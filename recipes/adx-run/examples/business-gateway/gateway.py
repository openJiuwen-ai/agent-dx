"""Example business gateway for adx-run-ingress."""

import argparse
import asyncio
import hashlib
import hmac
import os
import secrets
from dataclasses import dataclass

from aiohttp import ClientError, ClientSession, DummyCookieJar, TraceConfig, WSMsgType, web

BINDING_ID = 'X-ADX-Binding-Id'
CLIENT = web.AppKey('client', ClientSession)


@dataclass
class Account:
    salt: bytes
    password_hash: bytes
    binding_id: str
    token: str


async def credentials(request):
    try:
        data = await request.json()
        username, password = data['username'], data['password']
    except (KeyError, TypeError, ValueError) as error:
        raise web.HTTPBadRequest(text='provide a username and password') from error
    if not isinstance(username, str) or not isinstance(password, str):
        raise web.HTTPBadRequest(text='provide a username and password')
    return username, password


async def hash_password(password, salt):
    return await asyncio.to_thread(hashlib.pbkdf2_hmac, 'sha256', password.encode(), salt, 600_000)


async def keep_tenant_key_at_ingress(_session, _context, _params):
    # aiohttp also follows redirects during WebSocket handshakes.
    raise web.HTTPBadGateway(text='adx-run-ingress redirected the request')


async def ingress_client(app):
    trace = TraceConfig()
    trace.on_request_redirect.append(keep_tenant_key_at_ingress)
    async with ClientSession(cookie_jar=DummyCookieJar(), trace_configs=[trace]) as client:
        app[CLIENT] = client
        yield


async def relay(source, destination):
    async for message in source:
        if message.type == WSMsgType.TEXT:
            await destination.send_str(message.data)
        elif message.type == WSMsgType.BINARY:
            await destination.send_bytes(message.data)


async def forward_websocket(request, url, headers):
    async with request.app[CLIENT].ws_connect(url, headers=headers) as upstream:
        downstream = web.WebSocketResponse()
        downstream.headers[BINDING_ID] = headers[BINDING_ID]
        await downstream.prepare(request)
        tasks = [asyncio.create_task(relay(upstream, downstream)), asyncio.create_task(relay(downstream, upstream))]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    return downstream


def create_gateway(ingress, target, tenant_key):
    accounts = {}
    sessions = {}

    async def register(request):
        username, password = await credentials(request)
        salt = secrets.token_bytes(16)
        password_hash = await hash_password(password, salt)
        if username in accounts:
            raise web.HTTPConflict(text='username already registered')
        account = Account(salt, password_hash, 'example-' + secrets.token_hex(16), secrets.token_urlsafe(32))
        accounts[username] = account
        sessions[account.token] = account.binding_id
        return web.Response(status=201)

    async def login(request):
        username, password = await credentials(request)
        account = accounts.get(username)
        if account is None or not hmac.compare_digest(
            await hash_password(password, account.salt), account.password_hash,
        ):
            raise web.HTTPUnauthorized(text='invalid username or password')
        return web.json_response({'token': account.token, 'binding_id': account.binding_id})

    async def forward(request):
        scheme, _, token = request.headers.get('Authorization', '').partition(' ')
        binding_id = sessions.get(token)
        if scheme != 'Bearer' or binding_id is None:
            raise web.HTTPUnauthorized(text='login required')

        query = [(key, value) for key, value in request.query.items() if key != 'target']
        query.append(('target', target))
        url = ingress.rstrip('/') + str(request.rel_url.with_query(query))
        headers = {BINDING_ID: binding_id}
        if tenant_key:
            headers['X-ADX-AUTH'] = tenant_key

        try:
            if request.headers.get('Upgrade', '').lower() == 'websocket':
                return await forward_websocket(request, url, headers)

            if 'Content-Type' in request.headers:
                headers['Content-Type'] = request.headers['Content-Type']
            async with request.app[CLIENT].request(
                request.method, url, headers=headers, data=await request.read(), allow_redirects=False,
            ) as response:
                return web.Response(body=await response.read(), status=response.status, headers={
                    'Content-Type': response.headers.get('Content-Type', 'application/octet-stream'),
                    BINDING_ID: binding_id,
                })
        except (ClientError, asyncio.TimeoutError) as error:
            raise web.HTTPBadGateway(text='could not reach adx-run-ingress') from error

    app = web.Application()
    app.cleanup_ctx.append(ingress_client)
    app.router.add_post('/register', register)
    app.router.add_post('/login', login)
    for path in ('/agent/http', '/agent/http/{path:.*}', '/agent/ws', '/agent/ws/{path:.*}'):
        app.router.add_route('*', path, forward)
    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()

    app = create_gateway(
        os.getenv('ADX_RUN_INGRESS_URL', 'http://127.0.0.1:18081'),
        os.environ['ADX_AGENT_TARGET'],
        os.getenv('ADX_TENANT_KEY', ''),
    )
    web.run_app(app, host=args.host, port=args.port)


if __name__ == '__main__':
    main()

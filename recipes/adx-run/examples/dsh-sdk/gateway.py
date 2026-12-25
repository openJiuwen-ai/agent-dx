"""Example login portal and chat proxy gateway for a DSH SDK sandbox.

Accounts own a stable binding ID. After login, the browser embeds DSH's own Web
chat UI served by this gateway; every backend call is forwarded to
adx-run-ingress with the account's binding. The sandbox bridge talks to the
DSH SDK JSON-RPC process over stdio, so the browser only sees the lightweight
chat API and this gateway's session cookie.
"""

import argparse
import asyncio
import hashlib
import hmac
import os
import secrets
import ssl
import urllib.parse
from contextlib import AsyncExitStack
from dataclasses import dataclass

from aiohttp import (
    ClientError,
    ClientSession,
    ClientTimeout,
    DummyCookieJar,
    TCPConnector,
    TraceConfig,
    WSMsgType,
    web,
)

from pages import LOGIN_PAGE, portal_page

BINDING_ID = 'X-ADX-Binding-Id'
SESSION_COOKIE = 'adx_dsh_portal'
HOP_BY_HOP = {
    'connection',
    'keep-alive',
    'proxy-authenticate',
    'proxy-authorization',
    'te',
    'trailer',
    'transfer-encoding',
    'upgrade',
}
CLIENT = web.AppKey('client', ClientSession)
ACCOUNTS = web.AppKey('accounts', dict)
SESSIONS = web.AppKey('sessions', dict)
CONFIG = web.AppKey('config', 'GatewayConfig')


@dataclass(frozen=True)
class GatewayConfig:
    ingress: str
    target: str
    tenant_key: str
    model_api_key: str
    model_api_base: str
    model_name: str = 'deepseek-flash'
    model_protocol: str = 'deepseek-messages'
    ca_path: str = ''

    @property
    def parameters(self):
        return urllib.parse.urlencode(
            {
                'model_api_key': self.model_api_key,
                'model_api_base': self.model_api_base,
                'model_name': self.model_name,
                'model_protocol': self.model_protocol,
            },
            quote_via=urllib.parse.quote,
        )


@dataclass
class Account:
    username: str
    salt: bytes
    password_hash: bytes
    binding_id: str


async def read_credentials(request):
    try:
        data = await request.json()
        username, password = data['username'], data['password']
    except (KeyError, TypeError, ValueError) as error:
        raise web.HTTPBadRequest(text='provide a username and password') from error
    if not isinstance(username, str) or not isinstance(password, str):
        raise web.HTTPBadRequest(text='provide a username and password')
    if not username or not password:
        raise web.HTTPBadRequest(text='provide a username and password')
    if len(username) > 128 or len(password) > 1024:
        raise web.HTTPBadRequest(text='username or password is too long')
    return username, password


async def hash_password(password, salt):
    return await asyncio.to_thread(hashlib.pbkdf2_hmac, 'sha256', password.encode(), salt, 600_000)


async def keep_tenant_key_at_ingress(_session, _context, _params):
    # aiohttp also follows redirects during WebSocket handshakes.
    raise web.HTTPBadGateway(text='adx-run-ingress redirected the request')


async def ingress_client(app):
    trace = TraceConfig()
    trace.on_request_redirect.append(keep_tenant_key_at_ingress)
    timeout = ClientTimeout(total=None, sock_connect=15, sock_read=None)
    connector = None
    if app[CONFIG].ca_path:
        connector = TCPConnector(ssl=ssl.create_default_context(cafile=app[CONFIG].ca_path))
    async with ClientSession(
        connector=connector,
        cookie_jar=DummyCookieJar(),
        trace_configs=[trace],
        timeout=timeout,
        auto_decompress=False,
        skip_auto_headers={'Accept-Encoding'},
    ) as client:
        app[CLIENT] = client
        yield


def account_for(request):
    token = request.cookies.get(SESSION_COOKIE)
    if not token:
        return None
    return request.app[SESSIONS].get(token)


def start_session(request, account):
    token = secrets.token_urlsafe(32)
    request.app[SESSIONS][token] = account
    return token


def upstream_query(request, target):
    # Keep business query fields byte-for-byte; DSH's plugin loader uses combo
    # URLs shaped like plugins/??a.js&b.js where the leading '?' belongs to the
    # query itself, so decoding and re-encoding would change the request.
    fields = []
    raw_query = request.rel_url.raw_query_string
    if raw_query:
        for field in raw_query.split('&'):
            key = urllib.parse.unquote_plus(field.split('=', 1)[0])
            if key not in ('target', 'port'):
                fields.append(field)
    fields.append('target=' + urllib.parse.quote(target, safe=''))
    return '&'.join(fields)


def upstream_url(config, category, tail, request):
    ingress = urllib.parse.urlsplit(config.ingress)
    scheme = ingress.scheme
    if category == 'ws':
        scheme = 'wss' if scheme == 'https' else 'ws'
    path = f'/agent/{category}/{tail}'
    return urllib.parse.urlunsplit((scheme, ingress.netloc, path, upstream_query(request, config.target), ''))


def upstream_headers(request, config, binding_id, *, websocket=False):
    skipped = HOP_BY_HOP | {
        'host',
        'cookie',
        'content-length',
        'x-adx-auth',
        'x-adx-binding-id',
        'x-adx-parameters',
    }
    if websocket:
        skipped |= {
            'sec-websocket-key',
            'sec-websocket-version',
            'sec-websocket-extensions',
            'sec-websocket-protocol',
        }
    headers = {}
    for name, value in request.headers.items():
        if name.lower() not in skipped:
            headers[name] = value
    headers[BINDING_ID] = urllib.parse.quote(binding_id, safe='')
    if config.tenant_key:
        headers['X-ADX-AUTH'] = config.tenant_key
    headers['X-ADX-Parameters'] = config.parameters
    return headers


async def forward_http(request, tail, account):
    config = request.app[CONFIG]
    url = upstream_url(config, 'http', tail, request)
    headers = upstream_headers(request, config, account.binding_id)
    data = request.content if request.can_read_body else None
    stack = AsyncExitStack()
    try:
        upstream = await stack.enter_async_context(
            request.app[CLIENT].request(
                request.method,
                url,
                headers=headers,
                data=data,
                allow_redirects=False,
            )
        )
    except (ClientError, asyncio.TimeoutError) as error:
        await stack.aclose()
        raise web.HTTPBadGateway(text='could not reach adx-run-ingress') from error
    try:
        response_headers = []
        for name, value in upstream.headers.items():
            lower = name.lower()
            if lower in HOP_BY_HOP:
                continue
            if lower in ('content-length', 'set-cookie'):
                continue
            response_headers.append((name, value))
        response = web.StreamResponse(status=upstream.status, headers=response_headers)
        await response.prepare(request)
        try:
            async for chunk in upstream.content.iter_chunked(64 * 1024):
                await response.write(chunk)
            await response.write_eof()
        except (ClientError, asyncio.TimeoutError) as error:
            response.force_close()
            raise error
        return response
    finally:
        await stack.aclose()


async def relay(source, destination):
    async for message in source:
        if message.type == WSMsgType.TEXT:
            await destination.send_str(message.data)
        elif message.type == WSMsgType.BINARY:
            await destination.send_bytes(message.data)


async def forward_websocket(request, tail, account):
    config = request.app[CONFIG]
    url = upstream_url(config, 'ws', tail, request)
    headers = upstream_headers(request, config, account.binding_id, websocket=True)
    try:
        upstream = await request.app[CLIENT].ws_connect(
            url,
            headers=headers,
            max_msg_size=0,
            autoping=True,
        )
    except (ClientError, asyncio.TimeoutError) as error:
        raise web.HTTPBadGateway(text='could not reach adx-run-ingress') from error
    async with upstream:
        downstream = web.WebSocketResponse(max_msg_size=0)
        downstream.headers[BINDING_ID] = urllib.parse.quote(account.binding_id, safe='')
        await downstream.prepare(request)
        tasks = [
            asyncio.create_task(relay(upstream, downstream)),
            asyncio.create_task(relay(downstream, upstream)),
        ]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        await downstream.close()
    return downstream


def create_gateway(
    ingress,
    target,
    tenant_key='',
    model_api_key='',
    model_api_base='https://api.deepseek.com/anthropic',
    model_name='deepseek-flash',
    model_protocol='deepseek-messages',
    ca_path='',
):
    accounts = {}
    sessions = {}
    register_lock = asyncio.Lock()

    async def index(request):
        account = account_for(request)
        if account is None:
            return web.Response(text=LOGIN_PAGE, content_type='text/html')
        return web.Response(
            text=portal_page(account.username, account.binding_id),
            content_type='text/html',
        )

    async def register(request):
        username, password = await read_credentials(request)
        async with register_lock:
            if username in accounts:
                raise web.HTTPConflict(text='username already registered')
            salt = secrets.token_bytes(16)
            password_hash = await hash_password(password, salt)
            account = Account(
                username,
                salt,
                password_hash,
                'example-' + secrets.token_hex(16),
            )
            accounts[username] = account
        response = web.json_response(
            {'username': username, 'binding_id': account.binding_id},
            status=201,
        )
        response.set_cookie(
            SESSION_COOKIE,
            start_session(request, account),
            path='/',
            httponly=True,
            samesite='Lax',
            secure=request.secure,
        )
        return response

    async def login(request):
        username, password = await read_credentials(request)
        account = accounts.get(username)
        if account is None or not hmac.compare_digest(
            await hash_password(password, account.salt),
            account.password_hash,
        ):
            raise web.HTTPUnauthorized(text='invalid username or password')
        response = web.json_response(
            {'username': account.username, 'binding_id': account.binding_id},
        )
        response.set_cookie(
            SESSION_COOKIE,
            start_session(request, account),
            path='/',
            httponly=True,
            samesite='Lax',
            secure=request.secure,
        )
        return response

    async def logout(request):
        token = request.cookies.get(SESSION_COOKIE)
        if token:
            sessions.pop(token, None)
        response = web.Response(status=204)
        response.del_cookie(SESSION_COOKIE, path='/')
        return response

    async def proxy(request):
        account = account_for(request)
        if account is None:
            if request.headers.get('Upgrade', '').lower() == 'websocket':
                raise web.HTTPUnauthorized(text='login required')
            if request.path.startswith('/app/api/'):
                raise web.HTTPUnauthorized(text='login required')
            raise web.HTTPFound('/')
        raw_path = request.rel_url.raw_path
        if raw_path.startswith('/app/'):
            tail = raw_path[len('/app/'):]
        else:
            tail = request.match_info.get('tail', '')
        if request.headers.get('Upgrade', '').lower() == 'websocket':
            return await forward_websocket(request, tail, account)
        return await forward_http(request, tail, account)

    app = web.Application()
    app[ACCOUNTS] = accounts
    app[SESSIONS] = sessions
    app[CONFIG] = GatewayConfig(
        ingress,
        target,
        tenant_key,
        model_api_key,
        model_api_base,
        model_name,
        model_protocol,
        ca_path,
    )
    app.cleanup_ctx.append(ingress_client)
    app.router.add_get('/', index)
    app.router.add_post('/__portal/register', register)
    app.router.add_post('/__portal/login', login)
    app.router.add_post('/__portal/logout', logout)
    app.router.add_route('*', '/app/{tail:.*}', proxy)
    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=18080)
    args = parser.parse_args()

    target = os.getenv('ADX_AGENT_TARGET')
    if not target:
        parser.error(
            'set ADX_AGENT_TARGET to the published template URN '
            '(for example urn:adx:template:dsh-sdk-agent:1)'
        )
    model_api_key = os.getenv('ADX_MODEL_API_KEY', '') or os.getenv('DEEPSEEK_API_KEY', '')
    if not model_api_key:
        parser.error('set DEEPSEEK_API_KEY (or ADX_MODEL_API_KEY)')
    model_api_base = (
        os.getenv('ADX_MODEL_API_BASE', '')
        or os.getenv('DEEPSEEK_BASE_URL', '')
        or 'https://api.deepseek.com/anthropic'
    )
    app = create_gateway(
        os.getenv('ADX_RUN_INGRESS_URL', 'http://127.0.0.1:18081'),
        target,
        os.getenv('ADX_TENANT_KEY', ''),
        model_api_key,
        model_api_base,
        os.getenv('ADX_MODEL_NAME', 'deepseek-flash'),
        os.getenv('ADX_MODEL_PROTOCOL', 'deepseek-messages'),
        os.getenv('ADX_RUN_INGRESS_CA', ''),
    )
    web.run_app(app, host=args.host, port=args.port)


if __name__ == '__main__':
    main()

"""L02. Force the installed CLI through one-record directory pages and broken cursors."""

import copy
import json
import threading
from urllib.parse import parse_qs
from wsgiref.simple_server import WSGIRequestHandler, make_server


class QuietHandler(WSGIRequestHandler):
    def log_message(self, *_args):
        pass


def check(cli, connection, expected):
    from adx_environment import Environment

    mode = 'normal'
    requests = []
    cursor = 'next +/=&'

    def directory(environ, respond):
        if environ['PATH_INFO'] != '/api/instances' or environ.get('HTTP_X_AUTH') != 'local-only':
            respond('400 Bad Request', [])
            return [b'']
        token = parse_qs(environ['QUERY_STRING']).get('pageToken', [None])[0]
        requests.append(token)
        if mode == 'normal':
            page, following = Environment.list(connection=connection, page_size=1, page_token=token)
            body = {'items': [{'id': entry.id, 'status': entry.state} for entry in page],
                    'nextPageToken': following}
        elif token is None:
            body = {'items': [{'id': 'first', 'status': 'running'}], 'nextPageToken': cursor}
        elif mode == 'error':
            respond('503 Service Unavailable', [])
            return [b'']
        elif mode == 'malformed':
            body = {'items': {}}
        else:
            body = {'items': [], 'nextPageToken': cursor}
        respond('200 OK', [('Content-Type', 'application/json')])
        return [json.dumps(body).encode()]

    with make_server('127.0.0.1', 0, directory, handler_class=QuietHandler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        proxy = copy.copy(cli)
        proxy.env = dict(cli.env, ADX_SERVER_ADDRESS=f'http://127.0.0.1:{server.server_port}',
                         ADX_TLS='0', ADX_TOKEN='local-only')
        try:
            ids = proxy.text('list', '-q').splitlines()
            if sorted(ids) != sorted(expected) or len(requests) < len(expected) or len(set(requests)) != len(requests):
                raise AssertionError(('incorrect directory pagination', ids, len(requests)))
            for mode in ('cycle', 'malformed', 'error'):
                requests.clear()
                out, err = proxy.call('list', '--quiet', code=1)
                if out or not err or requests[:2] != [None, cursor]:
                    raise AssertionError(('partial output or broken cursor', mode, out, requests))
                if set(requests[1:]) != {cursor}:
                    raise AssertionError('retries changed the page token')
        finally:
            server.shutdown()
            worker.join(timeout=5)

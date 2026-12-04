"""Inherited image process used to prove real Agent data-plane forwarding."""
import json
import os
import socketserver
import uuid
import wsgiref.simple_server

BOOT_ID = uuid.uuid4().hex


class ThreadingWSGIServer(socketserver.ThreadingMixIn, wsgiref.simple_server.WSGIServer):
    daemon_threads = True


def application(environ, start_response):
    path = environ.get('PATH_INFO', '')
    query = environ.get('QUERY_STRING', '')
    full_path = f'{path}?{query}' if query else path
    body = json.dumps(
        {'boot_id': BOOT_ID, 'marker': os.environ.get('AGENT_E2E_MARKER'), 'path': full_path}
    ).encode()
    start_response(
        '200 OK',
        [('Content-Type', 'application/json'), ('Content-Length', str(len(body)))],
    )
    return [body]


def main():
    wsgiref.simple_server.make_server('0.0.0.0', 18092, application, ThreadingWSGIServer).serve_forever()


if __name__ == '__main__':
    main()

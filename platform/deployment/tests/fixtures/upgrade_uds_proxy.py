"""Serve a fixture's gRPC socket with the supervised child's peer credentials."""

import os
import select
import socket
import socketserver
import threading


def serve_proxy(path, backend):
    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            with socket.socket(socket.AF_UNIX) as upstream:
                try:
                    upstream.connect(backend)
                    other = {self.request: upstream, upstream: self.request}
                    while True:
                        readable, _, _ = select.select(list(other), [], [])
                        for stream in readable:
                            data = stream.recv(65536)
                            if not data:
                                return
                            peer = other.get(stream)
                            if peer is None:
                                return
                            peer.sendall(data)
                except (BrokenPipeError, ConnectionResetError, ConnectionRefusedError):
                    pass

    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    server = socketserver.ThreadingUnixStreamServer(path, Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()

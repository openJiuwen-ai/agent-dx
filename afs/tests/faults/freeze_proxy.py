#!/usr/bin/env python3
"""TCP proxy LISTEN -> TARGET that stops relaying while FREEZE exists (connections stay open, bytes stall).
Usage: freeze-proxy.py <listen-port> <target-port> <freeze-file>"""
import os, socket, sys, threading, time
lp, tp, freeze = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
listen_ip = os.environ.get("FREEZE_LISTEN_IP", "127.0.0.1")
target_ip = os.environ.get("FREEZE_TARGET_IP", "127.0.0.1")


def pump(a, b):
    try:
        while True:
            while os.path.exists(freeze):
                time.sleep(0.05)
            d = a.recv(65536)
            if not d:
                break
            while os.path.exists(freeze):
                time.sleep(0.05)
            b.sendall(d)
    except OSError:
        pass
    finally:
        for stream in (a, b):
            try:
                stream.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def serve(client):
    try:
        u = socket.create_connection((target_ip, tp))
    except OSError:
        client.close()
        return
    threading.Thread(target=pump, args=(client, u), daemon=True).start()
    threading.Thread(target=pump, args=(u, client), daemon=True).start()


s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind((listen_ip, lp))
s.listen(256)
while True:
    c, _ = s.accept()
    threading.Thread(target=serve, args=(c,), daemon=True).start()

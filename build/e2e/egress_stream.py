"""Live selective Egress: DNS expiry during SSE, explicit revocation and large uploads."""

import argparse
import hashlib
import json
import logging
import os
from pathlib import Path
import shlex
import time

PORT = 18080
SSE_SECONDS = 300
IDLE_SECONDS = 90


def wait_until(condition, seconds):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() >= deadline:
            raise TimeoutError("test peer did not reach the expected state")
        time.sleep(0.1)


def serve_post(handler, directory):
    """Test peer for egress_dns.py. Only record synthetic markers and digests."""
    handler.protocol_version = "HTTP/1.1"
    if handler.headers.get_all("X-ADX-Test") != ["stream"]:
        handler.send_error(403)
        return
    with (directory / "stream.arrivals").open("a", encoding="ascii") as log:
        log.write(handler.path + "\n")
    if handler.path.startswith("/upload"):
        receive_upload(handler)
        return
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Transfer-Encoding", "chunked")
    handler.end_headers()

    def event(name):
        data = f"data: {name}\n\n".encode()
        handler.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
        handler.wfile.flush()

    event("first")
    if handler.path == "/revoke":
        wait_until((directory / "revoked").exists, 45)
    else:
        # Deliberate model silence, followed by a long response crossing DNS TTL.
        time.sleep(IDLE_SECONDS)
        event("middle")
        time.sleep(SSE_SECONDS - IDLE_SECONDS)
    event("last")
    handler.wfile.write(b"0\r\n\r\n")
    handler.wfile.flush()
    (directory / "sent").touch()


SSE = r"""
import http.client, pathlib, sys, time
host, port, case = sys.argv[1:]
conn = http.client.HTTPConnection(host, int(port), timeout=18 if case == "revoke" else 330)
start = time.monotonic()
conn.request("POST", "/" + case, body=b"{}")
resp = conn.getresponse()
assert resp.status == 200 and resp.getheader("Content-Type") == "text/event-stream"
def read(name):
    data = resp.readline()
    assert data == b"data: " + name + b"\n" and resp.readline() == b"\n", data
    print(name.decode(), round(time.monotonic() - start, 2), flush=True)
read(b"first")
assert time.monotonic() - start < 15
pathlib.Path("/tmp/sse-first").touch()
if case == "revoke":
    try:
        data = resp.readline()
    except (TimeoutError, ConnectionResetError, http.client.IncompleteRead):
        print("revoked")
    else:
        raise AssertionError(data)
else:
    read(b"middle")
    read(b"last")
    assert not resp.read()
conn.close()
"""


def receive_upload(handler):
    chunked = handler.headers.get("Transfer-Encoding") == "chunked"
    length, digest = 0, hashlib.sha256()
    while True:
        size = int(handler.rfile.readline(8192), 16) if chunked else int(handler.headers["Content-Length"])
        if size:
            data = handler.rfile.read(size)
            if len(data) != size:
                raise ValueError("incomplete body")
            digest.update(data)
            length += size
        if not chunked:
            break
        if handler.rfile.read(2) != b"\r\n":
            raise ValueError("invalid chunk delimiter")
        if not size:
            break
    payload = json.dumps([chunked, length, digest.hexdigest()]).encode()
    handler.send_response(200)
    handler.send_header("Content-Length", str(len(payload)))
    handler.end_headers()
    handler.wfile.write(payload)


UPLOAD = r"""
import hashlib, http.client, json, sys
host, port = sys.argv[1:]
conn = http.client.HTTPConnection(host, int(port), timeout=60)
block = bytes(range(256)) * 256
for mib in (20, 50, 100):
    for chunked in (False, True):
        sha = hashlib.sha256()
        def chunks():
            for _ in range(mib * 16):
                sha.update(block)
                yield block
        size = mib * 1024 * 1024
        headers = {"Content-Type": "application/octet-stream", "X-ADX-Test": "client"}
        if not chunked:
            headers["Content-Length"] = str(size)
        conn.request("POST", f"/upload/{mib}/{int(chunked)}", body=chunks(),
                     headers=headers, encode_chunked=chunked)
        response = conn.getresponse()
        assert response.status == 200, response.status
        actual = json.loads(response.read())
        assert actual == [chunked, size, sha.hexdigest()], actual
        print(actual, flush=True)
conn.close()
"""


def verify_upload(env, host, arrivals):
    command = shlex.join(["python3", "-c", UPLOAD, host, str(PORT)])
    result = env.commands.run(command, background=True, timeout=240).wait(timeout=250)
    logging.info("receiver checks: %s", result.stdout)
    expected = [f"/upload/{size}/{coding}" for size in (20, 50, 100) for coding in (0, 1)]
    if result.exit_code or arrivals.read_text(encoding="ascii").splitlines() != expected:
        raise AssertionError((result.exit_code, result.stderr))
    logging.info("PASS upload")


def main():
    from adx_environment import Access, ConnectionConfig, Environment, NetworkPolicy, NetworkRule, Rule, TrafficPolicy
    from egress_dns import FIRST, MODEL
    from egress_ready import test_runtime, wait_for_access
    from adx_environment import resources

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=["stream", "revoke", "upload"])
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    directory = args.directory
    arrivals = directory / "stream.arrivals"
    if not (directory / "sink.ready").exists() or arrivals.exists():
        parser.error("use a fresh egress_dns.py serve directory")
    connection = ConnectionConfig(
        server_address=os.environ["ADX_SERVER_ADDRESS"], gateway_address=os.environ["ADX_GATEWAY_ADDRESS"],
        token=os.environ["ADX_TOKEN"], use_tls=True, gateway_use_tls=True, verify_tls=True,
    )
    wait_for_access(lambda: resources(connection=connection))
    access = Access(rules=[Rule.http(MODEL, port=PORT, method="POST", set_request_headers={"X-ADX-Test": "stream"})])
    allow = NetworkRule(protocol="tcp", domain=MODEL, port_range=PORT)
    network = NetworkPolicy(traffic=TrafficPolicy(egress_default_action="deny", rules=[allow]))
    ttl = 4 if args.case == "stream" else 600
    (directory / "answers").write_text(f"{ttl} {FIRST}\n", encoding="ascii")
    with Environment(connection=connection, image=os.environ["ADX_TEST_IMAGE"], runtime=test_runtime(),
                     network=network, access=access) as env:
        if args.case == "upload":
            verify_upload(env, MODEL, arrivals)
            return
        command = shlex.join(["python3", "-c", SSE, MODEL, str(PORT), args.case])
        handle = env.commands.run(command, background=True, timeout=380)
        wait_until(lambda: env.commands.run("cat /tmp/sse-first", timeout=5).exit_code == 0, 20)
        logging.info("first event received inside guest; ttl=%s", ttl)
        if args.case == "revoke":
            env.update_network_policy(NetworkPolicy.block())
            (directory / "revoked").touch()
            wait_until((directory / "sent").exists, 5)
        result = handle.wait(timeout=360)
        logging.info("guest=%s", result.stdout)
        if result.exit_code or not result.stdout.strip().splitlines()[-1].startswith(
            "revoked" if args.case == "revoke" else "last"
        ):
            raise AssertionError((result.exit_code, result.stderr))
        if arrivals.read_text(encoding="ascii").splitlines() != ["/" + args.case]:
            raise AssertionError("unexpected request count")
    logging.info("PASS %s", args.case)


if __name__ == "__main__":
    main()

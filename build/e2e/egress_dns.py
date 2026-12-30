"""Live DNS/ACL/TPROXY check. See docs/testing/relay-process-modes.md."""

import argparse
import hashlib
import ipaddress
import json
import logging
import shutil
import subprocess
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socketserver import BaseRequestHandler, UDPServer
from threading import Thread

MODEL, DOCS = "model.example.test", "docs.example.test"
FIRST, SECOND = "192.0.2.2", "192.0.2.3"


REPORT = "reports.example.test"


def policy_handler(directory, log_name):
    class PolicyHandler(BaseHTTPRequestHandler):
        def handle_policy(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            row = dict(
                method=self.command, target=self.path, host=self.headers.get("Host"),
                authorization=self.headers.get("Authorization"), x_test=self.headers.get("X-ADX-Test"),
                length=len(body), sha="sha256:" + hashlib.sha256(body).hexdigest(),
            )
            with (directory / log_name).open("a", encoding="utf-8") as log:
                log.write(json.dumps(row) + "\n")
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_GET = do_POST = do_PUT = do_DELETE = handle_policy

    return PolicyHandler


def serve(directory, reports=False, policy=False):
    """Serve authoritative A records and echo actual HTTP arrivals inside the upstream namespace."""
    from dnslib import A, QTYPE, RR, DNSRecord

    if reports and policy:
        raise ValueError("reports and policy sinks are mutually exclusive")
    known_hosts = (MODEL, DOCS, REPORT) if reports or policy else (MODEL, DOCS)

    class DNS(BaseRequestHandler):
        def handle(self):
            data, sock = self.request
            query = DNSRecord.parse(data)
            reply = query.reply()
            host = str(query.q.qname).rstrip(".")
            if query.q.qtype == QTYPE.A and host in known_hosts:
                ttl, addresses = 60, [FIRST]
                if host == MODEL:
                    ttl, *addresses = (directory / "answers").read_text(encoding="ascii").split()
                elif host == DOCS and policy:
                    addresses = [SECOND]
                for address in addresses:
                    reply.add_answer(RR(query.q.qname, QTYPE.A, ttl=int(ttl), rdata=A(address)))
            logging.info("%s: %s", self.client_address[0], reply.rr)
            sock.sendto(reply.pack(), self.client_address)

    class Echo(BaseHTTPRequestHandler):
        def echo(self):
            marker = self.headers.get("X-ADX-Test", "absent")
            row = f"{self.connection.getsockname()[0]} {self.headers['Host']} {self.path} {marker}\n"
            with (directory / "arrivals").open("a", encoding="ascii") as log:
                log.write(row)
            self.send_response(200)
            self.send_header("Content-Length", str(len(row)))
            self.end_headers()
            self.wfile.write(row.encode("ascii"))

        do_GET = echo

        def stream(self):
            from egress_stream import serve_post

            serve_post(self, directory)

        do_POST = stream

    class Reports(BaseHTTPRequestHandler):
        def record_report(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            row = dict(
                method=self.command, target=self.path, host=self.headers.get("Host"),
                marker=self.headers.get_all("X-Report-Source", []), content_type=self.headers.get("Content-Type"),
                length=len(body), sha="sha256:" + hashlib.sha256(body).hexdigest(),
            )
            with (directory / "arrivals.jsonl").open("a", encoding="utf-8") as log:
                log.write(json.dumps(row) + "\n")
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_GET = do_POST = record_report

    if reports:
        sink = ThreadingHTTPServer((FIRST, 80), Reports)
        Thread(target=sink.serve_forever, daemon=True).start()
    if policy:
        http = ThreadingHTTPServer(("0.0.0.0", 80), policy_handler(directory, "policy-http.jsonl"))
        Thread(target=http.serve_forever, daemon=True).start()
    for port in (18080, 18081):
        http = ThreadingHTTPServer(("0.0.0.0", port), Echo)
        Thread(target=http.serve_forever, daemon=True).start()
    with UDPServer((FIRST, 53), DNS) as dns:
        (directory / "sink.ready").touch()
        dns.serve_forever()


def check_direct_control(args):
    """In a single-sandbox node namespace, adxlet must see the guest as its TCP peer."""
    if not args.control_bridge:
        return
    bridge = args.control_bridge
    ss = shutil.which("ss")
    if not ss:
        raise RuntimeError("direct control verification requires ss")
    rows = subprocess.check_output(
        [ss, "-Hnt4p", "state", "established", "sport", "=", f":{args.control_port}"], text=True,
    )
    peers = [line.split()[3].split(":")[0] for line in rows.splitlines() if '"adxlet"' in line]
    if len(peers) != 1 or ipaddress.ip_address(peers[0]) not in bridge.network or peers[0] == str(bridge.ip):
        raise AssertionError(f"expected one direct Execd stream from {bridge.network}, adxlet saw {peers}")
    logging.info("DIRECT control: adxlet port %s, sandbox peer %s", args.control_port, peers[0])


def verify(args):
    from adx_environment import Access, ConnectionConfig, Environment, LocalRootfs, Rule, resources
    from adx_environment.types import NetworkPolicy, NetworkRule, TrafficPolicy
    from egress_ready import test_runtime, wait_for_access

    connection = ConnectionConfig(
        server_address=args.endpoint, token=args.token_file.read_text().strip(), use_tls=True, verify_tls=True
    )
    wait_for_access(lambda: resources(connection=connection))
    rule = Rule.http(
        MODEL, port=18080, method="GET", path_exact="/ok", set_request_headers={"X-ADX-Test": "verified"}
    )
    access = Access(rules=[rule])
    expected = []

    def lookup(host, *addresses):
        result = env.commands.run(f"nslookup -type=a {host}", timeout=10)
        logging.info("lookup %s: %s %s", host, result.stdout, result.stderr)
        answers = {line.split()[-1] for line in result.stdout.splitlines() if line.startswith("Address: ")}
        if result.exit_code != 0 or answers != set(addresses):
            raise AssertionError(result)

    def learn(*addresses, ttl=60):
        (args.directory / "answers").write_text(f"{ttl} {' '.join(addresses)}\n", encoding="ascii")
        lookup(MODEL, *addresses)
        return time.monotonic() + ttl

    def request(ip, path, route, host=MODEL, port=18080):
        # Use the answer explicitly: another guest lookup would renew the TTL.
        cmd = f"printf 'GET {path} HTTP/1.1\\r\\nHost: {host}:{port}\\r\\nConnection: close\\r\\n\\r\\n'"
        result = env.commands.run(f"{cmd} | timeout 3 nc {ip} {port}", timeout=10)
        logging.info("%s %s %s:%s %s: %s %r", route, path, ip, port, host, result.exit_code, result.stdout)
        if route == "blocked":
            if result.exit_code == 0 or result.stdout:
                raise AssertionError(result)
        elif route == "denied":
            if not result.stdout.startswith("HTTP/1.1 403"):
                raise AssertionError(result)
        else:
            # Echo speaks HTTP/1.0; the ADX proxy replies to this client with HTTP/1.1.
            version = "1.0" if route == "direct" else "1.1"
            marker = "verified" if route == "inject" else "absent"
            row = f"{ip} {host}:{port} {path} {marker}"
            if not result.stdout.startswith(f"HTTP/{version} 200") or row not in result.stdout:
                raise AssertionError(result)
            expected.append(row)

    source = {"rootfs": LocalRootfs(path=str(args.rootfs))} if args.rootfs else {"image": args.image}
    options = dict(**source, runtime=test_runtime(), connection=connection, cpu=1000, memory=256)
    with Environment(**options, access=access) as env:
        check_direct_control(args)
        lookup(DOCS, FIRST)
        request(FIRST, "/before", "direct", DOCS)
        learn(FIRST)
        lookup(DOCS, FIRST)
        request(FIRST, "/ok", "inject")
        request(FIRST, "/shared", "proxy", DOCS)
        request(FIRST, "/deny", "denied")
        request(FIRST, "/other-port", "direct", port=18081)
        learn(FIRST, SECOND)
        request(FIRST, "/ok", "inject")
        request(SECOND, "/ok", "inject")
        expires = learn(SECOND, ttl=4)
        request(SECOND, "/ok", "inject")
        request(FIRST, "/retired", "direct", DOCS)
        time.sleep(max(0, expires - time.monotonic()))
        request(SECOND, "/expired", "direct")
        learn(SECOND)
        request(SECOND, "/ok", "inject")

        deny = NetworkRule(action="deny", protocol="tcp", cidr=f"{SECOND}/32", port_range=18080, priority=1)
        env.update_network_policy(NetworkPolicy(traffic=TrafficPolicy(rules=[deny])))
        learn(SECOND)
        request(SECOND, "/ok", "blocked")
        allow = NetworkRule(protocol="tcp", domain=MODEL, port_range=18080)
        env.update_network_policy(NetworkPolicy(traffic=TrafficPolicy(egress_default_action="deny", rules=[allow])))
        expires = learn(SECOND, ttl=4)
        request(SECOND, "/ok", "inject")
        time.sleep(max(0, expires - time.monotonic()))
        request(SECOND, "/ok", "blocked")
        learn(SECOND)
        request(SECOND, "/ok", "inject")
        request(SECOND, "/other-port", "blocked", port=18081)
        env.update_network_policy(None)
        learn(SECOND)
        request(SECOND, "/ok", "inject")
        request(SECOND, "/clear", "direct", port=18081)
        check_direct_control(args)

    with Environment(**options) as env:
        lookup(DOCS, FIRST)
        request(SECOND, "/ok", "direct")
        env.update_network_policy(NetworkPolicy(traffic=TrafficPolicy(rules=[deny])))
        request(SECOND, "/ok", "blocked")
        env.update_network_policy(NetworkPolicy(traffic=TrafficPolicy(egress_default_action="deny", rules=[allow])))
        learn(SECOND)
        request(SECOND, "/acl-only", "direct")
        request(FIRST, "/acl-denied", "blocked")
        env.update_network_policy(None)
        lookup(DOCS, FIRST)
        request(FIRST, "/acl-cleared", "direct", DOCS)
    actual = (args.directory / "arrivals").read_text(encoding="ascii").splitlines()
    if expected != actual:
        raise AssertionError(f"Unexpected arrivals: {actual!r}, expected {expected!r}")
    logging.info("PASS: %s exact HTTP arrivals", len(actual))


def main():
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    upstream = modes.add_parser("serve")
    upstream.add_argument("directory", type=Path)
    upstream.add_argument("--reports", action="store_true", help="Also serve the Access SDK example on port 80")
    upstream.add_argument("--policy", action="store_true", help="Serve selective policy HTTP targets")
    check = modes.add_parser("verify")
    check.add_argument("directory", type=Path)
    check.add_argument("--endpoint", required=True)
    check.add_argument("--token-file", type=Path, required=True)
    source = check.add_mutually_exclusive_group(required=True)
    source.add_argument("--rootfs", type=Path)
    source.add_argument("--image")
    check.add_argument("--control-bridge", type=ipaddress.IPv4Interface, help="Verify direct control on this node")
    check.add_argument("--control-port", type=int, default=19003)
    args = parser.parse_args()
    if args.mode == "serve":
        serve(args.directory, args.reports, policy=args.policy)
    else:
        verify(args)


if __name__ == "__main__":
    main()

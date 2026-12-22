"""Inline Access P0 tests against an isolated deployment and egress_dns.py serve --reports."""

import argparse
import hashlib
import json
import logging
import os
from pathlib import Path
import shlex
import subprocess
import sys

from adx_environment import Access, ConnectionConfig, Environment, Rule, resources
from adx_environment import EnvironmentError as AdxEnvironmentError
from egress_dns import REPORT
from egress_ready import test_runtime, wait_for_access

EXAMPLE = Path(__file__).resolve().parents[2] / "platform/sdk/environment/python/examples/access_quickstart.py"
CLIENT = """
import http.client, sys
conn = http.client.HTTPConnection(sys.argv[1], 80, timeout=8)
body = sys.argv[4].encode()
conn.putrequest(sys.argv[2], sys.argv[3])
conn.putheader("Content-Type", "application/json")
conn.putheader("Content-Length", str(len(body)))
for index, value in enumerate(sys.argv[5:]):
    conn.putheader("X-Report-Source" if index == 0 else "x-report-source", value)
conn.endheaders(body)
print(conn.getresponse().status)
conn.close()
"""


def check_arrivals(directory, expected):
    path = directory / "arrivals.jsonl"
    actual = [json.loads(row) for row in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []
    if actual != expected:
        raise AssertionError(f"Unexpected upstream arrivals: {actual!r}, expected {expected!r}")


def arrival(target, body, managed=True):
    return dict(
        method="POST", target=target, host=REPORT, marker=["build-agent"] if managed else [],
        content_type="application/json", length=len(body), sha="sha256:" + hashlib.sha256(body).hexdigest(),
    )


def verify(args, connection):
    expected = []
    check_arrivals(args.directory, expected)
    if args.case == "doc":
        result = subprocess.run(
            [sys.executable, str(EXAMPLE)], check=True, text=True, stdout=subprocess.PIPE, timeout=180,
            env={**os.environ, "REPORT_HOST": REPORT, "REPORT_PORT": "80"},
        )
        if not result.stdout.strip().endswith("HTTP: 200"):
            raise AssertionError("SDK example did not return HTTP 200")
        check_arrivals(args.directory, [arrival("/v1/reports?source=demo", b"{}")])
        return

    rule = Rule.http(
        REPORT, port=80, method="POST", path_exact="/v1/reports",
        set_request_headers={"X-Report-Source": "build-agent"},
    )
    options = dict(connection=connection, image=os.environ["ADX_TEST_IMAGE"], runtime=test_runtime())
    access = Access(rules=[rule])
    managed = args.case not in ("old", "off")

    def request(name, *markers, method="POST"):
        target = f"/v1/reports?case={name}&x=1&x=2&escape=a%2Bb%20c&empty="
        body = json.dumps({"title": "测试报告 ✓", "case": name, "data": "1234567890" * 3000}, ensure_ascii=False)
        command = shlex.join(["python3", "-c", CLIENT, REPORT, method, target, body, *markers])
        result = env.commands.run(command, timeout=18)
        status = "200" if method == "POST" else "403"
        if result.exit_code or result.stdout.strip() != status:
            raise AssertionError(f"{name}: exit={result.exit_code}, expected HTTP {status}, got {result.stdout!r}")
        if method == "POST":
            expected.append(arrival(target, body.encode(), managed))
        check_arrivals(args.directory, expected)
        logging.info("%s: HTTP %s, total arrivals=%s", name, status, len(expected))

    if not managed:
        with Environment(**options) as env:
            request("ordinary-" + args.case)
            try:
                with Environment(**options, access=access):
                    raise AssertionError("Access was silently accepted by an unsupported deployment")
            except AdxEnvironmentError as exc:
                if exc.code != "CONFLICT" or "no registered node supports inline access" not in str(exc):
                    raise
                logging.info("Access creation rejected: %s", exc.code)
            request("after-" + args.case)
        return

    with Environment(**options, access=access) as env:
        if args.case == "headers":
            request("body-query")
            request("override", "client")
            request("duplicate", "first", "second")
            request("wrong-method", method="GET")
            return
        original = env.id
        request("before-" + args.case)
        if args.case == "pause":
            paused = env.pause(timeout_seconds=90)
            resumed = env.resume()
            if paused.environment_id != original or resumed.environment_id != original:
                raise AssertionError("Pause/resume changed environment identity")
        else:
            # The isolated fixture owns fault injection and must verify process replacement.
            subprocess.run([str(args.restart_hook.resolve()), str(args.directory.resolve())], timeout=120,
                           check=True, env={"PATH": os.environ["PATH"]})
            wait_for_access(lambda: resources(connection=connection))
        if env.id != original:
            raise AssertionError("Environment identity changed")
        request("first-after-" + args.case, "replace")
        request("deny-after-" + args.case, method="GET")


def main():
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=["ready", "doc", "headers", "pause", "restart", "off", "old"])
    parser.add_argument("directory", type=Path, nargs="?")
    parser.add_argument("--restart-hook", type=Path)
    args = parser.parse_args()
    if args.case != "ready" and (not args.directory or not (args.directory / "sink.ready").is_file()):
        parser.error("start egress_dns.py serve --reports in a fresh case directory first")
    if args.case == "restart" and not args.restart_hook:
        parser.error("restart requires --restart-hook for an isolated test deployment")
    connection = ConnectionConfig(
        server_address=os.environ["ADX_SERVER_ADDRESS"], gateway_address=os.environ["ADX_GATEWAY_ADDRESS"],
        token=os.environ["ADX_TOKEN"], use_tls=True, gateway_use_tls=True, verify_tls=True,
    )
    wait_for_access(lambda: resources(connection=connection), unsupported=args.case in ("old", "off"))
    if args.case != "ready":
        verify(args, connection)
    logging.info("PASS %s", args.case)


if __name__ == "__main__":
    main()

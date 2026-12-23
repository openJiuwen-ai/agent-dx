"""CLI contracts including failures that must never feed partial IDs to a pipeline."""
import argparse
import io
import os
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from adx_environment import cli


class ParserExit(Exception):
    """Intercept argparse's exit hook without terminating the test runner."""


class CliTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {"ADX_SERVER_ADDRESS": "https://example.test:443", "ADX_TOKEN": "test-token"},
                         clear=True)
        env.start()
        self.addCleanup(env.stop)
        factory = patch.object(cli, "EnvironmentClient", autospec=True)
        self.addCleanup(factory.stop)
        self.factory = factory.start()
        self.client = self.factory.return_value

    def call(self, *args):
        with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err, \
                patch.object(argparse.ArgumentParser, "exit", side_effect=ParserExit) as exit_hook:
            try:
                code = cli.main(list(args))
            except ParserExit:
                status = exit_hook.call_args.args
                code = status[0] if status else 0
                if len(status) > 1 and status[1]:
                    err.write(status[1])
        return code, out.getvalue(), err.getvalue()

    def test_c01_help_and_errors(self):
        for args in ((), ("--help",)):
            code, output, _ = self.call(*args)
            self.assertEqual(code, 0)
            for name in ("create", "ls", "exec", "list", "resources", "delete"):
                self.assertIn(name, output)
        for args in (("exec", "id"), ("exec", "-it"), ("delete",), ("list", "--verify-tls"),
                     ("run",), ("exec", "-it", "id", "--timeout", "1")):
            self.assertEqual(self.call(*args)[0], 2, args)
        self.factory.assert_not_called()

    def test_c02_address_and_credentials(self):
        self.client.list_environments.return_value = {"items": []}
        for address, host, tls in (("server", "server", True), ("server:123", "server:123", True),
                                   ("https://example.test:443/", "example.test:443", True),
                                   ("http://[::1]:9999", "[::1]:9999", False)):
            os.environ["ADX_SERVER_ADDRESS"] = address
            self.assertEqual(self.call("list", "-q"), (0, "", ""))
            config = self.factory.call_args.kwargs["connection"]
            self.assertEqual((config.server_address, config.use_tls), (host, tls))
        os.environ["ADX_TLS"] = "1"
        self.assertEqual(self.call("list")[0], 2)
        for address in ("https://u:p@host", "host/a", "ftp://host", "host:65536", "https://"):
            os.environ["ADX_SERVER_ADDRESS"] = address
            self.assertEqual(self.call("list")[0], 2, address)
        os.environ["ADX_SERVER_ADDRESS"] = "example.test"
        del os.environ["ADX_TOKEN"]
        self.assertEqual(self.call("list")[0], 1)

    def test_c03_tls(self):
        self.client.list_environments.return_value = {"items": []}
        os.environ["ADX_VERIFY_TLS"] = "yes"
        for flags, expected in (([], True), (["--no-verify-tls"], False)):
            self.assertEqual(self.call(*flags, "list")[0], 0)
            self.assertIs(self.factory.call_args.kwargs["connection"].verify_tls, expected)
        self.assertEqual(self.call("--ca-file", "test", "--no-verify-tls", "list")[0], 2)
        os.environ["ADX_VERIFY_TLS"] = "maybe"
        self.assertEqual(self.call("list")[0], 2)

    def test_l01_all_pages(self):
        running = {"id": "one", "tenant_id": "A", "status": "running"}
        self.client.list_environments.side_effect = [
            {"items": [running, {"id": "two", "status": "paused"}], "nextPageToken": "+/="},
            {"items": [{"id": "three", "status": "running"}]},
        ]
        self.assertEqual(self.call("list", "--quiet"), (0, "one\nthree\n", ""))
        self.assertEqual(self.client.list_environments.call_args.kwargs["page_token"], "+/=")
        self.client.list_environments.side_effect = None
        self.client.list_environments.return_value = {"items": [running]}
        self.assertEqual(self.call("list")[1].splitlines()[-1].split(), ["one", "A", "running"])

    def test_l02_reject_incomplete_or_unsafe_pages(self):
        page = {"items": [{"status": "running", "id": "first"}], "nextPageToken": "cursor"}
        for bad in (page, {"items": [None]}, {"items": [], "nextPageToken": 1},
                    {"items": [{"status": "running", "id": "other\nmore"}]}, RuntimeError("test-token")):
            self.client.list_environments.side_effect = [page, bad]
            code, output, error = self.call("list", "-q")
            self.assertEqual((code, output), (1, ""))
            self.assertNotIn("test-token", error)

    def test_r02_resource_formats(self):
        self.client.resources.return_value = {"items": []}
        self.assertIn("No resource data", self.call("resources")[1])
        self.client.resources.reset_mock()
        node = {"id": "worker", "capacity": {"CPU": 1000, "Memory": 1024, "GPU/X": 2, "NPU/Y": 8, "TPU/Z": 1},
                "allocatable": {"CPU": 500, "GPU/X": 1}, "labels": {"HOST_IP": ["1.2.3.4"]}}
        self.client.resources.return_value = {"items": [node, {"id": "tiny", "capacity": {"CPU": 999}}]}
        code, output, _ = self.call("resources", "--debug")
        self.assertEqual(code, 0)
        self.client.resources.assert_called_once()
        summary = output.split("=== Cluster Resource Summary ===")[1]
        for fragment in ("worker", "500m", "1.0G", "gpu/X 1/2", "npu/Y 0/8", "tpu/Z 0/1", "1.2.3.4", "DISK total:  -"):
            self.assertIn(fragment, summary)
        self.assertNotIn("tiny", summary)
        node["capacity"] = {"resources": {"CPU": {"scalar": {"value": 2000}}, "Disk": 2048}}
        node["allocatable"]["Disk"] = 512
        self.client.resources.return_value = {"resource": {"fragment": {"worker": node}}}
        self.assertIn("1.5G", self.call("resources")[1])

    def test_d02_continue_after_failure(self):
        self.client.delete.side_effect = [None, RuntimeError("denied test-token"), None]
        code, output, error = self.call("delete", "first", "second", "last")
        self.assertEqual(code, 1)
        self.assertEqual(output, "deleted: first\ndeleted: last\n")
        self.assertIn("second", error)
        self.assertNotIn("test-token", error)
        self.client.close.assert_called_once()

    def test_d03_validate_ids(self):
        for invalid in ("..", "a/b", "a\\b", "a\nb", "a\x00b", " ", ".", "", "-flag"):
            self.assertNotEqual(self.call("delete", invalid)[0], 0)
        self.client.delete.assert_not_called()

    def test_x04_plain_exec(self):
        self.client.invoke.return_value = {"stdout": "out", "stderr": "err", "exit_code": 9}
        self.assertEqual(self.call("exec", "id", "echo ok", "--timeout", "8"), (9, "out", "err"))
        self.client.invoke.assert_called_once_with("id", "process.exec", {"cmd": "echo ok", "timeout": 8}, timeout=8)

        self.call("exec", "id", "true")
        self.client.invoke.assert_called_with("id", "process.exec", {"cmd": "true", "timeout": 60}, timeout=60)

    def test_x02_explicit_pty_only(self):
        os.environ["ADX_GATEWAY_ADDRESS"] = "wrong:80"
        with patch("adx_environment.cli.interactive", return_value=17) as terminal:
            for args, expected in (([], ["/bin/bash"]), (["tty"], ["tty"]),
                                   (["--", "sh", "-c", "echo a b", "-it", "--timeout"], None)):
                self.assertEqual(self.call("exec", "-it", "id", *args)[0], 17)
                config, env_id, command = terminal.call_args.args
                self.assertIsNone(config.gateway_address)
                self.assertEqual((env_id, command), ("id", expected or args[1:]))
        self.factory.assert_not_called()

    def test_c02_address_controls_and_empty_flags(self):
        for address in ("host\x01", "host\x7f", "\nhost", "host\t", "a\u0085b"):
            with self.subTest(address=address), patch.dict(os.environ, ADX_SERVER_ADDRESS=address):
                self.assertEqual(self.call("list")[0], 2)
        for flag in ("ADX_TLS", "ADX_VERIFY_TLS"):
            with patch.dict(os.environ, {flag: ""}):
                self.assertEqual(self.call("list")[0], 2)
        self.factory.assert_not_called()

    def test_d02_single_line_diagnostics_with_short_credentials(self):
        code, out, err = self.call("delete", "bad\ntest-token")
        self.assertEqual((code, out), (1, ""))
        self.assertNotIn("test-token", err)
        os.environ["ADX_TOKEN"] = "t"
        with patch.dict(os.environ, ADX_VERIFY_TLS="bad"):
            self.assertIn("ADX_VERIFY_TLS must be a boolean", self.call("list")[2])
        self.client.delete.side_effect = [RuntimeError("Authorization: Bearer t\nforged"), None]
        code, out, err = self.call("delete", "bad\nid\x1b[31m", "demo", "last")
        self.assertEqual((code, out), (1, "deleted: last\n"))
        self.assertEqual(len(err.splitlines()), 2)
        self.assertNotIn("\x1b", err)
        self.assertIn(r"bad\nid\x1b[31m", err)
        self.assertIn("failed to delete demo:", err)
        self.assertNotIn("Bearer t", err)
        self.assertEqual(self.client.delete.call_count, 2)

    def test_r02_invalid_node_never_prints_partial_debug_data(self):
        good = {"id": "worker", "capacity": {"CPU": 1000}}
        for fields in ({"id": 123}, {"id": None}, {"id": "bad\nrow"}, {"labels": None}, {"labels": ["HOST_IP"]},
                       {"labels": {"HOST_IP": 123}}, {"nodeLabels": {"HOST_IP": {"items": []}}},
                       {"capacity": []}, {"allocatable": {"Memory": "NaN"}}, {"capacity": {"CPU": True}}):
            with self.subTest(fields=fields):
                self.client.resources.return_value = {"items": [good, dict(good, **fields)]}
                code, out, err = self.call("resources", "--debug")
                self.assertEqual((code, out), (1, ""))
                self.assertIn("invalid node resource response", err)

    def test_x04_reject_invalid_timeout_before_connecting(self):
        for seconds in ("-1", "0", "86401"):
            self.assertEqual(self.call("exec", "id", "true", "--timeout", seconds)[0], 2)
        self.factory.assert_not_called()
        self.client.invoke.return_value = {"exit_code": 0}
        for seconds in ("1", "86400"):
            self.assertEqual(self.call("exec", "id", "true", "--timeout", seconds), (0, "", ""))

    def test_x04_malformed_result_cannot_report_success(self):
        for fields in (None, [], {}, {"exit_code": None}, {"exit_code": False}, {"exit_code": "0"}, {"exit_code": 256},
                       {"exit_code": 0, "stdout": None}, {"exit_code": 0, "stderr": []}, {"error": "failed"},
                       {"exit_code": 0, "error": "failed test-token"}):
            with self.subTest(fields=fields):
                self.client.invoke.return_value = fields
                code, out, err = self.call("exec", "id", "true")
                self.assertEqual((code, out), (1, ""))
                self.assertTrue(err)
                self.assertNotIn("test-token", err)
        self.client.invoke.return_value = {"exit_code": 17, "error": "remote failure", "stdout": "body"}
        code, out, err = self.call("exec", "id", "true")
        self.assertEqual((code, out), (17, "body"))
        self.assertIn("remote failure", err)

    def test_g01_malformed_directory_cannot_print_partial_entries(self):
        good = {"permissions": "644", "size": 1, "name": "first"}
        for fields in (None, [], {}, {"entries": None}, {"entries": [good, {}]}, {"entries": [good, None]},
                       {"entries": [dict(good, size=False)]}, {"entries": [dict(good, name=1)]}):
            with self.subTest(fields=fields):
                self.client.invoke.return_value = fields
                code, out, err = self.call("ls", "id", "/")
                self.assertEqual((code, out), (1, ""))
                self.assertIn("invalid", err)
        self.client.invoke.return_value = {"entries": []}
        self.assertEqual(self.call("ls", "id", "/"), (0, "", ""))

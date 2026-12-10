import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from probe import SandboxGatewayClient, application


class ProbeApplicationTests(unittest.TestCase):
    def test_health_and_tool_operations_accept_query_parameters(self):
        shell = SimpleNamespace(execute_cmd=AsyncMock(return_value=SimpleNamespace(
            code=0,
            data=SimpleNamespace(exit_code=0, stdout="adx-tool-ok", stderr=""),
        )))
        with asyncio.Runner() as runner, patch.object(
            SandboxGatewayClient, "release", new_callable=AsyncMock,
        ) as release:
            sys_op = SimpleNamespace(shell=lambda: shell)

            for method, path in (
                ("GET", "/health"),
                ("POST", "/probe/create"),
                ("POST", "/probe/reuse"),
                ("POST", "/probe/release"),
            ):
                with self.subTest(path=path):
                    environ = {"REQUEST_METHOD": method, "PATH_INFO": path, "QUERY_STRING": "trace=demo"}
                    start_response = Mock()
                    application(environ, start_response, runner=runner, sys_op=sys_op)
                    start_response.assert_called_once()
                    self.assertEqual(start_response.call_args.args[0], "200 OK")

            self.assertEqual(shell.execute_cmd.await_count, 2)
            release.assert_awaited_once()

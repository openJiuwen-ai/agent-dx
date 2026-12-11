import asyncio
import json
import logging
import uuid
from functools import partial
from http import HTTPStatus
from wsgiref.simple_server import make_server

from openjiuwen.core.runner import Runner
from openjiuwen.core.sys_operation import OperationMode, SandboxGatewayConfig, SysOperationCard
from openjiuwen.core.sys_operation.config import (
    ContainerScope,
    PreDeployLauncherConfig,
    SandboxIsolationConfig,
)
from openjiuwen.core.sys_operation.sandbox.gateway.gateway_client import SandboxGatewayClient
from openjiuwen.core.sys_operation.sys_operation import generate_isolation_key_template
from openjiuwen.extensions.sys_operation.sandbox.providers import adx  # noqa: F401 (registers providers)


CARD_ID = "core-provider-smoke"
SCOPE_ID = uuid.uuid4().hex
SANDBOX_TYPE = "adx-environment"
LOGGER = logging.getLogger(__name__)

COMMANDS = {
    "/probe/create": "printf 'adx-tool-ok\\n' > /tmp/adx-provider-smoke && cat /tmp/adx-provider-smoke",
    "/probe/reuse": "cat /tmp/adx-provider-smoke",
}


def configure():
    card = SysOperationCard(
        id=CARD_ID,
        mode=OperationMode.SANDBOX,
        gateway_config=SandboxGatewayConfig(
            isolation=SandboxIsolationConfig(container_scope=ContainerScope.CUSTOM, custom_id=SCOPE_ID),
            timeout_seconds=75,
            launcher_config=PreDeployLauncherConfig(
                base_url="http://ingress:8080",
                sandbox_type=SANDBOX_TYPE,
                extra_params={
                    "runtime": "runsc",
                    "idle_timeout": 600,
                    "idle_action": "delete",
                    "create_timeout": 65,
                    "schedule_timeout": 25,
                    "cpu": 200,
                    "memory": 256,
                },
            ),
        ),
    )
    result = Runner.resource_mgr.add_sys_operation(card)
    if result.is_err():
        raise RuntimeError(result.msg())
    return Runner.resource_mgr.get_sys_operation(card.id)


def respond(start_response, status, payload):
    body = json.dumps(payload).encode()
    start_response(f"{status.value} {status.phrase}", [
        ("Content-Type", "application/json"),
        ("Content-Length", str(len(body))),
    ])
    return [body]


def application(environ, start_response, *, runner, sys_op):
    method = environ["REQUEST_METHOD"]
    path = environ["PATH_INFO"]
    if method == "GET":
        if path == "/health":
            return respond(start_response, HTTPStatus.OK, {"status": "ok"})
        return respond(start_response, HTTPStatus.NOT_FOUND, {"error": "unknown path"})
    if method != "POST":
        return respond(start_response, HTTPStatus.NOT_IMPLEMENTED, {"error": "unsupported method"})
    try:
        if path == "/probe/release":
            isolation_key = generate_isolation_key_template(
                None, ContainerScope.CUSTOM, SCOPE_ID, sandbox_type=SANDBOX_TYPE,
            )
            runner.run(SandboxGatewayClient.release(isolation_key))
            return respond(start_response, HTTPStatus.OK, {"released": True})
        command = COMMANDS.get(path)
        if command is None:
            return respond(start_response, HTTPStatus.NOT_FOUND, {"error": "unknown path"})
        result = runner.run(sys_op.shell().execute_cmd(command, cwd="/tmp", timeout=15))
        data = result.data
        if data is None:
            return respond(start_response, HTTPStatus.BAD_GATEWAY, {"code": result.code, "message": result.message})
        ok = data.exit_code == 0 and data.stdout.strip() == "adx-tool-ok"
        status = HTTPStatus.OK if ok else HTTPStatus.BAD_GATEWAY
        return respond(start_response, status, {
            "stdout": data.stdout, "stderr": data.stderr,
            "exit_code": data.exit_code, "code": result.code,
        })
    except Exception as error:
        LOGGER.exception("Probe request failed")
        return respond(start_response, HTTPStatus.BAD_GATEWAY, {"error": str(error)})


def main():
    with asyncio.Runner() as runner:
        runner.run(Runner.start())
        try:
            serve_probe = partial(application, runner=runner, sys_op=configure())
            with make_server("0.0.0.0", 8080, serve_probe) as server:
                server.serve_forever()
        finally:
            runner.run(Runner.stop())


if __name__ == "__main__":
    main()

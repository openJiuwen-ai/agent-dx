import logging
import os
import shlex
import sys

from adx_environment import Access, ConnectionConfig, Environment, Rule

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
logger.addHandler(logging.StreamHandler(sys.stdout))
logger.propagate = False
host = os.environ["REPORT_HOST"]           # 例：reports.example.test
port = int(os.getenv("REPORT_PORT", "80"))
image = os.environ["ADX_TEST_IMAGE"]       # 内含 Execd 和 python3
connection = ConnectionConfig(
    server_address=os.environ["ADX_SERVER_ADDRESS"],
    gateway_address=os.environ["ADX_GATEWAY_ADDRESS"],
    token=os.environ["ADX_TOKEN"],
    use_tls=True, gateway_use_tls=True, verify_tls=True,
)

access = Access(rules=[
    Rule.http(
        host, port=port, method="POST", path_exact="/v1/reports",
        set_request_headers={"X-Report-Source": "build-agent"},
    ),
])

# 在沙箱内按域名访问；不需要指定代理地址或手工设置 X-Report-Source。
CLIENT = """
import http.client, sys
conn = http.client.HTTPConnection(sys.argv[1], int(sys.argv[2]), timeout=8)
conn.request("POST", "/v1/reports?source=demo", body=b"{}",
             headers={"Content-Type": "application/json"})
resp = conn.getresponse()
print(resp.status)
conn.close()
"""
with Environment(image=image, runtime=os.getenv("ADX_TEST_RUNTIME", "runsc"), connection=connection,
                 access=access) as env:
    result = env.commands.run(
        shlex.join(["python3", "-c", CLIENT, host, str(port)]), timeout=15
    )
    if result.exit_code != 0:
        raise RuntimeError(f"沙箱命令失败，退出码：{result.exit_code}")
    logger.info("Environment: %s HTTP: %s", env.id, result.stdout.strip())

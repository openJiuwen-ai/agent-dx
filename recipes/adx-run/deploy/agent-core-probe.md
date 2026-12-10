# 案例：从 ADX Template 启动 Agent 并按需创建工具沙箱

这个案例通过 Agent Template 启动一个探针服务。第一次执行工具时，`agent-core` 的 `adx-environment` Provider 创建第二个 runsc Environment。后续调用复用工具 Environment，主动释放后 Agent 继续运行。

先完成 [Core Helm 快速部署](../../../docs/deployment/helm-quickstart.md) 和 [安装 adx-run](quickstart.md#安装-adx-run)。探针通过同命名空间的 `http://ingress:8080` 调用 Core，命令通过本地端口转发访问 `run-ingress`。以下流程使用固定租户的 HTTP 部署，操作端需要 Git、Docker、tar、curl 和 Python 3。请在没有其他业务写入的演示租户中对照实例列表。

## 构建并推送探针镜像

镜像使用 Python 3.12 和固定提交的 `agent-core` 源码。将 `probe_image` 换成你可推送、ADX Node 可拉取的镜像地址。若镜像仓库要求登录，先运行 `docker login`。示例的 Worker 架构为 Linux amd64。

```bash
set -euo pipefail
probe_image=registry.example.com/team/agent-core-probe:v1
revision=3a02b271f8b9270e16a8604e6f951a74258186b0
build_dir=$(mktemp -d)

mkdir -p "$build_dir/context/source" out/helm-quickstart/probe
cp recipes/adx-run/examples/agent-core-probe/{Dockerfile,probe.py} "$build_dir/context/"
git init -q "$build_dir/agent-core"
git -C "$build_dir/agent-core" fetch --depth 1 \
  https://atomgit.com/openJiuwen/agent-core.git "$revision"
git -C "$build_dir/agent-core" archive "$revision" |
  tar -xf - -C "$build_dir/context/source"

docker build --platform linux/amd64 --build-arg AGENT_CORE_REVISION="$revision" \
  --tag "$probe_image" "$build_dir/context"

docker run --rm --entrypoint python "$probe_image" -c '
import os
from importlib.metadata import version

import probe
from openjiuwen.core.sys_operation.sandbox.sandbox_registry import SandboxRegistry

assert os.geteuid() == 10001
assert version("openjiuwen") == "0.1.21"
for operation in ("fs", "shell", "code"):
    assert SandboxRegistry.get_provider_cls("adx-environment", operation), operation
'
docker push "$probe_image"
```

## 发布模板并启动 Agent

保持 [Agent 端口转发](quickstart.md#安装-adx-run) 运行。在同一 Bash 会话里，把镜像地址填入 [模板草稿](../examples/agent-core-probe/template.json)，发布后读取版本号：

```bash
python3 - "$probe_image" > out/helm-quickstart/probe/template.json <<'PY'
import json
from pathlib import Path
import sys

template = json.loads(Path("recipes/adx-run/examples/agent-core-probe/template.json").read_text())
template["image"] = sys.argv[1]
print(json.dumps(template))
PY

curl_probe() {
  curl --fail-with-body --silent --show-error --max-time 135 "$@"
}

version=$(
  curl_probe http://127.0.0.1:18081/api/agent/v2/templates \
    -H 'Content-Type: application/json' \
    --data-binary @out/helm-quickstart/probe/template.json |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["template"]["version"])'
)
binding_url="http://127.0.0.1:18081/api/agent/v2/templates/agent-core-provider-smoke/versions/$version/bindings/provider-smoke"

call_probe() {
  local path=$1
  shift
  curl_probe -H 'X-ADX-Binding-Id: provider-smoke' "$@" \
    "http://127.0.0.1:18081/agent/http/$path?target=urn%3Aadx%3Atemplate%3Aagent-core-provider-smoke%3A$version"
}

call_probe health
curl_probe "$binding_url" > out/helm-quickstart/probe/binding.json
curl_probe http://127.0.0.1:18081/api/instances > out/helm-quickstart/probe/before.json
```

`/health` 首次触发 Agent 启动，成功时返回 `{"status":"ok"}`。后续请求使用同一模板版本和 Binding ID。

## 创建、复用并释放工具沙箱

[探针程序](../examples/agent-core-probe/probe.py) 在启动 `Runner` 后注册 `SysOperationCard`。它显式导入 ADX Provider，设置 `sandbox_type: adx-environment`，同一探针进程内使用同一个隔离键。三个请求分别写入标记文件、读回文件、释放工具 Environment。

```bash
call_probe probe/create --data ''
curl_probe http://127.0.0.1:18081/api/instances > out/helm-quickstart/probe/created.json
call_probe probe/reuse --data ''
curl_probe http://127.0.0.1:18081/api/instances > out/helm-quickstart/probe/reused.json
call_probe probe/release --data ''
curl_probe http://127.0.0.1:18081/api/instances > out/helm-quickstart/probe/released.json
```

创建和复用均应返回 `exit_code: 0`，stdout 中含 `adx-tool-ok`。释放应返回 `{"released":true}`。对照实例 ID 验证两次工具调用使用同一个额外的 Environment，且释放后只剩下启动工具前的实例。

```bash
python3 - <<'PY'
import json
from pathlib import Path

directory = Path("out/helm-quickstart/probe")

def read(name):
    return json.loads((directory / f"{name}.json").read_text())

def ids(name):
    result = read(name)
    assert not result["nextPageToken"], "请在演示租户中运行，以便在单页内核对所有实例"
    return {item["id"] for item in result["items"]}

agent = read("binding")["binding"]["current"]["environment_id"]
before = ids("before")
created = ids("created")
tools = created - before
assert agent in before
assert len(tools) == 1 and created == before | tools
assert ids("reused") == created
assert ids("released") == before
print("Agent Environment:", agent)
print("Tool Environment:", next(iter(tools)))
PY

curl_probe -X DELETE "$binding_url"
```

最后一条命令删除本案例创建的 Agent Binding 和对应的 Agent Environment。

原 IaC 案例记录了北京测试环境中的 shell 调用、工具 Environment 复用和主动释放。该记录使用 HTTPS 和租户 Key。 [原始案例](https://atomgit.com/neatline/agent-dx-iac/blob/codex%2Fadx-core-deployment/docs/agent-core-probe.md) · [固定版本 Provider 源码](https://atomgit.com/openJiuwen/agent-core/blob/3a02b271f8b9270e16a8604e6f951a74258186b0/openjiuwen/extensions/sys_operation/sandbox/providers/adx.py)

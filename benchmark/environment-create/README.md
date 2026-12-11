# Environment 创建吞吐 benchmark

一个创建／异步删除闭环用例，以及历史实测数据。入口为 [`cases/create_throughput.py`](cases/create_throughput.py)；无需部署端点核验、资源预检或调试 Trace 工具。

- [历史性能报告](results/environment-create-performance-20261202.md)（[HTML](results/environment-create-performance-20261202.html)）：3／60／61 Worker、本地 EROFS 及 AFS 预热镜像参考数据。
- [2026-12-03 复验结果](results/results-20261203.md)：各轮均值、P95、P99、样本数和错误，包含失败窗口。61 Worker、C512 完整三轮，中心与 local_first 分别约 4,999.47、5,299.77 QPS。

## 原测试用例与环境

Worker 使用同可用区 ac9.8xlarge.2（32 vCPU／64 GiB），HCE3、cgroup v2，每节点一个 Worker。控制面、发压端和 Worker 分离。61 Worker 组为双 API 各 8 CPU、Coordinator 16 CPU／16 GiB／12 Tokio 线程、Redis 2 CPU／24 GiB／AOF everysec。AFS 历史组的配置差异、源码及镜像身份见对应报告，不能直接当成同版本对照。

服务端选择 central 或 local_first，ACL 关闭。每个请求使用默认调度，没有 Worker ID 硬约束、调度标签、挂载卷或业务命令。沙箱 request 为 100m CPU／128 MiB，limit 为 1000m CPU／512 MiB；schedule_timeout=10、create_timeout=70、init_timeout=20。

16 个 SDK 进程各预热 2 次后同时开始固定 60 秒计分。全局创建并发 C 为每进程并发之和；每进程有 C/P 个创建线程和相同数量的删除线程。创建返回 Running 后放入异步删除队列，生命周期在途上限为 2C。窗口结束停止新建，等待已有创建与删除完成。失败创建或未确认删除不归还其在途许可，记录精确实例 ID，不能用失败窗口声称健康容量。

EROFS 使用 Worker 已缓存的默认本地镜像，不含下载。AFS 使用 Nydus 镜像，先由部署侧预热 Seed 和每个 Worker 的启动工作集，随后缓存正常变热；Worker 不必持有全镜像。脚本只执行 SDK 请求，不创建集群、发布镜像、预热 AFS 或扩缩容。

## 如何复现

需要 Linux、Python 3.10+、已部署的 ADX 和与服务匹配的 `adx-environment` SDK。先安装对应 SDK wheel，例如 `python3 -m pip install /path/to/adx_environment.whl`；记录实际 SDK 版本。历史组使用完整 rc3，不能将其他 SDK 的新结果标成历史数据。

凭据放在本地文件中，API 地址用 `host:port`，多个地址逗号分隔。脚本按进程轮转分配 API，并通过 SDK 环境变量将 HTTP pool 配成 1024／1024。默认使用 TLS、关闭证书校验以匹配原隔离测试网络；有受信证书时加 `--verify-tls`。

```sh
export ADX_QPS_TARGET="${API1_HOST}:8443,${API2_HOST}:8443"
export ADX_QPS_KEY_PATH="${TEST_TOKEN_FILE}"
python3 benchmark/environment-create/cases/create_throughput.py \
  --output "${EVIDENCE_DISK}/central-erofs-c512-r1" --seconds 60 \
  --parts 32 32 32 32 32 32 32 32 32 32 32 32 32 32 32 32
```

该命令是 P16、全局 C512。测试 C384／C448／C640／C768 时，将 16 个分片分别改成 24／28／40／48；每进程最多 300。每轮使用不存在的新输出目录。按需换 Worker 数，核对实际 Ready 数后复用同一命令；调度模式在服务端配置，不是脚本开关。需要三轮时换输出目录分别执行三次。

AFS 用例在上述命令末尾增加 `--image "${PUBLISHED_NYDUS_IMAGE}"`，运行前完成对应 Seed 与 Worker 工作集预热，并核验 Worker 使用 AFS Registry 代理。要复现具体镜像，应使用报告列出的 manifest digest。该参数只选择镜像，不会替用户完成 AFS 部署或预热。

## 结果与计分

- `p*/events.jsonl`：逐请求创建开始前记录的实例 ID、创建及删除耗时、结果。只保留错误类型，不保存令牌、响应正文或凭据。
- `p*/participant.json`：实际 SDK 版本与共同计分起点。
- `summary.json`：成功 Running 数／固定窗口秒数为 QPS；`scored_create_ms` 是窗口内成功返回 Running 的创建时延，`scored_cohort_delete_ms` 是同一成功创建集合的删除时延，删除可在排空期结束。`all_admitted_*` 另列所有非预热请求，不能混用两种样本口径。

每组均报告样本数、均值、nearest-rank P95／P99、错误数与需要核验的实例 ID。跨轮 QPS 用总成功数／总时长计算，均值按样本数加权；合并分位数要从原始样本重算，不能平均各轮 P95／P99。创建时延为 SDK 提交至返回 Running，不含首命令，闭环 QPS 会受删除速度影响，不是纯创建吞吐。

输出写到外部证据盘或对象存储，不提交原始日志或全量 Trace。若进程异常或被中断，不能只看成功样本；需要根据 `events.jsonl` 核验已登记实例及迟到创建，确认排空再开始下一轮。

本入口由原创建＋异步删除负载精简而来，保留上述请求规格、共同时间窗和 2C 在途语义；已移除历史诊断与部署辅助工具，不是旧脚本逐字归档。本次未重新运行云上压测，历史结果的源码、runtime、SDK 与镜像身份维持原报告记录。

离线检查：`python3 -B -m unittest discover -s benchmark/environment-create/cases -v`。

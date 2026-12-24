# Environment 数量与资源分配 Metrics

阶段8首批能力，后续 [Buildkite #21](2026-09-17-observability-k8s.md) 已复验；首批已通过[本地与Buildkite #17验收](2026-09-16-metrics-acceptance.md)。Coordinator与adxlet可通过配置 `metrics_listen` 启用HTTP `GET /metrics`，未配置时不开端口。示例配置使用Coordinator `127.0.0.1:19090`、adxlet `127.0.0.1:19091`；`adxctl`按服务配置下发。Coordinator/adxlet 还通过 `/metrics/environments` 提供可选短保留明细；其他路径/方法返回404。端点用于监控采集，没有用户API Key认证；跨机采集时应绑定部署的私有监控接口并由部署环境限制访问。

## 指标口径

| 指标 | 标签 | 含义 |
| --- | --- | --- |
| `adx_coordinator_environments` | shard_id, node_id, state | 已分配归属的 Environment 当前状态数量，包含无执行结果的Reserved、失效的Invalidated和跨节点Recovering；Deleted不计入 |
| `adx_coordinator_queued_requests` | shard_id | 尚未分配的内存队列长度；单列，不与 Environment 计数相加解释为运行数量 |
| `adx_coordinator_node_schedulable` | shard_id, node_id | 该节点当前是否可调度；Coordinator重启待报到或心跳过期时为0 |
| `adx_coordinator_node_reachable` | shard_id, node_id | 当前会话是否已报到且未超出心跳期限，不等同于可调度 |
| `adx_coordinator_node_heartbeat_age_seconds` | shard_id, node_id | 最近接受的心跳年龄；未报到时不提供时间值 |
| `adx_node_accepting_allocations` | 无 | adxlet本机准入开关 |
| `adx_node_reconciliation_total` | outcome | adxlet 节点对账轮次，按 complete、pending、stale_catalog、incomplete、error 分类。停机期间仅维持心跳的上报不计入 |
| `adx_node_reconciliation_last_success_timestamp_seconds` | 无 | 最近一次完整对账并成功上报的 Unix 秒，进程启动后首次成功前为 0。详见[节点对账诊断](node-lifecycle.md#节点对账诊断) |
| `adx_node_resource_observation_fresh` / `adx_node_device_observation_fresh` | 无 | 本机容量/设备观测是否仍在有效期内 |
| `adx_node_managed_environments` | 无 | adxlet当前持有完整生命周期控制器的Environment数量；Published删除、空闲回收、恢复点过期或节点drain完成后立即减少 |
| `adx_node_retired_environment_tombstones` | 无 | 为丢失删除响应和旧代次隔离而暂存的轻量终态数量；保留期为两倍节点操作超时，过期自动清理 |

资源Gauge有两个前缀：Coordinator为 `adx_coordinator_node`，附带shard_id和node_id；adxlet为 `adx_node`，节点身份由采集target标签关联。后缀：

- `_{capacity,reserved,available,overcommitted}_{cpu_millis,memory_bytes,disk_bytes}`。
- `_devices{kind="gpu|npu",model="…",state="capacity|reserved|available|overcommitted"}`，单位整卡。

capacity是可分配上限（设备仅计健康库存）；reserved来自实际账本，包含待启动预留。available为当前可调度余量，不可调度时为0，设备采集过期也为0。overcommitted显示超过当前容量的占用；设备消失或变为不健康不抹掉原分配，模型标签来自原分配记录。没有设备也没有保留分配的型号不输出设备时间序列。

CPU/内存使用由 RuntimeDriver 采样。常规 `/metrics` 提供节点与运行时类别汇总，逐实例 `adx_environment_*` 仅在 `/metrics/environments` 提供，使用单独的短保留采集器。CPU 汇总累计值不随实例回收减少；内存汇总排除超过 45 秒的样本。使用量与 reserved 不同，不能互相替代。分层配置、Paused 清单和创建 QPS 口径见 [可观测数据与容量](observability-capacity.md)。

Coordinator导出当前已应用的目录与调度账本，不在抓取时访问Redis。状态锁繁忙或需要权威恢复时返回503，让采集器标记该次抓取不可用，避免输出假零。跨组件采样并非原子快照：Coordinator反映最近提交，节点故障降级期间两端允许出现差异。

Coordinator 的明细指标 `adx_environment_info` 始终带有平台 `tenant_id`。如需按 Job 汇总沙箱，可通过 `metrics.export_environment_labels` 开启业务 Label 透传。详见[配置、导出限制和 PromQL 示例](observability-capacity.md)。

## 采集示例

外部Prometheus兼容采集器的静态配置示例（与进程同主机时）：

```yaml
scrape_configs:
  - job_name: adx-coordinator
    static_configs:
      - targets: ['127.0.0.1:19090']
  - job_name: adx-node
    static_configs:
      - targets: ['127.0.0.1:19091']
        labels:
          node_id: node-1
```

Pod部署需为采集方暴露私有metrics端口，并配置相应服务发现。现阶段未引入产品内置Collector或强制监控后端。

按域汇总示例：`sum by (shard_id, state) (adx_coordinator_environments)`；按集群汇总：`sum(adx_coordinator_node_reserved_cpu_millis)`。Coordinator与Node的资源视图分别使用，不叠加求和，避免同一分配计数两次。

## 验收

针对容量下降、释放、维护状态、缺失/不健康设备、Coordinator恢复后预留恢复与队列数量增加回归。删除回归同时核对完整控制器立即释放、短时幂等结果可重放及轻量tombstone按期归零。真实Redis/mTLS生命周期测试额外抓取HTTP端点，核对Running、排队、删除后的 Environment 和资源；心跳故障测试核对Invalidated和不可用容量。结果及部署验收边界另行记录，组件/Socket测试不能代替正式K8s验证。

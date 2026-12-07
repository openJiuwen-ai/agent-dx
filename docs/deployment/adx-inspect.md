# `adx-inspect` 只读排障工具

发布包包含 `/opt/adx/current/bin/adx-inspect`。它读取与 `adxctl` 相同的**本机部署 YAML**，从其中的 `redis_url` 和 `namespace` 连接 ADX 状态库。部署 YAML 中可以使用环境变量展开；例如 AKernel Coordinator Pod 通过 `ADX_REDIS_URL` 注入连接信息。不需要在命令行参数中输入 Redis 密码。

当 `redis_url` 使用 `rediss://` 时启用 mTLS，需要 CA、客户端证书和私钥，选择顺序为：

1. 部署 YAML 顶层 `redis_tls_ca`/`redis_tls_cert`/`redis_tls_key`；
2. 顶层字段省略时，`services[].env` 中一致的三项 `ADX_REDIS_TLS_*` 会折叠为部署级字段；
3. 仍省略时，回退进程环境变量 `ADX_REDIS_TLS_CA`/`ADX_REDIS_TLS_CERT`/`ADX_REDIS_TLS_KEY`；
4. 任一缺失或文件不可读时，命令失败并给出具体原因。

`adx-inspect` 通过 `Deployment::load` 读取部署级字段；`services[].env` 中一致的三项 `ADX_REDIS_TLS_*` 会折叠为部署级字段，与 `adxctl` 行为一致。`redis://` 与 Redis TLS 材料同时配置属于矛盾配置，`adx-inspect` 与 `adxctl` 一样直接失败；不需要 TLS 时请移除 `redis_tls_*` / `ADX_REDIS_TLS_*`。需要环境变量回退时请**省略**对应字段，不要写成空字符串。

```sh
# 在 ADX 主机上
/opt/adx/current/bin/adx-inspect -c /opt/adx/config/deployment.yaml summary
/opt/adx/current/bin/adx-inspect -c /opt/adx/config/deployment.yaml node list
/opt/adx/current/bin/adx-inspect -c /opt/adx/config/deployment.yaml node get NODE_ID
/opt/adx/current/bin/adx-inspect -c /opt/adx/config/deployment.yaml environment get ENVIRONMENT_ID
/opt/adx/current/bin/adx-inspect -c /opt/adx/config/deployment.yaml snapshot list

# 更新 AKernel 使用包含该工具的 ADX 发布包后，可直接进入现有 Coordinator Pod
kubectl -n akernel exec deployment/akernel-adx-coordinator -- \
  /opt/adx/current/bin/adx-inspect -c /etc/akernel/adx-coordinator.yaml summary
```

`summary` 显示控制目录的 schema、epoch、generation、revision，以及控制字段数和快照记录数。`node`、`environment`、`snapshot` 各支持 `list` 和 `get ID`。`list` 返回 `ids` 与 `next_cursor`；当游标非零时传入 `--cursor` 继续遍历。`--count` 是 Redis 扫描工作量提示，范围 1–100，不保证精确页大小。

```sh
/opt/adx/current/bin/adx-inspect -c /opt/adx/config/deployment.yaml \
  environment list --cursor 42 --count 50
```

`get` 输出经过筛选：不展示用户环境变量、快照制品位置和 Redis 凭证。`node get` 输出扁平的 `id`、`available`、`runtime_classes` 和 `session` 等字段；`runtime_classes` 是节点通过 sandboxd 上报后持久化的 runtime 清单。尚未提交执行结果的 Environment 显示 `Pending`。命令仅发送 `HGET`、`HLEN`、`HSCAN`；不会修改 Redis，也不会通过全量 Hash 查询遍历主账本。输出是 JSON，适合配合 `jq` 排查。它用于诊断已持久化的状态，不代替用户 API 或实时运行状态探测。需要检查原始字段时，发布包另有 `bin/redis-cli`，应按部署环境的权限要求使用。

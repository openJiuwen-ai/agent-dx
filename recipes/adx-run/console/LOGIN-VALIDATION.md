# Console 登录与功能验证

## 启动

按 [Console 构建和验证](README.md#构建和验证)编译，复制 [config.example.json](config.example.json) 到仓库外的私有目录。设置 `listen` 为 `127.0.0.1:8088`，配置 HTTPS 上游、真实租户、凭据文件绝对路径和可信 CA。分别为登录和上游调用使用独立随机凭据。将登录 token 原始字节（无换行）的 SHA-256 十六进制摘要填入对应管理员配置。另生成至少 32 字节的随机会话密钥并限制文件权限。

从仓库根目录启动，按实际位置设置配置路径。

```sh
export ADX_CONSOLE_CONFIG="$HOME/adx-console/config.json"
cargo run --locked --manifest-path recipes/adx-run/Cargo.toml -p adx-agent-console
```

在浏览器与 Console 之间提供 HTTPS 反向代理，转发 `/console/` 和 `/api/console/v1/`，透传 Origin 和 WebSocket 升级头。浏览器访问地址的协议、主机和端口须与 `public_origin` 完全一致。集群部署见 [Helm 部署步骤](CLUSTER-DEPLOYMENT.md)。

## 验证清单

1. 打开 `/console/`。平台管理员使用管理员 ID 登录，确认可查看租户目录。租户管理员使用租户 ID 登录，确认直接进入自己的模板目录，侧栏没有租户切换控件。
2. 检查会话 Cookie 属性、退出和过期跳转。登录凭据错误应留在登录页。遇到 `origin_forbidden` 时检查浏览器地址和代理。若登录后出现 `upstream_unauthorized`，检查该租户的上游 Key 和授权，管理员会话应保留。
3. 在浏览器开发工具中模拟登录请求停滞，10 秒后应清空凭据、保留账号并可重新登录。验证账号限流时，从未触发代理限流的来源登录其他账号。
4. 进入模板，验证版本切换、别名详情和 Binding 分页。在侧栏用完整 Binding ID 查询，同名结果按模板和引用区分。点击「获取本页环境状态」后核对当前环境，切换到次要环境再验证该槽位。
5. 在专用测试模板里编辑草稿，验证修改后 Esc 确认、还原后直接关闭、规则顺序和权重占比。用虚构的环境变量值和字面量 `********` 验证表单和 JSON 往返保持原值。真实发布、环境变更和删除都需要独立可处置的测试资源。
6. 文件浏览和终端分别需要真实只读挂载和运行中环境。验证文件名、目录返回、终端连接和关闭事件。未配置时跳过这两项并记录缺口。

验证记录只保留必要的版本、结果与脱敏错误类别。避免记录登录 token、Cookie、上游 Key 和工作区文件内容。

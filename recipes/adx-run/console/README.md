# ADX Agent 管理台

Console 是 `recipes/adx-run` 工作区内的独立服务，提供管理员登录、租户目录、模板版本、别名、Binding、Environment 状态，以及配置后的文件浏览和终端入口。

租户目录由部署配置维护。平台管理员可选择配置内的租户；租户管理员只可访问自己的租户。配置中的 `tenants` 统一使用 `tenant_id`、`display_name`、`admin_token_sha256` 和 `upstream_token_file`，完整示例见 [config.example.json](config.example.json)。管理台不提供业务用户管理、模型 Key 或额度查询，也不需要 Accounts 服务。升级前从旧配置中删除 `ingress.execd_port`、`audit_target`、`tenants[].agent` 以及旧的 `type` 和 `business` 字段。普通配置新增字段会被忽略并按字段限频告警。`shared_files` 允许新增调优字段，仍校验映射文件路径和目录条数上限。管理员、租户、存储映射和终端配置也允许附加字段。身份、令牌摘要、只读挂载和执行用户仍按已有规则校验。登录时只能指定与登录类型一致的一种身份。

## 工作空间操作

侧栏提供租户目录和当前租户的模板入口，平台管理员可直接切换租户。「查找 Binding」按完整 ID 跨模板和引用查询。这里和模板内的 Binding 查询都保留 ID 首尾空格。直接输入原始 ID，斜杠 `/` 和字面量 `%2F` 会分别匹配。唯一结果直达详情，同名时选择对应的模板和引用。目录筛选条件保留在 URL 中；加载期间显示反馈并保留已有结果，页面请求失败后可重新加载。窄屏通过顶部菜单展开导航，Binding 列表按卡片排列。

模板目录直接使用上游返回的最新版本资源摘要。进入模板时打开目录显示的版本。版本下拉框按版本号从新到旧排列，保留显式选择。模板页支持搜索版本；版本目录按租户和模板在当前登录会话内缓存 60 秒，顶部「刷新」、发布新版本或切换登录身份会使对应缓存失效。切换版本保留当前配置/别名/Binding 标签，同时清除旧引用的筛选条件。标签栏支持左右方向键、Home 和 End 移动焦点，按 Enter 或空格切换内容。仅移动焦点不会触发查询。当前版本配置先按卡片展示，版本目录在后台分页加载。可按字段名或分组名搜索配置，单独或批量展开卡片。

配置中的环境变量每行展示一个键值对。出站网络按规则显示允许或拒绝、目标网段、协议和端口。存储卷按卷 ID 归集挂载点，未关联到卷的挂载单独展示。

模板目录右上角的「创建模板」可从空白草稿发布首个版本。填写模板名和镜像，按需调整默认的 `runsc`、1000 m CPU 和 1024 MiB 内存。首次发布前 Console 检查同名模板是否已存在。上游分配版本号，查重和发布分两次请求完成，无法保证并发创建时的唯一性。

在版本详情点击「根据本版本创建」打开草稿。表单按配置分区，环境变量可按名称搜索。切换到 JSON 模式可以直接编辑和格式化模板对象，切换模式保留已编辑的值。新变量按回车或点击「添加条目」加入。概览只读展示 Golden 状态，在草稿内设置是否开启。关闭模板和别名弹窗时，有未保存的更改或未完成的输入会提示继续编辑或放弃更改。还原原值后可以直接关闭。从已有版本创建时模板名固定，JSON 中无需填写来源版本。

发布模板、更新别名和删除 Binding 时，若上游返回 `error.kind=outcome_unknown`、缺少结构化错误的 5xx 响应，或无法取得有效的成功回执，Console 将审计结果记为 `unknown`。发布和更新返回 `upstream_outcome_unknown`，删除返回 `status: unknown`。请先刷新并核实操作结果，避免重复提交。

业务配置以明文展示。具有该租户访问权限的管理员可以查看、编辑并发布完整配置，包括名称含有 `TOKEN` 或 `PASSWORD` 的环境变量。`********` 是普通字符串。基于版本发布时直接提交编辑后的草稿，不再读取来源版本回填字段。升级后请先刷新旧页面并重新打开草稿，避免把旧页面中的占位符当作配置值发布。点击「发布不可变版本」后服务端会校验模板并在成功后创建版本。

表单通过下拉框选择服务协议、卷访问模式和来源类型、挂载类型和选项、空闲动作、快照存储和保留策略。选择限时保留后填写正数秒数，切换为永久保留会从草稿中移除 `ttl_seconds`。没有配置存储卷或生命周期的来源版本可以在对应分区添加，未添加的可选分区不会写入草稿。

在别名页切换详情仅更新选中行和详情。权重版本从版本目录选择，实时占比仅适用于未命中优先规则的分配。别名列表每行提供「查看绑定」。在 AgentBinding 页选择版本或别名，再从「引用名称」下拉框切换引用，可以按完整 Binding ID 查询。租户、模板、别名和 Binding 列表支持选择每页条数和前后翻页。修改每页条数会回到第一页。

「创建别名」和「编辑别名」可一起配置优先规则和版本权重。先在版本权重中添加目标版本，再点击「添加规则」。选择「指定 ID」时每行填写一个完整 Binding ID，选择「ID 前缀」时填写单个前缀。直接填写原始值，表单会转义特殊字符。用「上移」「下移」调整优先级。第一条匹配的规则生效，未匹配的 Binding 才按权重分配。权重为 0 的版本也能作为规则目标。Binding 详情显示环境的实际版本。

「保存别名」会一并提交规则和权重，删除最后一条规则并保存会清空规则。移除目标版本时须重新选择规则目标或删除对应规则。Console 保存前会重读别名，核对 revision 和 seed。Agent 在保存时校验版本是否已发布，发生并发修改时请刷新再编辑。

配置优先规则需要 Agent 别名接口支持 `rules`。Console 的 `PUT /api/console/v1/tenants/{id}/templates/{name}/aliases/{reference}` 接受有序数组，例如 `"rules":[{"pattern":"^demo-.*$","version":"17"}]`。省略字段会保留现有规则，显式传入 `[]` 才会清空，`null` 无效。最多 100 条规则，单条表达式最多 4096 字节，所有规则合计最多指定 2048 个完整 ID。共享服务别名更新沿用已有的实例池配置，Console 根据租户、模板、别名、原 revision 和提交内容生成稳定的 `operation_id`。相同请求重试沿用该标识，revision 已变化时仍需刷新核实。

「本页筛选」按 Binding 阶段和当前环境状态组合筛选。打开列表、翻页和筛选都不会自动查询环境。点击「获取本页环境状态」可一次更新本页所有当前环境，包括被本页筛选隐藏的行。点击「查看详情」也会单独更新该行。次要环境不参与筛选。翻页会沿用筛选条件，新页状态需重新获取。「本页匹配」显示匹配数与本页记录数，服务端未提供总数时，底部只显示本页条数和页码。

批量查询使用 `GET /api/console/v1/tenants/{id}/bindings/environment-statuses`，查询参数与 Binding 目录一致。Console 核对当前租户的 Binding 分页，再请求该租户的 `GET /api/instances`，每次最多读取 4 页，每页 250 条，找到全部目标后提前停止。请求共用 Console 总限流，不逐行补查。返回的 `items` 包含 `template`、`template_ref`、`binding_id`、`generation`、`environment_id` 和 `status`。页面按模板、引用类型、引用名称和 Binding ID 匹配结果，核对代次和当前环境 ID 后才更新状态。

当前环境 ID 为空时直接显示「未知」，该条目不触发环境目录查询。成功遍历租户环境目录后仍未找到的 ID 与详情单查返回 404 的环境均显示「不存在」（`absent`）。达到查询上限且目录还有下一页时，若仍有未找到的 ID，响应的 `partial` 为 `true`，这些环境显示「未知」（`unknown`）。已查到的环境保留实际状态。环境目录分页响应缺少 `items` 或 `nextPageToken` 时，批量查询返回 502（`upstream_response_invalid`）。批量请求失败时页面保留原结果，点击按钮可重新获取。

点击「查看详情」会在侧边抽屉中展示本行数据，并请求一次当前环境状态。服务端先核对 Binding 代次和环境 ID，若目标发生变化则提示刷新。状态查询仅提供环境 ID、版本、状态和必要的错误提示，不返回平台实例原始详情。有次要环境时可切换槽位，首次选中才查询，切回时复用已加载状态。Binding ID、环境 ID 均可复制。按 Escape 关闭后返回原列表。

配置 `shared_files` 后，可点击「加载文件」查看授权目录。打开详情时不会自动查询挂载点。可用路径面包屑逐级返回，下载通过 `filename*` 保留 UTF-8 文件名，并为旧客户端提供安全的 ASCII `filename`。目录中无权访问的条目禁用，枚举期间消失的条目跳过。读取文件时通过挂载标识定位目标，打开前后分别校验挂载和卷身份。

- 有效 Binding 的运行中环境支持「暂停环境」。确认后按创建时的保留策略保存快照，当前连接会中断。可点击「恢复环境」，后续访问也可能触发恢复。
- 运行中、已暂停或失败的环境支持「删除环境」。需输入完整环境 ID。操作不可撤销，会丢失该环境内未持久化的数据。Binding 仍保留，后续访问可能重新创建环境。列表中的「强制删除」操作针对 Binding 本身。Console 将 `expected_generation` 随删除请求发给 Gateway，Activator 在标记删除的每次事务重试中核对代次。删除冲突返回 409 和 `binding_delete_conflict`，可能涉及代次变化、并发删除或关联资源冲突。只有收到 `status: deleted` 才确认删除成功。冲突、服务端错误或结果未知时，当前弹窗禁止重复提交，请刷新核实。
- 操作成功后仅刷新目标环境状态。结果未知时请先重新查询。页面不会自动重试写操作。

Console 在 Binding 详情路径下提供 `POST /environment/{slot}/pause`、`POST /environment/{slot}/wake` 和 `DELETE /environment/{slot}`。请求体包含 `expected_generation` 和 `environment_id`。服务端核对租户、来源、Binding 代次、槽位、环境 ID 和平台状态，再调用 Environment API。删除中的 Binding 不允许恢复、暂停或删除环境，返回 409 和 `binding_deleting`。删除中的 Binding 仍允许查询状态，禁止新开终端和读取文件。环境变更、挂载点查询、文件列表、预览、下载和终端操作均写入 `adx_console_audit`，包括已认证请求的前置校验失败。核对与平台写入分两步进行，无法保证跨服务原子性。暂停的快照采集预算为 120 秒，HTTP 等待上限为 150 秒。

终端 profile 的 UID、GID 和附加组 ID 均须为正数，Console 和环境内的 helper 都会校验。终端桥接通过 PTY 身份校验并向浏览器发送就绪消息后才记录 `terminal_opened`。桥接在就绪前结束时记录 `terminal_open_failed`，就绪后结束时记录 `terminal_closed`。终端接收输入或输出都会重置空闲计时。输入队列溢出时返回 `terminal_input_overflow` 并断开连接，请重新连接并减少单次粘贴的内容。

## 构建和验证

从仓库根目录执行，先生成 Rust 编译时嵌入的前端资源：

```sh
make -C recipes/adx-run console-frontend
npm --prefix recipes/adx-run/console/frontend run lint
npm --prefix recipes/adx-run/console/frontend test
cargo test --locked --manifest-path recipes/adx-run/Cargo.toml -p adx-agent-console
cargo build --locked --manifest-path recipes/adx-run/Cargo.toml -p adx-agent-console
```

使用 GNU Make 4.2.1 或更高版本、Node.js 22 和 npm。首次构建、前端源码更新或静态资源缺失时，Make 会自动安装前端依赖并打包。直接使用 Cargo 构建 Console 时，构建脚本调用相同的 Make 目标，强制 npm 离线。干净环境请先运行上面的 Make 命令预热 npm 缓存。使用私有镜像时可设置 `npm_config_registry` 指向受信镜像。离线 CI 可恢复完整 npm 缓存并设置 `npm_config_offline=true`。前端使用 ESLint 和 Prettier，可用 `npm --prefix recipes/adx-run/console/frontend run format` 格式化。完整 recipe 检查使用 `make -C recipes/adx-run check JOBS=2`。发布时执行 `make -C recipes/adx-run release`，前端会嵌入 `recipes/adx-run/out/release/bin/adx-agent-console`，运行时无需 Node.js。详见[发布产物](../deploy/README.md#构建与打包)和[集群部署](CLUSTER-DEPLOYMENT.md)。

## 连接已有环境

`ADX_CONSOLE_CONFIG` 指向本机私有 JSON 配置。启动前准备独立的登录 token 摘要、至少 32 字节的 session secret、各租户上游 Key 文件和受信 CA。浏览器通过 HTTPS 代理访问 Console，`public_origin` 必须与浏览器地址一致；会话 Cookie 保留 `Secure`、`HttpOnly` 和 `SameSite=Strict`。

登录凭据应使用独立的高熵随机 token。在单个进程中，每个已配置的平台管理员或租户账号各有滚动 60 秒内 30 次登录额度。未知账号与格式错误的请求共用一个同等额度。超过额度返回 429 和 `login_rate_limited`，响应头 `Retry-After` 给出距离最早一条记录过期的秒数，向上取整。最多保留 1024 个有效会话，满员时拒绝新登录并返回 503 和 `session_capacity`。会话响应提供 `tenant_display_name`。上游凭据被拒绝时返回 502 和 `upstream_unauthorized`，保留当前登录态。

`cookie_secret_file` 和存储映射文件使用绝对路径。至少配置一个平台管理员或租户账号。管理员 ID 不可为空或含控制字符。连接超时和目录条目上限均须大于零。

`agent_api.base_url` 指向支持目录查询的 `/api/agent/v2` 入口；`apiserver.base_url` 指向 Environment API Server。Agent 管理请求使用 `X-ADX-AUTH: Bearer <tenant-key>`，Platform 请求使用 `Authorization: Bearer <tenant-key>`。上游 Key 不返回浏览器。TLS 校验包括受信 CA 和 URL 主机名。

`upstream_qps` 控制单个 Console 进程发往 Agent API 和 Environment API Server 的 HTTP 请求总速率，默认每秒 20 次，必须为正整数。修改后重启 Console 生效。所有账号、租户、查询和管理操作共用一个额度。页面一次操作触发的每个上游请求分别计入，默认间隔至少 50 毫秒。多副本各自限流。静态页面、会话、终端数据流和业务访问不计入。

浏览器对会话请求等待 10 秒，对环境暂停等待 180 秒，对其他 JSON API 等待 60 秒。网络异常、响应格式错误或写操作超时时请先刷新确认结果。

上游请求按到达顺序排队。单次排队上限取 3 秒与 5 个请求间隔加 100 毫秒的较大值。超时后该请求不会发往上游，直接返回限流错误的接口使用 HTTP 429、`console_rate_limited` 和 `Retry-After: 1`。可选摘要或环境状态查询沿用缺省摘要或未知状态的处理方式。

Console 不直连 Redis。Agent 目录经 Gateway 交给 Activator 查询，单次 HTTP 请求可能触发多条 Redis 命令。从已有目录接口升级时，先更新 Gateway，使其支持可选的 Binding 总数和条件删除，再更新 Activator，最后更新 Console。旧版上游无法处理条件删除，Console 不会退回无条件删除。首次部署时上游必须支持模板、版本、别名及租户 Binding 目录接口。只有单个模板查询能力的旧部署不足以驱动此管理台；404 不能解释为目录为空。登录成功也不表示上游接口已连通。文件浏览需要实际只读挂载及映射，终端需要对应运行环境的 profile/helper，应单独验收。

参见 [本地登录验证](LOGIN-VALIDATION.md) 和 [集群部署](CLUSTER-DEPLOYMENT.md)。

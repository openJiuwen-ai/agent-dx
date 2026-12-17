# 抑制循环重构:master 主干 + self_pause 只读分支(对照设计)

日期:2026-12-17 · 分支:sdk_control_pause · 状态:设计定稿(与用户对拍)

## 一、背景:为什么重构

现行抑制循环(`_connect_loop` 开头 ~120 行)是特性初版"惯性设计"的产物——
"反正要等,就轮询"(D9 决策原文 10-15s),未做等待方式对比论证。其"三主
等待结构"(本地恢复信号/外部恢复探测/关闭)在评审七轮中炸出五个 bug,
每一轮修复又引入下一个(详见"五雷清算表")。

本次重构按用户新设计:**保留 master 重试主干,抑制语义降格为"所有权标记 +
只读门卫分支"**。

## 二、方案对照(旧 vs 新)

### 旧:独立抑制循环

```
_connect_loop:
  while ...:
    if in_self_pause:            ← 整段 ~120 行
      (三主等待循环:
        单飞状态探测 + 间隔节流 + 信号等待/清理 + 采纳守卫)
    拨号 …(master 循环体)
```

- self_pause 语义:抑制状态机(管理"何时可拨")
- 恢复执行:SDK 显式调 `inference_resume` 回调(resume 独立步骤),
  失败重试 _IWP_RESUME_ATTEMPTS 次,再失败 resume_abandoned
- 唤醒通道:resume_signal 事件(exit_self_pause 置位,循环消费)
- 节流:自造(曾错:132 次/3s 轰炸)

### 新:master 主干 + 只读分支(本方案)

```
_connect_loop(master 原样,退避 1→30s 继承):
  断线 → 退避等待 → 拨号前:
    读 self_pause(只读):
      false → 直接拨(master 原行为)
      true  → 查状态(免唤醒链:GET /api/instances → GetEnvironment,无 EnsureRunning)
              running → 拨(人为拉起;此时环境已 Running,拨号安全)
              其他    → 跳过本轮(退避继续;查询节奏=退避节奏,通常 1-3s)
```

```
收集逻辑(self_pause 唯一写者):
  模型返回终态 → 置 self_pause = false
              → reconnect()(复用现有公开 API:abort 活动连接,
                循环立刻重拨;拨号即唤醒在这里是能力——路由层
                EnsureRunning 顺带完成 唤醒+确认+连接 三合一)
```

### 关键语义(用户裁决)

1. **self_pause 单一写者**:只有收集逻辑写 true/false;
   重试循环等一切其他逻辑只读。(连跳 N 轮清 false 的"保险丝"被否决:
   长收集期跳过 N 轮恰是设计意图,清位=越权杀特性)
2. **置 false 后直接拨,不做独立 resume**:拨号顺带拉起
   (resolver wake → EnsureRunning → 等 Running → 放行),三步原子。
   独立 resume 是旧结构的肌肉记忆,新结构下是两次 RPC 的多此一举。
3. **退避即节流**:Q1 的 30s 最坏等待是 master 本有的代价;
   实际退避低位(1-3s)因为 self_pause 期间"失败"=查状态未到 running,
   failures 不涨。无轰炸可能(指数退避物理封顶)。

## 三、五雷清算表(旧结构 bug → 新结构归宿)

| 旧雷 | 旧病根 | 新结构归宿 |
|---|---|---|
| 慢探测堵恢复(睡满12s) | 等待结构漏覆盖探测段 | **器官不存在**:无独立等待结构 |
| 快探测轰炸(132次/3s) | 自造节流挂在 sleep 上 | **继承 master 指数退避** |
| 零超时空转(31251次) | next_slot 过期→timeout=0 | 无 wait(timeout=0) 路径 |
| 残留信号空转(48355次) | 信号跨周期不清 | **无信号机制** |
| 外部恢复后再冻结 | exit→evaluate 同步评估 | exit 点消失;置 false 不触发评估
(评估时机=雷区⑤,另行处理) |

## 四、删除/新增清单

删除:
- 抑制循环整段(~120 行,含 probe_task/last_probe_started/signal 结构)
- drive_self_resume 的独立 resume 调用 + resume_abandoned 机制
- resume_signal 事件及其 set/clear/wait 全部消费点
- stop() 里 trigger.close() 唤醒通路

新增:
- _connect_loop 拨号前只读分支(~15 行):self_pause→查状态→running 才拨
- drive_self_resume(更名 release_self_pause)收口:
  等待 pause_in_flight 完成 → 置 false → reconnect()
- _probe_state 辅助保留(分支里复用)

保留不变:
- enter/exit_self_pause 的写点(收集逻辑内)
- evaluate 语义、trigger 其余全部
- _IWP_RESUME_ATTEMPTS 语义转译:置 false 无需重试(写位必成功),
  原重试针对的"resume 失败"由拨号自愈承接

## 五、检视意见用例闭环映射(评审 22 条中相关 9 条)

| 检视意见 | 旧用例(迁移) | 新用例(行为等价断言) |
|---|---|---|
| 12-14 P2 睡满12s不醒 | test_reconnect_wakes_immediately_after_sdk_resume | 同名保留:收集终态→置false→reconnect→新连接及时到达 |
| 12-15 P2 慢探测堵恢复 | test_slow_status_probe_does_not_block_a_completed_resume | 同名保留:probe_gate 按住,收集终态驱动,不受探测影响 |
| 12-15 P2 在途探测采纳 | test_slow_running_probe_result_is_adopted_across_ticks | 保留(语义改为:慢探测返回 running→拨号在探测完成后即达) |
| 12-15 P1 快探测轰炸 | test_fast_probe_responses_do_not_amplify_poll_rate | 保留(探测计数=退避节奏,非响应节奏) |
| 12-16 P2 空转 | test_slow_probe_does_not_spin_the_event_loop | 保留(canary 断言) |
| 12-16 P2 残留信号 | test_second_pause_cycle_does_not_spin_on_stale_signal | 保留(第二周期探测计数低位) |
| 12-16 P1 外部恢复再冻结 | test_external_resume_does_not_refreeze_pending_inference | 保留(pause_attempt==1;置false不评估) |
| 12-14 P2 唤醒关停 | (stop 唤醒) | stop 路径回归:无信号后 stop 时长不受轮询影响 |
| 12-15 P2 外部恢复可观测 | test_unknown_pause_outcome_reconciles_via_poll | 保留(unknown→轮询查状态→running 拨号) |

## 六、风险与边界(如实)

1. 退避节奏即查询节奏:self_pause 期间每次退避到期做一次状态查询
  (网络调用),频率=退避频率(1-3s 实际)——对照旧方案 12s 一查略高,
   但仍在礼貌范围;且 failures 低位使其稳定在 1-3s。
2. "拨号即唤醒"从陷阱变为能力发生在**置 false 后的拨号**:该拨号若
   撞上环境仍在 Paused(收集完成但模型返回刚到,resume 未由平台完成),
   路由层会 EnsureRunning——这正是期望行为(用户裁决:三合一)。
3. 混布(master SDK↔新 execd 等)不受影响:SDK 侧改动,execd 零改动。

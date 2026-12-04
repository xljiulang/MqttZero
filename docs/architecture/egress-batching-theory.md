# Egress 批处理策略理论

> 上级索引：[文档目录](../README.md)
> 状态：规范性架构文档

本文定义 MQTTZero 的出站数据组批模型。后续修改 Egress 批处理策略、
诊断口径或性能准入规则时，应以本文为依据。实现必须同时满足正确性、
工作守恒和低计算成本约束，不能仅以提高平均批次大小为目标。

## 目标与边界

组批的目标是在不增加消息等待、不破坏顺序、不扩大无界内存的前提下，
摊销每条消息独立写入和 Flush 的固定成本。

组批不负责：

- 放宽 MQTT `MaximumPacketSize`；
- 改变 QoS 1/2 Inflight、重传和确认语义；
- 调整 Session Pending 的消息淘汰规则；
- 跳过队首消息，或不连续地收集“更适合组批”的消息；
- 通过主动延迟制造积压；
- 修改公开的 `OutboundBatchBytes`、`OutboundBatchMessages` 或
  `OutboundBatchDuration` 默认值。

正确性、顺序、控制帧优先和单连接单 Flush 的所有权约束高于吞吐收益。

## 符号

| 符号 | 含义 |
|---|---|
| `s_i` | 第 `i` 条消息实际编码后的 MQTT PUBLISH 字节数，包含固定头、Topic、属性和 Payload |
| `B_cfg` | 调用方配置的 `OutboundBatchBytes` |
| `B_cap` | 当前策略附加的内部字节上限；没有内部限制时等于 `B_cfg` |
| `B_eff` | `min(B_cfg, B_cap)` |
| `K_cfg` | 调用方配置的 `OutboundBatchMessages` |
| `K_cap` | 当前策略附加的内部消息数上限；没有内部限制时等于 `K_cfg` |
| `K_eff` | `min(K_cfg, K_cap)` |
| `D` | 从批次选择开始计算的 `OutboundBatchDuration` 截止时间 |
| `P` | Session Pending 队列深度 |
| `k` | 本批实际选入消息数 |
| `T_data` | 每条消息必须执行的编码、复制、网络和状态更新成本 |
| `F` | 每次 Flush 的固定批次成本 |
| `C_policy` | 候选策略相对基线策略新增的每批计算成本 |

`s_i` 必须使用编码后长度。只使用 Payload 长度会忽略 Topic、MQTT 头、
属性、Subscription Identifier 和其他协议开销，不能用于批次容量判断。

## 批次可行条件

一批从 Pending 队首开始，只能包含连续消息。对候选前缀
`[1..k]`，必须同时满足：

```text
k >= 1
k <= K_eff
Σ(i=1..k) s_i <= B_eff
选择第 2..k 条时未超过 D
没有因控制帧、MessageExpiry 或 QoS Inflight 产生停止条件
每条消息独立满足 MaximumPacketSize
```

第一条消息具有两个特殊规则：

1. 第一条消息可以超过 `B_eff`，但必须仍然满足 `MaximumPacketSize`；
   它作为单消息批次发送，Batch 预算不能变成协议报文上限。
2. 一旦第一条消息超过 `B_eff`，后续消息不能再加入该批，因为累计字节
   已经超过预算。

`MaximumPacketSize` 与批次预算不同：

- 超过批次预算、但未超过 `MaximumPacketSize` 的消息必须正常发送；
- 超过 `MaximumPacketSize` 的消息走现有 TooLarge、丢弃或连接关闭语义；
- 不得为了提高组批收益而丢弃合法的大消息。

## 工作守恒

策略只使用当前已经存在的 Pending：

- Pending 为空时直接返回，不创建批次；
- 队首可用时立即选择，不等待下一条消息到达；
- 有控制帧等待时由 Egress 先处理控制帧；
- 不增加固定 sleep、定时器轮询、延迟队列或“攒够 N 条再发”的逻辑；
- 不跳过不能加入的消息去检查后面是否存在更小的消息；
- 不同 QoS 的消息仍按 Pending 原始顺序选择，队列和 Inflight 规则不变。

因此，组批只能减少已有积压中的 Flush 次数，不能通过增加头消息等待来
制造更漂亮的平均批次大小。

## 成本模型

假设每条消息都有不可避免的数据处理成本 `T_data`，每批还有一个近似固定
的 Flush 成本 `F`，则每条消息在批次 `k` 中的简化成本为：

```text
T(k) = T_data + F / k + C_policy / k
```

`F` 包含 Flush 调用、写入提交、完成信号和与批次相关的固定记账。
`C_policy` 只包含候选策略相对现有选择路径新增的成本，不包含本来就必须
执行的编码、消息所有权和 Queue 操作。

从 `k=1` 变为 `k=2` 时，理论节省的 Flush 成本是 `F/2`；从 `k=2`
变为 `k=4` 时只再节省 `F/4`。边际收益递减，因此不能把增大批次当作
线性加速。

若同一负载下测得 `k=1` 到 `k=2` 的加速比为 `R2`，可以用简化模型估算
固定 Flush 成本占比：

```text
f = F / T(1)
R2 = 1 / (1 - f / 2)
f = 2 * (1 - 1 / R2)
R∞ = 1 / (1 - f)
```

例如实测 `R2=1.027` 时，`f≈5.3%`，即使批次无限大，理论上界也只有
约 `1.056x`。这说明复杂控制器只能在非常小的剩余空间内争取收益。
该反推只用于排除明显无收益的方案，最终是否保留仍以同机 A/B 为准。

### 策略计算成本门槛

比较基线批次 `k_base` 与候选批次 `k_candidate` 时，候选新增的 Flush
节省按以下公式计算：

```text
Saving = F * (1 / k_base - 1 / k_candidate)
```

候选策略必须满足：

```text
Saving > 0
C_policy <= 0.10 * Saving
```

也就是说，策略自身计算不能消耗计划节省的 10% 以上。若理论收益不足以
覆盖策略成本，不得进入实现。

## 目标算法

以下算法用于未来实现。它是连续 Pending 选择器，不是队列排序器。

```text
SelectBatch(session, connection, options, time, diagnostics):
    if control frame is pending:
        return no data batch

    remove expired messages using existing MessageExpiry rules

    if Pending is empty:
        return no data batch

    head = Pending[0]
    if QoS(head) != 0 and inflight is full:
        return no data batch

    s1 = GetCachedEncodedLength(head) once if necessary
    if s1 > MaximumPacketSize:
        return existing TooLarge handling

    (B_eff, K_eff) = ResolveCaps(
        s1,
        activeConnectionCount,
        options.OutboundBatchBytes,
        options.OutboundBatchMessages)

    deadline = time.GetTimestamp() + OutboundBatchDuration
    batch = [head]
    totalBytes = s1

    while Pending is not empty:
        if control frame is pending:
            break
        if batch.Count >= K_eff:
            break

        next = Pending[0]
        if QoS(next) != 0 and inflight is full:
            break

        s_next = GetCachedEncodedLength(next) once if necessary
        if s_next > MaximumPacketSize:
            break
        if totalBytes + s_next > B_eff:
            break
        if time.GetTimestamp() >= deadline:
            break

        remove next from Pending
        add next to batch
        totalBytes += s_next

    return batch with totalBytes
```

实现顺序允许在不改变语义的前提下提前检查更便宜的停止条件。例如先比较
`batch.Count >= K_eff`、累计字节和 Inflight，再读取时钟；不能为了检查
截止时间而先执行更昂贵的消息处理。

选择完成后：

1. 按现有状态机完成 QoS Inflight 和 Store 转换。
2. 对选中的连续消息执行一次批次编码。
3. 通过该连接唯一的写门和 Flush 所有权发送。
4. Flush 未完成时不得选择下一批。
5. Flush 完成后才重新进入控制帧和下一批处理。

### 停止条件优先级

按实现成本从低到高，建议使用以下顺序：

1. 控制帧待写；
2. Pending 为空；
3. QoS Inflight 已达上限；
4. 已选消息数达到 `K_eff`；
5. 下一条消息的缓存状态和 `MaximumPacketSize`；
6. 累计编码字节超过 `B_eff`；
7. 批次持续时间达到 `D`。

任一条件成立都只结束当前批，不能改变 Pending 顺序或把不能加入的消息
移到队尾。

## 策略运行区间

| 运行状态 | 推荐策略 |
|---|---|
| Pending 为空 | 不生成批次，立即返回 |
| Pending 很浅、队列很快清空 | 使用队列中现有的少量连续消息，不等待 |
| 持续积压且 Flush 固定成本低 | 保持保守批次，优先降低 p99 |
| 持续积压且 Flush 固定成本高 | 允许提高到字节预算允许的连续前缀 |
| 单条消息接近或超过 `B_eff` | 单条发送，不为凑批扩大内存 |
| 活动连接很少 | 优先使用调用方预算，不启用高扇出压缩规则 |
| 活动连接很多且存在积压 | 才评估高扇出大消息策略 |

活动连接数不是直接性能指标，只能作为是否需要进一步查看 Pending 和
Flush 成本的筛选条件。

## 动态控制准入

默认使用可解释的静态策略。动态控制器不是默认能力，只有同时满足以下
条件才允许作为内部实验存在：

- 理论计算表明相对静态基线存在至少 3% 的潜在收益；
- `C_policy` 不超过计划节省 Flush 成本的 10%；
- 至少 16 个有效观测样本后才允许升级批次；
- 升级必须基于持续积压和稳定的 Flush 成本，不能由单次样本触发；
- 单次慢 Flush、Flush 失败、无积压或连接重建必须立即回到保守状态；
- 控制器只在批次选择和 Flush 完成边界更新，不能逐消息运行；
- 相对静态策略的正式 A/B 未达到 3% 时，删除控制器代码。

动态控制器只能改变 `B_eff/K_eff`，不能改变：

- Pending 和消息顺序；
- 控制帧优先级；
- QoS Inflight 和确认规则；
- 单连接单 Flush 生命周期；
- MaximumPacketSize；
- MessageLease 所有权。

未来控制器应使用固定数量的整数或定点状态。不得在热路径使用浮点 EWMA、
动态集合、每消息时间戳或全队列扫描。

## 当前实现快照

当前默认公开预算：

| 配置 | 默认值 |
|---|---:|
| `OutboundBatchBytes` | `512 KiB` |
| `OutboundBatchMessages` | `128` |
| `OutboundBatchDuration` | `500 µs` |

当前高扇出大消息策略：

- 编码长度达到 `32 KiB` 时视为大消息；
- 活动连接数大于 2 时，内部预算收紧为 `128 KiB / 2 条`；
- 活动连接数不超过 2 时沿用调用方配置；
- 内部上限只能通过 `min` 缩小配置，不能扩大配置；
- 当前实现还有“小队首消息之后遇到大消息立即结束当前批”的启发式；
- 当前 `MqttZeroEgressBatchBudget` 允许第一条消息超过批次字节上限，
  后续消息必须满足累计字节和截止时间约束。

上述 `32 KiB / 128 KiB / 2 条`是当前实现快照，不是通用协议常量。
调整它们必须提供 `C_policy`、理论收益上界和正式 A/B 证据。

### 64 KiB Payload

设一条 PUBLISH 编码后为：

```text
s = 64 KiB Payload + MQTT 头 + Topic + 属性
```

因此 `s > 64 KiB`。在当前 `B_eff=128 KiB` 下：

```text
2 * s > 128 KiB = B_eff
k_fit = 1
```

即使 `K_eff=2`，实际也只能发送一条。配置消息数为 2 不代表字节上可以
容纳两条。

### 128 KiB 编码报文

若单条消息编码后接近或超过 `128 KiB`，当前 `B_eff=128 KiB` 无法容纳
第二条。单条消息仍未超过 `MaximumPacketSize` 时，应作为单消息批次发送。
这不是错误路径；只有超过 `MaximumPacketSize` 才是协议入站限制问题。

### 混合大小消息

以当前内部上限和 `[1 KiB, 64 KiB, 64 KiB]` 为例：

- 规范目标算法按累计字节选择：`[1 KiB, 64 KiB]` 可以放入
  `128 KiB` 预算，第三条再加入时超限；
- 当前“小消息后遇大消息截断”规则会形成
  `[1 KiB]`、`[64 KiB]`、`[64 KiB]` 三个批次。

两者都是合法且顺序正确的实现，但当前规则是待证据验证的现状行为，
不是理论必然要求。未来若要移除该启发式，必须独立测量它对内存、
p99 和 Flush 成本的影响。

## 低计算成本契约

组批策略位于 Egress 热路径。以下限制是规范要求：

| 操作 | 复杂度 | 要求 |
|---|---:|---|
| 解析 `B_eff/K_eff` | `O(1)` 每批一次 | 使用整数比较和 `Math.Min` |
| Pending 批次选择 | `O(k+1)` | 只检查实际选入消息和第一个停止消息 |
| 单候选预算检查 | `O(1)` | 常量次分支、加法、比较 |
| 动态状态更新 | `O(1)` 每批或每次 Flush | 不逐消息运行 |
| 策略状态内存 | `O(1)` | 固定字段或固定大小结构 |

额外要求：

- 不扫描完整 Pending，不构建候选数组，不排序，不搜索后面的合适消息；
- 已缓存且仍有效的 `EncodedLength` 必须直接复用；
- 未缓存消息的编码长度最多计算一次并缓存；
- 批次预算解析每批一次，不放进逐消息循环；
- 先执行便宜的控制帧、数量、Inflight 和字节拒绝，再读取时钟；
- 诊断关闭时不调用 `Stopwatch.GetTimestamp()`、不更新直方图；
- 不使用 LINQ、闭包、委托、装箱、字符串格式化、日志插值或临时集合；
- 不让动态控制器进行多候选模拟、采样排序或逐消息 EWMA；
- 预热后策略选择和预算路径必须为 `0 B/op`。

编码长度计算本身可能读取 Topic、属性和 Payload，属于必要消息处理，
不属于策略额外开销；但同一消息的编码长度不得因为重新评估批次而重复计算。

## 观测口径

| 理论量 | 现有诊断 |
|---|---|
| `P` | `PendingQueueDepthAtEnqueue*`、`PendingQueueDepthAtSignal*`、`MaxPendingQueueDepth` |
| `k` | `EgressBatchMessageCount / EgressDataBatchCount`、`EgressBatchP*Messages` |
| 实际使用字节 | `EgressBatchByteCount / EgressDataBatchCount` |
| Flush 次数 | `EgressFlushStartCount`、同步/异步 Flush Count |
| `F` 相关耗时 | `EgressSynchronousFlush*`、`EgressAsynchronousFlush*` |
| 待 Flush 字节 | `CurrentEncodedBytesAwaitingFlush`、`MaxEncodedBytesAwaitingFlush` |
| 批次选择耗时 | `TotalPendingSelectionTicks / EgressDataBatchCount` |
| `C_policy` | 生产诊断不新增字段；通过策略专项微基准和同机 A/B 测量 |

诊断只用于归因和验证，不能改变策略结果。开启诊断带来的额外直方图成本
必须与正式吞吐结果分开报告。

## 未来实现验收

后续实现本规范时必须覆盖：

- 空 Pending、控制帧优先、单消息、刚好放满、混合大小和超预算单条；
- `MaximumPacketSize`、MessageExpiry、QoS 1/2 Inflight 和 Pending 顺序；
- 64 KiB Payload、128 KiB 编码报文和 `[1 KiB, 64 KiB, 64 KiB]` 示例；
- 每条消息编码长度最多计算一次，重试时不重复计算；
- `B_eff/K_eff` 每批只解析一次；
- Pending 只扫描到第一个停止消息，不访问后面元素；
- 策略状态每批或每次 Flush 只更新固定次数；
- 预热后批次选择路径 `0 B/op`；
- 批次编码、连接写门、Flush 生命周期、QoS 0/1/2 和重连状态保持正确；
- 同机 A/B 使用 Instabox、单发布者、64 MiB `MaxPendingBytes`、
  5 秒预热、20 秒测量和 3 轮；
- 目标格提升至少 3%，其他吞吐、p99、CPU 和 RSS 回退不超过 2%；
- 零失败、零缺失、零重复和零乱序；
- 计算不满足 `C_policy <= 0.10 * Saving` 时直接拒绝，不进入正式实现。

## 禁止模式

- 固定 sleep、定时攒批或人工延迟头消息；
- 用 Payload 长度代替编码后长度；
- 认为 `OutboundBatchMessages=2` 必然能容纳两条大消息；
- 跳过队首消息、排序 Pending 或全队列寻找可组批消息；
- 为凑批无限扩大内存、Inflight 或 MaximumPacketSize；
- 每消息运行 EWMA、CPU 检测、环境探测或多个候选模拟；
- 为策略判断重复执行完整编码或重复复制 Payload；
- 改变控制帧优先级、单连接单 Flush 或 QoS 顺序；
- 仅凭平均批次变大就认定优化成功；
- 未计算理论收益上界和 `C_policy` 就实现动态控制器。

## 相关文档

- [`runtime.md`](runtime.md)：运行时结构、内存所有权和当前 Egress 边界。
- [`sharded-actor-plan.md`](sharded-actor-plan.md)：Shard 所有权及历史 Egress 实验。
- [`../performance/ab-harness.md`](../performance/ab-harness.md)：同机 A/B 口径。
- [`../../perf/baseline/instabox-egress-large-message-batching-2026-12-04.md`](../../perf/baseline/instabox-egress-large-message-batching-2026-12-04.md)：
  大消息两批次实验的拒绝结果。

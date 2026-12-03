# 热路径质量审计（2026-11-27）

## 范围与方法

对象是 `src` 中全部 ≥70 行的热路径方法（23 个）：11 个超过 100 行，12 个在 70–100 行之间。
按九条清单逐个过：每消息分配、无 `await` 间隔内的重复求值、跨 `await` 的状态重读、字典双查、
异常与回滚、错误码与关闭顺序、不变量文档、命名、死分支。

原则：只改能指出具体代价的问题；「看起来重复但语义上必须重读」的地方加注释，不改代码。

## 已修复

| 问题 | 位置 | 处置 |
|---|---|---|
| 单订阅标识符每消息分配 `uint[]` | `EnqueuePacketAsync` / `EnqueueLeaseAsync` 的 `uint?` 重载，以及 `MqttZeroQueuedMessage.Rent` | 改为 `ArrayPool<uint>` 租用单元素数组，并强制队列消息复制到自己的池化缓冲区 |
| 离线会话每次新建 `MqttZeroClientConnectionInfo` | `CreateOfflineClientInfo` 的三处调用 | 会话状态缓存 `OfflineClientInfo`，首次访问创建 |
| QoS 2 入站重复查找 | `AcceptInboundQos2Async` 的 `ContainsKey` + 索引器 | 会话消息映射新增 `TryAdd`，去重与插入共用一次哈希查找 |

## 确认必要、明确不改

| 位置 | 现象 | 结论 |
|---|---|---|
| `EnqueueLeaseAsync` | `session.Connection` 在 375 / 378 / 424 / 500 / 560 行附近多次读取 | 每次读取之间都有 `await`，连接可能在等待期间被接管或断开；缓存会读到过期连接。保留重读并加注释 |
| `Mqtt5PropertyReader.TryReadBinary` | `Slice(...).ToArray()` 复制二进制属性值 | 入站缓冲区在报文处理结束后会被管道回收，值必须复制才能存活；池化需要给属性对象加释放跟踪，代价大于收益 |
| `MqttZeroSessionEgress` 状态机 | 大量 `Volatile.Read` | 这些读是与出站工作者共享的状态，去掉会破坏可见性 |
| `EnqueueLeaseAsync` | 注册拦截器时 `new MqttZeroEnqueueContext` | 只在注册了拦截器时发生，零扩展热路径不经过 |
| `RoutePublishLeaseCoreAsync` 等 | `new MqttZeroPreparedPublish(...)` | 该类型是 `readonly struct`，不产生托管分配 |
| `TryReadConnAck` / `TryReadMessageProperties` / `TryReadConnect` | 每个属性一个 `hasXxx` 标志 | 用于拒绝重复属性，是协议要求，不能合并 |

## 逐方法结论（70–100 行）

| 方法 | 结论 |
|---|---|
| `MqttZeroSessionEgress.ExecuteAsync` | 无每消息分配；`Volatile.Read` 为共享状态所需 |
| `MqttPublishPacketCodec.TryReadProperties` | 无重复查找；属性长度与跳过逻辑与 `Mqtt5PropertyLayout` 共用 |
| `DeliverLeaseFastAsync` | 无每消息分配；拦截器上下文按需创建 |
| `SelectBatch` | 只操作会话队列与预算结构，无分配 |
| `DispatchQosOnePublishAsync` | 租约所有权在 `finally` 中释放，无遗漏 |
| `PreparePublishForDispatchAsync` | 返回 `readonly struct`，无分配 |
| `WriteConnAckProperties` | 写入路径使用 `IBufferWriter`，无中间数组 |
| `TryDecodeConnect` | 无重复查找；校验顺序与协议一致 |
| `ProcessInboundPubRelAsync` | 两次 `TryGetValue` 查的是两个不同集合，均为必要 |
| `GetConnAckPropertiesLength` | 纯长度计算，无分配 |
| `MqttPacketCodec.TryDecode` | 首字节分派，无分配 |
| `TryCreateMessageLease` | 失败路径返回原因码，不构造租约 |

## 不在本轮范围

- 不按行数拆分热路径方法；可读性抽取只在能同时消除重复时进行。
- 不修改公开 API、MQTT 语义、`await` 边界与错误码顺序。
- `tests` / `benchmarks` 中的长方法不处理。

## 超过 100 行的 11 个方法：决定不按行数拆分

| 方法 | 行数 | 不拆的理由 |
|---|---:|---|
| `EnqueueLeaseAsync` | 243 | 主流程是「过期 → 拦截器 → 构造消息 → 入队 → 回滚」，每步之间都跨 `await` 重读会话连接；拆出去会复制这套重读规则，读错的概率高于拆分的收益 |
| `TryReadConnAck` | 229 | 一个 `while` + `switch` 的属性解码循环，每个 `case` 共享 15 个去重标志；按 `case` 拆只剩 1–2 行，要压到 100 行以下必须引入可变状态对象，等于在最热的解码循环里加一次间接寻址 |
| `DrainQueuedMessagesAsync` | 221 | 批次循环的时间预算、字节预算与 flush 挂起状态在同一作用域内推进；拆成多方法需要把预算对象来回传递，语义更难验证 |
| `RoutePublishLeaseFastAsync` | 220 | 租约所有权、拦截器拒绝分支与发布者确认的顺序是协议要求，拆开容易让「先 ACK 后投递」这类错误重新出现 |
| `ProcessFastPublishAsync` | 172 | 运行在读线程，三条 QoS 分支共享同一次 buffer 切片；拆分后每处都要重复证明切片点 |
| `TryReadMessageProperties` | 168 | 同 `TryReadConnAck` |
| `RoutePublishLeaseCoreAsync` | 142 | 与 `RoutePublishLeaseFastAsync` 共享租约与确认顺序 |
| `TryReadConnect` | 139 | 同 `TryReadConnAck` |
| `AcceptInboundQos2Async` | 136 | 去重、`MaxAwaitingPubRel`、存储回滚三者在同一临界顺序里，拆分会让回滚责任边界模糊 |
| `RoutePublishAsync` | 109 | 拦截器与 Topic 别名解析耦合在一次调用里，拆开需要额外传参 |
| `UpdateNode` | 109 | 持久化哈希映射的节点更新按节点类型分派，拆开会让「不可变替换」的单一出口变成三个 |

结论：**若将来要拆，必须先有同机基准证明这些方法的热点在内部分支上**，否则不重开。

## 已知仪表盲区

### 2026-12-02 CPU 口径修正

`QoS1 / 100 / 8 KiB` 的 `1.18x–1.64x` 每投递 CPU 比值不成立为稳态结论：

- 同一进程内，两个 Broker 的 CPU/投递都在 5–15 秒冲高后回落；
- `25–55 s` 稳态为 `64–66` 对 `62–64 ms/1000`（`1.027x`）；
- 100 连接空载只占 `0.7%` 单核，`libclrjit` 占新进程 CPU 的 `23.2%`
  （MQTTnet `17.6%`）。

CPU 对比从本轮起统一用"同速率预热 ≥25 秒 + 稳态窗口 ≥30 秒"。
证据：`perf/baseline/linux-dev-qos1-cpu-attribution-2026-12-02.md`。

### 2026-12-02 尾延迟复核

- `100 订阅 / 64 KiB` 的 p95/p99 差距没有重现：三轮是 `22/26 ms` 对
  `22/27 ms`。批次恒为 1、Flush 并发峰值 100 个会话，属于正常扇出排队，
  该格不再列为差距。
- `QoS 2 / 32 B` 的交付差距仍在，但 Broker 侧 `PUBLISH → PUBREC` 只有
  `2/6/11 µs`、ACK 跨分片等待 `3/19/25 µs`；差距落在订阅端读取。PUBREL
  直路由只回收约 `14 µs`（p99）。补测订阅端回执后（`3/20/29 µs`，与 MQTTnet
  相同），并把分片数、IO 队列都各降一档验证无效，残余约 `130 µs` 落在
  “Broker 写出 → 订阅端读到”之间。后续确认这是投递时机差异：MQTTZero 等 PUBREL，
  MQTTnet 在 PUBREC 前后就投递。非持久化快路径改为首次 PUBLISH 即投递后，单订阅
  交付 p99 从 `277` 降到 `159 µs`（`1.12x`），100 订阅从 `7,527` 降到
  `4,846 µs`（`0.98x`）；吞吐仍受 PUBREL/PUBCOMP 往返限制。

证据：`perf/baseline/linux-dev-tail-latency-attribution-2026-12-02.md`。

`AckWorkQueueTicks*` 在诊断轮里恒为 0：稳态 PUBACK 走 `MqttZeroAcknowledgementWork`
队列，而 PUBREC/PUBREL/PUBCOMP 走同步分片命令，原来的仪表只覆盖前者。

该盲区已由 2026-12-01 的 `AckShardWait*` 指标补齐：

- PUBREC 跨分片等待 p50 61–67 µs、p95 307–341 µs、p99 748–997 µs；
- PUBCOMP p50 35–48 µs、p95 278–426 µs、p99 775–1,212 µs；
- QoS 1 对照的三个计数为 0，确认 PUBACK 仍走 Work 队列。

等待只占 QoS 2 总 p99（74–186 ms）的 1%–2%，因此跨分片调度不是主因。
证据：`perf/baseline/linux-dev-ack-shard-wait-2026-12-01.md`。

## 2026-12-01 CPU 归因补充

`perf/baseline/linux-dev-cpu-attribution-2026-12-01.md` 用 `dotnet-sampled-thread-time`
对 MQTTZero 与 MQTTnet 做了同 workload 对比，修正了本文件此前的一个待验证假设：

- `Flush`、`BeginFlush` 与 `EnterWriteAsync` **不在**热点顶部，写门不是缺口；
  把编码与 Flush 合并到同一写门的候选已在 Linux 上回退 3.0%，4/8 核也未改善。
- MQTTZero 的出站要经过 `MqttZeroEventLoop.DrainAsync` →
  `MqttZeroEgressScheduler.DrainReadyActorsAsync` →
  `MqttZeroSessionEgress.DrainQueuedMessagesAsync` 三层，三格 inclusive 合计
  1.8%–2.2%；MQTTnet 的对应收/发循环约 0.7%。
- 500 订阅 64 KiB 时 `SocketPal.SysSend` 是 MQTTZero 唯一显著的应用层 exclusive 项
  （0.27%），MQTTnet 未进入前 50。

QoS 2 / 100 / 8 KiB 的空白也已补上（`perf/baseline/linux-dev-qos2-100-8k-2026-12-01.md`）：
吞吐 0.995×、交付 p99 2.371×、CPU 1.28×。下一轮的优先项是 QoS 2 尾延迟归因与
500 订阅的每连接 flush 频率，而不是继续合并写门。

### QoS 2 分段结论（同日）

`perf/baseline/linux-dev-qos2-segment-attribution-2026-12-01.md` 补齐了 PUBLISH →
PUBREC → PUBREL → PUBCOMP 的分段数据：

- inflight 深度 p50 为 1、p99 为 7–8，上限 32；放大到 64/128 后 p99 反而升到
  70/101 ms。**窗口不是瓶颈**，`MaxInflight` 不需要调整。
- 入站 PUBLISH → PUBREC 是微秒级（p50 6 µs）；订阅端 PUBLISH → PUBREC 是
  4.3 ms（p50）/ 36.7 ms（p99），PUBREC → PUBCOMP 是 1.8 ms / 33.6 ms。
- `SendPubRelAsync` 目前走 `coalesceOnShard: true` 的 egress 控制队列，
  PUBREL 与数据批次共用出站路径。下一轮优先测量它与数据批次的先后关系，
  再决定是否拆出高优先级控制通道。

后续的 egress 占比分析（`perf/baseline/linux-dev-qos2-egress-share-2026-12-01.md`）
把这条也排除了：Ready 等待、Drain、编码与 Flush 合计 294–355 µs，只占
`Publish→PUBREC` 的 5.9%–7.0%；QoS 1 的同口径 broker 侧是 629 µs，说明 egress
没有因 QoS 2 变慢。QoS 2 的尾延迟差距不再归因于 broker；当时 `compare` 还无法
跑 QoS 2（benchmark 客户端自 `5ef39ac` 起统一为 raw，尚未实现 QoS 2）。

raw 客户端补齐 QoS 2 后（`perf/baseline/linux-dev-qos2-raw-client-2026-12-01.md`），
同一格测得吞吐 `1.032×`、发布 p99 `1.005×`、交付 p99 `1.023×`，`2.371×` 的差距
只出现在 eMQTT-Bench 客户端上。QoS 2 的 broker 侧优化正式关闭。

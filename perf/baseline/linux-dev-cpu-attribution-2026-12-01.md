# Linux 2 vCPU CPU 归因（2026-12-01）

## 结论

三格 `dotnet-sampled-thread-time` 对比显示：**MQTTZero 的应用层工作更分散，调度链更长；
MQTTnet 把更多工作压进单层的收/发循环。** 三格应用层样本占比都低于 1%，因此这是一份
结构性归因，不是精确的 CPU 时间账。

| 观察 | 证据 |
|---|---|
| MQTTZero 出站要经过 `MqttZeroEventLoop.DrainAsync` → `MqttZeroEgressScheduler.DrainReadyActorsAsync` → `MqttZeroSessionEgress.DrainQueuedMessagesAsync` 三层 | q1/100/8K：inclusive 0.99% + 0.67% + 0.54% ≈ 2.2%；MQTTnet 对应 `ReceivePackagesLoop` + `SendPacketsLoop` ≈ 0.7% |
| 500 订阅 64 KiB 时，MQTTZero 的发送系统调用更显眼 | q1/500/64K：`SocketPal.SysSend` exclusive 0.27%，MQTTnet 未进入前 50（<0.01%） |
| QoS 2 的 ACK 直写是 MQTTZero 独有热点 | q2/100/8K：`MqttZeroClientConnection.SendAckDirectAsync` inclusive 0.11%；MQTTnet 对应 `HandleIncomingPubRecPacket` / `HandleIncomingPubCompPacket` 各 0.05% / 0.02% |
| 两端都有一半以上样本在 ThreadPool / Pipe / 信号等待 | 每份 top50 的前 10 名均为 `LowLevelLifoSemaphore`、`Monitor.Wait`、`WaitHandle`、`Watcher!Interop+Sys.Read` |

## 测量方式

- 工具：`dotnet-trace 10.0.750501`，profile `dotnet-sampled-thread-time`，1 ms 采样。
- 每格对 MQTTZero 与 MQTTnet 两个 broker 各采一份，输出在各自的 attempt 目录。
- 为获得足够样本，使用 `-SmokeMessages` 而非单轮矩阵：q1/100/8K 6,000 条、
  q1/500/64K 150 条、q2/100/8K 3,000 条（QoS 2 加 10 ms 发布间隔）。
- 这是 smoke 口径（无 warmup、无 QoE 限速），**不能用于吞吐或 p99 结论**。

## 三格对比

### QoS 1 / 100 / 8 KiB（600,000 投递，31.0 s vs 37.9 s）

| MQTTZero 方法 | incl | excl | MQTTnet 方法 | incl | excl |
|---|---:|---:|---|---:|---:|
| `MqttZeroEventLoop.DrainAsync` | 0.99% | 0.01% | `MqttConnectionContext.ReceivePacketAsync` | 0.51% | 0.01% |
| `MqttZeroEgressScheduler.DrainReadyActorsAsync` | 0.67% | 0.01% | `MqttConnectedClient.ReceivePackagesLoop` | 0.43% | 0.01% |
| `MqttZeroSessionEgress.DrainQueuedMessagesAsync` | 0.54% | 0.04% | `MqttConnectedClient.SendPacketsLoop` | 0.24% | 0.01% |
| `MqttZeroBroker.RunConnectionAsync` | 0.44% | 0.02% | `MqttConnectionContext.SendPacketAsync` | 0.20% | 0.01% |
| `MqttZeroBroker.EnqueueAcknowledgementAsync` | 0.11% | 0.03% | `MqttSession.AcknowledgePublishPacket` | 0.19% | 0.01% |
| `MqttZeroBroker.EnqueueInboundAsync` | 0.02% | 0.01% | `SocketPal.SysSend` | 0.04% | 0.03% |

应用层方法总数：MQTTZero 20 个，MQTTnet 14 个。MQTTZero 的样本分散在调度器、Actor、
Broker 三处；MQTTnet 集中在连接上下文的收/发循环。

### QoS 1 / 500 / 64 KiB（75,000 投递，22.8 s vs 19.8 s）

| MQTTZero 方法 | incl | excl | MQTTnet 方法 | incl | excl |
|---|---:|---:|---|---:|---:|
| `SocketPal.SysSend` | 0.35% | **0.27%** | `MqttConnectedClient.SendPacketsLoop` | 0.28% | 0.00% |
| `MqttZeroSessionEgress.DrainQueuedMessagesAsync` | 0.24% | 0.01% | `MqttConnectionContext.SendPacketAsync` | 0.27% | 0.01% |
| `MqttZeroClientConnection.EnterWriteAsync` | 0.01% | 0.01% | `MqttPacketBus.DequeueItemAsync` | 0.04% | 0.01% |
| `MqttZeroBroker.DeliverPlannedAsync` | 0.03% | 0.00% | `MqttClientSubscriptionsManager.CheckSubscriptions` | 0.01% | 0.00% |
| `MqttZeroBroker.DeliverLeaseFastAsync` | 0.02% | 0.00% | `MqttV5PacketEncoder.EncodePublishPacket` | 0.00% | 0.00% |

500 订阅时，MQTTZero 的 `SysSend` 是唯一显著的应用层 exclusive 项。这与“每会话一次写 +
一次 flush”的结构一致：250 个连接级写路径各自触发系统调用，MQTTnet 的发送合并得更彻底。

### QoS 2 / 100 / 8 KiB（300,000 投递，21.9 s vs 25.0 s）

| MQTTZero 方法 | incl | excl | MQTTnet 方法 | incl | excl |
|---|---:|---:|---|---:|---:|
| `MqttZeroEventLoop.DrainAsync` | 0.95% | 0.01% | `MqttConnectedClient.SendPacketsLoop` | 0.49% | 0.02% |
| `MqttZeroEgressScheduler.DrainReadyActorsAsync` | 0.54% | 0.01% | `MqttConnectionContext.ReceivePacketAsync` | 0.47% | 0.03% |
| `MqttZeroBroker.RunConnectionAsync` | 0.42% | 0.01% | `MqttPacketBus.DequeueItemAsync` | 0.16% | 0.04% |
| `MqttZeroSessionEgress.DrainQueuedMessagesAsync` | 0.32% | 0.02% | `MqttConnectedClient.HandleIncomingPubRecPacket` | 0.11% | 0.05% |
| `MqttZeroClientConnection.SendAckDirectAsync` | 0.11% | 0.01% | `MqttConnectedClient.HandleIncomingPubCompPacket` | 0.14% | 0.02% |
| `SocketPal.SysSend` | 0.06% | 0.04% | `MqttConnectionContext.SendPacketAsync` | 0.37% | 0.02% |

QoS 2 的调度链同样是三层，且 `SendAckDirectAsync` 在 MQTTZero 侧单独出现。

## 候选清单（本轮不实施）

| 候选 | 依据 | 预期收益 | 风险 | 需要先补的测量 |
|---|---|---|---|---|
| 合并 QoS 2 的连续 ACK 直写 | `SendAckDirectAsync` 0.11% 独有热点；QoS 2 p99 是 MQTTnet 的 2.37 倍 | 降低 QoS 2 尾延迟与 CPU | 错误码/关闭顺序；PUBACK 入队已被否决，只能做同读循环合批 | 读循环内 ACK 间隔分布、每批 ACK 数 |
| 减少 500 订阅下的系统调用次数 | `SysSend` exclusive 0.27%，MQTTnet 不可见 | 500/64 KiB 的 CPU 与吞吐 | 单写门已否决；跨连接合并未验证 | 每连接 flush 次数、SysSend 调用次数与字节数 |
| 缩短出站调度链（三层 → 两层） | 三格 inclusive 合计 1.8%–2.2%，是 MQTTnet 的两倍 | 全格 CPU | Shard Egress Multiplexer 已被 11-29 WSL 实验否决 | 每层之间的排队/唤醒时间分布 |
| QoS 2 尾延迟专项 | p99 2.371×，三轮方向一致 | 最大单点差距 | 四段握手的状态机复杂 | PUBREC→PUBREL→PUBCOMP 各段耗时分布 |

## 局限

- 应用层样本只占总样本不到 1%，表中百分比是**采样占比**，不是 CPU 时间占比；
  同一格内两侧可比，跨格不可比。
- 两进程线程数不同（MQTTZero 约 20，MQTTnet 约 21–35），等待类样本会稀释应用层，
  结论只用于判断“谁做了什么”，不用于判断“谁快多少”。
- 只覆盖 2 vCPU 开发服务器；4/8 核的行为可能不同（11-29 单写门实验已证明核数会改变结论）。

## 原始数据

- `artifacts/emqtt-bench/cpu-trace2-q1-100-8k/`
- `artifacts/emqtt-bench/cpu-trace3-q1-500-64k/`
- `artifacts/emqtt-bench/cpu-trace4-q2-100-8k/`
- 每份 attempt 目录包含 `broker-cpu.nettrace`、`broker-cpu-trace-top50.txt`、
  `broker-cpu-trace.log`、`broker-cpu-trace-report.log`

# Linux 开发服务器 QoS 2 Broker 占比（2026-12-01）

## 结论

QoS 2 的 `Publish→PUBREC` 往返里，**broker 的 egress 路径只占 6%–7%**：

| 轮 | Ready p50 | Drain 平均 | Output p50 | Flush p50 | Broker 合计 | P2R p50 | 占比 |
|---|---:|---:|---:|---:|---:|---:|---:|
| a | 81 µs | 270 µs | 3 µs | 1 µs | **355 µs** | 6,052 µs | **5.9%** |
| b | 68 µs | 251 µs | 2 µs | 1 µs | **322 µs** | 4,600 µs | **7.0%** |
| c | 65 µs | 226 µs | 2 µs | 1 µs | **294 µs** | 4,552 µs | **6.5%** |

按计划判定规则（broker 占比 < 20%），**停止 broker 侧 QoS 2 优化**。QoS 2 的
p99 差距记为 eMQTT-Bench 0.6.4 QoS 2 客户端的处理成本，与 12-01 的窗口、
跨分片结论一起归档。

## 计算口径

- `Broker 合计 = EgressReadyP50 + Drain 平均 + EgressOutputP50 + EgressSynchronousFlushP50`。
- `Drain 平均 = TotalEgressDrainTicks / EgressDrainCount`，按
  `Stopwatch.Frequency` 换算为微秒。
- `P2R p50` 来自同一轮的 `Qos2OutboundPublishToPubRecP50Microseconds`。
- 起点是进入 inflight（`SelectBatch` 之后），因此不含入队时间；broker 侧从
  Ready 等待开始计算，不重复计入。

## QoS 1 对照

| 指标 | QoS 2（三轮范围） | QoS 1 |
|---|---:|---:|
| Ready p50 | 65–81 µs | 147 µs |
| Drain 平均 | 226–270 µs | 478 µs |
| Output p50 | 2–3 µs | 3 µs |
| Flush p50 | 1 µs | 1 µs |
| Broker 合计 | 294–355 µs | **629 µs** |
| Drain / 数据批次 | 1.99–2.00 | 1.01 |

QoS 1 的 broker 侧合计反而更高（629 µs），说明 egress 路径本身没有因为 QoS 2
变慢。QoS 2 的 `Drain/Batch` 约 2.0，是因为 PUBREL/PUBCOMP 各占一次控制 drain；
这部分耗时包含在 226–270 µs 的 Drain 平均里，量级很小。

异步 Flush 在三轮中均为 0 次：所有 flush 都在 `BeginFlush` 时同步完成，
`EgressSynchronousFlushP50` 就是真实 flush 时间。

## 为什么不做客户端交叉验证

`5ef39ac refactor: make raw the internal performance client` 之后，
`BenchmarkMqttClientFactory` 固定返回 `RawMqttClient`，`compare` 无法跑 QoS 2。
恢复 MQTTnet 客户端与该次重构方向相反，且 12-01 的 raw 对比已经证明客户端本身
会带来 1.7–2.6× 的吞吐差。因此本轮不再恢复客户端，只基于现有 FANOUT 数据
做分解。

## 限制

- 三轮都是 smoke 口径（无 warmup），P2R 的绝对值与正式轮不同，比例可参考。
- 计时只覆盖 broker 进程内路径，客户端处理与回环网络没有单独计时。
- 结论只适用于 2 vCPU linux-dev 与 eMQTT-Bench 0.6.4。

## 原始数据

- `artifacts/emqtt-bench/qos2-ackwait-a/`、`qos2-ackwait-b/`、`qos2-ackwait-c/`
- `artifacts/emqtt-bench/qos1-ackwait/`
- 每轮 `results/smoke/mqttzero/broker.log` 的最后一行 `FANOUT` 快照。

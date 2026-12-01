# Linux 开发服务器确认跨分片等待（2026-12-01）

## 结论

跨分片等待**不是** QoS 2 尾延迟的主因：

| 确认 | 计数 | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| PUBREC（订阅端） | 300,000 | 61–67 µs | 307–341 µs | 748–997 µs |
| PUBREL（发布端） | 3,000 | 4–5 µs | — | 303–384 µs |
| PUBCOMP（订阅端） | 300,000 | 35–48 µs | 278–426 µs | 775–1,212 µs |

跨分片等待的 p99 上限约 1.2 ms，而同一轮 QoS 2 的总交付 p99 是 74–186 ms，
占比只有 1%–2%。上一轮分段数据里 `PUBLISH→PUBREC` 的 p50 是 4.3 ms，
其中跨分片只占约 0.07 ms。

按计划判定规则，p95 没有超过 1 ms，因此不进入“提高 ACK 优先级”的优化，
下一步转向客户端处理与网络往返的验证。

## 测量方式

- 3 轮 QoS 2 + 1 轮 QoS 1，`-SmokeMessages 3000`、`THROUGHPUT_PUBLISH_INTERVAL_MS=10`、
  100 订阅、8 KiB。
- `ENABLE_FANOUT_DIAGNOSTICS=1`，broker 每秒向 `broker.log` 写 `FANOUT {json}`，
  取每轮最后一行。
- 计时点为：读循环解码出确认时 `Stopwatch.GetTimestamp()`，
  `ProcessAcknowledgementCoreAsync` 进入会话分片后再取一次。

## 三轮数据

| 轮 | 投递率 | p99 ms | PUBREC p50/p95/p99 | PUBCOMP p50/p95/p99 |
|---|---:|---:|---:|---:|
| a | 9,737/s | 165 | 67 / 341 / 997 µs | 48 / 426 / 1,212 µs |
| b | 9,744/s | 186 | 63 / 322 / 841 µs | 35 / 284 / 928 µs |
| c | 9,656/s | 74 | 61 / 307 / 748 µs | 35 / 278 / 775 µs |

PUBREL 每轮 3,000 次（每条消息一次），p50 4–5 µs、p99 303–384 µs。

## QoS 1 对照

`QoS1 / 100 / 8 KiB` 同一参数下三个新计数全为 0：PUBACK 仍走
`MqttZeroAcknowledgementWork` 队列，由 `RecordAcknowledgementQueue` 覆盖，
不走同步分片命令。该对照验证了记录点只在 QoS 2 路径生效。

## 判定与下一步

- 跨分片调度不是瓶颈，不实施“ACK 在连接分片直接处理”或“提高 ACK 优先级”。
- 剩余差距在客户端处理与网络往返：eMQTT-Bench 0.6.4 在同一 2 vCPU 上处理
  100 条 QoS 2 订阅流，需用独立客户端或 `outbound` 模式分离 broker 与客户端成本。
- 若后续仍要动 broker 侧，优先检查 `PUBREL` 的 egress 写出与订阅端 PUBLISH 的
  写出时机，而不是分片调度。

## 限制

- 诊断轮是 smoke 口径（无 warmup），p99 波动较大（74–186 ms），只用于比较
  等待量级，不作吞吐结论。
- 计时点包含 `InvokeAsync` 的排队与分片切换，不包含客户端处理时间。
- 每轮只取最后一个 `FANOUT` 快照，计数是累计值。

## 原始数据

- `artifacts/emqtt-bench/qos2-ackwait-a/`、`qos2-ackwait-b/`、`qos2-ackwait-c/`
- `artifacts/emqtt-bench/qos1-ackwait/`
- 每轮 `broker.log` 末尾包含 `FANOUT` 快照。

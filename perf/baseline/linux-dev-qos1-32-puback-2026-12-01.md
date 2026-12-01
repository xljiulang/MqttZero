# Linux QoS1 / 32 B 发布确认诊断（2026-12-01）

## 结论

旧单 Publisher 矩阵不能直接代表多 Publisher 吞吐。多 Publisher 复核后，
`QoS1 / 100 / 32 B` 已达到 MQTTnet 的 `1.240x`。

虽然 `1 / 32 B` 和 `500 / 32 B` 仍有局部差距，但 PUBLISH 到 PUBACK 的控制路径
只占主目标发布 RTT 的不到 1%。按计划停止 PUBACK 直写候选，不保留生产发送路径改动。

## 环境

| 项目 | 值 |
|---|---|
| 基线 | `master@ce745ad` |
| 主机 | Linux 开发服务器，2 vCPU |
| Broker | MQTTZero Kestrel / MQTTnet Server |
| 客户端 | Raw MQTT Client |
| Runtime | .NET 10 |
| 载荷 | 32 B |
| QoS | 1 |

## 5 Publisher 吞吐

每格 5 秒预热、20 秒测量、3 轮中位数。

| 订阅者 | MQTTZero | MQTTnet | 吞吐比 | MQTTZero p99 | MQTTnet p99 | p99 比 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 18,248.80/s | 23,769.91/s | 0.768x | 999 us | 1,986 us | 0.503x |
| 100 | 1,431.71/s | 1,154.99/s | 1.240x | 8,390 us | 10,675 us | 0.798x |
| 500 | 279.09/s | 304.52/s | 0.916x | 37,511 us | 34,941 us | 1.066x |

1 订阅者吞吐三轮离散超过 10%，只作为开发级参考；保存的逐轮 JSON 是最终口径。

## 单 Publisher 延迟

每格 5 秒预热、20 秒测量、2 轮中位数。

| 订阅者 | MQTTZero | MQTTnet | 吞吐比 | 发布 p99 比 | 交付 p99 比 |
|---:|---:|---:|---:|---:|---:|
| 1 | 12,499.11/s | 14,682.98/s | 0.851x | 1.073x | 1.073x |
| 100 | 582.24/s | 590.42/s | 0.986x | 1.005x | 1.040x |
| 500 | 117.47/s | 121.54/s | 0.967x | 1.033x | 1.018x |

## PUBACK 阶段归因

诊断命令为同一 Broker 的 `ab --diagnostics true`，5 Publisher、100 订阅者、
32 B、1 秒 probe。有效样本：

```text
Qos1PublishAckCount:                         2,843
PUBLISH -> 入站入队 p50/p95/p99:           13/44/100 us
入站入队 -> PUBACK 提交 p50/p95/p99:        3/11/29 us
PUBLISH -> PUBACK 提交 p50/p95/p99:        16/54/122 us
PUBACK 队列等待 p50/p95/p99:               64/213/401 us
PUBACK 写出 p50/p95/p99:                    5/16/36 us
Qos1PubAckQueuedCount:                      2,843
Qos1PubAckDirectCount:                          0
Qos1PubAckFallbackCount:                        0
Qos1PubAckFailureCount:                         0
```

同轮发布调用 p95 为 `50.8 ms`。PUBACK 提交、队列等待和写出的合计上界仍是
微秒级，远低于 10% 的候选门槛。

## 决定

- 不实现连接读线程直接写 PUBACK。
- 不增加 Egress 直写预留或新的并发所有权状态。
- 保留诊断字段，供后续多 Publisher 和低扇出异常复测。
- 不修改公开 API、MQTT wire、默认配置、Dashboard 或 QoS2。

## 原始数据

- `artifacts/qos1-puback-diagnostic.json`
- `artifacts/raw-matrix/qos1-32-multipub-baseline-s1/`
- `artifacts/raw-matrix/qos1-32-multipub-baseline-s100/`
- `artifacts/raw-matrix/qos1-32-multipub-baseline-s500/`
- `artifacts/raw-matrix/qos1-32-singlepub-latency-s1/`
- `artifacts/raw-matrix/qos1-32-singlepub-latency-s100/`
- `artifacts/raw-matrix/qos1-32-singlepub-latency-s500-retry2/`

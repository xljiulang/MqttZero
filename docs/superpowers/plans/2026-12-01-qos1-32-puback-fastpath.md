# MQTTZero QoS1 32 B 发布确认快路径计划

## 结论

本轮按计划先重建多 Publisher 吞吐基线，再增加 QoS1 PUBLISH 到 PUBACK 的阶段诊断。
主目标 `QoS1 / 100 / 32 B` 在 5 Publisher 下已经达到 MQTTnet 的 `1.240x`，
因此停止 PUBACK 直写候选，不修改生产发送路径。

## 测量条件

- 基线：`master@ce745ad`
- 环境：Linux 开发服务器，2 vCPU
- 客户端：Raw MQTT Client
- 吞吐：5 Publisher、5 秒预热、20 秒测量、3 轮
- 延迟：1 Publisher、5 秒预热、20 秒测量、2 轮
- 载荷：32 B
- QoS：1

## 多 Publisher 吞吐

| 订阅者 | MQTTZero | MQTTnet | 吞吐比 | 交付 p99 比 |
|---:|---:|---:|---:|---:|
| 1 | 18,248.80/s | 23,769.91/s | 0.768x | 0.503x |
| 100 | 1,431.71/s | 1,154.99/s | 1.240x | 0.798x |
| 500 | 279.09/s | 304.52/s | 0.916x | 1.066x |

100 订阅者主目标已经超过 MQTTnet。1 和 500 订阅者仍有波动和局部差距，但没有
支持“QoS1/32 B 全面落后”的统一结论。

## 单 Publisher 延迟口径

| 订阅者 | MQTTZero | MQTTnet | 吞吐比 | 交付 p99 比 |
|---:|---:|---:|---:|---:|
| 1 | 12,499.11/s | 14,682.98/s | 0.851x | 1.073x |
| 100 | 582.24/s | 590.42/s | 0.986x | 1.040x |
| 500 | 117.47/s | 121.54/s | 0.967x | 1.018x |

单 Publisher 是同步往返延迟口径，不是饱和吞吐。100/500 订阅者已接近 MQTTnet，
1 订阅者仍有一定差距。

## PUBACK 阶段诊断

`QoS1 / 100 / 32 B / 5 Publisher` 诊断轮中：

| 阶段 | p50 | p95 | p99 |
|---|---:|---:|---:|
| PUBLISH → 入站工作项入队 | 13 us | 44 us | 100 us |
| 入站入队 → PUBACK 提交 | 3 us | 11 us | 29 us |
| PUBLISH → PUBACK 提交 | 16 us | 54 us | 122 us |
| PUBACK 控制队列等待 | 64 us | 213 us | 401 us |
| PUBACK 实际写出 | 5 us | 16 us | 36 us |

同一轮发布调用 p95 约 `50.8 ms`。即使完全消除 PUBACK 控制队列和写出耗时，
相对主目标的发布 RTT 也不足 1%，无法达到候选要求的 10% 改善。

## 决定

- 不实现连接读线程直接写 PUBACK。
- 不增加直写预留、回退和并发状态。
- 保留 internal 阶段诊断、Broker FANOUT/CONTROL/memory probe 字段和测试。
- 不重新打开 QoS2、Batch、统一 Writer、Shard Egress Multiplexer 或强制公平实验。

完整证据：

```text
perf/baseline/linux-dev-qos1-32-puback-2026-12-01.md
artifacts/qos1-puback-diagnostic.json
artifacts/raw-matrix/qos1-32-multipub-baseline-s1/
artifacts/raw-matrix/qos1-32-multipub-baseline-s100/
artifacts/raw-matrix/qos1-32-multipub-baseline-s500/
artifacts/raw-matrix/qos1-32-singlepub-latency-s1/
artifacts/raw-matrix/qos1-32-singlepub-latency-s100/
artifacts/raw-matrix/qos1-32-singlepub-latency-s500-retry2/
```

## 单订阅直写复核

随后按单 Publisher / 单订阅目标重新启用 PUBACK 直写候选。WSL 诊断中
12,155/12,155 个 PUBACK 全部直写，控制队列等待 p50 从 14 us 降到 1 us；
但 WSL 配对吞吐仅约 +0.2%，Linux 正式格吞吐为 MQTTnet 的 0.875x，
相对候选前约 +1.4%，未通过 1.00x / 15% 门禁。

因此直写候选及候选测试已删除。PUBACK 控制队列等待不是单订阅同步 RTT 的主要成本；
证据见 `perf/baseline/linux-dev-qos1-direct-puback-rejection-2026-12-01.md`。

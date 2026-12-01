# MQTTZero 单订阅 QoS1 RTT 归因计划

## 目标

在 `perf/qos1-single-rtt-attribution` 上只做归因，不实施新的生产性能优化。
固定 `QoS1 / 1 Publisher / 1 Subscriber / 32 B`，判断 RTT 差异主要来自
Kestrel/loopback、MQTTZero Shard 管线、CPU 热点或客户端等待。

## 范围

- 扩展 internal 诊断：transport 受理、完整 PUBLISH、解码完成、入站入队、
  PUBACK 提交/写出和 Session Egress 时间点。
- 增加 Benchmark `rtt` 模式，使用真实 `MqttZeroBroker` 和内存双工 Pipe，
  不经过 TCP/Kestrel。
- Raw matrix 支持 `EventLoopShards`、`IOQueueCount` 和可选 CPU trace，
  MQTTZero/MQTTnet 使用相同 IOQueue 口径。
- 使用 Linux loopback pcap 和 `dotnet-sampled-thread-time` 交叉验证。
- 不改变公开 API、MQTT wire、Dashboard、配置默认值或版本。

## 测量矩阵

| Shard | IOQueue |
|---:|---:|
| 2 | 2 |
| 1 | 1 |
| 1 | 2 |
| 2 | 1 |

Raw 使用 5 秒预热、20 秒测量、交替三轮。正式数字取自 Linux 开发服务器；
本地主机只用于验证内存 runner 和短样本。

## 判定

- 内存 RTT p50 `<=20 us` 且 Kestrel p50 为 `65-80 us`：主要成本在
  Kestrel/loopback/线程唤醒。
- 内存 RTT p50 `>=55 us`：Broker 入站、Lease、路由或 Shard 管线是主因。
- 只有 `1/1` 达到 MQTTnet `>=0.95x`：归因为 Shard/IO 拓扑。
- MQTTZero 独有方法进入 CPU top 10 且显著高于 MQTTnet：以该方法链作为
  下一阶段唯一候选。
- 没有单一类别成立时记录 `mixed`，不进入生产优化。

## 交付

```text
perf/baseline/linux-dev-qos1-single-rtt-attribution-2026-12-01.md
```

报告记录机器、提交、命令、原始 JSON、pcap/trace 路径、三轮中位数和
最终分类。完成后保留分支，不自动合并或推送。

## Runner 收口

- 默认只测量 5,000 次，20,000 次必须显式传入 `--count 20000`。
- 默认总超时为 60 秒。
- 超时输出 `Complete=false` 和 `FailureReason`，并返回退出码 `2`，避免
  Benchmark 命令无限等待。

## Client 归因收口

`--client-timing` 只在诊断时开启，记录 PUBLISH 写完成、PUBACK 被读到和发布
调用恢复。`1 Shard / 1 IOQueue` 三轮结果中，写完成 p50 双方均为 `18 us`，
恢复 p50 均为 `2-3 us`；剩余差异集中在写完成到 PUBACK 可观测之间。

Broker 联测显示 MQTTZero 受管路径（解码、入站排队、PUBACK 提交、控制队列
等待和写出）合计约 `11 us` p50。控制队列等待是最大 Broker 分段，但已完成
的 PUBACK 直写实验没有带来端到端收益。剩余主要成本在 Kestrel、loopback 和
线程调度，不据此新增生产优化。

# MQTTZero WSL 连续多 Batch 实验失败记录（2026-11-29）

## 结论

“同一 Egress Actor 单次执行最多处理 4 个 Batch 或运行 250 µs”的候选
未通过 WSL 快速淘汰，因此没有进入五轮 A/B，也没有保留生产实现。

候选曾在本地临时提交
`7ed9bc4 perf: execute bounded egress batches per shard turn`。
本记录生成后该提交和对应源码/测试均已从分支历史与工作树删除。

## 候选行为

- 同一 `MqttZeroSessionEgress.ExecuteAsync` 最多完成 4 个数据 Batch。
- 数据执行预算为 250 µs。
- FlushPending、Stopping、Pending 为空时立即退出。
- 每轮先处理已排队控制包。
- 预算耗尽仍有数据时只设置一次数据信号并让出。
- 不改变 Batch 字节、消息数或 Flush 阈值。

本地确定性门禁通过：

```text
Egress/Flush/Outbound/Allocation target tests: 48 passed
Allocation sentinels: 24 passed
```

## 快速结果

命令：

```powershell
$env:ENABLE_FANOUT_DIAGNOSTICS='1'
$env:ENABLE_MQTTZERO_MEMORY_PROBE='1'
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Quick -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -StartPort 22300 -Campaign wsl-multibatch-quick
```

原始结果：

```text
artifacts/emqtt-bench-wsl/wsl-multibatch-quick/
```

候选单轮完整投递 `20000/20000`，正常 p99 `84 ms`。

| 指标 | 基线诊断轮 | 候选快速轮 | 变化 |
|---|---:|---:|---:|
| 投递率 | 1335.6/s | 1314.1/s | -1.61% |
| CPU ms/1000 投递 | 57.5 | 54.5 | -5.22% |
| Egress Data Batch | 22000 | 22000 | 0% |
| Egress Batch Message | 22000 | 22000 | 0% |
| Egress Drain | 22424 | 22424 | 0% |
| Drain/Batch | 1.019 | 1.019 | 0% |
| Batch p50/p95/p99 | 1/1/1 | 1/1/1 | 0% |
| Ready wait p50 us | 67 | 67 | 0% |
| Ready wait p95 us | 298 | 253 | -15.1% |
| Ready wait p99 us | 712 | 580 | -18.5% |
| Scheduler Pass | 1169 | 1126 | -3.7% |

最终探针仍显示 `FlushWaitCount=0`、同步 Flush `22000`、
最大 Pending/Inflight 深度均为 `1`。也就是说，候选执行轮虽然可以连续
调用 Drain，但实际每次仍只能得到一条消息，无法形成更大的 Egress
Batch 或减少 Flush。

## 淘汰原因

- 吞吐低于基线。
- 最大 Batch 仍为 `1`。
- Drain/Batch 没有下降。
- CPU 改善仅 `5.22%`，低于 `10%` 主指标门槛。
- Ready wait 尾部的改善只出现在单轮，且没有改变 Batch/Flush 碎片化，
  不足以支持继续五轮 A/B。

## 后续含义

当前限制不在“Actor 每个调度轮只调用一次 Drain”，而在消息到达 Session
Pending 的节奏和发送闭环本身：每批只有一条消息，并且每条都同步 Flush。
继续复用同一 Actor 连续调用 Drain 不会自动制造可合并的数据。

下一阶段若继续，只能先设计并证明以下之一：

- Shard-local Egress Multiplexer 能否在同一轮安全聚合多个 Session，
  同时解决控制优先与慢客户端隔离。
- 连接 Writer/Flush 合并是否能减少每消息 Flush，而不破坏一条连接
  一个写者的所有权。
- Session Pending 的到达与 Egress 读取之间是否存在可消除的相位差。

本实验本身不得重新启用，也不得通过扩大 Batch 常量或固定等待来制造
“多 Batch”结果。

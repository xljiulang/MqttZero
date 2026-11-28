# MQTTZero 本机 WSL Egress 验证结论（2026-11-29）

## 最终决定

结论：**多 Batch 实验无效，停止 Egress 调度重构，不启动 Shard Egress
Multiplexer。**

这不是“WSL 噪声过大、无法分类”。固定分核拓扑后，饱和基线和诊断轮的
吞吐离散均低于阈值，核心现象稳定：每个 Egress Batch 只有一条消息，
每条消息都立即同步 Flush。候选虽然能在同一个 Actor 执行中连续调用
Drain，但没有获得更多可合并数据，因此没有降低 Batch/Flush 数量。

当前分支 `perf/wsl-egress-validation` 保留基线、工具链和失败证据，
没有生产 Egress 循环改动，尚未合并或推送。

## 已完成范围

1. 固定本机 WSL2 为 8 vCPU、8 GB、Ubuntu 22.04 和
   `wsl-local-8vcpu` 指纹。
2. 增加 ext4-only campaign runner，前后主机指纹一致。
3. 校准 CPU 亲和性，固定 Broker `0-3`、Client `4-7`。
4. 增加固定桶 Egress ready-wait 与 Batch-size 直方图。
5. 建立饱和、正常延迟、500 大包、单订阅大包和诊断基线。
6. 实现并验证“最多 4 Batch / 250 µs”候选。
7. 候选未通过单轮快速淘汰，删除生产实现和对应测试。

## 基线摘要

全部为 `wsl-local-development` 开发级证据。

| 场景 | MQTTZero | MQTTnet | 比值/结论 |
|---|---:|---:|---:|
| QoS1 / 100 / 8 KiB 吞吐 | 1322.3/s | 1330.3/s | 0.994x |
| QoS1 / 100 / 8 KiB 正常 p99 | 99 ms | 107 ms | 0.925x |
| QoS1 / 500 / 64 KiB 吞吐 | 342.2/s | 339.6/s | 1.008x |
| QoS1 / 1 / 64 KiB p99 | 14 ms | 17 ms | 0.824x |

500 / 64 KiB 的 MQTTZero 五轮吞吐离散为 `14.29%`，该格只用于粗粒度
保护；其积压 p99 因 QoE 覆盖不完整，不作为正式延迟门禁。

完整逐轮值、CPU、RSS、命令和 attempt 失败记录见
`perf/baseline/wsl-local-egress-baseline-2026-11-29.md`。

## 诊断事实

诊断格完成 `20000/20000` 次投递：

```text
Egress Drain Count:            22424
Egress Data Batch Count:       22000
Egress Batch Message Count:    22000
Egress Flush Start Count:      22000
Synchronous Flush Count:       22000
Flush Wait Count:              0
Batch p50/p95/p99 messages:    1 / 1 / 1
Drain / Batch:                 1.019
Max Pending Queue Depth:       1
Max Inflight Queue Depth:      1
Ready Wait p50/p95/p99:        67 / 298 / 712 us
```

这说明当前成本结构不是“一次 Actor 执行只处理一个已排队 Batch”造成的。
更直接的约束是 Session Pending 在发送时最多只有一条，而且同步 Flush
几乎每条消息都会发生。

## 候选结果与拒绝理由

候选曾在本地临时提交
`7ed9bc4 perf: execute bounded egress batches per shard turn`，实现：

- 单次执行最多 4 个数据 Batch；
- 250 µs 数据预算；
- FlushPending、Stopping、Pending 为空时退出；
- 每轮先处理控制帧；
- 预算耗尽但有数据时只续排一次。

48 个定向正确性测试和 24 个分配哨兵通过。WSL 快速格结果：

| 指标 | 基线诊断轮 | 候选 | 变化 |
|---|---:|---:|---:|
| 投递率 | 1335.6/s | 1314.1/s | -1.61% |
| CPU ms/1000 投递 | 57.5 | 54.5 | -5.22% |
| Data Batch | 22000 | 22000 | 0% |
| Batch messages | 22000 | 22000 | 0% |
| Drain/Batch | 1.019 | 1.019 | 0% |
| Batch p50/p95/p99 | 1/1/1 | 1/1/1 | 0% |

候选吞吐低于基线，CPU 改善不足 `10%`，最大 Batch 仍为 `1`，
Drain/Batch 没有下降。按计划立即淘汰，不运行五轮 A/B。详细失败记录见
`perf/baseline/wsl-local-egress-batch-rejection-2026-11-29.md`。

## 后续准入

以下方向没有被本实验证明，因此不得直接实施：

- Shard-local Ready Ring；
- per-session credit；
- control-first round robin 的进一步调度重构；
- Shard Egress Multiplexer；
- 重新引入统一 Connection Writer。

下一轮若要继续性能工作，必须先在新计划中回答并测量：

1. Session Pending 为什么在 Egress 读取时通常只有一条；
2. 每消息同步 Flush 是否是主要 CPU/尾延迟成本；
3. 能否在不引入固定等待、不扩大 Batch 常量、不破坏单连接写者所有权
   的前提下减少 Flush；
4. 任何改动能否在固定 WSL 分核 A/B 中改善至少一个主指标 `10%`，
   同时保护格回退不超过 `5%`。

在得到新的独立证据前，当前 Egress 架构保持不变。

## 完整门禁

以下门禁全部通过：

```text
locked restore
Release all-solution build
broker coverage: 846 tests
dashboard coverage: 24 tests
benchmark tests: 71 tests
allocation sentinels: 24 tests
dotnet format --verify-no-changes
NuGet four-package build and external consumer builds
vulnerable package scan
deprecated package scan
```

Coverage:

| Package | Line | Branch |
|---|---:|---:|
| MqttZero | 88.95% | 78.01% |
| MqttZero.Server | 87.09% | 77.02% |
| MqttZero.AspNetCore | 95.50% | 89.29% |
| MqttZero.AspNetCore.Dashboard | 90.01% | 85.18% |

## 原始数据

```text
artifacts/emqtt-bench-wsl/wsl-affinity-unpinned/
artifacts/emqtt-bench-wsl/wsl-affinity-split/
artifacts/emqtt-bench-wsl/wsl-affinity-unpinned-5/
artifacts/emqtt-bench-wsl/wsl-egress-baseline/
artifacts/emqtt-bench-wsl/wsl-egress-latency-baseline/
artifacts/emqtt-bench-wsl/wsl-egress-large-guard/
artifacts/emqtt-bench-wsl/wsl-egress-large-guard-5/
artifacts/emqtt-bench-wsl/wsl-egress-single-guard/
artifacts/emqtt-bench-wsl/wsl-egress-baseline-diagnostic/
artifacts/emqtt-bench-wsl/wsl-multibatch-quick/
```

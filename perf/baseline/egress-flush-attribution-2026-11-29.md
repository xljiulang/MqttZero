# MQTTZero Egress Flush 成本归因（2026-11-29）

## 结论

PUBLISH 编码与 Flush 确实占 Egress 输出的主要耗时，但将两者合并到同一个连接写门没有通过
Linux 吞吐门禁，因此生产实现已删除：

```text
test: require single write gate publish flush  d00aa81 (已移除)
perf: combine publish write and flush          4a70a58 (已移除)
```

本轮保留的是 internal 诊断、CPU trace runner、基线数据和失败证据。

## 归因实现

新增诊断：

- 同步 Flush 耗时 p50/p95/p99、总计和最大值；
- 异步 Flush 耗时 p50/p95/p99、总计和最大值；
- 完整 PUBLISH 输出路径耗时；
- 同一 Session 的 Pending 到达间隔；
- 入队与 Signal 时的 Pending 队列深度分布；
- `TotalEgressDrainTicks` / `MaxEgressDrainTicks`。

诊断关闭时不读取时钟、不更新直方图；内部诊断和分配哨兵全部通过。

## WSL 归因基线

Campaign：

```text
artifacts/emqtt-bench-wsl/wsl-flush-attribution-drain-timing/
artifacts/emqtt-bench-wsl/wsl-flush-attribution-baseline-trace/
```

有效单轮关键值：

```text
Egress Drain Count:                 22424
Total Egress Drain Ticks:      141276743
Total Egress Output Ticks:      74811196
Output / Egress Drain:             52.95%
Synchronous Flush Count:           21906
Total Synchronous Flush Ticks:  11935418
Egress Output p99:                   10 us
Pending Arrival Gap p50:          73361 us
Pending Enqueue Depth p50:             1
Pending Signal Depth p50:              1
```

WSL `dotnet-sampled-thread-time` trace 主要时间在等待状态；前 50 名中没有 Flush 或写门等待热点。
由于输出路径仍占 Egress Drain 的 `52.95%`，按计划继续实现单写门候选。

## WSL 候选结果

基线提交：`c80eb1d`。候选提交：`4a70a58`。

| 指标 | 基线中位数 | 候选中位数 | 变化 |
|---|---:|---:|---:|
| 吞吐 | 1320.6/s | 1332.0/s | +0.9% |
| CPU / 1000 投递 | 59.0 ms | 53.5 ms | -9.3% |
| 正常 p95 | 95 ms | 86 ms | -9.5% |
| 正常 p99 | 104 ms | 91 ms | -12.5% |

WSL 候选满足主指标 `3%` 改善和保护门禁。正常延迟第 3 轮首次尝试出现一次自动重试，
原始 attempt 目录完整保留。

## Linux 正式结果

Linux 开发服务器吞吐：

| Broker | 基线中位数 | 候选中位数 | 候选变化 |
|---|---:|---:|---:|
| MQTTZero | 10412.9/s | 10098.5/s | -3.0% |
| MQTTnet | 10219.7/s | 11662.3/s | 对照波动 |

候选相对 MQTTnet：

```text
throughput ratio: 0.866
p95 ratio:        1.226
p99 ratio:        1.243
```

候选相对 MQTTZero 基线：

```text
throughput:      0.970x
CPU/1000:       41.5 -> 42.5 ms (worse)
p95:            818 -> 744 ms (better, but latencyComplete=false)
p99:            836 -> 762 ms (better, but latencyComplete=false)
```

正常延迟候选格达到 `p99 9 ms` 对 MQTTnet `10 ms`，但吞吐核心格明显失败。根据计划，
不能以未完整覆盖的积压 p95/p99 掩盖吞吐回退。

## WSL 2/4/8 核扩展复核

为验证单写门候选是否只适合更多 CPU，在同一 WSL 8 vCPU 环境中使用 `taskset`
模拟 2、4、8 核。基线程序集来自 `83dd3b5`，候选程序集来自 `4a70a58`，
共同 Driver 来自 `b265220`。

固定条件：

- QoS 1、100 订阅者、8 KiB、50 条测量消息、5 条预热消息；
- Broker 与 eMQTT-Bench 客户端使用同一 CPU 集合；
- 2 核为 `0-1`，4 核为 `0-3`，8 核为 `0-7`；
- Event Loop Shard 数和 IO Queue 数均显式设置为对应核数；
- 未限速吞吐档，按基线与候选交替顺序执行；
- 三轮后若任一方离散度超过 10%，补齐到五轮；
- 停用 Dashboard、内存探针和 Fanout 诊断，Server GC、Concurrent GC、TieredPGO 开启。

有效配对轮中位数：

| 核数 | 基线投递率 | 候选投递率 | 候选/基线 | 候选中位数胜/负 | Broker CPU/1000 比值 | p95 比值 | p99 比值 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | 1225.406/s | 1246.185/s | 1.0170x | 3/2 | 0.9750x | 1.2821x | 1.1705x |
| 4 | 1220.948/s | 1158.866/s | 0.9492x | 0/5 | 0.9512x | 1.0909x | 1.0091x |
| 8 | 1269.155/s | 1202.090/s | 0.9472x | 1/3 | 0.9667x | 1.0347x | 1.0376x |

说明：

- p95/p99 来自未限速吞吐档，是积压完成时间诊断，不是正式的限速延迟门禁。
- 8 核基线第 5 轮两次遇到 eMQTT-Bench 订阅连接被关闭，均只有 98/99 个订阅成功。
  两次无效 attempt 均保留；8 核只使用第 1-4 轮有效配对。
- 8 核第 2 轮首次也出现过订阅连接关闭，按规则重跑后有效。
- 2 核候选中位数吞吐虽高约 1.7%，但单轮方向为 3 胜 2 负，且积压 p95/p99 明显更差。
- 4 核候选五轮全部低于同一轮基线，8 核有效配对四轮中三轮更低。

因此，没有证据支持“单写门候选适合多核、只是不利于少核”的假设。候选在 4/8 核没有
形成扩展收益，反而出现稳定的吞吐回退；2 核也只是噪声范围内的轻微改善。

原始结果：

```text
artifacts/core-scaling/results/emqtt/ab-20261129-130620/
```

## CPU Trace

`dotnet-trace 10.0.750501` 已安装到 WSL 和 Linux 开发服务器。

- WSL/Linux 方法级报告使用 `dotnet-sampled-thread-time`。
- Linux `collect-linux --profile cpu-sampling` 成功采集内核事件，但该运行环境未导出 .NET 栈，
  只用于验证 privileged runner 路径。
- 方法级报告中 Flush、`BeginFlush` 和 `EnterWriteAsync` 均不在热点顶部；大部分样本是
  ThreadPool/管道等待。

Trace 文件位于各 campaign 的 Broker attempt 目录：

```text
broker-cpu.nettrace
broker-cpu-trace-top50.txt
broker-cpu-trace.log
broker-cpu-trace-report.log
```

## 最终决定

单写门候选不保留，不进入 500 / 64 KiB 和单订阅保护格，不合并 `master`。

结果表明：

1. 输出路径是 Egress 的重要工作量，但连接写门获取不是当前主要 CPU 热点。
2. 把编码和 Flush 锁在同一个写门内会延迟控制包和后续调度，Linux 上出现吞吐回退。
3. 核数扩展复核同样未支持该候选；4/8 核没有随核数增加而改善。
4. 下一步不应继续把 Flush 与编码合并；若继续优化，应先以方法级 CPU 数据和跨层调度为证据，
   重新设计实验。

## 原始数据

```text
artifacts/emqtt-bench-wsl/wsl-flush-attribution-baseline/
artifacts/emqtt-bench-wsl/wsl-flush-attribution-baseline-trace/
artifacts/emqtt-bench-wsl/wsl-flush-attribution-drain-timing/
artifacts/emqtt-bench-wsl/wsl-writegate-baseline-throughput/
artifacts/emqtt-bench-wsl/wsl-writegate-baseline-latency/
artifacts/emqtt-bench-wsl/wsl-writegate-candidate-throughput/
artifacts/emqtt-bench-wsl/wsl-writegate-candidate-latency/
artifacts/emqtt-bench/linux-flush-attribution-baseline/
artifacts/emqtt-bench/linux-flush-attribution-baseline-trace/
artifacts/emqtt-bench/linux-flush-attribution-sampled-trace-retry/
artifacts/emqtt-bench/linux-writegate-baseline-throughput/
artifacts/emqtt-bench/linux-writegate-candidate-throughput/
artifacts/emqtt-bench/linux-writegate-candidate-latency/
```

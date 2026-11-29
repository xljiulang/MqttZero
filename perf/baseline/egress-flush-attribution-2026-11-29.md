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
3. 下一步不应继续把 Flush 与编码合并；若继续优化，应先以方法级 CPU 数据和跨层调度为证据，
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

# Kestrel Shared 风格缓冲池本地冒烟（2026-12-05）

## 环境

- 分支：`perf/kestrel-shared-style-pool`
- 配置：Release，.NET 10
- 主机：Windows，12 个逻辑处理器
- 默认池配置：`MaxBufferSizeBytes=64 KiB`
- Partition：12
- 每 Partition：32 块
- 每个线程每个尺寸：1 个 TLS 快槽

## 微基准

命令：

```powershell
dotnet MqttZero.BrokerBenchmarks.dll pool `
  --payload 8192 `
  --iterations 2000000 `
  --warmup 200000 `
  --threads 1 `
  --rounds 5
```

结果：

| Payload | Threads | 自建池 ns/op | Shared ns/op | 吞吐比 | 自建分配 | Shared 分配 |
|---|---:|---:|---:|---:|---:|---:|
| 1 KiB | 1 | 4.32 | 6.13 | 1.421x | 0 B | 0 B |
| 8 KiB | 1 | 6.02 | 6.37 | 1.058x | 0 B | 0 B |
| 64 KiB | 1 | 5.70 | 6.06 | 1.063x | 0 B | 0 B |
| 8 KiB | 12 | 12.89 | 12.74 | 0.988x | 0 B | 0 B |

所有预热后路径均为 `0 B/op`，并通过当前 `0.97x` 吞吐门槛。

BenchmarkDotNet 结果（`ShortRun`，InProcess，3 次迭代）：

| 操作 | 1 KiB | 8 KiB | 64 KiB | 分配 |
|---|---:|---:|---:|---:|
| `MqttZeroKestrelBlockMemoryPool` | 4.686 ns | 4.703 ns | 4.643 ns | 0 B/op |
| `MemoryPool<byte>.Shared` | 7.536 ns | 7.607 ns | 7.639 ns | 24 B/op |

BenchmarkDotNet 显示，经过线程缓存和 Owner 快路径优化后，自建
`MemoryPool` 的 Rent/Dispose 热路径在当前主机上约为 Shared 的 `1.6x`
吞吐，并保持零分配。

## 端到端冒烟

使用同一 Broker 程序集比较 Kestrel 默认 MemoryPool 与新自建池：

```text
QoS 1 / 100 订阅 / 8 KiB
1 publisher
5 秒预热，10 秒测量，3 轮交替
```

| 指标 | 默认 Kestrel | 新自建池 | 比值 |
|---|---:|---:|---:|
| 端到端吞吐 | 87.53 msg/s | 87.33 msg/s | 0.998x |
| 交付 p99 | 18.43 ms | 17.92 ms | 0.972x |
| Broker 峰值 RSS 中位数 | 66.69 MB | 69.77 MB | 1.046x |

三轮零失败、零缺失、零重复、零乱序。吞吐在开发机短窗口内基本持平，
满足 `>=0.97x` 目标；p99 和 RSS 满足 `<=1.05x` 目标。

## 结论

当前单线程 TLS 快路径已经不低于 `ArrayPool<byte>.Shared`。多线程固定尺寸
Rent/Return 与 Shared 接近，但受线程调度和主机频率影响，需要使用足够样本和
多轮中位数判定。该结果是本机开发级冒烟，不替代 Instabox 端到端 A/B。

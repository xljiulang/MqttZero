# Kestrel 固定 8 KiB Buffer Pool 验证（2026-12-03）

## 结论

在 `perf/kestrel-span-buffer-pool` 上，把 scalable 8 KiB transport pool 收敛为
单一固定 8 KiB 块，并把空闲缓存默认值定为 `32 MiB`（4096 个块）。

最终候选通过目标格、保护格、内存和相对 `master@cc9b7ee` 的门禁：

| 对照 | 吞吐变化 | 交付 p99 比 | CPU/1000 投递比 | 峰值 RSS 比 | 结论 |
|---|---:|---:|---:|---:|---|
| 默认 Kestrel → fixed 32 MiB | +3.9% | 0.960 | 0.94 | 1.011 | 通过 |
| scalable 8 KiB → fixed 32 MiB | -1.4% | 0.925 | 1.01 | 0.977 | 通过 |
| `master@cc9b7ee` → fixed 32 MiB | +1.9% | 1.046 | 1.05 | 0.748 | 通过 |

所有 A/B 轮次均零失败、零缺失、零重复、零序号回退。

## 为什么选择 32 MiB

先测试固定 `64 MiB` 缓存，对 scalable 8 KiB 的吞吐为 `+0.8%`，但交付
p99 比值为 `1.125`，超过 2% 回退门禁。按计划复测 `32 MiB`：

| 对照 | 吞吐 | 交付 p99 比 | 结果 |
|---|---:|---:|---|
| scalable → fixed 64 MiB | +0.8% | 1.125 | 淘汰 |
| scalable → fixed 32 MiB | -1.4% | 0.925 | 保留 |

因此公开默认值随性能证据收敛为 32 MiB，而不是最初的 64 MiB。

## 目标格

工作负载：QoS 1、100 订阅、64 KiB、1 publisher、5 秒预热、20 秒测量、
三轮交替。

| 指标 | 默认 Kestrel | fixed 32 MiB | 比值 |
|---|---:|---:|---:|
| 端到端吞吐 | 202.13 msg/s | 209.98 msg/s | 1.039x |
| 发布 p95 | 5,808 µs | 5,484 µs | 0.940 |
| 发布 p99 | 7,729 µs | 7,060 µs | 0.910 |
| 交付 p95 | 7,655 µs | 7,374 µs | 0.960 |
| 交付 p99 | 11,511 µs | 11,048 µs | 0.960 |
| Broker CPU / 1000 投递 | 75.22 ms | 70.35 ms | 0.94 |
| Broker 峰值 RSS | 118.12 MB | 119.38 MB | 1.011 |

相对 `master@cc9b7ee`：

| 指标 | master | fixed 32 MiB | 比值 |
|---|---:|---:|---:|
| 端到端吞吐 | 205.90 msg/s | 209.77 msg/s | 1.019x |
| 交付 p95 | 6,829 µs | 7,166 µs | 1.05 |
| 交付 p99 | 9,852 µs | 10,303 µs | 1.046 |

最终门禁要求吞吐 `>=0.97x`、交付 p99 `<=1.10x`；吞吐与 p99 均通过。
RSS 比值 `0.748` 来自同时恢复的历史 `GetSpan(0)` 分块写路径。

## 保护格

以下对照均为 scalable 8 KiB → fixed 32 MiB，三轮：

| 格 | 吞吐变化 | 发布 p95 比 | 发布 p99 比 | 交付 p95 比 | 交付 p99 比 | 结果 |
|---|---:|---:|---:|---:|---:|---|
| QoS1 / 1 / 64 KiB | +0.7% | 0.98 | 1.00 | 0.99 | 0.99 | 通过 |
| QoS1 / 100 / 32 B | -0.9% | 1.02 | 1.03 | 1.01 | 1.02 | 通过 |

两格吞吐与 p99 回退均低于 5%。

## 500 订阅内存

工作负载：QoS1、500 订阅、64 KiB、每波 100 条、3 波。

| 配置 | 峰值托管堆中位数 | Broker 峰值 RSS 中位数 | Broker Buffer Committed 中位数 |
|---|---:|---:|---:|
| 默认 Kestrel | 96.17 MB | 194.45 MB | 652,544 B |
| scalable 8 KiB | 88.60 MB | 186.94 MB | 652,544 B |
| fixed 32 MiB | 76.05 MB | 187.14 MB | 521,472 B |

fixed 相对 scalable 的峰值托管堆下降约 `14.2%`，峰值 RSS 回退约
`0.1%`，Broker buffer commitment 下降约 `20.1%`，达到至少一项主内存指标
改善 3%、其他指标回退不超过 2% 的门槛。

## 实现

```text
MqttZeroKestrelMemoryPoolFactory
  └─ singleton fixed 8 KiB BlockBufferPool
       ├─ [ThreadStatic] one block per thread
       └─ fixed-capacity LIFO BlockBufferBucket

Create()
  └─ BlockMemoryPool
       ├─ local fixed-capacity BlockOwnerPool
       └─ shared BlockBufferPool
```

- `Rent(-1)`、`Rent(0)`、1 B 至 8192 B 返回完整 8 KiB pinned 块。
- 超过 8192 B 使用 `ArrayPool<byte>.Shared`，不抛大小异常。
- `MaxBufferSize=8192`，但允许更大的 Kestrel 请求。
- BufferBucket、OwnerPool 均固定容量、LIFO、`SpinLock`，满后丢弃对象而不扩容。
- Owner 对象在 wrapper 内复用；幂等 Dispose，固定块和 fallback 交叉归还不会串池。
- Factory 为进程生命周期，不参与 Host Stop 清理；各 wrapper 共享一个 BufferPool。
- `MqttZeroBufferPool` 恢复为 Broker 专用，不被 transport 引用。

公开配置：

```csharp
public sealed class MqttZeroKestrelMemoryPoolOptions
{
    public long IdleCacheCapacityBytes { get; set; } =
        32L * 1024 * 1024;
}

IMqttZeroBuilder ConfigureKestrelMemoryPool(
    this IMqttZeroBuilder builder,
    Action<MqttZeroKestrelMemoryPoolOptions>? configure);
```

`AddMqttZero` 默认替换整个 Host 的 Kestrel `IMemoryPoolFactory<byte>`；
MQTT、WebSocket、Dashboard 和普通 HTTP 端点共享这一预算。因此它不是
MQTT-only 设置。

> 说明：同一未发布周期内，该选项在块大小扫描中被拆分并更名为
> `BlockSizeBytes`（默认 8 KiB）与 `MaxCachedBlockCount`（默认 4096），
> 字节数改为派生值；本文保留当时的 API 形态作为实验记录，新写法见
> [`linux-dev-kestrel-block-size-2026-12-03.md`](linux-dev-kestrel-block-size-2026-12-03.md)。

## 主机与命令

| 项目 | 值 |
|---|---|
| Host ID | `linux-dev-2vcpu` |
| CPU | AMD EPYC 7K62，2 vCPU |
| 内存 | 3.6 GiB |
| OS | Ubuntu 24.04 |
| .NET | 10.0.115 |
| eMQTT-Bench | 0.6.4 |
| FD limit | 1,048,576 |
| 基线 | `master@cc9b7ee` |
| scalable 对照 | `4b6623c` |
| fixed 候选 | `95216dd` |
| 性质 | 开发级证据，不作为正式容量声明 |

目标格命令：

```bash
dotnet MqttZero.BrokerBenchmarks.dll ab \
  --baseline-broker MqttZero.BrokerBenchmarks.dll \
  --candidate-broker MqttZero.BrokerBenchmarks.dll \
  --baseline-kestrel-memory-pool false \
  --candidate-kestrel-memory-pool true \
  --candidate-kestrel-cache-bytes 33554432 \
  --qos 1 --subscribers 100 --payload 65536 --publishers 1 \
  --warmup 5 --seconds 20 --rounds 3 --max-pending 1024
```

内存命令：

```bash
dotnet MqttZero.BrokerBenchmarks.dll memory \
  --broker-assembly MqttZero.BrokerBenchmarks.dll \
  --kestrel-memory-pool true --kestrel-cache-bytes 33554432 \
  --qos 1 --subscribers 500 --payload 65536 \
  --messages 100 --waves 3 --memory-probe-ms 100
```

## 原始数据

```text
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/host.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/host-after.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/default-vs-fixed-q1-s100-p64k.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/default-vs-fixed32-q1-s100-p64k.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/scalable-vs-fixed-q1-s100-p64k.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/scalable-vs-fixed32-q1-s100-p64k.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/master-vs-fixed32-q1-s100-p64k.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/scalable-vs-fixed32-q1-s1-p64k.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/scalable-vs-fixed32-q1-s100-p32.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/memory-default-q1-s500-p64k.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/memory-scalable-q1-s500-p64k.json
artifacts/kestrel-fixed-pool/kestrel-fixed-pool-2026-12-03/results/memory-fixed32-q1-s500-p64k.json
```

远程 campaign 已清理 source、publish、tar 和 NuGet HTTP cache，只保留 results 与
主机构建前后指纹；测试结束时没有遗留 Broker、client 或 sampler 进程。

## 全量门禁

- 核心测试：902/902。
- Broker Benchmark 测试：99/99。
- Dashboard .NET 测试：24/24。
- Release 全解决构建：0 warning，0 error。
- `dotnet format --verify-no-changes --no-restore`：通过。
- Benchmark smoke：通过。
- 文档链接：47 个目标、160 个文件通过。
- NuGet 四个包：通过；两个仓库外消费者构建通过。
- 漏洞扫描与弃用扫描：全部项目无发现。
- Dashboard/Vue：按计划未运行。

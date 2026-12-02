# Kestrel `GetSpan(0)` 与共享 ByteArrayPool 验证（2026-12-02）

> 后续 fixed 8 KiB / 32 MiB 选择见
> [`linux-dev-kestrel-fixed-buffer-pool-2026-12-03.md`](linux-dev-kestrel-fixed-buffer-pool-2026-12-03.md)。
> 本文保留 scalable 8 KiB 阶段的历史结果，不覆盖原始数据。

## 结论

从 `master@cc9b7ee` 创建 `perf/kestrel-span-buffer-pool`，恢复历史
`AllowPacketFragmentation=true` 时由 Kestrel 选择 Pipe Span 的约束，并最终
默认启用每个 Host 共享一个 8 KiB ByteArrayPool。

最终候选满足相对 `master` 的目标门禁：

| 指标 | 结果 | 门禁 |
|---|---:|---:|
| `QoS1 / 100 / 64 KiB` 吞吐 | 0.988x | >= 0.97x |
| 同格交付 p99 | 0.950x | <= 1.10x |
| `QoS1 / 1 / 64 KiB` 吞吐 / p99 | 1.070x / 0.981x | 回退 <= 5% |
| `QoS1 / 100 / 32 B` 吞吐 / p99 | 0.997x / 1.007x | 回退 <= 5% |

5 秒预热、20 秒测量、交替三轮。所有单元格均为零失败、零缺失、零重复、
零序号回退。

## 历史依据

历史约束来自 `e2fa03c perf: let kestrel choose pipe spans`：

- PUBLISH payload 使用 `PipeWriter.GetSpan()` 返回的 Span 逐块写入；
- 回归测试拒绝 payload 路径的 positive size hint；
- `perf/baseline/broker-phase2-nonblocking-2026-11-25.md` 记录该路径消除了
  约 `97.75%` 的采样分配。

后续重构丢失了 `WriteMemory`，重新产生 payload 大小驱动的 Span 请求。本分支
恢复了历史实现，并补回 8 KiB、64 KiB 和多段 payload 测试。

## 最终池结构

```text
MqttZeroKestrelMemoryPoolFactory
  └─ 单例 MqttZeroKestrelByteArrayPool
       └─ 单例 MqttZeroKestrelByteArrayBucket

每次 Create()
  └─ MqttZeroKestrelBlockMemoryPool
       └─ 本地 scalable Block owner 栈
```

- Factory 只创建一个 ByteArrayPool，所有 Kestrel IOQueue wrapper 共享。
- ByteArrayPool 使用 `ThreadLocal<Slot>(trackAllValues: true)`，每线程缓存
  一个数组；Host Stop 可遍历清空全部线程槽。
- ByteArrayBucket 使用 scalable LIFO 引用数组、`SpinLock` 和容量倍增。
- 数组使用 `GC.AllocateUninitializedArray<byte>(..., pinned: true)`。
- Kestrel transport 不设置额外内存上限，没有预算 CAS、fallback 或
  `ArrayPool<byte>.Shared` 回退。
- 所有缓存结构均不使用 `ConcurrentQueue`。
- 自定义池通过 internal AppContext 开关默认启用，可显式关闭用于 A/B。

## 内存结果

`QoS1 / 500 / 64 KiB`，100 条发布、500 个订阅者、3 个波次。

默认 Kestrel + GetSpan(0)：

| 指标 | 结果 |
|---|---:|
| 峰值 RSS 中位数 | 181.46 MB |
| 峰值托管堆中位数 | 78.29 MB |
| 每投递托管分配 | 1,016.76 B |

共享 8 KiB ByteArrayPool 两组三波结果：

| 指标 | 第一组 | 第二组 | 平均 |
|---|---:|---:|---:|
| 峰值 RSS 中位数 | 185.20 MB | 182.20 MB | 183.70 MB |
| 峰值托管堆中位数 | 87.53 MB | 82.91 MB | 85.22 MB |
| 每投递托管分配 | 779.14 B | 797.35 B | 788.25 B |

相对默认 Kestrel，RSS 回退约 `1.2%`，在 2% 限制内；每投递分配下降约
`22.5%`。相比未恢复 `GetSpan(0)` 的 master，峰值 RSS 中位数从约
`207.84 MB` 降至约 `183.70 MB`，下降约 `11.6%`。

## 4 KiB 与 8 KiB

相同 `GetSpan(0)` 代码下直接比较自定义池与默认 Kestrel：

| 块大小 | 吞吐变化 | p99 比 | 结论 |
|---|---:|---:|---|
| 4 KiB | 0.997x | 1.165x | 淘汰 |
| 8 KiB | 1.036x | 0.994x | 保留为默认 |

8 KiB 块将 64 KiB payload 的 Span 写入次数从约 16 次降至约 8 次，恢复了
分块写入带来的吞吐损失。

## 实现与提交

| 项目 | 值 |
|---|---|
| 主机 | Linux 开发服务器，2 vCPU |
| CPU | AMD EPYC 7K62 |
| OS | Ubuntu 24.04 |
| Runtime | .NET 10.0.15 |
| 基线 | `cc9b7ee` |
| GetSpan(0) | `69402b4` |
| 共享 ByteArrayPool | `30fbb7f` |
| 默认启用 | `fb42ab9` |

主要提交：

- `test: restore kestrel chosen publish spans`
- `perf: restore kestrel chosen publish spans`
- `test: require shared kestrel byte array pool`
- `refactor: share one byte array pool per kestrel factory`
- `perf: use scalable Kestrel byte array buckets`
- `perf: use eight kibibyte kestrel blocks`
- `feat: enable shared kestrel byte array pool by default`

## 原始数据

```text
artifacts/broker-ab/kestrel-span-buffer-pool-2026-12-02/ab-q1-s100-p64k.json
artifacts/broker-ab/kestrel-span-buffer-pool-2026-12-02/final-ab-q1-s100-p64k.json
artifacts/broker-ab/kestrel-span-buffer-pool-2026-12-02/final-ab-q1-s1-p64k.json
artifacts/broker-ab/kestrel-span-buffer-pool-2026-12-02/final-ab-q1-s100-p32.json
artifacts/broker-ab/kestrel-span-buffer-pool-2026-12-02/memory-candidate-q1-s500-p64k.json
artifacts/broker-ab/kestrel-span-buffer-pool-2026-12-02/memory-shared8k-q1-s500-p64k.json
artifacts/broker-ab/kestrel-span-buffer-pool-2026-12-02/memory-shared8k-2-q1-s500-p64k.json
```

## 全量门禁

- Release 全解决构建：0 warning，0 error。
- 核心测试：884/884。
- Broker Benchmark 测试：99/99。
- 分配哨兵：25/25。
- Benchmark smoke：通过。
- Dashboard .NET 测试：24/24。
- `dotnet format --verify-no-changes --no-restore`：通过。
- 文档链接：46 个目标、159 个文件通过。
- NuGet 四个包、两个仓库外消费者：通过。
- 漏洞扫描：无发现。
- 弃用扫描：产品与 Benchmark 项目无发现；测试项目存在
  `Microsoft.Testing.Platform 2.5.2` 系列的既有 transitive Legacy 标记。
- Dashboard/Vue：未运行。

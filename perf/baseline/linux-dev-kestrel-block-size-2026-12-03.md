# Kestrel 传输块大小扫描（2026-12-03）

> 上级索引：[Performance baselines](README.md)

## 结论

在 `perf/kestrel-block-size` 上把 Kestrel Block 大小做成可配置项，并用同一进程外
A/B 比较 8 / 16 / 32 KiB。**没有采用更大块**：

- 16 KiB 稳定带来约 `+2.2%` 吞吐，但低于 `+3%` 的换默认门槛；
- 交付 p99 的改善只在其中一臂出现（`0.910`），另一臂为 `1.000`，属轮次噪声；
- 500 订阅 / 64 KiB 的峰值托管堆 `+6.7%`、峰值工作集 `+5.5%`，超过 `+5%` 内存门槛；
- 32 KiB 吞吐几乎不变（`+0.3%`），没有兑换价值。

因此默认块大小保持 8 KiB，`MqttZeroKestrelMemoryPoolOptions.BlockSizeBytes`
作为文档化旋钮保留，供不同报文尺寸的部署自行调优。

## 环境与口径

| 项目 | 值 |
|---|---|
| 主机 | linux-dev，2 vCPU（AMD EPYC 7K62） |
| OS / 运行时 | Ubuntu 24.04，.NET 10.0.115 |
| 客户端 | Raw MQTT 5 Client（`ab` 模式，进程外） |
| 基线 | `master@f61fe60` + 本分支块大小旋钮 |
| 主格 | QoS 1，1 publisher，100 订阅，64 KiB，5 s 预热 + 20 s 测量，3 轮交替 |
| 保护格 | QoS 1 / 100 / 8 KiB；QoS 1 / 1 / 32 B，同口径 |
| 内存 | QoS 1，500 订阅，64 KiB，每波 100 条 × 3 波，`memory-probe-ms 100` |
| 性质 | 开发级证据，不作为容量声明 |

所有臂默认把保留缓存固定为 `32 MiB`，因此块数随块大小变化
（8 KiB = 4096、16 KiB = 2048、32 KiB = 1024）；额外增加一臂
`16 KiB × 4096 块`（64 MiB）用于分离"段数变少"和"缓存块数变少"。

## 主格结果

三轮中位数，baseline 固定 8 KiB × 4096 块（32 MiB）：

| 对照 | 吞吐 | 吞吐变化 | 发布 p99 比 | 交付 p99 比 |
|---|---:|---:|---:|---:|
| 16 KiB × 2048 块（32 MiB） | 209.4 → 214.0 msg/s | +2.17% | 0.928 | **0.910** |
| 16 KiB × 4096 块（64 MiB） | 211.2 → 215.9 msg/s | +2.21% | 0.924 | 1.000 |
| 32 KiB × 1024 块（32 MiB） | 210.3 → 210.9 msg/s | +0.32% | 0.952 | 0.999 |

16 KiB 两臂的逐轮吞吐（baseline / candidate）：

| 轮 | 32 MiB 缓存 | 64 MiB 缓存 |
|---:|---|---|
| 1 | 201.2 / 214.0 | 201.9 / 214.4 |
| 2 | 209.4 / 210.0 | 211.2 / 215.9 |
| 3 | 213.3 / 217.1 | 211.5 / 216.9 |

吞吐在 3 轮中 2 轮领先、1 轮持平，方向一致；交付 p99 逐轮为
`9717 / 9004 / 10864` 对 `10676 / 10760 / 9889`，交替胜负，属噪声。
所有轮次失败、缺失、重复、序号回退均为 0。

## 保护格

16 KiB / 32 MiB 对 8 KiB / 32 MiB，三轮：

| 格 | 吞吐变化 | 发布 p99 比 | 交付 p99 比 | 结论 |
|---|---:|---:|---:|---|
| QoS 1 / 100 / 8 KiB | -0.16% | 0.997 | 0.996 | 无退化 |
| QoS 1 / 1 / 32 B | -1.42% | 1.036 | 1.025 | 在门禁内（≥0.97、≤1.03） |

## 500 订阅内存

QoS 1、500 订阅、64 KiB、每波 100 条 × 3 波：

| 配置 | 峰值托管堆 | 峰值工作集 | Broker Buffer Committed |
|---|---:|---:|---:|
| 8 KiB × 4096 块（32 MiB） | 71.5 MB | 168.3 MB | 652,544 B |
| 16 KiB × 2048 块（32 MiB） | 76.3 MB（+6.7%） | 177.5 MB（+5.5%） | 652,544 B |

16 KiB 让每条连接常驻的当前段变大，块数减半并不抵消这部分占用，因此内存
超出 `+5%` 门槛。

## 实现

- `MqttZeroKestrelMemoryPoolOptions.BlockSizeBytes`（默认 `8192`）与
  `MaxCachedBlockCount`（默认 `4096`）；块大小校验为 2 的幂且位于
  `[1024, 1048576]`，非法值在构造 `MqttZeroKestrelMemoryPoolFactory` 时抛
  `ArgumentOutOfRangeException`。缓存字节数由两个值派生，不单独配置。
- `MqttZeroKestrelBlockBufferBucket` / `MqttZeroKestrelBlockBufferPool` /
  `MqttZeroKestrelBlockOwnerPool` / `MqttZeroKestrelBlockMemoryPool` 由固定
  常量改为实例块大小：块池按配置分配 pinned 数组，`size > blockSize` 才回退
  `ArrayPool<byte>.Shared`，`MaxBufferSize` 返回配置值。
- 跨块大小的归还（例如 8 KiB 数组归入 16 KiB 池）会被丢弃，不会污染块池。
- 基准：`serve` / `memory` 增加 `--kestrel-block-bytes` 与
  `--kestrel-block-count`，`ab` 支持对应的 `--baseline-*` / `--candidate-*`
  变体；`BenchmarkKestrelMemoryPoolInfo` 同时报告块大小、块数与派生字节数。

## 命令

主格：

```bash
dotnet MqttZero.BrokerBenchmarks.dll ab \
  --baseline-broker MqttZero.BrokerBenchmarks.dll \
  --candidate-broker MqttZero.BrokerBenchmarks.dll \
  --baseline-kestrel-memory-pool true \
  --baseline-kestrel-block-count 4096 \
  --baseline-kestrel-block-bytes 8192 \
  --candidate-kestrel-memory-pool true \
  --candidate-kestrel-block-count 2048 \
  --candidate-kestrel-block-bytes 16384 \
  --qos 1 --subscribers 100 --payload 65536 --publishers 1 \
  --warmup 5 --seconds 20 --rounds 3 --max-pending 1024 \
  --min-gain-percent 0 --max-delivery-p99-regression-percent 5
```

内存：

```bash
dotnet MqttZero.BrokerBenchmarks.dll memory \
  --broker-assembly MqttZero.BrokerBenchmarks.dll \
  --kestrel-memory-pool true --kestrel-block-count 2048 \
  --kestrel-block-bytes 16384 \
  --qos 1 --subscribers 500 --payload 65536 \
  --messages 100 --waves 3 --memory-probe-ms 100
```

## 原始数据

```text
artifacts/kestrel-block-size/2026-12-03/arm16.json
artifacts/kestrel-block-size/2026-12-03/arm16c64.json
artifacts/kestrel-block-size/2026-12-03/arm32.json
artifacts/kestrel-block-size/2026-12-03/protect-100-8k.json
artifacts/kestrel-block-size/2026-12-03/protect-1-32b.json
artifacts/kestrel-block-size/2026-12-03/memory-8k.json
artifacts/kestrel-block-size/2026-12-03/memory-16k.json
```

远程 campaign 位于 linux-dev 的 `~/mqttzero-dev/block-size/`；测量期间
intercom 容器保持停止，结束后复核无遗留 Broker、客户端或采样进程。

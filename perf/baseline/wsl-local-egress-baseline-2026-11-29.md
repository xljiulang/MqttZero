# MQTTZero 本机 WSL Egress 基线（2026-11-29）

## 结论

本基线固定在本机 WSL2 开发环境，提交为
`e4a17aa871d06966f57a8e57f46beb635ca9d27b`。结果只用于同一
WSL 实例内的候选 A/B，不是容量、生产排名或跨机器结论。

- `QoS 1 / 100 / 8 KiB` 饱和吞吐中位数：
  MQTTZero `1322.3 delivery/s`，MQTTnet `1330.3 delivery/s`，
  比值 `0.994x`。
- 同格正常延迟中位数：
  MQTTZero p99 `99 ms`，MQTTnet p99 `107 ms`，
  比值 `0.925x`。
- `QoS 1 / 500 / 64 KiB` 五轮吞吐中位数：
  MQTTZero `342.2 delivery/s`，MQTTnet `339.6 delivery/s`，
  比值 `1.008x`。
- `QoS 1 / 1 / 64 KiB` 正常延迟：
  MQTTZero p99 `14 ms`，MQTTnet p99 `17 ms`，
  比值 `0.824x`。
- 诊断格显示当前 Egress 的主要形态仍是“一条消息、一批、一次同步
  Flush”：`22000` 个 Batch 全部为 `1` 条消息，`22000` 次 Flush
  全部同步完成，`FlushWaitCount=0`。

500 订阅大包格仍有明显的 WSL 建连和排空噪声。MQTTZero 五轮吞吐离散为
`14.29%`，因此该格只用于粗粒度保护，不应单独据此作代码结论。

## 主机与固定条件

`host.json` 和 `host-after.json` 一致：

```json
{
  "hostId": "wsl-local-8vcpu",
  "cpuModel": "12th Gen Intel(R) Core(TM) i5-12450H",
  "logicalCpuCount": 8,
  "memoryBytes": 8329527296,
  "os": "Ubuntu 22.04",
  "dotnetVersion": "10.0.115",
  "emqttVersion": "0.6.4",
  "fileDescriptorLimit": 10240
}
```

固定拓扑：

- Broker：`taskset -c 0-3`
- 客户端：`taskset -c 4-7`
- Kestrel、MQTT 5、MQTTnet Server 对照
- 默认 Egress Batch 参数
- `max-pending=1024`

亲和性校准中，未固定拓扑的五轮 MQTTZero 离散为 `16.59%`；分核三轮
MQTTZero/MQTTnet 离散分别为 `7.82%` 和 `7.12%`，因此后续 campaign
固定使用分核拓扑。

## 原始数据

原始结果保存在仓库外未纳入提交的工作目录：

```text
artifacts/emqtt-bench-wsl/wsl-egress-baseline/
artifacts/emqtt-bench-wsl/wsl-egress-latency-baseline/
artifacts/emqtt-bench-wsl/wsl-egress-large-guard/
artifacts/emqtt-bench-wsl/wsl-egress-large-guard-5/
artifacts/emqtt-bench-wsl/wsl-egress-single-guard/
artifacts/emqtt-bench-wsl/wsl-egress-baseline-diagnostic/
```

每个目录包含 `results/summary.json`、`results/summary.md`、
`results/runs.tsv`、逐轮 Broker/Client 资源采样、阶段时间和日志。

## 饱和吞吐基线

命令：

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 3 -StartPort 22100 `
  -Campaign wsl-egress-baseline
```

| Broker | 第 1 轮 | 第 2 轮 | 第 3 轮 | 中位数 | 离散 |
|---|---:|---:|---:|---:|---:|
| MQTTZero | 1330.90 | 1317.30 | 1322.30 | 1322.30 | 1.03% |
| MQTTnet | 1332.20 | 1330.30 | 1309.00 | 1330.30 | 1.74% |

中位数资源：

| Broker | p50/p95/p99 ms | Broker CPU ms | CPU ms/1000 投递 | 峰值 RSS MB |
|---|---:|---:|---:|---:|
| MQTTZero | 76/98/104 | 1140 | 57.0 | 86.7 |
| MQTTnet | 68/89/96 | 960 | 48.0 | 86.4 |

## 正常延迟基线

命令：

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode latency -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 3 -StartPort 22120 `
  -Campaign wsl-egress-latency-baseline
```

| Broker | 第 1 轮 p99 | 第 2 轮 p99 | 第 3 轮 p99 | 中位数 p99 |
|---|---:|---:|---:|---:|
| MQTTZero | 86 | 102 | 99 | 99 ms |
| MQTTnet | 119 | 107 | 98 | 107 ms |

三轮 QoE 覆盖率均为 `100%`。MQTTZero 中位数 CPU 为
`49.8 ms/1000 投递`，MQTTnet 为 `46.8 ms/1000 投递`。

## 500 订阅 64 KiB 保护格

命令：

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 500 -Payload 65536 `
  -Repetitions 5 -StartPort 22160 `
  -Campaign wsl-egress-large-guard-5
```

五轮正式值：

| Broker | 第 1 轮 | 第 2 轮 | 第 3 轮 | 第 4 轮 | 第 5 轮 | 中位数 | 离散 |
|---|---:|---:|---:|---:|---:|---:|---:|
| MQTTZero | 295.70 | 344.60 | 314.30 | 344.40 | 342.20 | 342.20 | 14.29% |
| MQTTnet | 342.20 | 320.30 | 339.70 | 328.70 | 339.60 | 339.60 | 6.45% |

每次正式尝试都收到 `50000/50000` 次投递。MQTTZero 第 4 轮和
MQTTnet 第 1 轮首次建连发生失败后被 runner 自动重跑；正式值来自
`attempt=2`。

中位数资源：

| Broker | Broker CPU ms | CPU ms/1000 投递 | 峰值 RSS MB |
|---|---:|---:|---:|
| MQTTZero | 7160 | 143.2 | 138.4 |
| MQTTnet | 5360 | 107.2 | 119.8 |

MQTTZero 的 QoE 覆盖率未在五轮中全部完整，因此该格 p99 只能记录为
积压诊断，不能作为正式延迟门禁。后续候选只要求该格吞吐回退不超过
`5%`。

较早的三轮 campaign 因 MQTTZero 离散 `14.87%` 扩展到五轮。其
MQTTZero 第 1 轮 `attempt=1` 曾因订阅仅达到 `492/500` 而超时并被
runner 自动重跑。

## 单订阅 64 KiB 保护格

命令：

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode latency -Qos 1 -Subscribers 1 -Payload 65536 `
  -Repetitions 1 -StartPort 22180 `
  -Campaign wsl-egress-single-guard
```

| Broker | 投递率 | p50 ms | p95 ms | p99 ms | 覆盖率 | CPU ms/1000 投递 |
|---|---:|---:|---:|---:|---:|---:|
| MQTTZero | 48.70 | 4 | 7 | 14 | 100% | 1700 |
| MQTTnet | 49.90 | 5 | 9 | 17 | 100% | 1260 |

## Egress 诊断基线

命令：

```powershell
$env:ENABLE_FANOUT_DIAGNOSTICS='1'
$env:ENABLE_MQTTZERO_MEMORY_PROBE='1'
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 1 -StartPort 22200 `
  -Campaign wsl-egress-baseline-diagnostic
```

该单轮完整投递 `20000/20000`，MQTTZero
`1335.6 delivery/s`，正常 p99 `82 ms`，QoE 覆盖率为 `99.845%`。

最终探针值：

| 指标 | 值 |
|---|---:|
| Egress Ready Wait p50/p95/p99 | 67 / 298 / 712 us |
| Egress Batch Messages p50/p95/p99 | 1 / 1 / 1 |
| Egress Drain Count | 22424 |
| Egress Data Batch Count | 22000 |
| Egress Batch Message Count | 22000 |
| Egress Flush Start Count | 22000 |
| Egress Synchronous Flush Count | 22000 |
| Flush Wait Count | 0 |
| Egress Scheduler Pass Count | 1169 |
| Egress Signal Without Pending | 21835 |
| Max Observed Pending Queue Depth | 1 |
| Max Observed Inflight Queue Depth | 1 |
| Buffer Rented/Cached/Committed Bytes | 0 / 75008 / 75008 |
| Final Managed Heap Bytes | 7883280 |
| Process Working Set Bytes | 104718336 |
| GC Gen2 Count | 0 |

因此当前每个 Session 的发送形态高度碎片化：
`Drain/Batch=1.019`、平均 `1.0` 条消息/Batch、
几乎每次 Batch 都同步 Flush。若连续多 Batch 实验不能显著降低这组
计数或改善延迟，就不能把收益归因于多 Batch 执行。

## 候选保护阈值

Task 6 候选使用以下开发级阈值：

- `QoS 1 / 100 / 8 KiB` 吞吐中位数不得低于 `1256.2 delivery/s`
  （基线的 `95%`）。
- 同格正常 p99 中位数不得高于 `103.95 ms`（基线的 `105%`）。
- `QoS 1 / 500 / 64 KiB` 吞吐中位数不得低于 `325.1 delivery/s`。
- `QoS 1 / 1 / 64 KiB` p99 不得高于 `14.7 ms`，投递率不得低于
  `46.3 delivery/s`。
- 必须至少改善吞吐、CPU/1000 投递或积压 p99 中的一项 `10%`，
  否则删除候选生产实现。

上述阈值只适用于本机 WSL 开发 A/B；500 订阅格的离散仍需随最终结果
一起报告。

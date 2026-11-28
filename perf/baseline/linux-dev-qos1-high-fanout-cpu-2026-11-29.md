# Linux 开发服务器 QoS1 高扇出 CPU 收尾结果

## 结论

Memory Store 关闭时的逐消息无效调用消除后，`QoS1 / 100 / 8 KiB`
饱和吞吐目标通过：

| 指标 | MQTTZero | MQTTnet | 比值 |
|---|---:|---:|---:|
| 吞吐 | 10219.0 delivery/s | 9869.1 | 1.035x |
| 积压 p95 | 744 ms | 656 ms | 1.134x |
| 积压 p99 | 747 ms | 673 ms | 1.110x |
| CPU / 1000 投递 | 7.5 ms | 6.6 ms | 1.136x |
| 峰值 RSS | 97.9 MB | 114.5 MB | 0.855x |

相比优化前的 CPU `8.7 ms / 1000 投递`，降低约 `13.8%`；积压 p99
从 `1.470x` 降到 `1.110x`。

正常限速延迟没有回退：

| 指标 | MQTTZero | MQTTnet | 比值 |
|---|---:|---:|---:|
| 吞吐 | 4617.4 delivery/s | 4625.3 | 0.998x |
| p95 | 7 ms | 7 ms | 1.000x |
| p99 | 10 ms | 11 ms | 0.909x |

## 环境

| 项目 | 值 |
|---|---|
| 主机 | `linux-dev-2vcpu` |
| CPU | AMD EPYC 7K62，2 vCPU |
| 内存 | 3904782336 B |
| 操作系统 | Ubuntu 24.04 |
| .NET SDK | 10.0.115 |
| eMQTT-Bench | 0.6.4 |
| Broker 对照 | MQTTnet Server |

结果仅为当前 2 vCPU 开发服务器上的开发级证据。

## Task 1：阶段归因

诊断命令：

```powershell
$env:MQTTZERO_SSH_CONFIG='D:/ssh/tencent/linux-dev.json'
$env:ENABLE_FANOUT_DIAGNOSTICS='1'
$env:ENABLE_MQTTZERO_MEMORY_PROBE='1'
pwsh -NoProfile -File eng/emqtt-bench/run-linux-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 1 -StartPort 21000 `
  -Campaign qos1-high-fanout-diagnostic
```

诊断证据：

| 指标 | 值 |
|---|---:|
| EgressDataBatchCount | 21,997 |
| EgressBatchMessageCount | 22,000 |
| 平均 Egress Batch | 1.00 条 |
| FlushWaitCount | 0 |
| EgressDrainCount | 51,623 |
| EgressReadyToExecuteCount | 51,623 |
| TotalEgressReadyToExecute | 8.55 s |
| MaxEgressReadyToExecute | 20.78 ms |
| TotalAcknowledgementCore | 43.3 ms |
| MaxAcknowledgementCore | 3.44 ms |
| MessageStoreFastPathCount | 44,000 |
| Broker CPU | 1100 ms |

ACK 核心处理约占总 Broker CPU 的 `3.9%`，低于计划规定的 `10%` 扩展阈值。
因此没有实施 PUBACK 批处理实验，保留现有 ACK Work 生命周期。

## Task 2：无 Store 快路径

实现：

- `MqttZeroSessionEgressServices` 在连接 Egress 创建时缓存
  `MessageStoreEnabled`。
- Store 关闭时，Egress 批次不再逐消息调用
  `TransitionQueuedToOutboundAsync`。
- Store 关闭时，PUBACK 不再调用 `DeleteMessageAsync`。
- Store 开启时，Transition、Delete、失败恢复和异常传播路径保持不变。

饱和档三轮：

| Run | Broker | delivery/s | p95 | p99 | Broker CPU |
|---:|---|---:|---:|---:|---:|
| 1 | MQTTZero | 10218.96 | 735 ms | 744 ms | 1030 ms |
| 1 | MQTTnet | 9691.79 | 714 ms | 728 ms | 660 ms |
| 2 | MQTTZero | 10229.94 | 928 ms | 969 ms | 750 ms |
| 2 | MQTTnet | 9869.07 | 613 ms | 632 ms | 600 ms |
| 3 | MQTTZero | 9848.97 | 744 ms | 747 ms | 750 ms |
| 3 | MQTTnet | 11369.04 | 656 ms | 673 ms | 660 ms |

## 正常延迟

三次正式延迟档：

| Run | Broker | p50 | p95 | p99 | QoE |
|---:|---|---:|---:|---:|---:|
| 1 | MQTTZero | 4 ms | 7 ms | 10 ms | 99% |
| 1 | MQTTnet | 4 ms | 8 ms | 11 ms | 100% |
| 2 | MQTTZero | 4 ms | 7 ms | 9 ms | 100% |
| 2 | MQTTnet | 4 ms | 7 ms | 11 ms | 100% |
| 3 | MQTTZero | 4 ms | 7 ms | 11 ms | 100% |
| 3 | MQTTnet | 4 ms | 7 ms | 10 ms | 100% |

## 保护格

### QoS1 / 500 / 64 KiB

MQTTnet 第三轮出现 `3177.4 delivery/s` 的异常低值，离散超过 30%，追加两轮。
五轮中位数：

| Broker | delivery/s | p95 | p99 | CPU / 1000 投递 | 峰值 RSS |
|---|---:|---:|---:|---:|---:|
| MQTTZero | 4246.4 | 10300 ms | 10703 ms | 61.8 ms | 174.7 MB |
| MQTTnet | 4145.9 | 10192 ms | 10619 ms | 58.8 ms | 192.3 MB |
| 比值 | 1.024x | 1.011x | 1.008x | 1.051x | 0.908x |

结果：吞吐高于 MQTTnet，p99 回退 `0.8%`，在 `5%` 保护线内。

### QoS1 / 1 / 64 KiB

| 指标 | MQTTZero | MQTTnet |
|---|---:|---:|
| delivery/s | 46.26 | 46.26 |
| p50 | 0 ms | 1 ms |
| p95 | 1 ms | 2 ms |
| p99 | 2 ms | 3 ms |

结果：通过。

## 验证

- 核心测试：`841/841`
- Broker Benchmark 测试：`71/71`
- 分配哨兵：`24/24`
- 覆盖率脚本：Broker `841/841`，Dashboard `24/24`，四项阈值 PASS
- Release 构建：0 warning，0 error
- 格式检查：通过
- NuGet 四包构建和仓库外消费者：通过
- 漏洞和弃用包扫描：无发现

## 原始结果

- `artifacts/emqtt-bench/qos1-high-fanout-diagnostic`
- `artifacts/emqtt-bench/qos1-no-store-fast-path`
- `artifacts/emqtt-bench/qos1-no-store-fast-path-v2`
- `artifacts/emqtt-bench/qos1-high-fanout-final`
- `artifacts/emqtt-bench/qos1-high-fanout-latency`
- `artifacts/emqtt-bench/qos1-high-fanout-large-guard`
- `artifacts/emqtt-bench/qos1-high-fanout-large-guard-extra2`
- `artifacts/emqtt-bench/qos1-high-fanout-single-guard`

## 局限

- 2 vCPU 开发服务器的绝对吞吐仍有明显轮间波动。
- 结论只适用于已测 QoS1 单元格，不代表完整 27 格矩阵全面领先。
- ACK 批处理未实施；若未来启用 Message Store 或 ACK 核心占比超过 10%，
  应重新评估连续 PUBACK 合并。

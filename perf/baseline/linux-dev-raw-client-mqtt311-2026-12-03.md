# Raw 客户端 MQTT 3.1.1 验证（2026-12-03）

> 上级索引：[Performance baselines](README.md)

## 结论

Raw 客户端现在可以通过 `--mqtt-version 3.1.1` 以 MQTT 3.1.1 连接 broker。

- 本地冒烟：mqttzero 与 mqttnet 两个 broker、QoS 0/1/2、10 订阅、8 KiB，
  `published × subscribers = received`，零失败。
- linux-dev 对照（QoS1 / 100 订阅 / 8 KiB / 3 轮）：MQTTZero 的 v3.1.1 与 v5
  吞吐都是 `23.75 msg/s`，交付 p99 `44.4 ms` 对 `44.5 ms`；MQTTnet 同样在
  噪声内（`23.35` 对 `23.30 msg/s`）。**当前格没有观察到 v3 专属的吞吐或尾延迟代价。**
- MQTTZero 对 MQTTnet 的 v3 比值与 v5 一致：吞吐 `1.017x` / `1.019x`，
  交付 p99 `1.001x` / `1.001x`，CPU/1000 投递 `1.268x` / `1.244x`。CPU 差距来自
  broker 本身，不是协议版本。

## 环境与命令

| 项目 | 值 |
|---|---|
| 主机 | linux-dev，2 vCPU（AMD EPYC 7K62） |
| OS / 运行时 | Ubuntu 24.04，.NET 10.0.115 |
| 客户端 | Raw 客户端（`--mqtt-version 5` 对照 / `--mqtt-version 3.1.1`） |
| 负载 | QoS 1，1 publisher，100 订阅，8 KiB，5 s 预热 + 20 s 测量，3 轮交替 |
| 性质 | 开发级证据，raw 客户端的同步 QoS1 发布是延迟口径，不是饱和吞吐 |

```powershell
pwsh -NoProfile -File ./eng/benchmark/run-raw-matrix.ps1 `
    -SshConfigPath 'D:\ssh\my-tencent\linux-dev.json' `
    -MqttVersion 3.1.1 -Qos 1 -Subscribers 100 -Payload 8192 `
    -Repetitions 3 -Warmup 5 -Seconds 20 `
    -Campaign raw-v311-q1-s100-p8k-20261203
```

把 `-MqttVersion` 换成 `5` 得到同格对照（`raw-v5-q1-s100-p8k-20261203`）。

## 结果

三轮中位数：

| 版本 | Broker | 吞吐 msg/s | 发布 p50/p95/p99 µs | 交付 p50/p95/p99 µs | CPU ms/1000 投递 | 峰值 RSS MB |
|---|---|---:|---|---|---:|---:|
| 5.0 | mqttzero | 23.75 | 41,597/43,356/44,144 | 42,350/43,622/44,516 | 61.79 | 102.7 |
| 5.0 | mqttnet | 23.30 | 42,688/43,931/44,596 | 42,335/43,617/44,461 | 49.67 | 123.6 |
| 3.1.1 | mqttzero | 23.75 | 41,438/43,398/44,353 | 42,318/43,609/44,436 | 60.40 | 104.6 |
| 3.1.1 | mqttnet | 23.35 | 42,592/43,925/44,670 | 42,245/43,553/44,405 | 47.63 | 125.1 |

所有轮次 `FailedOperations`、缺失、重复、序号回退均为 0，
`received = published × 100`。

## 原始数据

```text
artifacts/raw-matrix/raw-v5-q1-s100-p8k-20261203/summary.md
artifacts/raw-matrix/raw-v311-q1-s100-p8k-20261203/summary.md
artifacts/v311-smoke/
```

远程 campaign 位于 linux-dev 的 `~/mqttzero-dev/raw-matrix/`；测量前后
intercom 五容器保持停止。

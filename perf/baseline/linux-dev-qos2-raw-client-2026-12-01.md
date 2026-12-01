# Linux 开发服务器 QoS 2 Raw 客户端对比（2026-12-01）

## 结论

用支持 QoS 2 的 raw 客户端复测后，**MQTTZero 与 MQTTnet 在 QoS 2 / 100 / 8 KiB 上基本持平，
不再出现 eMQTT-Bench 下的 2.37× p99 差距**：

| 指标 | MQTTZero | MQTTnet | 比值 |
|---|---:|---:|---:|
| 发布吞吐 | 22.82 msg/s（2,282 delivery/s） | 22.12 msg/s（2,212 delivery/s） | **1.032×** |
| 发布 p50 | 43.3 ms | 45.0 ms | **0.963×** |
| 交付 p50 | 42.8 ms | 42.6 ms | 1.004× |
| 发布 p99 | 47.7 ms | 47.5 ms | **1.005×** |
| 交付 p99 | 46.0 ms | 45.0 ms | **1.023×** |
| 峰值工作集 | 117.9 MB | 113.0 MB | 1.043× |

按计划判定规则（raw 下吞吐 ≥ 1.0 且 p99 ≤ 1.05），**QoS 2 的 p99 差距是 eMQTT-Bench 0.6.4
QoS 2 客户端特有的，不是 broker 的问题**。broker 侧 QoS 2 优化到此关闭。

## 与 eMQTT-Bench 的对照

| 客户端 | 吞吐比 | 交付 p99 比 |
|---|---:|---:|
| eMQTT-Bench 0.6.4（`qos2-100-8k-formal-v1`） | 0.995× | **2.371×** |
| raw（本轮） | **1.032×** | **1.023×** |

同一台 2 vCPU、同一格、同一 broker 代码，只换客户端，p99 比从 2.371 变成 1.023。
这与 12-01 的三条归因一致：窗口、跨分片、egress 占比都被排除，剩余差异在客户端。

## 环境与命令

| 项目 | 值 |
|---|---|
| 主机 | `linux-dev-2vcpu`，AMD EPYC 7K62，2 vCPU |
| .NET | Runtime 10.0.115 |
| 提交 | `0b86d85` |
| 客户端 | `RawMqttClient`（本轮新增 QoS 2 支持） |
| 参数 | `compare --qos 2 --subscribers 100 --payload 8192 --warmup 5 --seconds 20 --repetitions 3 --max-pending 1024 --start-port 22800` |

部署方式：本地 `dotnet publish -r linux-x64 --self-contained false`，scp 到
`~/mqttzero-dev/compare-publish`，SSH 运行，回传 `q2-raw.json`。

## 逐轮数据

| Broker | 轮 | 发布吞吐 | 发布 p99 | 交付 p99 |
|---|---:|---:|---:|---:|
| MQTTZero | 1 | 22.82 msg/s | 47,356 µs | 46,017 µs |
| MQTTZero | 2 | 22.86 msg/s | 47,716 µs | 45,651 µs |
| MQTTZero | 3 | 22.80 msg/s | 48,464 µs | 46,080 µs |
| MQTTnet | 1 | 22.12 msg/s | 47,752 µs | 45,120 µs |
| MQTTnet | 2 | 22.10 msg/s | 47,482 µs | 44,812 µs |
| MQTTnet | 3 | 22.15 msg/s | 47,415 µs | 44,964 µs |

三轮方向一致，没有单轮异常。

## 口径说明

- raw 客户端的 QoS 2 是**同步逐条**：每条 PUBLISH 要完成 PUBREC→PUBREL→PUBCOMP 才发下一条。
  因此绝对吞吐只有 22 msg/s（2,282 delivery/s），不是饱和吞吐；两个 broker 用同一客户端，
  比值仍然有效。
- p50/p99 约 45 ms 是“一条消息投放到 100 个订阅者”的完成时间，包含 raw 客户端在
  回环网络上的逐条确认。
- 本轮只跑 `QoS2 / 100 / 8 KiB`，不外推到其它格。

## 原始数据

- 本地：`artifacts/compare-target/q2-raw-linux.json`
- 远程：`~/mqttzero-dev/compare-publish/q2-raw.json`

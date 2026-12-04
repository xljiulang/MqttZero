# Instabox Raw Client TCP_NODELAY Correction

## 结论

Raw Benchmark 客户端已从 `TcpClient` 改为直接管理 `Socket`，并固定设置
`NoDelay=true`。此前 QoS1/QoS2 的 8 KiB 格在两个 Broker 上同时固定在约
`22.68 msg/s` 和 `44 ms` 往返，属于 TCP delayed-ACK 测量器缺陷，不是
MQTTZero Broker 的性能。

修复后六个 8 KiB 单元格均恢复正常吞吐和微秒级发布延迟，三轮为零失败、
零缺失、零重复、零乱序。

## 环境与口径

- Instabox：4 vCPU、8 GB，AMD EPYC，Linux `6.18.60-instabox`
- MQTT 5、单 Publisher、5 秒预热、20 秒测量、3 轮
- `MaxPendingBytes=64 MiB`
- `TCP_NODELAY=true`

## 修复前后

| 单元格 | Broker | 修复前吞吐 | 修复后吞吐 | 修复后发布 p99 |
|---|---:|---:|---:|---:|
| QoS1 / 1 / 8 KiB | MQTTZero | 22.68 | 17,847.95 | 75 µs |
| QoS1 / 1 / 8 KiB | MQTTnet | 22.68 | 17,853.70 | 106 µs |
| QoS1 / 100 / 8 KiB | MQTTZero | 22.68 | 947.65 | 2,239 µs |
| QoS1 / 100 / 8 KiB | MQTTnet | 22.65 | 1,004.52 | 2,214 µs |
| QoS1 / 500 / 8 KiB | MQTTZero | 22.55 | 213.03 | 10,183 µs |
| QoS1 / 500 / 8 KiB | MQTTnet | 22.35 | 216.14 | 10,672 µs |
| QoS2 / 1 / 8 KiB | MQTTZero | 22.65 | 10,679.34 | 125 µs |
| QoS2 / 1 / 8 KiB | MQTTnet | 22.68 | 13,602.58 | 151 µs |
| QoS2 / 100 / 8 KiB | MQTTZero | 22.65 | 532.48 | 3,349 µs |
| QoS2 / 100 / 8 KiB | MQTTnet | 22.65 | 567.27 | 3,272 µs |
| QoS2 / 500 / 8 KiB | MQTTZero | 20.60 | 108.03 | 16,075 µs |
| QoS2 / 500 / 8 KiB | MQTTnet | 20.05 | 117.45 | 15,090 µs |

## 判定

- 修复前六格固定平台全部是无效测量。
- 修复后 MQTTZero 与 MQTTnet 的 QoS1 吞吐比为 `1.000x / 0.943x / 0.986x`。
- QoS2 吞吐比为 `0.785x / 0.939x / 0.920x`。
- 后续 Broker 对比应使用本报告后的 Raw 客户端数据，不得引用修复前 8 KiB 格。

原始数据：`artifacts/raw-matrix/raw-socket-nodelay-20261204/`。

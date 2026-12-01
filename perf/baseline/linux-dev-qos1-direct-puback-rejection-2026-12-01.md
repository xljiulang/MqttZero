# Linux QoS1 单订阅 PUBACK 直写验证（2026-12-01）

## 结论

PUBACK 连接读线程直写正确执行，但性能门禁失败，候选已删除：

- `QoS1 / 1 Publisher / 1 订阅 / 32 B` 吞吐只有 MQTTnet 的 `0.875x`。
- 相对候选前 MQTTZero 约提升 `1.4%`，低于要求的 `15%`。
- 发布 p99 `166 us`，MQTTnet `149 us`；交付 p99 `180 us`，MQTTnet `160 us`。

WSL 诊断证明直写路径本身生效：`12,155/12,155` 个 PUBACK 全部直写，控制队列等待
p50 从 `14 us` 降到 `1 us`。但端到端吞吐几乎没有变化，说明 PUBACK 控制 Work
不是单订阅同步 RTT 的主要成本。

## 候选实现

- QoS1 入站消息安全入队后，连接读线程尝试无等待取得连接写门。
- 写门取得后才预留 Egress 直接控制写，避免更早控制帧被越过。
- 直接编码并 Flush 完整 PUBACK；无法预留或取得写门时回退原控制队列。
- Egress Actor 在预留期间让出，不轮询、不阻塞 Shard。
- 新增直写命中、回退、失败、队列等待和写出诊断。

直写正确性、回退、FlushPending、Actor 暂停和真实 QoS1 集成测试均通过。

## WSL 快速 A/B

条件：单 Publisher、单订阅、32 B、5 秒预热、20 秒测量、交替三轮。

| 指标 | 候选前 | 直写候选 |
|---|---:|---:|
| 吞吐 | 约 856 msg/s | 约 878 msg/s |
| 端到端变化 | - | 约 +0.2% 最终配对中位数 |
| 交付 p99 比 | - | 0.892x |

该 Driver 的绝对吞吐受进程路径影响，只用于快速筛查。

## Linux 正式格

条件：Linux 开发服务器、单 Publisher、单订阅、32 B、5 秒预热、20 秒测量、
直写候选对 MQTTnet、3 轮交替。

| Broker | 吞吐 | 发布 p50/p95/p99 us | 交付 p50/p95/p99 us | CPU % |
|---|---:|---:|---:|---:|
| MQTTZero 直写候选 | 12,674.13/s | 73/112/166 | 79/115/180 | 104.9 |
| MQTTnet | 14,479.08/s | 64/97/149 | 72/102/160 | 100.5 |

比值：

```text
throughput:       0.875x
publish p99:      1.114x
delivery p99:     1.125x
broker CPU:       1.044x
```

候选前 MQTTZero 中位数为 `12,499.11/s`，因此直写带来的历史开发级提升仅约 `1.4%`；
机器漂移存在，但距离 `1.00x` MQTTnet 和 `15%` 提升门禁都很远。

## 原因判断

完整 PUBACK 仍需要一次网络 Flush/系统调用和一次同步客户端读取。直写只移除了
ControlPostWork、Egress Scheduler 和少量队列等待，没有移除主要 RTT。

因此当前单订阅差距不能继续归因于 PUBACK 排队。下一步若继续优化，需要测量：

- Kestrel 读循环到 MQTT 解码的固定成本；
- 入站 Lease 创建和路由 Work 交接；
- 单订阅 PUBLISH 写出、网络 Flush 与 Raw Client 确认读取；
- MQTTZero 与 MQTTnet 在连接级网络写路径和线程唤醒上的差异。

## 决定

- 删除 PUBACK 直写生产实现和候选测试。
- 保留上一提交中的 PUBACK 阶段诊断。
- 不扩大本任务到 Single-target Fanout、统一 Writer 或 Shard Multiplexer。
- 不合并 `master`、不推送候选实现。

原始数据：

```text
artifacts/core-scaling/puback-direct/wsl-ab-single1.json
artifacts/core-scaling/puback-direct/wsl-diag-single1.json
artifacts/raw-matrix/qos1-32-direct-puback-s1-retry/
```

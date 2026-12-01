# Linux 开发服务器多 Publisher 卡死：根因与修复（2026-12-01）

## 结论

5 个并发 publisher 一条消息都发不出去（`PublishedMessages=0`）的根因是 **MQTTZero 自身的
跨分片扇出死锁**，不是 benchmark 客户端、Kestrel 传输层或 broker 的读循环：

- 每个发布都在发布方分片上执行扇出计划，随后 `DispatchAsync` 会**在分片线程上等待**
  其它分片执行完各自的投递批次；
- 并发发布时，多个分片同时处于这种等待状态，而被等待的批次工作项正好排在这些分片
  自己的队列后面；
- 于是所有分片互相等待，队列不再前进：PUBACK 的控制帧提交、订阅者的投递、
  Egress 的写出全部停摆。

单 publisher 只有一个分片进入等待，其它分片空闲，能执行批次工作项，所以不会卡死；
这正是「1 个 publisher 正常、5 个 publisher 全 0」的原因。

## 修复

原则：**分片线程不再跨分片等待**，并且路由计划缓冲区随扇出操作一起归还，避免
「计划还在执行、下一个发布就把同一块缓冲区重置」的隐患。

具体改动：

| 位置 | 改动 |
|---|---|
| `MqttZeroBroker.Delivery.ScheduleFanoutAsync`（新增） | 从 `MqttZeroRoutePlanBufferPool` 租用计划缓冲区，生成计划后把各分片批次交给 `DispatchScheduledAsync`，缓冲区通过扇出操作的回调在投递完成后归还 |
| `MqttZeroBroker.Delivery.ExecuteFanoutOnShardAsync` | 需要「不等待」的路径改走上面的方法；仍然需要等待的持久化路径保持原样 |
| `MqttZeroBroker.Routing.RoutePreparedLeaseAsync` | 未启用消息存储时改为 `scheduleWithoutWaiting: true`：投递只按分片队列顺序调度，不再在当前分片等待其它分片 |
| `MqttZeroBroker.FastPath.RoutePublishLeaseFastAsync` | QoS 1/2 也改为「只调度不等待」，并使用池化计划缓冲区（此前 QoS 1 异步调度时复用分片固定的 lanes 缓冲区，QoS 2 则会在分片上等待） |
| `MqttZeroBroker._fanoutPlanBuffers` | 由 `_qosZeroPlanBuffers` 更名，QoS 0/1/2 共用同一个计划缓冲区池 |

语义影响：

- 顺序仍然是「按分片 FIFO 调度、按调度顺序逐条投递」，同一订阅者的消息顺序不变；
- QoS 1/2 的确认可能在远端投递完成前发出，这与 QoS 0 及此前的直连路径一致，
  也符合 MQTT 5 对 Broker 的要求；
- 启用消息存储时保持原有「投递完成后再删除入站记录」的持久化语义，不做改动。

## 验证

环境：linux-dev（2 vCPU），payload 8 KiB，`--warmup 2 --seconds 10`，`max-pending 1024`，
测量期间停掉 intercom 的五个容器。

| 场景 | 修复前 | 修复后 |
|---|---:|---:|
| QoS 1 / 10 订阅 / 5 publisher | 0 条 | **1,215 条（121.3 msg/s）**，投递 12,150 |
| QoS 1 / 100 订阅 / 5 publisher | 0 条 | **1,176 条（117.3 msg/s）**，投递 117,800 |
| QoS 2 / 10 订阅 / 5 publisher | 0 条 | **1,205 条（120.3 msg/s）**，投递 12,050 |
| QoS 1 / 10 订阅 / 1 publisher（回归对照） | 22 msg/s | 243 条（24.3 msg/s） |

投递数均为「发布数 × 订阅者数」，`FailedOperations` 全为 0；5 publisher 相对 1 publisher
接近线性放大（24.3 → 121.3 msg/s），说明并发发布不再互相阻塞。

本地 Windows 开发机（8 分片）复跑同样负载：QoS 0 13,432 条、QoS 1 5,379 条、
QoS 2 4,004 条，投递数分别为发布数的 10 倍，`FailedOperations=0`。

回归测试：`tests/MqttZero.Tests/Broker/BrokerIntegrationTests.ConcurrentFanout.cs`
新增 `ConcurrentPublishersOnDifferentShardsDoNotDeadlock`，让两个位于不同分片、
互相订阅的客户端并发发布 QoS 1 消息。修复前该用例在 10 秒发布超时处失败，
修复后通过。

## 排查过程中被否定的假设

根因定位前做过大量取证，以下假设都已用证据排除，记录下来避免重复排查：

| 假设 | 证据 | 结论 |
|---|---|---|
| publisher 没有写出完整报文 | pcap：`27`（CONNECT）、`19 + 8192`（PUBLISH）、`6`（PUBACK）字节数完整 | 排除 |
| Kestrel 只交付了报文头 | `context.Input.TryRead` 在 5 publisher 下也能看到 8211 字节 | 排除 |
| `AdvanceTo` 的 `examined` 位置错误 | 改成 `context.Buffer.End` 后仍为 0（该改动本身是合理修正，保留） | 排除 |
| 解码器跨段解码失败 | 日志 `DECODE ok=True len=8211 consumed=8211` | 排除 |
| broker 路由或 Egress 卡住 | 日志 `QOS1-DIRECT done=10`，Egress 计数正常递增 | 排除 |
| raw 客户端读循环或线程池饥饿 | 同一客户端在 MQTTnet broker 上 5 publisher 正常（605 条） | 排除 |
| 连接数过多触发退避 | 2/5/8/10 个订阅者全部复现，1 publisher 的 11 个连接正常 | 排除 |

关键的反证是「同一客户端在 MQTTnet broker 上完全正常」以及「把 `EventLoopShardCount`
固定为 1 后 5 publisher 立刻恢复正常」，两者共同指向跨分片调度，而不是客户端或传输层。

## 原始数据

- 远程验证输出：`~/mqttzero-dev/multi-publisher-fix/publish/load-*.json`
- 本地复跑输出：`artifacts/repro/`

# 架构与当前状态

> 上级索引：[文档目录](../README.md)

本文件说明 MQTTZero 的运行时结构、内存所有权与当前已知状态，供二次开发和运维评估使用。
面向决策者的概述见仓库根 `README.md`；性能口径与对比见
[`../performance/positioning.md`](../performance/positioning.md) 与 `perf/baseline/`。

## 运行时结构

```text
Kestrel 监听（TCP / TLS / WebSocket）
  └─ MqttZeroClientConnection   每连接一个读循环和一个 PipeWriter
       └─ Session Shard         Client ID 稳定哈希到分片；会话状态只在该分片内变更
            ├─ Route Epoch      不可变路由快照（Topic Trie + 共享组游标）
            ├─ Route Planner    在发布者分片匹配订阅，按目标分片聚合 fanout
            ├─ Timer Wheel      每 Shard 四层分层时间轮，管理全部到期事件
            └─ Session Egress   每 Session 出站所有者：控制帧优先、数据帧按批预算编码
                                 └─ PipeWriter → Kestrel 传输
```

- 分片数量是内部运行时参数，默认按逻辑处理器数解析（上限 256）；Kestrel 的
  `IOQueueCount` 由宿主自行配置，与分片数无自动联动。
- 读循环只在所属分片上解码、路由和入队；跨分片投递通过分片调度器执行，不在读线程上同步等待。
- CONNECT 完成前和最终关闭阶段的少量写入由连接自身完成；附着 Session 后，控制报文与
  PUBLISH 数据都由该 Session 的 `MqttZeroSessionEgress` 串行写入，避免并发写者。

## 项目边界与注册

- `MqttZero.AspNetCore` 是普通上层消费者，不通过 `InternalsVisibleTo` 读取
  `MqttZero` 或 `MqttZero.Server` 的内部类型。
- `MqttZero.Server.AddMqttZeroBroker` 是核心服务的公开注册入口；它注册
  `TimeProvider`、默认 Noop Store、internal `MqttZeroBroker` 和公开
  `IMqttZeroBroker`。生命周期、连接接收、发布与管理操作都通过接口完成。
- Noop Store 实现仍为 Server internal。调用方可以注册任意一个、两个或三个自定义
  Store，未注册的接口继续由 Server 默认实现补齐。
- AspNetCore 只负责 Kestrel 接入、连接处理器、HostedService、Kestrel MemoryPool
  和端点注册。

## 路由

- 订阅变更在分片上串行提交，成功后发布新的 `MqttZeroRouteEpoch`；读路径只读快照，不加全局锁。
- Topic Trie 采用路径级 Copy-on-Write，重订阅只复制受影响路径；共享订阅按 group + filter 维护轮询游标。
- 一次 PUBLISH 只做一次路由规划，按目标分片输出 `MqttZeroRoutePlan`，再由 fanout 分发器并行投递。

## 出站与背压

- `MqttZeroSessionEgress` 是 Session 出站的唯一所有者：控制帧走优先队列，数据帧按
  内部运行时批预算组批编码；公开 `MqttZeroOptions` 不暴露这些实现参数。
- 可分片 Server PUBLISH 在活动连接数不超过 `2` 时使用整包单 Span；高扇出保持
  零提示分块或 master 的完整报文路径。不可分片连接始终使用池化完整 Packet。
  Writer 不接受公开策略或配置。
- 组批不是按 Payload 大小猜测，也不保证配置消息数一定能放入字节预算；规范模型、
  目标算法和低计算成本契约见
  [`egress-batching-theory.md`](egress-batching-theory.md)。
- 同一 Session 最多存在一个未完成的 `PipeWriter.FlushAsync`；Flush 完成回调只清理
  Flush 状态并把执行权交回所属 Shard。
- 会话 `PendingMessages` 队列有上限（`MaxMessageQueueLength`），溢出时按 QoS 淘汰最旧消息并通知 Observer。
- 未确认的 QoS 1/2 消息计入 `InflightMessages`，受 `MaxInflight` 与客户端 Receive Maximum 双重约束。

## 内存所有权

- `MqttZeroBufferPool` 只服务 Broker Payload；以 `ArrayPool<byte>` 为底层来源执行
  `MaxBufferedBytes` 预算，预算耗尽时暂停读取并等待归还。
- `AddMqttZero` 通过公开 `IMemoryPoolFactory<byte>` 替换整个 Host 的 Kestrel Socket
  MemoryPool。MQTT、WebSocket、Dashboard 和普通 HTTP 端点共享进程级唯一的
  `MqttZeroKestrelBlockBufferPool`。
- 自建池固定维护 `1/2/4/8/16/32/64/128 KiB` 八个尺寸桶，最大自建块固定为
  `128 KiB`，不提供公开配置。每个尺寸桶按 CPU 数建立 Partition，每个 Partition
  固定缓存 32 块；每个线程还保留每尺寸一个 TLS 快槽。自建块拥有量达到
  `CPU 数 × 32` 后，新请求直接使用 `MemoryPool<byte>.Shared`。
- 热路径的固定尺寸表与 O(1) 桶映射由 `MqttZeroKestrelBlockSizeMap` 单独维护；
  `MqttZeroKestrelPoolLayout` 只描述 CPU Partition、每片块数和容量，避免尺寸计算
  依赖拓扑元数据。
- 每次 `Create()` 都返回进程级唯一的 `MqttZeroKestrelBlockMemoryPool.Shared`。
  该实例固定引用 `MqttZeroKestrelBlockBufferPool.Shared`，`Dispose()` 不关闭进程池。
  每次 `Rent` 创建独立的 `IMemoryOwner`，归还时只复用底层数组，不复用 Owner 对象；
  这避免旧租约残留的 `Dispose` 在 Owner 被重新租出后误归还新租约。自建 bucket
  owner 固定为 24 字节对象；Shared fallback 直接返回 `MemoryPool<byte>.Shared`
  的 owner。
- Owner 生命周期与系统 Shared 对齐：重复的顺序 `Dispose` 只归还一次；与
  `ArrayMemoryPoolBuffer` 一样，不支持同一 Owner 的并发双重 `Dispose`。
- 128 KiB 上限只影响 transport 缓冲池，不进入 PUBLISH WritePlan，也不限制更大的
  MQTT 报文；Writer 可由 Shared fallback 承载大包。相对旧 64 KiB 布局，最大自有
  缓存容量增加 `131072 × CPU 数 × 32` 字节上限。
- Kestrel transport 不依赖 Broker 的 `MqttZeroBufferPool`，也不占用
  `MaxBufferedBytes` 预算。
- `MqttZeroMessageLease` 是引用计数的消息所有权单元：Topic、Properties、Payload 以
  `ReadOnlySequence<byte>` 暴露，在线投递、离线队列、Inflight 与 Retained 共享同一份内存。
- `BorrowFrom` 借用的租约指向调用方内存，跨异步步骤保留前必须 `EnsureOwned()`；
  外部 Store 保存二进制字段时必须复制，不能引用 Broker 的池化租约。

## 会话与持久化

- 会话状态（订阅、Pending、Inflight、Will、到期时间）只在所属分片上变更。
- Session 不再持有 `SyncRoot` 或 Mutation Lease；管理 API 读取原子发布的生命周期、
  订阅数组和计数快照，Route Epoch 只读取不可变快照。
- 三个 Store 分别负责会话、消息与 Retained，写穿语义：Save/Delete 成功后才 ACK，
  失败时回滚内存状态并关闭相关连接。
- Retained 写入在调用外部 Store 前按 Topic、Properties、Payload 的完整字节数预检
  容量，避免 Store 已成功而内存拒绝造成分叉。
- 默认 Noop Store 支持同进程断线重连，不跨进程恢复，也不复制运行时 Payload。

## 协议边界

- 已连接客户端只能发送 MQTT 允许的客户端报文；CONNECT、CONNACK、SUBACK、
  UNSUBACK、PINGRESP 等错误方向报文会以 `ProtocolError` 关闭。
- 客户端 `DISCONNECT(DisconnectWithWill)` 会发布 Will；普通 DISCONNECT 不发布。
  Disconnected Observer 收到客户端实际原因码。
- 每条订阅结果独立决定 SUBACK 原因码和 Retained 回放；拒绝或 Consume 的过滤器
  不会接收 Retained。Shared Subscription 与 `NoLocal=true` 在 Broker 侧直接拒绝。
- 未知出站 QoS 2 PUBREC 回复 `PUBREL(PacketIdentifierNotFound)`，便于对端恢复状态。
- 控制报文在进入直接写或 Egress 队列前检查客户端 `MaximumPacketSize`；
  SUBACK/UNSUBACK 在提交状态变更前完成预检。
- Client 与服务端共享 core 的 UTF-8、Topic、发布属性和 Shared Subscription 规则；
  Client 的出站大小预检通过 `MqttPacketCodec.GetEncodedLength` 完成，不临时复制 Payload。
- `Mqtt5PropertyWriter` 直接复用共享 Topic 校验，用户属性使用索引循环，避免属性编码
  路径的验证临时数组和接口枚举器分配。
- 公开服务端 Publish API 使用严格 UTF-8 编码，拒绝孤立代理项、NUL、超长 MQTT
  字符串和非法的 Response Topic。属性字符串校验直接扫描 UTF-16 并计算 UTF-8
  字节数，预热后不分配临时字符串缓冲区；Topic 仅保留构造发布序列所需的一次编码。

## 维护与到期

- 每个 Shard 持有一个四层、每层 512 槽的侵入式分层时间轮，承载 KeepAlive、Will、
  Session Expiry、Message Expiry 与 Retained Expiry。
- 时间轮以内部 KeepAlive 检查间隔为基础 Tick，不遍历全部 Session 或 Retained，
  也不创建逐消息 `Task`、`Timer` 或闭包。
- 到期节点带版本号；过期槽触发时若 Deadline 已变化，则按当前值重新挂入。

## 已知差距与已否决方案

| 事项 | 结论 | 报告 |
|---|---|---|
| 通用 Connection Writer / 强制公平调度 / 自适应 Direct-Backlog / 复用 Flush awaiter | 均未通过门禁，已移除；保留诊断与基准口径修正 | `perf/baseline/egress-closure-final-2026-11-26.md` |
| 全局 Packet Writer 池 | 顺序与 128 并发下均无收益，不引入 | `perf/baseline/packet-writer-pool-0.5.0-alpha.1.md` |
| 实验性 `SocketAsyncEventArgs` 传输 | p99 略好但吞吐更低，未同时改善，已删除；Kestrel 仍是唯一生产传输 | `perf/baseline/broker-transport-ab-2026-11-25.md` |
| 大载荷高扇出吞吐与尾延迟 | 相对 MQTTnet 仍有差距，未纳入发布门禁声明 | [`../performance/positioning.md`](../performance/positioning.md) |
| Session Egress + 每 Shard 时间轮 + Session 去锁 | 20 s 窗口同机 A/B 通过，已合并 `master` | `perf/baseline/shard-owned-egress-final2-2026-11-27.md` |

## 当前状态

- Shard 所有权架构已合并 `master`；20 s 窗口的最终 A/B 见
  `perf/baseline/shard-owned-egress-final2-2026-11-27.md`。
- QoS 2 的出站握手确认（PUBREL / PUBCOMP）改为经 egress 队列写出，诊断与结论见
  `perf/baseline/shard-owned-egress-control-diag-2026-11-27.md`。
- 尚未关闭：单订阅 64 KiB 的交付 p99 绝对值仍由订阅端积压主导，只能以比值判定；
  大载荷高扇出相对 MQTTnet 的领先仍不成立。

## 协议版本

- 单条连接只使用一种线格式：CONNECT 的 protocol level 决定是 MQTT 5.0（5）还是
  MQTT 3.1.1（4）；3.1（`MQIsdp`）直接拒绝。
- 连接建立前读循环使用 `MqttProtocolVersion.Unknown`：只允许解码 CONNECT（由报文
  自行探测版本），其他报文直接拒绝；编码侧要求版本已知，`Unknown` 会抛异常。
- 内部只维护 v5 语义：v3 入站补默认值（无属性、无 Receive Maximum、无订阅选项），
  出站按连接版本裁剪属性、订阅标识符与消息过期字段。
- 会话仍按 ClientId 索引：跨版本重连允许接管，**新连接的版本语义生效**——每次
  CONNECT 重新计算有效过期时间（v3 `CleanSession=false` → `uint.MaxValue`，
  仍受 `MaxSessionExpiryInterval` 封顶），并在复用会话时刷新 `ExpiryInterval`；
  无限过期不调度 SessionExpiry 定时器。
- `CleanSession`/`Clean Start` 语义一致：`true` 丢弃旧会话，`false` 复用并回
  Session Present=1。遗嘱取最新一次 CONNECT。
- `$share/...` 在 v3 与 v5 下都按共享订阅处理；共享订阅不投保留消息（v5 §4.8.2）。

## 相关文档

- [`../protocol/mqtt5-properties.md`](../protocol/mqtt5-properties.md)：报文与属性端到端矩阵。
- [`../performance/positioning.md`](../performance/positioning.md)：性能定位、发布门禁与已知差距。
- [`../performance/ab-harness.md`](../performance/ab-harness.md)：同机 A/B 基准口径与命令。
- `perf/baseline/README.md`：所有历史基准记录索引。
- `CONTRIBUTING.md`：代码规范、测试与提交流程。


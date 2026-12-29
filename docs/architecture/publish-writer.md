# PUBLISH Writer 布局

## 职责边界

MQTT PUBLISH Writer 只决定 Header、Payload 如何提交给连接 `PipeWriter`。
写模式由 `MqttZeroPublishWritePolicy` 统一决定，只看拓扑与报文事实：

- 是否为 WebSocket 传输（WebSocket 整包单帧）；
- Broker 活动连接数（低扇出上限 `2`）；
- Payload 字节数（大包阈值 `64 KiB`）、属性是否为空。

模式选择不读取协议版本：MQTT 3.1.1 与 5.0 使用同一套判定，版本只决定
Header 是否包含属性段。Kestrel MemoryPool、`MaximumPacketSize` 与 Egress
批次预算保持独立：

- Kestrel transport 使用宿主默认 MemoryPool；
- Broker/Client 消息缓冲通过 `IMqttZeroArrayPoolFactory` 获取，默认 `ArrayPool<byte>.Shared`；
- `MaximumPacketSize` 在写门前判断 MQTT 报文合法性；
- Egress 的每连接批次上限就是 `OutboundBatchBytes`（默认 `512 KiB`）与
  `OutboundBatchMessages`（默认 `128`）；不设全局预算或批次时间预算。

## 三种写入模式

| 模式 | 触发条件 | 写入方式 |
|---|---|---|
| `SingleSpan` | WebSocket，或 TCP 低扇出，或 `Payload >=64 KiB`（不限 QoS 与批内条数） | Header 预编码到 scratch，`GetSpan(EncodedLength)` 一次，拷 Header 与 Payload，`Advance` 一次 |
| `HeaderThenPayload` | TCP，`<64 KiB` 且属性为空 | Header 从 scratch 写入，Payload 按段零提示写入 |
| `StreamingEncode` | 其余组合 | 通用编码器逐段写入 |

TCP 路径按批写入，本数据批完成后 Flush 一次。

## WebSocket 单帧

WebSocket 连接上每条 MQTT 报文都写入**一个 WS 帧**：

1. `CreateWritePlan` 得到整包编码长度；
2. `GetSpan(EncodedLength)` 请求一次连续 pipe 块；
3. 拷 Header 与 Payload，`Advance` 一次；
4. `FlushAsync` 一次，并等待完成后再写下一条报文。

MQTT-6.0.0-2 允许 WS 帧跨报文或只承载报文的一部分，单帧是为兼容
JavaScript WebSocket 客户端而选择的布局，与 MQTTnet AspNetCore 服务端一致。
Kestrel 的 WS transport 对每次 `ReadAsync` 结果调用一次
`WebSocket.SendAsync(ReadOnlySequence)`，因此逐包 Flush 才能让一条报文对应一条
WS 消息。

如果内存池无法提供连续块（异常配置或超大报文），该包退回 `EncodeStreaming` 分块写，
允许多帧但不丢数据。控制包（PUBACK/PUBREC 等）远小于 4 KiB pipe 段，天然单帧；
带超长 ReasonString 的报文属于已知例外。

## 长度只算一次

每条消息先 `CreateWritePlan` 得到 `EncodedLength`、`HeaderLength` 与
`PropertyLength`，`MaximumPacketSize` 检查与编码共用同一份长度，避免
属性长度二次扫描。v3 的 `PropertyLength` 恒为 `0`。

## 单发路径

托管客户端单发与 WebSocket 批量回退走 `WritePublishPacketAsync`：长度同样
来自 `CreateWritePlan`；WebSocket 使用 `SingleSpan`，TCP 使用
`EncodeStreaming`。

## Client

Client 不采用 Server 的写模式：它没有低扇出与批量投递，WebSocket 也不要求
单帧，因此固定走 `EncodeStreaming` 逐段写入。

两端的长度与属性处理已经同构：

- Client 先写一次属性块，用写出长度与属性对象直接推出 `MqttPublishPropertyLayout`
  （`MqttPublishPropertiesCodec.GetMessagePropertyLayout`），不再解析编码后的字节；
- `CreateWritePlan` 只算一次，`MaxPacketSize` 检查与编码共用同一份计划
  （`MqttPublishPacketCodec.EncodeStreaming(view, version, writer, in plan)`）；
- 控制包先编码进连接自持的 `MqttZeroScratchWriter`，编码长度同时用于上限检查与
  一次 `GetSpan` 拷贝；写出超过 4 KiB 后 `Trim` 回 256 字节，避免长生命周期大缓冲。

## 两端共享的协议部件

- `MqttZeroPublishAcknowledgementStage` 与 `MqttZeroPublishHandshake.InitialStage`：
  QoS 1/2 握手阶段只在一处定义；两端仍各自保留既有校验规则（客户端看阶段、
  服务端看 QoS），不合并。
- `MqttZeroAcknowledgementEncoder`：PUBACK/PUBREC/PUBREL/PUBCOMP 的 4/6 字节
  形态由两端共用，带 ReasonString 的确认仍走 `MqttPacketCodec`。
- `MqttZeroPacketMap<T>`：报文标识符映射（`Count` 用 Interlocked 维护，不内置锁）。
- `MqttZeroTopicAliasMap<T>`：入站 Topic Alias 映射，别名 ≤256 用定长数组，
  其余用字典。

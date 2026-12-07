# PUBLISH Writer 布局

## 职责边界

MQTT PUBLISH Writer 只决定 Header、Payload 如何提交给连接 `PipeWriter`。
写模式由 `MqttZeroPublishWritePolicy` 统一决定，只看拓扑与报文事实：

- 是否为 WebSocket 传输（WebSocket 整包单帧）；
- Broker 活动连接数（低扇出上限 `2`）；
- 本批消息数量、Payload 字节数（大包阈值 `64 KiB`）、属性是否为空。

模式选择不读取协议版本：MQTT 3.1.1 与 5.0 使用同一套判定，版本只决定
Header 是否包含属性段。Kestrel MemoryPool、`MaximumPacketSize` 与 Egress
批次预算保持独立：

- Kestrel transport 使用宿主默认 MemoryPool；
- Broker/Client 消息缓冲通过 `IMqttZeroArrayPoolFactory` 获取，默认 `ArrayPool<byte>.Shared`；
- `MaximumPacketSize` 在写门前判断 MQTT 报文合法性；
- Egress `512 KiB / 128 条 / 500 µs` 与 `128 KiB / 2 条` 只决定数据批次。

## 三种写入模式

| 模式 | 触发条件 | 写入方式 |
|---|---|---|
| `SingleSpan` | WebSocket，或 TCP 低扇出，或单条 `>=64 KiB` | Header 预编码到 scratch，`GetSpan(EncodedLength)` 一次，拷 Header 与 Payload，`Advance` 一次 |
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

如果内存池无法提供连续块（异常配置或超大报文），该包退回通用 `Encode` 分块写，
允许多帧但不丢数据。控制包（PUBACK/PUBREC 等）远小于 4 KiB pipe 段，天然单帧；
带超长 ReasonString 的报文属于已知例外。

## 长度只算一次

每条消息先 `CreateWritePlan` 得到 `EncodedLength`、`HeaderLength` 与
`PropertyLength`，`MaximumPacketSize` 检查与编码共用同一份长度，避免
属性长度二次扫描。v3 的 `PropertyLength` 恒为 `0`。

## 单发路径

托管客户端单发与 WebSocket 批量回退走 `WritePublishPacketAsync`：长度同样
来自 `CreateWritePlan`；WebSocket 使用 `SingleSpan`，TCP 使用通用
`Encode`。

## Client

Client PUBLISH Writer 保持不变：Header scratch 后分别请求 Header 和 Payload
两个 Span。本轮不把 Server 的写模式扩散到 Client。

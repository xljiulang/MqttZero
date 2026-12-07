# PUBLISH Writer 布局

## 职责边界

MQTT PUBLISH Writer 只决定 Header、Payload 如何提交给连接 `PipeWriter`。
写模式由 `MqttZeroPublishWritePolicy` 统一决定，只看拓扑与报文事实：

- 传输是否允许分片（WebSocket 不允许）；
- Broker 活动连接数（低扇出上限 `2`）；
- 本批消息数量、Payload 字节数（大包阈值 `64 KiB`）、属性是否为空。

模式选择不读取协议版本：MQTT 3.1.1 与 5.0 使用同一套判定，版本只决定
Header 是否包含属性段。Kestrel MemoryPool、`MaximumPacketSize` 与 Egress
批次预算保持独立：

- 固定 `128 KiB` 自建池只负责 transport 缓冲块；
- 超过自建桶上限或容量耗尽时使用 `MemoryPool<byte>.Shared`；
- `MaximumPacketSize` 在写门前判断 MQTT 报文合法性；
- Egress `512 KiB / 128 条 / 500 µs` 与 `128 KiB / 2 条` 只决定数据批次。

## 四种写入模式

| 模式 | 触发条件 | 写入方式 |
|---|---|---|
| `PooledPacket` | 不可分片（WebSocket） | 完整报文编码进池化缓冲，一次 `WriteAsync` |
| `WholePacketSpan` | 可分片，且低扇出或单条 `>=64 KiB` | Header 预编码到 scratch，`GetSpan(EncodedLength)` 一次，拷 Header 与 Payload，`Advance` 一次 |
| `HeaderPlusSegments` | 可分片，`<64 KiB` 且属性为空 | Header 从 scratch 写入，Payload 按段零提示写入 |
| `FullEncode` | 其余组合 | 通用编码器逐段写入 |

整包 Span 与 Header 分块都只在批内逐条写入，本数据批完成后 Flush 一次；
`PooledPacket` 保持 WebSocket 单 MQTT Packet 单次逻辑提交语义。

## 长度只算一次

每条消息先 `CreateWritePlan` 得到 `EncodedLength`、`HeaderLength` 与
`PropertyLength`，`MaximumPacketSize` 检查与编码共用同一份长度，避免
属性长度二次扫描。v3 的 `PropertyLength` 恒为 `0`。

## 单发路径

托管客户端单发与 WebSocket 批量回退走 `WritePublishPacketAsync`：长度同样
来自 `CreateWritePlan`，可分片时使用通用 `Encode`，不可分片时使用
`PooledPacket`。

## Client

Client PUBLISH Writer 保持不变：Header scratch 后分别请求 Header 和 Payload
两个 Span。本轮不把 Server 的写模式扩散到 Client。
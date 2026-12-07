# PUBLISH Writer 布局

## 职责边界

MQTT PUBLISH Writer 只决定 Header、Payload 如何提交给连接 `PipeWriter`。
Kestrel MemoryPool、`MaximumPacketSize` 和 Egress 批次预算保持独立：

- 固定 `128 KiB` 自建池只负责 transport 缓冲块；
- 超过自建桶上限或容量耗尽时使用 `MemoryPool<byte>.Shared`；
- `MaximumPacketSize` 在写门前判断 MQTT 报文合法性；
- Egress `512 KiB / 128 条 / 500 µs` 和 `128 KiB / 2 条` 只决定数据批次；
- Writer 不读取固定 Payload 阈值，也不读取 Kestrel Pool 配置。

## Server 可分片、低扇出

同时满足以下条件时使用整包单 Span：

- `AllowPacketFragmentation=true`；
- Broker 活动连接数为 `1` 或 `2`。

路径：

1. Header 编码到连接级 `MqttZeroScratchWriter`；
2. `PipeWriter.GetSpan(EncodedLength)` 一次；
3. Header 和 Payload 复制到该 Span；
4. `Advance(EncodedLength)` 一次；
5. 本数据批完成后 Flush 一次。

该布局在低扇出 QoS1 测量中带来约 `1%–3%` 吞吐收益。

## Server 可分片、高扇出

活动连接数大于 `2` 时恢复 master 的按尺寸路径：

- MQTT 5、单条、Payload `>=64 KiB` 使用完整报文 Span；
- Payload `<64 KiB` 且 Properties 为空时使用 Header scratch 和零提示分块；
- 其他情况使用完整 `Encode`。

高扇出不进入整包单 Span，避免 16 KiB 等中间尺寸产生大 Segment 放大。

## Server 不可分片

`AllowPacketFragmentation=false` 时始终：

1. 从 `MqttZeroBufferPool` 租用完整 Packet 缓冲；
2. 完整编码 Header 和 Payload；
3. 一次 `PipeWriter.WriteAsync`；
4. Flush 并归还缓冲。

该路径保持 WebSocket 单 MQTT Packet 单次逻辑提交语义。

## Client

Client PUBLISH Writer 保持不变：Header scratch 后分别请求 Header 和 Payload
两个 Span。本轮不把 Server 的拓扑选择扩散到 Client。

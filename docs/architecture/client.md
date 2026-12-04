# MQTTZero 客户端

> 上级索引：[文档目录](../README.md)

`MqttZero.Client` 是 MQTT 5.0 / 3.1.1 客户端：连接、订阅、发布、遗嘱、保留消息、
`$share` 共享订阅与保活都由它负责。客户端不自动重连，连接生命周期由调用方显式控制。
协议编解码复用 `MqttZero` 的 internal
实现，客户端包与 core 包版本锁定同步发版。

## 传输：`IDuplexPipe` 缝

客户端引擎只认 `IDuplexPipe`：读循环从 `Input` 解包，写路径向 `Output` 编码并 flush。
内置传输：

| 方案 | 实现 | 默认端口 |
|---|---|---|
| `mqtt://` | `MqttZeroTcpClientTransport`（Socket） | 1883 |
| `mqtts://` | 同上 + `SslStream` | 8883 |
| `ws://` | `MqttZeroWebSocketClientTransport`（子协议 `mqtt`） | URI 端口 |
| `wss://` | 同上 + 默认 TLS 校验 | URI 端口 |

自定义传输实现 `IMqttZeroClientTransport`，用
`.UseTransport<TTransport>()` 为 named options 客户端注册。`MqttZeroClientTransportContext` 提供端点、
协议版本、TLS 参数与 WebSocket 配置回调；WebSocket 传输把每个 flush 批次编码为一个二进制帧，
接收侧不假设帧与 MQTT 报文对齐。

## 注册

```csharp
builder.Services
    .AddMqttZeroClient("edge", options =>
    {
        options.EndPoint = new Uri("mqtts://broker.example.com:8883");
        options.ClientId = "edge-01";
        options.ProtocolVersion = MqttProtocolVersion.V500;
    })
    .AddMessageHandler<TelemetryHandler>("devices/+/state")
    .AddConnectionObserver<ConnectionPresenceObserver>();
```

- 注册使用 named `MqttZeroClientOptions`：`name` 是 options 名称，不是 DI serviceKey。
  不带名字的重载使用 `Options.DefaultName`。
- `IMqttZeroClientFactory.CreateClient(name)` 每次都创建独立客户端；调用方负责
  `ConnectAsync`、业务期持有和 `DisposeAsync`。
- 具体实现 `MqttZeroClient` 为 internal；连接和发布扩展只依赖 `IMqttZeroClient`。
- 工厂只由容器提供：`provider.GetRequiredService<IMqttZeroClientFactory>()`，不能直接 new；
  注册一律通过 `AddMqttZeroClient(name, configure)` 完成。
- 传输支持瞬态类型注册或实例注册：

  ```csharp
  .UseTransport<MyTransport>()
  ```

  泛型 transport 属于创建客户端的专属 scope；客户端释放时一并释放。
  typed handler 仍以 scoped 注册，每条消息新建 scope 解析；实例与委托 handler 直接调用，
  实例对象由调用方拥有。
- 连接通知使用 `IMqttZeroClientConnectionObserver.OnConnectedAsync` 和
  `OnDisconnectedAsync`。Context 包含客户端实例、EndPoint、协议版本、SessionPresent
  和断开结果；Observer 只观察，不参与连接决策。调用方传给 Connect/Disconnect 的
  取消令牌会原样传给对应 Observer。
- `ConnectAsync` 返回不可变 `MqttZeroClientConnectResult`，完整暴露 CONNACK 协商字段；
  `PingAsync` 与自动 KeepAlive 共用单一 PINGREQ 门，并受 `ResponseTimeout` 限制。
- `ConnectTimeout` 覆盖传输连接和 CONNACK 阶段。Disconnect 写失败会完成清理和
  Observer 通知后重抛；并发 Dispose 等待同一完成 Task，释放期间在途发布/订阅先失败并退出。
- 配置在客户端解析时校验：缺端点、`ProtocolVersion = Unknown`、`CleanStart = false`
  却没有 `ClientId` 都会让 `CreateClient` 失败。
- 客户端所声明的 Topic Alias 上限是内部实现参数，公开
  `MqttZeroClientOptions` 不提供配置；默认仍为 `0`，即不请求入站 Topic Alias。
- Factory 不缓存、不连接、不释放客户端；客户端生命周期必须嵌套在创建它的
  `ServiceProvider` 生命周期内。

## 订阅与消息分发

订阅是显式注册的，不扫描程序集、不读特性，AOT 分析器可以完整验证：

```csharp
.AddMessageHandler<TelemetryHandler>("devices/+/state", MqttQualityOfServiceLevel.AtLeastOnce)
.AddMessageHandler("devices/+/state", static (context, cancellationToken) => ValueTask.CompletedTask);
```

- 类 handler 以 scoped 注册，每条消息新建 DI scope 解析，处理完释放 scope；
  同一条消息命中同一 handler 的多个过滤器只调用一次。
- 分发在同一连接内串行、按到达顺序执行；handler 不应同步阻塞，长任务自行投递。
  handler 抛出的非取消异常会记录日志与计数，消息仍按 QoS 语义确认，不重投。
- `MqttZeroClientMessageContext.Payload` 是零拷贝的 `ReadOnlySequence<byte>`，直接指向接收缓冲：
  只在 `IMqttZeroClientMessageHandler.HandleAsync` 执行期间有效，需要跨消息持有必须先复制
  （`context.Payload.ToArray()`）；`Payload.Length` 因此是 `long`。
- 消息内容与公共 `MqttZeroPublishMessage` 同形：`Topic`、`Payload`、`QualityOfServiceLevel`、
  `Retain`，MQTT 5 属性统一放在 `context.Properties`（`MqttPublishProperties`，含
  `PayloadFormatIndicator`、`MessageExpiryInterval`、`ContentType`、`ResponseTopic`、
  `CorrelationData`、`UserProperties`）；MQTT 3.1.1 下恒为共享的 `MqttPublishProperties.Empty`。
- 当前客户端通过 `Client` 暴露；投递元数据 `Duplicate`、`SubscriptionIdentifiers`、
  `ReceivedAt` 留在上下文顶层——它们描述的是“这一次投递”，而不是消息本身，也不进发布消息。
- 发布侧 `MqttZeroPublishMessage.Payload` 也是 `ReadOnlySequence<byte>`，多段负载原样编码；
  遗嘱 `MqttZeroClientWillOptions.Payload` 保持 `ReadOnlyMemory<byte>`，低频负载不追求零拷贝。
- 业务侧可以用公开的 `MqttZeroTopicFilter` 复用同一套匹配语义：
  `new MqttZeroTopicFilter("devices/+/state").Matches(topic)`。
  `MqttZeroTopicFilter` 是已校验的不可变强类型：`Value` 保留完整字符串，
  `MatchFilter` 是去除共享前缀后的匹配过滤器，`IsShared`/`SharedGroup` 提供共享订阅信息。
  实例严格拒绝非法过滤器、非法主题名、共享组名中的通配符以及保留 `$` 主题被顶层
  `#`/`+` 匹配；`+` 可以匹配空主题层级。
- 强类型实现 `IParsable`、`ISpanParsable`、`IEquatable` 和 ordinal `IComparable`。
  隐式字符串转换等同于 `Parse`，非法字符串抛 `FormatException`；JSON 序列化形态仍为字符串。

## 发布扩展

`MqttZeroClientExtensions` 提供与服务端一致的便捷重载，均返回
`ValueTask<MqttZeroClientPublishResult>`：

```csharp
await client.PublishAsync("devices/a", payload, MqttQualityOfServiceLevel.AtLeastOnce);
await client.PublishAsync("devices/a", writer => writer.WriteAsync(payload, token), qos);
await client.PublishAsync("devices/a", stream, qos);
```

工厂与 Stream 版本复用 `MqttZeroPayloadOwnerFactory` 生成池化多段负载。客户端自身
`MaximumPacketSize` 限制入站报文；CONNACK 公布的 MaximumPacketSize 限制出站报文。
客户端不再提供 Publish Interceptor；需要在发送前审计或修改消息时，应由调用方在
`PublishAsync` 前完成。

## 连接与 QoS

- `KeepAlive` 无出站流量时发送 PINGREQ，`ResponseTimeout` 内无 PINGRESP 判定链路死亡。
- CONNACK 的 ServerKeepAlive 会覆盖本地 KeepAlive。
- `PingAsync` 主动发送 PINGREQ；并发 Ping 串行化，PINGRESP 超时会关闭连接。
- QoS 1 等 PUBACK、QoS 2 完成 PUBREC/PUBREL/PUBCOMP 后返回；出站窗口取
  `MaxInflightPublishes` 与 Broker ReceiveMaximum 的较小值。入站 QoS 1 先分发再 PUBACK；
  入站 QoS 2 去重、分发、回 PUBREC，收到 PUBREL 后回 PUBCOMP。
- 客户端不自动重连。网络断开或显式 Disconnect 时，未完成的 QoS 1/2 发布立即以
  `MqttZeroClientException` 结束，本地 Inflight、入站 QoS2 状态和 packet id 被清空。
- 同一客户端可以再次 `ConnectAsync`。每次成功连接都会重新订阅当前期望过滤器，
  不依赖 SessionPresent，也不会重放上一连接的 Inflight。
- CONNACK 的 MaximumQos、RetainAvailable、WildcardSubscriptionAvailable、
  SharedSubscriptionAvailable、SubscriptionIdentifierAvailable 和 MaximumPacketSize
  在发送前执行本地快速校验，不自动降级。
- 入站 Topic Alias 按连接维护映射；出站 Topic Alias 不支持。
- 入站 QoS 2 去重按会话存续：重复的 packet id 只回 PUBREC、不再分发；PUBREL 后清除；
  新会话建立时清空。分发发生在 PUBREC 之前，因此崩溃窗口内是“至少一次”语义。
- 断开状态下调用 `PublishAsync` 立即抛 `MqttZeroClientException`，v1 没有客户端离线队列。

## 遗嘱、保留与共享订阅

- 遗嘱来自 `MqttZeroClientOptions.Will`，只在未发送 DISCONNECT 的断开上生效；
  遗嘱属性与发布属性同源，支持 `PayloadFormatIndicator`、`MessageExpiryInterval`、
  `ContentType`、`ResponseTopic`、`CorrelationData`、`UserProperties` 与 `DelayInterval`。
- 保留消息用 `Retain = true` 发布，空负载清除；收到的保留消息在上下文标记 `Retain`。
- `$share/{group}/{filter}` 原样下发；共享订阅与 `NoLocal = true` 组合会在订阅前报错。

## MQTT 3.1.1

`ProtocolVersion = V311` 时：不发任何属性，`CleanStart` 映射为 CleanSession。属性处理遵循
“配置期严格、运行期宽容”：

- 发布时携带的 MQTT 5 专属属性（用户属性、ContentType、ResponseTopic、MessageExpiry 等）
  **静默剥离**，不抛异常——同一份发布代码可以同时在 v3/v5 连接上运行；
- 遗嘱是连接前声明的配置，携带上述属性会在客户端校验期抛 `NotSupportedException`，
  避免配置写错却毫无提示。

## 观测

- `Meter("MqttZero.Client")`：`mqttzero.client.publishes.sent`、
  `mqttzero.client.publishes.received` 与发布确认耗时直方图。
- `IMqttZeroClient.GetDiagnostics()` 返回状态、收发计数、未完成发布数与最近错误。

## 不支持

完整增强认证流程（收到 AUTH 会明确拒绝并关闭）、MQTT 3.1（`MQIsdp`）、出站主题别名、
自动重连、磁盘会话持久化、
QUIC、WebSocket permessage-deflate 与客户端离线队列。

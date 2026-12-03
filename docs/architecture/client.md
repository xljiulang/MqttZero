# MQTTZero 客户端

> 上级索引：[文档目录](../README.md)

`MqttZero.Client` 是 MQTT 5.0 / 3.1.1 客户端：连接、订阅、发布、遗嘱、保留消息、
`$share` 共享订阅、保活与自动重连都由它负责。协议编解码复用 `MqttZero` 的 internal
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
`.UseTransport<TTransport>()` 按连接名注入。`MqttZeroClientTransportContext` 提供端点、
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
    .AddPublishInterceptor(new AuditInterceptor());
```

- 注册只登记描述，实例由 `IMqttZeroClientFactory` 首次 `GetClient` 时创建并长期持有：
  `factory.GetClient("edge")` 每次返回同一条连接。不带名字的 `AddMqttZeroClient(configure)`
  注册默认客户端，可直接注入 `IMqttZeroClient`（内部走 `factory.GetClient()`）。
- 非 DI 场景直接用公开工厂：

  ```csharp
  await using MqttZeroClientFactory factory = new();
  factory.AddDefaultClient(options =>
      {
          options.EndPoint = new Uri("mqtt://localhost:1883");
          options.ProtocolVersion = MqttProtocolVersion.V500;
      })
      .AddMessageHandler("devices/#", static (context, token) => ValueTask.CompletedTask);
  IMqttZeroClient client = factory.GetClient();
  ```

  typed handler 需要传入 `IServiceScopeFactory`（把 handler 注册到自己的 provider），
  实例与委托 handler 不需要。
- `MqttZeroClientHostedService` 在宿主启动时连接所有 `ConnectOnStart = true` 的客户端，
  停止时逐个发送 DISCONNECT（10 秒上限）。
- 配置在客户端解析时校验：缺端点、`ProtocolVersion = Unknown`、`CleanStart = false`
  却没有 `ClientId` 都会让宿主启动失败。
- `MqttZeroClientFactory` 实现 `IAsyncDisposable`，释放时断开它创建过的所有客户端。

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
- `MqttZeroClientMessageContext.Payload` 是分发前复制的 `ReadOnlyMemory<byte>`；
  发布侧 `MqttZeroClientPublishMessage.Payload` 是 `ReadOnlySequence<byte>`，多段负载原样编码。
- 业务侧可以用公开的 `MqttZeroTopicFilter` 复用同一套匹配语义：
  `MqttZeroTopicFilter.Matches("devices/+/state", topic)`、`IsShared`、`Normalize`。

## 发布扩展

`MqttZeroClientExtensions` 提供与服务端一致的便捷重载，均返回
`ValueTask<MqttZeroClientPublishResult>`：

```csharp
await client.PublishAsync("devices/a", payload, MqttQualityOfServiceLevel.AtLeastOnce);
await client.PublishAsync("devices/a", writer => writer.WriteAsync(payload, token), qos);
await client.PublishAsync("devices/a", stream, qos);
```

工厂与 Stream 版本复用 `MqttZeroPayloadOwnerFactory` 生成池化多段负载，并按
`client.MaximumPacketSize` 限流。

## 连接、QoS 与重连

- `KeepAlive` 无出站流量时发送 PINGREQ，`ResponseTimeout` 内无 PINGRESP 判定链路死亡。
- QoS 1 等 PUBACK、QoS 2 完成 PUBREC/PUBREL/PUBCOMP 后返回；出站窗口取
  `MaxInflightPublishes` 与 Broker ReceiveMaximum 的较小值。入站 QoS 1 先分发再 PUBACK；
  入站 QoS 2 去重、分发、回 PUBREC，收到 PUBREL 后回 PUBCOMP。
- 断线后按 `Reconnect.InitialDelay × Multiplier` 指数退避（上限 `MaxDelay`）；
  会话未恢复（`SessionPresent = false`）时按 `Resubscribe` 重新订阅注册表与显式订阅，
  未完成的 QoS 1/2 发布以 `MqttZeroClientSessionLostException` 结束。
- 断开状态下调用 `PublishAsync` 立即抛 `MqttZeroClientException`，v1 没有客户端离线队列。

## 遗嘱、保留与共享订阅

- 遗嘱来自 `MqttZeroClientOptions.Will`，只在未发送 DISCONNECT 的断开上生效。
- 保留消息用 `Retain = true` 发布，空负载清除；收到的保留消息在上下文标记 `Retain`。
- `$share/{group}/{filter}` 原样下发；共享订阅与 `NoLocal = true` 组合会在订阅前报错。

## MQTT 3.1.1

`ProtocolVersion = V311` 时：不发任何属性，`CleanStart` 映射为 CleanSession；
发布或遗嘱携带 MQTT 5 专属属性（用户属性、ContentType、ResponseTopic、MessageExpiry 等）
会抛 `NotSupportedException`。

## 观测

- `Meter("MqttZero.Client")`：`mqttzero.client.publishes.sent`、
  `mqttzero.client.publishes.received`、`mqttzero.client.reconnects` 与发布确认耗时直方图。
- `AddMqttZeroClientHealthCheck("edge")`：`Connected` 为 Healthy，`Connecting`/`Reconnecting`
  为 Degraded，其余 Unhealthy。
- `IMqttZeroClient.GetDiagnostics()` 返回状态、收发计数、重连次数、未完成发布数与最近错误。

## 不支持

增强认证（AUTH）、MQTT 3.1（`MQIsdp`）、主题别名（宣告上限 0）、磁盘会话持久化、
QUIC、WebSocket permessage-deflate 与客户端离线队列。

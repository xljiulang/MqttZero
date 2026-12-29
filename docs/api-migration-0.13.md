# 0.13 公开接口变更与升级指引

> 上级索引：[文档目录](README.md)

0.13 收敛了存储接口的公开面：`IMqttZeroMessageStore` 从 12 个成员降到 8 个，
`IMqttZeroRetainedMessageStore` 从 4 个降到 3 个。这是一次破坏性变更，
不提供兼容层；按下面的对照表改一次即可。

## 新增包：`MqttZero.Client`

0.13 同时新增 MQTT 5.0 / 3.1.1 客户端：

```csharp
services
    .AddMqttZeroClient("edge", options =>
    {
        options.Endpoint = new Uri("mqtt://localhost:1883");
        options.ProtocolVersion = MqttProtocolVersion.V500;
    })
    .AddHandler<TelemetryHandler>("devices/#");
```

- 连接配置使用 named `MqttZeroClientOptions`：name 不是 DI serviceKey；
  不带名字的重载使用 `Options.DefaultName`。
- `MqttZeroClientOptions.ProtocolVersion` 默认使用 MQTT 5.0；连接 MQTT 3.1.1 Broker 时
  显式设置为 `MqttProtocolVersion.V311`。
- handler 用 `AddHandler<T>(topicFilter, ...)` 或委托重载显式注册，不扫描程序集、不读特性。

细节见 [`architecture/client.md`](architecture/client.md)。

### Options 公开面收敛

Options 只保留业务行为、协议契约和资源预算。内部实现调优参数不再属于公开 API，
默认值保持不变：

| 原公开成员 | 迁移方式 |
|---|---|
| `MqttZeroOptions.EventLoopShardCount` | 删除公开配置；分片自动按逻辑处理器数解析 |
| `MqttZeroOptions.OutboundBatchBytes` / `OutboundBatchMessages` / `OutboundBatchDuration` | 改为 internal 运行时预算，无公开替代 |
| `MqttZeroOptions.MaxAwaitingPubRel` | 改为 internal，默认仍为 `100` |
| `MqttZeroOptions.KeepAliveCheckInterval` | 改为 internal，默认仍为 `500 ms` |
| `MqttZeroOptions.TopicAliasMaximum` | 改为 internal，服务端默认仍为 `ushort.MaxValue` |
| `MqttZeroOptions.MaxBufferedBytes` | 删除；不再有全局字节预算，内存保护由单连接队列、Inflight 与报文大小上限承担 |
| `MqttZeroOptions.AcceptNewConnections` | 删除；需要停止接收时调用 `IMqttZeroBroker.StopAsync` |
| `MqttZeroClientOptions.TopicAliasMaximum` | 改为 internal，客户端默认仍为 `0` |

旧 appsettings key 不再绑定。Server、Client 的测试和 Benchmark 通过
`InternalsVisibleTo` 继续覆盖这些内部参数。

### WebSocket 单帧写入与分片选项移除

WebSocket 连接现在固定把每条 MQTT 报文写入一个 WS 帧（整包 `GetSpan` 加单次
Flush），与 MQTTnet AspNetCore 服务端一致；TCP 仍按批写入。按连接切换分片的
公开选项整体移除，改为由连接自身的 `TransportKind` 判定：

| 原公开成员 | 迁移方式 |
|---|---|
| `MqttZeroWebSocketOptions` | 删除；`MapMqttZero(pattern)` 不再接收配置回调 |
| `MqttZeroEndpointOptions.AllowPacketFragmentationSelector` | 删除；TCP 始终按批写入 |
| `MqttZeroTransportInfo` | 删除；需要传输信息时读 `MqttZeroClientConnectionInfo.TransportKind` |
| `MqttZeroTransportConnection.AllowPacketFragmentation` | 删除 |
| `AcceptedConnectionContext.AllowPacketFragmentation` | 删除 |
| `MqttZeroClientConnection.AllowPacketFragmentation` 与构造参数 | 删除；构造参数 `transportKind` 决定写模式 |

### 客户端改为瞬态工厂与 named options

客户端不再使用 keyed 注册或客户端实例缓存，构造器保持 internal。
`IMqttZeroClientFactory` 每次创建独立实例，调用方负责连接和释放：

| 旧写法 | 新写法 |
|---|---|
| `[FromKeyedServices("edge")] IMqttZeroClient` | `factory.CreateClient("edge")` |
| `.AddHandler<T>(filter)` | `.AddMessageHandler<T>(filter)` |
| 客户端 `.AddPublishInterceptor(...)` | 删除；在调用 `PublishAsync` 前处理消息 |
| `.UseTransport<T>()` | `.UseTransport<T>()`（每客户端瞬态）或 `.UseTransport(instance)` |
| 默认客户端注入 `IMqttZeroClient` | 删除；调用 `factory.CreateClient()` |
| `MqttZeroClientPublishMessage` | 删除，改用 `MqttZero.MqttZeroPublishMessage` |

```csharp
await using IMqttZeroClient client = factory.CreateClient("edge");
MqttZeroClientConnectResult connection =
    await client.ConnectAsync(cancellationToken);
await client.PingAsync(cancellationToken);
```

`MqttZeroClientOptions.ConnectOnStart`、客户端 HostedService 和
`AddMqttZeroClientHealthCheck` 均删除。自动连接及健康检查由持有客户端的业务层自行实现。

### 客户端显式连接与 Observer

客户端不再提供自动重连：

- `MqttZeroClientOptions.Reconnect` 删除；
- `MqttZeroClientReconnectOptions` 删除；
- `MqttZeroClientState.Reconnecting` 删除；
- 网络断开时 Inflight 立即失败并清理本地会话，状态变为 `Stopped`；
- 同一客户端仍可再次调用 `ConnectAsync`，每次连接都会重新订阅期望过滤器。

`ConnectAsync` 现在返回 `MqttZeroClientConnectResult`，公开完整 CONNACK 快照：
SessionPresent、MaximumQoS、ReceiveMaximum、MaximumPacketSize、能力位、
TopicAliasMaximum、SessionExpiryInterval、ServerKeepAlive、AssignedClientIdentifier、
ServerReference、ResponseInformation、ReasonString、AuthenticationMethod/Data 和用户属性。
新增 `PingAsync`。完整 AUTH 流程仍不支持；收到 AUTH 后会快速拒绝并关闭连接。

客户端 Connection Interceptor 删除，改为非决策型 Observer：

```csharp
services
    .AddMqttZeroClient("edge", configure)
    .AddConnectionObserver<ConnectionPresenceObserver>();
```

`IMqttZeroClientConnectionObserver` 提供 `OnConnectedAsync` 和 `OnDisconnectedAsync`。
两个 Context 的 `Client` 属性都指向当前客户端实例；Disconnected Context 还包含
`WasGraceful` 和 `Exception`。客户端 Publish Interceptor、Publish Context 和
Interception Result 均删除；发送前修改或拒绝由调用方在 `PublishAsync` 前完成。

`IMqttZeroClientHandler` 重命名为 `IMqttZeroClientMessageHandler`。消息 Context 通过
`Client` 暴露当前客户端，并删除重复的 `ClientName`、`ClientId`；连接 Context 同样
删除这两个重复字段。Connected Context 保留 Endpoint、ProtocolVersion 和
SessionPresent，Disconnected Context 额外保留 WasGraceful 和 Exception。

`IMqttZeroClient.UnsubscribeAsync` 现在返回
`IReadOnlyList<MqttZeroClientUnsubscribeResult>`，调用方可检查 MQTT 5 UNSUBACK
逐项成功/失败。

服务端 `IMqttZeroUnsubscribeInterceptor`、`MqttZeroUnsubscribeContext` 和
`AddUnsubscribeInterceptor` 删除。订阅授权由 Subscribe Interceptor、Publish
Interceptor 和 Enqueue Interceptor负责；客户端始终可以退订已有订阅。

### 服务端协议与生命周期硬化

本次没有新增公开服务端类型或修改默认配置，但收紧了以下运行语义：

- Interceptor 的 `ReasonString` 会写入可表达的 MQTT 5 响应：发布拒绝写入
  PUBACK/PUBREC，`CloseConnection` 写入 DISCONNECT；SUBSCRIBE 只有在所有失败项
  具有相同原因码和相同原因字符串时才写入共享 SUBACK `ReasonString`。
- 被拒绝、Consume 或配额耗尽的订阅不会回放 Retained；SUBACK/UNSUBACK 超限时，
  Broker 不会提前提交订阅变更或写出半包。
- `DISCONNECT(DisconnectWithWill)` 会发布 Will；错误方向报文以 `ProtocolError`
  关闭；共享订阅不允许 `NoLocal=true`。
- 公开 Publish API 的 Topic、ContentType、ResponseTopic、UserProperty 使用严格
  UTF-8 校验。孤立 UTF-16 代理项、NUL 和超长 MQTT 字符串会抛出
  `ArgumentException`，不会再替换成 U+FFFD。
- 管理 API 只暴露完成激活的客户端；并发 `DisposeAsync` 等待同一个完成 Task。

`MqttZeroPublishMessage` 已从 `MqttZero.Publishing` 并入 `MqttZero` 根空间，
`MqttZero.Publishing` 命名空间不再存在。

客户端的公开面也收敛到 `MqttZero.Client` 根空间：

| 旧命名空间 | 新命名空间 |
|---|---|
| `MqttZero.Client.Handlers`（`IMqttZeroClientMessageHandler`、`MqttZeroClientMessageContext`） | `MqttZero.Client` |
| `MqttZero.Client.DependencyInjection`（`IMqttZeroClientFactory`、`IMqttZeroClientBuilder`、`MqttZeroClientServiceCollectionExtensions`） | `MqttZero.Client` |
| `MqttZero.Client.Hosting`（健康检查与宿主服务） | 删除 |
| `MqttZero.Client.Diagnostics`（`MqttZeroClientDiagnosticsSnapshot`） | `MqttZero.Client` |

`MqttZero.Client.Transport` 保持；客户端 `MqttZero.Client.Interceptors` 整体删除；
注册上下文与 factory 实现位于 internal 的 `MqttZero.Client.Registration`；
message handler、connection observer 和 transport 注册描述保存在 named options 中。

### TopicFilter 改为强类型

`MqttZeroTopicFilter` 从静态工具类改为不可变强类型，公开订阅 API 不再接受裸
`string TopicFilter`：

| 旧写法 | 新写法 |
|---|---|
| `MqttZeroTopicFilter.Matches(filter, topic)` | `new MqttZeroTopicFilter(filter).Matches(topic)` |
| `MqttZeroTopicFilter.Normalize(filter)` | `new MqttZeroTopicFilter(filter).MatchFilter` |
| `MqttZeroTopicFilter.IsShared(filter)` | `new MqttZeroTopicFilter(filter).IsShared` |
| `IReadOnlyList<string> topicFilters` | `IReadOnlyList<MqttZeroTopicFilter> topicFilters` |
| `TopicFilter = "devices/#"` | `TopicFilter = new MqttZeroTopicFilter("devices/#")` |

字符串字面量仍可通过隐式转换直接用于参数和属性。`MqttZeroTopicFilter` 实现
`IParsable`/`ISpanParsable`；`TryParse` 对非法输入返回 false，`Parse` 和隐式转换抛
`FormatException`。实例一旦创建就保证合法，JSON 序列化为原始字符串。
服务端管理 API 收到非法 wire 过滤器时抛 `ArgumentException`，因为强类型结果不再
能够表示“带有非法 TopicFilter 的失败结果”；正常网络报文仍由 Packet Codec 在解码阶段拒绝。

### 客户端入站负载改为 `ReadOnlySequence<byte>`

`MqttZeroClientMessageContext.Payload` 由 `ReadOnlyMemory<byte>` 改为 `ReadOnlySequence<byte>`，
分发时不再复制负载。该序列直接指向接收缓冲，只在 `IMqttZeroClientMessageHandler.HandleAsync`
执行期间有效；需要跨消息持有必须先复制（`context.Payload.ToArray()`），`Payload.Length`
相应变为 `long`。遗嘱 `MqttZeroClientWillOptions.Payload` 与
`MqttPublishProperties.CorrelationData` 仍是 `ReadOnlyMemory<byte>`。

`MqttZero.AspNetCore` 的 `MqttZeroConnectionHandler` 与 `MqttZeroHealthCheck`
降为 internal：它们只由同程序集的 `UseMqttZero`、`MapMqttZero`、
`AddMqttZeroHealthCheck` 使用，不再出现在公开面。

客户端发布消息已与 Broker 共用 `MqttZeroPublishMessage`：
`QualityOfService` 改名为 `QualityOfServiceLevel`，MQTT 5 属性统一放到
`Properties`（`MqttPublishProperties`）。

### 客户端入站消息改用 `Properties` 并统一 QoS 命名

`MqttZeroClientMessageContext` 的四个扁平属性被 `Properties` 取代，形状与
`MqttZeroPublishMessage` 一致；`PayloadFormatIndicator` 与 `MessageExpiryInterval`
因此首次对 handler 可见（此前被丢弃）。投递元数据（`Duplicate`、`SubscriptionIdentifiers`、
`ReceivedAt`）仍在上下文顶层；客户端身份通过 `Client.Name` 与 `Client.ClientId` 获取。

| 旧成员 | 新成员 |
|---|---|
| `MqttZeroClientMessageContext.UserProperties` | `Properties.UserProperties` |
| `MqttZeroClientMessageContext.ContentType` | `Properties.ContentType` |
| `MqttZeroClientMessageContext.ResponseTopic` | `Properties.ResponseTopic` |
| `MqttZeroClientMessageContext.CorrelationData` | `Properties.CorrelationData` |
| `MqttZeroClientMessageContext.QualityOfService` | `QualityOfServiceLevel` |
| `MqttZeroClientWillOptions.QualityOfService` | `QualityOfServiceLevel` |
| `MqttZeroClientSubscription.QualityOfService` | `QualityOfServiceLevel` |

同期变更：`MqttZeroClientWillOptions` 新增 `PayloadFormatIndicator`；客户端在
`PayloadFormatIndicator = Utf8` 时校验负载是否为合法 UTF-8；MQTT 3.1.1 下发布属性
继续被静默剥离，遗嘱属性仍在配置校验期抛 `NotSupportedException`。

### 共享类型下移

以下类型从 `MqttZero` 下移或删除：

| 旧位置 | 新位置 |
|---|---|
| `MqttZero.Memory.MqttZeroMessageLease` | `MqttZero.Server.Memory` |
| `MqttZero.Memory.MqttZeroBufferPool` 及相关快照/异常 | 删除；消息级缓冲改由 `IMqttZeroArrayPoolFactory` 提供 |
| `MqttZero.Memory.MqttZeroPooledBufferWriter` | `MqttZero.Server.Memory` |
| `MqttZero.Memory.MqttZeroNoCacheArrayPool` | `MqttZero.Server.Memory` |
| `MqttZero.MqttZeroPooledTopicAlias` | `MqttZero.Server.Clients` |

`MqttZero` 保留协议类型、`MqttZeroPublishMessage`、`MqttZeroPayloadOwner*`、
`MqttZeroLimitedPipeWriter`、`MqttZeroBoundedObjectPool`，并新增公开的
`MqttZero.Protocol.MqttZeroTopicFilter`（主题与过滤器匹配工具）。

## 消息存储：`IMqttZeroMessageStore`

### 合并的 Save 方法

四个 Save 方法的参数形状完全相同，真正的区别在 `MqttZeroPersistedMessage.Kind`。
现在统一为：

```csharp
ValueTask SaveAsync(
    MqttZeroPersistedMessage message,
    CancellationToken cancellationToken);
```

对照表：

| 旧成员 | 新写法 |
|---|---|
| `SaveQueuedAsync(message, ct)` | `SaveAsync(message, ct)`，`Kind = Queued` |
| `SaveOutboundAsync(message, ct)` | `SaveAsync(message, ct)`，`Kind = Outbound` |
| `SaveInboundQos2Async(message, ct)` | `SaveAsync(message, ct)`，`Kind = InboundQos2` |
| `SaveInboundDispatchAsync(message, ct)` | `SaveAsync(message, ct)`，`Kind = InboundDispatch` |

如果实现里原来按方法分表，改成按 `Kind` 分支：

```csharp
public ValueTask SaveAsync(
    MqttZeroPersistedMessage message,
    CancellationToken cancellationToken)
{
    return message.Kind switch
    {
        MqttZeroPersistedMessageKind.InboundQos2
            => SaveInboundQos2Async(message, cancellationToken),
        _ => SaveQueuedOrOutboundAsync(message, cancellationToken)
    };
}
```

### 删除的别名

| 旧成员 | 替代 |
|---|---|
| `DeleteInboundDispatchAsync(clientId, messageId, ct)` | `DeleteMessageAsync(clientId, messageId, ct)` |

`DeleteInboundDispatchAsync` 的默认实现本来就是转调 `DeleteMessageAsync`，
键空间完全一致，删除不影响任何行为。

### 保留的成员

`IsEnabled`、`LoadAllAsync`、`TransitionQueuedToOutboundAsync`、
`ReplaceQueuedAsync`、`DeleteMessageAsync`、`DeleteInboundQos2Async`、
`DeleteByClientAsync` 不变。`MqttZeroPersistedMessageKind.InboundDispatch`
仍然保留，它描述消息类别，不描述存储操作。

## 保留消息存储：`IMqttZeroRetainedMessageStore`

删除了 `ClearAsync(CancellationToken)`：仓库内没有生产调用方。如果外部代码需要
清空，按下面的方式用现有成员组合：

```csharp
foreach (MqttZeroPersistedRetainedMessage message
    in await store.LoadAllAsync(cancellationToken))
{
    await store.DeleteAsync(message.Topic, cancellationToken);
}
```

`IsEnabled`、`LoadAllAsync`、`SaveAsync`、`DeleteAsync` 不变。

## AspNetCore 与 Server 的项目边界

`MqttZero.AspNetCore` 不再获得 `MqttZero` 或 `MqttZero.Server` 的 internal
访问权限。Server 新增公开核心注册入口：

```csharp
services.AddMqttZeroBroker(options =>
{
    options.MaximumPacketSize = 1024 * 1024;
});
```

该入口使用 `TryAddSingleton` 注册默认 Noop Store、`TimeProvider`、
internal `MqttZeroBroker` 和公开 `IMqttZeroBroker`，并调用 `AddLogging()` 保证
`ILogger<MqttZeroBroker>` 可以安全解析。自定义 Store 可以注册在调用之前或之后，
也可以只覆盖其中一个接口；后续调用 `AddLogging()` 仍可为该实例追加 Provider。

`MqttZeroBroker` 与 `MqttZeroClient` 都是 internal 实现类。应用不能直接解析、
构造或注入具体实现，应分别使用 `IMqttZeroBroker` 与 `IMqttZeroClient`。
`IMqttZeroBroker` 同时公开 Start、Stop 和连接接收能力，供宿主接入层使用；
客户端工厂、发布扩展和 Broker 扩展方法的参数类型也都保持为接口。

传输适配器除了公开的 `MqttZeroTransportConnection` 外，可使用公开的
`AcceptedTimestampTicks` 传递诊断时间戳，并通过
`MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName` 读取稳定开关名。

## Kestrel Socket MemoryPool

`AddMqttZero` 不再替换 Kestrel Socket 的 `IMemoryPoolFactory<byte>`，MQTT、
WebSocket、Dashboard 和普通 HTTP 端点使用宿主默认池。Broker 与客户端通过
`IMqttZeroArrayPoolFactory` 获取消息级 `ArrayPool<byte>`；默认实现返回
`ArrayPool<byte>.Shared`，可在 DI 中注册或替换。连接级长生命周期缓冲由连接
自持数组，不进入消息池。

`MqttZeroKestrelMemoryPoolOptions` 和 `ConfigureKestrelMemoryPool(...)` 已删除，
不提供兼容 shim；内部 AppContext 开关 `MqttZero.KestrelMemoryPool` 也已删除。
该改动不改变 MQTT wire 或 Dashboard 契约。

## 成员改名

以下成员只是改名，语义与默认值不变：

| 旧成员 | 新成员 |
|---|---|
| `MqttZeroOptions.MaxAwaitingRel` | `MqttZeroOptions.MaxAwaitingPubRel`（随后改为 internal，见上文） |
| `MqttZeroOptions.DisconnectClientWhenReadingPayload` | `MqttZeroOptions.EnforceKeepAliveWhileReadingPayload` |
| `MqttZeroAcceptedSocketOptions.AcceptedReuseAddress` | `MqttZeroAcceptedSocketOptions.ReuseAddress` |
| `MqttZeroBuilderExtensions.AddInterceptor<T>` | `MqttZeroBuilderExtensions.AddPublishInterceptor<T>` |
| `MqttZeroBrokerServiceCollectionExtensions.AddMqttZeroBrokerCore` | `MqttZeroBrokerServiceCollectionExtensions.AddMqttZeroBroker` |
| `MqttZeroClientConnection.TrySendPublishAsync(...)` | `MqttZeroClientConnection.SendPublishAsync(...)` |
| `IMqttZeroBroker.DisconnectClientAsync(...)` | `IMqttZeroBroker.TryDisconnectClientAsync(...)` |
| `MqttZeroConnectedClient.DisconnectAsync(...)` | `MqttZeroConnectedClient.TryDisconnectAsync(...)` |
| `MqttZeroPayloadOwnerFactory.CreateMultipleSegmentAsync(...)` | `MqttZeroPayloadOwnerFactory.CreateMultiSegmentAsync(...)` |

默认 `IMqttZeroArrayPoolFactory` 返回 `ArrayPool<byte>.Shared`；自定义实现可为
每次 `Create()` 返回独立池。Egress 控制帧、Topic Alias 与 WebSocket 接收缓冲
由连接自持，不使用消息池。

## 收敛重构改名

以下改名用于统一服务端/客户端与共享类型命名；不提供兼容别名：

| 旧成员 | 新成员 |
|---|---|
| `MqttZeroOptions.MaxPacketSize`（`int`） | `MqttZeroOptions.MaximumPacketSize`（`uint`） |
| `MqttZeroClientOptions.MaxInflightPublishes` | `MqttZeroClientOptions.MaxInflight` |
| `MqttZeroClientState.Stopped` | `MqttZeroClientState.Disconnected` |
| `MqttZeroClientSubscription` | `MqttZeroClientSubscriptionOptions` |
| `MqttZero.Client.Transport.MqttZeroClientTransportKind` | `MqttZeroTransportKind`；`Tls` 改为 `TcpTls` |
| `MqttZeroTransportConnection.IsSecure` / `IsWebSocket` | `MqttZeroTransportConnection.TransportKind` |
| `MqttZeroClientConnectionInfo.IsSecure` / `IsWebSocket` | `MqttZeroClientConnectionInfo.TransportKind` |
| `MqttZeroClientStatistics` | `MqttZeroClientConnectionStatistics` |
| 服务端 `MqttZeroClientConnectedContext` | `MqttZeroBrokerClientConnectedContext` |
| 服务端 `MqttZeroClientDisconnectedContext` | `MqttZeroBrokerClientDisconnectedContext` |
| 服务端 `MqttZeroSubscribeResult` / `MqttZeroUnsubscribeResult` | `MqttZeroSubscriptionResult` / `MqttZeroUnsubscriptionResult` |
| 客户端 `MqttZeroClientSubscribeResult` / `MqttZeroClientSubscribeReason` / `MqttZeroClientUnsubscribeResult` | 同上 |

`MqttZeroClientSnapshot` 不再重复身份字段，改为 `ClientInfo`、`SubscriptionCount`
与 `Statistics` 组合。客户端 `SubscribeAsync` / `UnsubscribeAsync` 统一返回
`IReadOnlyList<MqttZeroSubscriptionResult>` / `IReadOnlyList<MqttZeroUnsubscriptionResult>`。

持久化消息类别改为 `OutboundQueued`、`OutboundInflight`、
`InboundQos2AwaitingPubRel`、`InboundQos1AwaitingDispatch`；已有 Store 数据需要按
新名称迁移。`MqttZeroMessageDropReason.OfflineClient` 改为 `OfflineQos0NotQueued`。

## 命名一致性

这一轮按用途统一命名，公开 API 直接改名且不提供兼容别名；语义、默认值与运行行为不变。

| 旧成员 | 新成员 | 影响层 |
|---|---|---|
| `MqttZeroInterceptionResult.Consume` | `MqttZeroInterceptionResult.Handled` | 公开（Server.Interceptors） |
| `MqttZeroEnqueueInterceptionResult.Enqueue` | `MqttZeroEnqueueInterceptionResult.Continue` | 公开（Server.Interceptors） |
| `MqttConnAckPacket.MaximumQos` | `MqttConnAckPacket.MaximumQoS` | 公开（Protocol） |
| `Mqtt5PropertyId.MaximumQos` | `Mqtt5PropertyId.MaximumQoS` | internal（Protocol） |
| `MqttZeroClientOptions.EndPoint` | `MqttZeroClientOptions.Endpoint` | 公开（Client） |
| `MqttZeroClientConnectedContext.EndPoint` | `MqttZeroClientConnectedContext.Endpoint` | 公开（Client） |
| `MqttZeroClientDisconnectedContext.EndPoint` | `MqttZeroClientDisconnectedContext.Endpoint` | 公开（Client） |
| `MqttZeroClientTransportContext.EndPoint` | `MqttZeroClientTransportContext.Endpoint` | 公开（Client） |

迁移方式：把所有旧成员引用替换为新名并重新编译即可。`MqttZeroConnectionInterceptionResult`
的 `Continue` / `Reject` / `Drop` 保持不变，其中 `Reject` 发送 CONNACK，`Drop` 静默关闭连接。

例外与保留项：

- `MaximumPacketSize` 保留现有拼写，与其余 `Max*` 成员不强行统一；它是 MQTT 5 规范术语。
- `MqttZeroFanoutDiagnostics` 及配套快照类型暂不重命名，避免破坏 Benchmark JSON 字段；
  其诊断覆盖 fanout、egress、控制帧与确认路径。
- `System.Net.EndPoint`、`RemoteEndPoint`、`LocalEndPoint`、`IPEndPoint` 等网络类型名
  不属于本次改名范围；本次只改客户端 URI 配置与上下文的 `EndPoint` 属性。

## TLS 交给 Kestrel

`MqttZeroTlsOptions` 与 `MqttZeroEndpointOptions.Tls` 已移除。TLS 由 ASP.NET Core 的
`UseHttps` 中间件负责，迁移写法：

```csharp
kestrel.Listen(IPAddress.Any, 8883, listen => listen.UseHttps(
    new HttpsConnectionAdapterOptions
    {
        ServerCertificate = certificate,
        SslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13
    }).UseMqttZero());
```

`MqttZeroTransportConnection.TransportKind` 与客户端证书改从连接上的 `ITlsConnectionFeature`
读取，因此自定义 `UseHttps` 的 TCP 监听也能正确上报。

## 协议版本

`MqttProtocolVersion` 新增 `V311 = 4`；`MqttZeroClientConnection` 增加必填构造参数
`protocolVersion`，`MqttPacketCodec` 与 `MqttPublishPacketCodec` 的编解码方法也要求
显式传入版本（不再有默认 `V500` 的重载）。Broker 同时接受 MQTT 5.0 与 MQTT 3.1.1
客户端，跨版本会话接管时以新连接的版本语义为准。

新增 `MqttProtocolVersion.Unknown = 0` 作为连接建立前的哨兵值：解码时只允许 CONNECT
（由报文自行探测版本），编码时传入 `Unknown` 会抛 `ArgumentException`。

## 未包含在本轮的改动

`MqttZeroPersistedMessage.Kind` 与 `MqttZeroPersistedDeliveryState` 仍有语义重叠
（例如 `InboundQos2AwaitingPubRel` 恒为 `Queued`，`OutboundQueued` 恒为 `AwaitPubAck`）。
合并它们会改变落盘格式，留作后续版本单独评估。


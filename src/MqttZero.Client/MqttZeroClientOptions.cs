using MqttZero.Protocol;
using MqttZero.Client.Registration;
using System.Net.WebSockets;

namespace MqttZero.Client;

/// <summary>
/// MQTT 客户端的行为与连接参数。
/// </summary>
public sealed class MqttZeroClientOptions
{
    /// <summary>
    /// 获取或设置 Broker 端点；支持 mqtt、mqtts、ws 与 wss 方案。
    /// </summary>
    public Uri? EndPoint { get; set; }

    /// <summary>
    /// 获取或设置客户端标识；为空时自动生成。
    /// </summary>
    public string? ClientId { get; set; }

    /// <summary>
    /// 获取或设置连接使用的协议版本；默认 MQTT 5.0，不能是
    /// <see cref="MqttProtocolVersion.Unknown"/>。
    /// </summary>
    public MqttProtocolVersion ProtocolVersion { get; set; } = MqttProtocolVersion.V500;

    /// <summary>
    /// 获取或设置用户名。
    /// </summary>
    public string? UserName { get; set; }

    /// <summary>
    /// 获取或设置密码。
    /// </summary>
    public string? Password { get; set; }

    /// <summary>
    /// 获取或设置保活间隔；<see cref="TimeSpan.Zero"/> 表示关闭保活。
    /// </summary>
    public TimeSpan KeepAlive { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// 获取或设置建立传输连接与等待 CONNACK 的超时时间。
    /// </summary>
    public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// 获取或设置等待单次确认报文的超时时间。
    /// </summary>
    public TimeSpan ResponseTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// 获取或设置是否请求清理会话；MQTT 3.1.1 下映射为 CleanSession。
    /// </summary>
    public bool CleanStart { get; set; } = true;

    /// <summary>
    /// 获取或设置请求的会话过期时间；仅 MQTT 5.0 使用。
    /// </summary>
    public TimeSpan? SessionExpiryInterval { get; set; }

    /// <summary>
    /// 获取或设置客户端愿意同时接收的 QoS 1/2 消息上限。
    /// </summary>
    public ushort ReceiveMaximum { get; set; } = 100;

    /// <summary>
    /// 获取或设置客户端接受的最大报文字节数。
    /// </summary>
    public uint MaximumPacketSize { get; set; } = 1024 * 1024;

    /// <summary>
    /// 获取或设置客户端接受的主题别名上限；默认 0 表示不接受主题别名。
    /// </summary>
    public ushort TopicAliasMaximum { get; set; }

    /// <summary>
    /// 获取或设置出站 QoS 1/2 发布的并发窗口上限。
    /// </summary>
    public int MaxInflightPublishes { get; set; } = 32;

    /// <summary>
    /// 获取或设置遗嘱消息。
    /// </summary>
    public MqttZeroClientWillOptions? Will { get; set; }

    /// <summary>
    /// 获取重连参数。
    /// </summary>
    public MqttZeroClientReconnectOptions Reconnect { get; } = new();

    /// <summary>
    /// 获取 TLS 参数。
    /// </summary>
    public MqttZeroClientTlsOptions Tls { get; } = new();

    /// <summary>
    /// 获取或设置 WebSocket 连接参数的附加配置回调。
    /// </summary>
    public Action<ClientWebSocketOptions>? ConfigureWebSocket { get; set; }

    /// <summary>
    /// 获取 handler 注册集合。
    /// </summary>
    internal List<MqttZeroClientHandlerRegistration> HandlerRegistrations { get; } = [];

    /// <summary>
    /// 获取发布拦截器工厂集合。
    /// </summary>
    internal List<Func<IServiceProvider, IMqttZeroClientPublishInterceptor>> PublishInterceptors { get; } = [];

    /// <summary>
    /// 获取连接拦截器工厂集合。
    /// </summary>
    internal List<Func<IServiceProvider, IMqttZeroClientConnectionInterceptor>> ConnectionInterceptors { get; } = [];

    /// <summary>
    /// 获取或设置自定义传输工厂。
    /// </summary>
    internal Func<IServiceProvider, IMqttZeroClientTransport>? TransportFactory { get; set; }
}

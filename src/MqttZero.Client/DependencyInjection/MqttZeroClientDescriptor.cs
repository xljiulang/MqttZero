namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 一个命名客户端的注册描述。
/// </summary>
internal sealed class MqttZeroClientDescriptor
{
    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    public required string Name { get; init; }

    /// <summary>
    /// 获取客户端配置。
    /// </summary>
    public MqttZeroClientOptions Options { get; } = new();

    /// <summary>
    /// 获取 handler 注册列表。
    /// </summary>
    public List<MqttZeroClientHandlerRegistration> Handlers { get; } = [];

    /// <summary>
    /// 获取发布拦截器列表。
    /// </summary>
    public List<IMqttZeroClientPublishInterceptor> PublishInterceptors { get; } = [];

    /// <summary>
    /// 获取连接拦截器列表。
    /// </summary>
    public List<IMqttZeroClientConnectionInterceptor> ConnectionInterceptors { get; } = [];

    /// <summary>
    /// 获取或设置自定义传输。
    /// </summary>
    public IMqttZeroClientTransport? Transport { get; set; }
}

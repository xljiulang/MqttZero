
namespace MqttZero.Client.Interceptors;

/// <summary>
/// 可修改的发布上下文。
/// </summary>
public sealed class MqttZeroClientPublishContext
{
    /// <summary>
    /// 获取当前客户端实例。
    /// </summary>
    public required IMqttZeroClient Client { get; init; }

    /// <summary>
    /// 获取或设置待发布的消息。
    /// </summary>
    public required MqttZeroPublishMessage Message { get; set; }

    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    public required string ClientName { get; init; }
}

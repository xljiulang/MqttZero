namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 已注册的客户端名与 handler 映射。
/// </summary>
internal sealed class MqttZeroClientRegistryOptions
{
    /// <summary>
    /// 获取已注册的客户端名。
    /// </summary>
    public HashSet<string> Names { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// 获取每个客户端的 handler 注册。
    /// </summary>
    public Dictionary<string, List<MqttZeroClientHandlerRegistration>> Handlers { get; } = new(StringComparer.Ordinal);
}

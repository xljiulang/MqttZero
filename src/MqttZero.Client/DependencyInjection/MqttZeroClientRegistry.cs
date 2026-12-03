using Microsoft.Extensions.Options;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 已注册客户端的只读视图。
/// </summary>
internal sealed class MqttZeroClientRegistry
{
    private readonly MqttZeroClientRegistryOptions _options;

    /// <summary>
    /// 已注册客户端的只读视图。
    /// </summary>
    public MqttZeroClientRegistry(IOptions<MqttZeroClientRegistryOptions> options)
    {
        _options = options.Value;
    }

    /// <summary>
    /// 获取已注册的客户端名。
    /// </summary>
    public IReadOnlyCollection<string> Names
    {
        get
        {
            return _options.Names;
        }
    }

    /// <summary>
    /// 获取指定客户端的 handler 注册。
    /// </summary>
    public IReadOnlyList<MqttZeroClientHandlerRegistration> GetHandlers(string name)
    {
        return _options.Handlers.TryGetValue(name, out List<MqttZeroClientHandlerRegistration>? handlers)
            ? handlers
            : [];
    }
}

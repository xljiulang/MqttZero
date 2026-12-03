using Microsoft.Extensions.DependencyInjection;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// <see cref="IMqttZeroClientBuilder"/> 的默认实现。
/// </summary>
internal sealed class MqttZeroClientBuilder : IMqttZeroClientBuilder
{
    /// <summary>
    /// 客户端构建器的默认实现。
    /// </summary>
    public MqttZeroClientBuilder(IServiceCollection services, string name)
    {
        Services = services;
        Name = name;
    }

    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// 获取服务集合。
    /// </summary>
    public IServiceCollection Services { get; }
}

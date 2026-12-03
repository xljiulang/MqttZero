using Microsoft.Extensions.DependencyInjection;

namespace MqttZero.Client.Registration;

/// <summary>
/// 命名客户端注册上下文。
/// </summary>
internal sealed class MqttZeroClientBuilder : IMqttZeroClientBuilder
{
    /// <summary>
    /// 初始化客户端注册上下文。
    /// </summary>
    /// <param name="name">named options 名称。</param>
    /// <param name="services">服务集合。</param>
    public MqttZeroClientBuilder(
        string name,
        IServiceCollection services)
    {
        Name = name;
        Services = services;
    }

    /// <inheritdoc />
    public string Name { get; }

    /// <inheritdoc />
    public IServiceCollection Services { get; }
}

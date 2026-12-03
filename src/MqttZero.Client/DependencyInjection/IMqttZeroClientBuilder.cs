using Microsoft.Extensions.DependencyInjection;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 单条客户端的注册能力。
/// </summary>
public interface IMqttZeroClientBuilder
{
    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    string Name { get; }

    /// <summary>
    /// 获取服务集合。
    /// </summary>
    IServiceCollection Services { get; }
}

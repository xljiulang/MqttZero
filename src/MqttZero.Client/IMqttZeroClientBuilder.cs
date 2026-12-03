using Microsoft.Extensions.DependencyInjection;

namespace MqttZero.Client;

/// <summary>
/// 一个 named options 客户端的注册上下文。
/// </summary>
public interface IMqttZeroClientBuilder
{
    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    string Name { get; }

    /// <summary>
    /// 获取用于继续注册客户端的服务集合。
    /// </summary>
    IServiceCollection Services { get; }
}

using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 按名字提供已注册客户端的工厂。
/// </summary>
public interface IMqttZeroClientFactory
{
    /// <summary>
    /// 获取已注册的客户端名；包含默认客户端的空名字。
    /// </summary>
    IReadOnlyCollection<string> ClientNames { get; }

    /// <summary>
    /// 获取是否注册了默认客户端。
    /// </summary>
    bool HasDefaultClient { get; }

    /// <summary>
    /// 获取默认客户端。
    /// </summary>
    /// <returns>默认客户端实例。</returns>
    IMqttZeroClient GetClient();

    /// <summary>
    /// 按名字获取客户端。
    /// </summary>
    /// <param name="name">客户端注册名。</param>
    /// <returns>客户端实例。</returns>
    IMqttZeroClient GetClient(string name);

    /// <summary>
    /// 尝试获取默认客户端。
    /// </summary>
    /// <param name="client">客户端实例。</param>
    /// <returns>已注册时为 <see langword="true"/>。</returns>
    bool TryGetClient([NotNullWhen(true)] out IMqttZeroClient? client);

    /// <summary>
    /// 尝试按名字获取客户端。
    /// </summary>
    /// <param name="name">客户端注册名。</param>
    /// <param name="client">客户端实例。</param>
    /// <returns>已注册时为 <see langword="true"/>。</returns>
    bool TryGetClient(string name, [NotNullWhen(true)] out IMqttZeroClient? client);
}

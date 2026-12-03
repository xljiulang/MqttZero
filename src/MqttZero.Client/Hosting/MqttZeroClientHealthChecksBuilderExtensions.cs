using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace MqttZero.Client.Hosting;

/// <summary>
/// 注册客户端健康检查。
/// </summary>
public static class MqttZeroClientHealthChecksBuilderExtensions
{
    /// <summary>
    /// 注册指定客户端的健康检查。
    /// </summary>
    /// <param name="builder">健康检查构建器。</param>
    /// <param name="clientName">客户端注册名。</param>
    /// <param name="name">健康检查名称；为空时按客户端名生成。</param>
    /// <param name="failureStatus">失败状态。</param>
    /// <param name="tags">健康检查标签。</param>
    /// <param name="timeout">健康检查超时时间。</param>
    /// <returns>健康检查构建器。</returns>
    public static IHealthChecksBuilder AddMqttZeroClientHealthCheck(
        this IHealthChecksBuilder builder,
        string clientName,
        string? name = null,
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(clientName);
        return builder.Add(new HealthCheckRegistration(
            name ?? $"mqttzero-client({clientName})",
            provider => new MqttZeroClientHealthCheck(clientName, provider),
            failureStatus,
            tags ?? [],
            timeout));
    }
}

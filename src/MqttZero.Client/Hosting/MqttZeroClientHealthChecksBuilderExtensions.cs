using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace MqttZero.Client.Hosting;

/// <summary>
/// 注册客户端健康检查。
/// </summary>
public static class MqttZeroClientHealthChecksBuilderExtensions
{
    /// <summary>
    /// 注册客户端健康检查；不传客户端名时检查默认客户端。
    /// </summary>
    /// <param name="builder">健康检查构建器。</param>
    /// <param name="clientName">客户端注册名；为空表示默认客户端。</param>
    /// <param name="name">健康检查名称。</param>
    /// <param name="failureStatus">失败状态。</param>
    /// <param name="tags">健康检查标签。</param>
    /// <param name="timeout">健康检查超时时间。</param>
    /// <returns>健康检查构建器。</returns>
    public static IHealthChecksBuilder AddMqttZeroClientHealthCheck(
        this IHealthChecksBuilder builder,
        string? clientName = null,
        string? name = null,
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.Add(new HealthCheckRegistration(
            name ?? (clientName == null
                ? "mqttzero-client"
                : $"mqttzero-client({clientName})"),
            provider => new MqttZeroClientHealthCheck(clientName, provider),
            failureStatus,
            tags ?? [],
            timeout));
    }
}

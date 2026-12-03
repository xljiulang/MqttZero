using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace MqttZero.Client.Hosting;

/// <summary>
/// 单个客户端连接状态的健康检查。
/// </summary>
internal sealed class MqttZeroClientHealthCheck : IHealthCheck
{
    private readonly string? _clientName;
    private readonly IServiceProvider _services;

    /// <summary>
    /// 单个客户端连接状态的健康检查。
    /// </summary>
    public MqttZeroClientHealthCheck(string? clientName, IServiceProvider services)
    {
        _clientName = clientName;
        _services = services;
    }

    /// <summary>
    /// 按连接状态返回健康检查结果。
    /// </summary>
    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        IMqttZeroClientFactory factory =
            _services.GetRequiredService<IMqttZeroClientFactory>();
        IMqttZeroClient client = _clientName == null
            ? factory.GetClient()
            : factory.GetClient(_clientName);
        string displayName = _clientName ?? "default";
        MqttZeroClientState state = client.State;
        HealthCheckResult result = state switch
        {
            MqttZeroClientState.Connected => HealthCheckResult.Healthy(
                $"MQTT client '{displayName}' is connected."),
            MqttZeroClientState.Reconnecting or MqttZeroClientState.Connecting =>
                HealthCheckResult.Degraded(
                    $"MQTT client '{displayName}' is {state}."),
            _ => HealthCheckResult.Unhealthy(
                $"MQTT client '{displayName}' is {state}.")
        };
        return Task.FromResult(result);
    }
}

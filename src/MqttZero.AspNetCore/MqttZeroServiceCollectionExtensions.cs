using MqttZero.Server;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MqttZero.AspNetCore;

/// <summary>
/// 注册 MQTTZero 服务。
/// </summary>
public static class MqttZeroServiceCollectionExtensions
{
    /// <summary>
    /// 注册 MQTTZero Broker 与 Kestrel 宿主服务。
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">An optional broker configuration callback.</param>
    /// <returns>A builder for additional MQTTZero configuration.</returns>
    public static IMqttZeroBuilder AddMqttZero(
        this IServiceCollection services,
        Action<MqttZeroOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddOptions();
        services.AddConnections();
        services.AddMqttZeroBroker(configure);
        services.TryAddSingleton<MqttZeroConnectionHandler>();
        services.AddHostedService<MqttZeroHostedService>();

        return new MqttZeroBuilder(services);
    }
}


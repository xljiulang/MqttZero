using MqttZero.Memory;
using MqttZero.Server.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MqttZero.Server;

/// <summary>
/// 注册 MQTTZero Broker 核心服务。
/// </summary>
public static class MqttZeroBrokerServiceCollectionExtensions
{
    /// <summary>
    /// 注册 Broker、默认 Store、时间提供者及接口别名。
    /// </summary>
    /// <param name="services">服务集合。</param>
    /// <param name="configure">可选的 Broker 配置回调。</param>
    /// <returns>原始服务集合。</returns>
    public static IServiceCollection AddMqttZeroBroker(
        this IServiceCollection services,
        Action<MqttZeroOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddLogging();
        services.AddOptions();
        if (configure != null)
        {
            services.Configure(configure);
        }

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<
            IMqttZeroArrayPoolFactory,
            MqttZeroDefaultArrayPoolFactory>();
        services.TryAddSingleton<
            IMqttZeroSessionStore,
            MqttZeroNoopSessionStore>();
        services.TryAddSingleton<
            IMqttZeroMessageStore,
            MqttZeroNoopMessageStore>();
        services.TryAddSingleton<
            IMqttZeroRetainedMessageStore,
            MqttZeroNoopRetainedMessageStore>();
        services.TryAddSingleton<MqttZeroBroker>();
        services.TryAddSingleton<IMqttZeroBroker>(
            static provider =>
                provider.GetRequiredService<MqttZeroBroker>());
        return services;
    }
}


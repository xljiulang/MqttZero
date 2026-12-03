using MqttZero.Client.Registration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MqttZero.Client;

/// <summary>
/// 注册 MQTT 客户端。
/// </summary>
public static class MqttZeroClientServiceCollectionExtensions
{
    /// <summary>
    /// 注册默认客户端（<see cref="Options.DefaultName"/>）。
    /// </summary>
    /// <param name="services">服务集合。</param>
    /// <param name="configure">可选的客户端配置回调。</param>
    /// <returns>客户端 named options 注册上下文。</returns>
    public static IMqttZeroClientBuilder AddMqttZeroClient(
        this IServiceCollection services,
        Action<MqttZeroClientOptions>? configure = null)
    {
        return services.AddMqttZeroClient(Options.DefaultName, configure);
    }

    /// <summary>
    /// 注册命名客户端。
    /// </summary>
    /// <param name="services">服务集合。</param>
    /// <param name="name">客户端注册名。</param>
    /// <param name="configure">可选的客户端配置回调。</param>
    /// <returns>客户端 named options 注册上下文。</returns>
    public static IMqttZeroClientBuilder AddMqttZeroClient(
        this IServiceCollection services,
        string name,
        Action<MqttZeroClientOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(name);
        services.AddOptions();
        services.AddLogging();
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IMqttZeroClientFactory>(
            static provider => new MqttZeroClientFactory(
                provider.GetRequiredService<
                    IOptionsMonitor<MqttZeroClientOptions>>(),
                provider.GetRequiredService<IServiceScopeFactory>(),
                provider.GetRequiredService<ILoggerFactory>(),
                provider.GetRequiredService<TimeProvider>()));
        services.AddOptions<MqttZeroClientOptions>(name);
        if (configure != null)
        {
            services.Configure(name, configure);
        }

        return new MqttZeroClientBuilder(name, services);
    }
}

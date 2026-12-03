using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MqttZero.Client.DependencyInjection;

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
    /// <returns>客户端构建器。</returns>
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
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder AddMqttZeroClient(
        this IServiceCollection services,
        string name,
        Action<MqttZeroClientOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(name);
        services.AddLogging();
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IMqttZeroClientFactory>(
            static provider => new MqttZeroClientFactory(
                provider.GetRequiredService<MqttZeroClientRegistry>(),
                provider.GetRequiredService<IServiceScopeFactory>(),
                provider.GetRequiredService<ILoggerFactory>(),
                provider.GetRequiredService<TimeProvider>()));
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, MqttZeroClientHostedService>());
        if (name.Length == 0)
        {
            services.TryAddSingleton<IMqttZeroClient>(
                static provider => provider
                    .GetRequiredService<IMqttZeroClientFactory>()
                    .GetClient());
        }

        MqttZeroClientRegistry registry = GetOrAddRegistry(services);
        MqttZeroClientDescriptor descriptor = registry.GetOrAdd(name);
        configure?.Invoke(descriptor.Options);
        return new MqttZeroClientDescriptorBuilder(descriptor, services);
    }

    /// <summary>
    /// 获取或创建注册表实例。
    /// </summary>
    private static MqttZeroClientRegistry GetOrAddRegistry(
        IServiceCollection services)
    {
        foreach (ServiceDescriptor descriptor in services)
        {
            if (descriptor.ServiceType == typeof(MqttZeroClientRegistry) &&
                descriptor.ImplementationInstance is MqttZeroClientRegistry registry)
            {
                return registry;
            }
        }

        MqttZeroClientRegistry created = new();
        services.AddSingleton(created);
        return created;
    }
}

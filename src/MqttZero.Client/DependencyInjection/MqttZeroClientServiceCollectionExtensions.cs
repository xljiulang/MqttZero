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
        services.AddOptions();
        services.AddLogging();
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<MqttZeroClientRegistry>();
        services.AddOptions<MqttZeroClientRegistryOptions>();
        services.Configure<MqttZeroClientRegistryOptions>(
            options => options.Names.Add(name));
        services.Configure<MqttZeroClientOptions>(
            name,
            options => configure?.Invoke(options));
        services.TryAddKeyedSingleton<IMqttZeroClientTransport>(
            name,
            static (_, _) => new MqttZeroDefaultClientTransport());
        services.TryAddKeyedSingleton<MqttZeroClient>(
            name,
            static (provider, key) => CreateClient(provider, ResolveName(key)));
        services.TryAddKeyedSingleton<IMqttZeroClient>(
            name,
            static (provider, key) => provider.GetRequiredKeyedService<MqttZeroClient>(
                ResolveName(key)));
        if (name.Length == 0)
        {
            services.TryAddSingleton(
                static provider => provider.GetRequiredKeyedService<IMqttZeroClient>(Options.DefaultName));
        }

        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, MqttZeroClientHostedService>());
        return new MqttZeroClientBuilder(services, name);
    }

    /// <summary>
    /// 创建并校验一个命名客户端。
    /// </summary>
    private static MqttZeroClient CreateClient(IServiceProvider provider, string name)
    {
        MqttZeroClientOptions options = provider
            .GetRequiredService<IOptionsMonitor<MqttZeroClientOptions>>()
            .Get(name);
        MqttZeroClientOptionsValidator.Validate(options);
        return new MqttZeroClient(
            name,
            options,
            provider.GetRequiredKeyedService<IMqttZeroClientTransport>(name),
            provider.GetRequiredService<MqttZeroClientRegistry>().GetHandlers(name),
            provider.GetRequiredService<IServiceScopeFactory>(),
            [.. provider.GetKeyedServices<IMqttZeroClientPublishInterceptor>(name)],
            [.. provider.GetKeyedServices<IMqttZeroClientConnectionInterceptor>(name)],
            provider.GetRequiredService<ILogger<MqttZeroClient>>(),
            provider.GetRequiredService<TimeProvider>());
    }

    /// <summary>
    /// 从 keyed 服务键取回客户端名。
    /// </summary>
    private static string ResolveName(object? key)
    {
        return key as string ?? throw new InvalidOperationException(
            "The keyed MQTT client registration requires a string name.");
    }
}

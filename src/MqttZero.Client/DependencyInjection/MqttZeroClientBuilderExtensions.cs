using MqttZero.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 客户端构建器的扩展方法。
/// </summary>
public static class MqttZeroClientBuilderExtensions
{
    /// <summary>
    /// 注册一个类 handler，并在连接建立时订阅指定过滤器。
    /// </summary>
    /// <typeparam name="THandler">handler 类型。</typeparam>
    /// <param name="builder">客户端构建器。</param>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="qualityOfService">订阅的服务质量等级。</param>
    /// <param name="noLocal">是否抑制自身发布。</param>
    /// <param name="retainAsPublished">是否保留发布端的 RETAIN 标志。</param>
    /// <param name="retainHandling">保留消息的投递方式。</param>
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder AddHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IMqttZeroClientBuilder builder,
        string topicFilter,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce,
        bool noLocal = false,
        bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendAtSubscribe)
        where THandler : class, IMqttZeroClientHandler
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        return builder.AddHandler<THandler>(new MqttZeroClientSubscription
        {
            TopicFilter = topicFilter,
            QualityOfService = qualityOfService,
            NoLocal = noLocal,
            RetainAsPublished = retainAsPublished,
            RetainHandling = retainHandling
        });
    }

    /// <summary>
    /// 注册一个类 handler，并在连接建立时订阅指定请求。
    /// </summary>
    /// <typeparam name="THandler">handler 类型。</typeparam>
    /// <param name="builder">客户端构建器。</param>
    /// <param name="subscription">订阅请求。</param>
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder AddHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IMqttZeroClientBuilder builder,
        MqttZeroClientSubscription subscription)
        where THandler : class, IMqttZeroClientHandler
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(subscription);
        builder.Services.AddOptions<MqttZeroClientRegistryOptions>();
        builder.Services.AddKeyedScoped<THandler>(builder.Name);
        AddRegistration(builder, new MqttZeroClientTypedHandlerRegistration
        {
            Subscription = subscription,
            HandlerType = typeof(THandler),
            Factory = static (provider, clientName) =>
                provider.GetRequiredKeyedService<THandler>(clientName)
        });
        return builder;
    }

    /// <summary>
    /// 注册一个委托 handler，并在连接建立时订阅指定过滤器。
    /// </summary>
    /// <param name="builder">客户端构建器。</param>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="handler">处理回调。</param>
    /// <param name="qualityOfService">订阅的服务质量等级。</param>
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder AddHandler(
        this IMqttZeroClientBuilder builder,
        string topicFilter,
        Func<MqttZeroClientMessageContext, CancellationToken, ValueTask> handler,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(topicFilter);
        ArgumentNullException.ThrowIfNull(handler);
        builder.Services.AddOptions<MqttZeroClientRegistryOptions>();
        AddRegistration(builder, new MqttZeroClientDelegateHandlerRegistration
        {
            Subscription = new MqttZeroClientSubscription
            {
                TopicFilter = topicFilter,
                QualityOfService = qualityOfService
            },
            Handler = handler
        });
        return builder;
    }

    /// <summary>
    /// 注册发布拦截器。
    /// </summary>
    /// <typeparam name="TInterceptor">拦截器类型。</typeparam>
    /// <param name="builder">客户端构建器。</param>
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder AddPublishInterceptor<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TInterceptor>(
        this IMqttZeroClientBuilder builder)
        where TInterceptor : class, IMqttZeroClientPublishInterceptor
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddKeyedSingleton<
            IMqttZeroClientPublishInterceptor,
            TInterceptor>(builder.Name);
        return builder;
    }

    /// <summary>
    /// 注册连接拦截器。
    /// </summary>
    /// <typeparam name="TInterceptor">拦截器类型。</typeparam>
    /// <param name="builder">客户端构建器。</param>
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder AddConnectionInterceptor<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TInterceptor>(
        this IMqttZeroClientBuilder builder)
        where TInterceptor : class, IMqttZeroClientConnectionInterceptor
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddKeyedSingleton<
            IMqttZeroClientConnectionInterceptor,
            TInterceptor>(builder.Name);
        return builder;
    }

    /// <summary>
    /// 使用自定义传输。
    /// </summary>
    /// <typeparam name="TTransport">传输类型。</typeparam>
    /// <param name="builder">客户端构建器。</param>
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder UseTransport<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TTransport>(
        this IMqttZeroClientBuilder builder)
        where TTransport : class, IMqttZeroClientTransport
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddKeyedSingleton<TTransport>(builder.Name);
        builder.Services.AddKeyedSingleton<IMqttZeroClientTransport>(
            builder.Name,
            static (provider, key) =>
                provider.GetRequiredKeyedService<TTransport>(
                    key as string ?? throw new InvalidOperationException(
                        "The keyed MQTT client registration requires a string name.")));
        return builder;
    }

    /// <summary>
    /// 启用自动重连。
    /// </summary>
    /// <param name="builder">客户端构建器。</param>
    /// <param name="configure">可选的参数配置回调。</param>
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder UseAutomaticReconnect(
        this IMqttZeroClientBuilder builder,
        Action<MqttZeroClientReconnectOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options =>
            {
                options.Reconnect.Enabled = true;
                configure?.Invoke(options.Reconnect);
            });
        return builder;
    }

    /// <summary>
    /// 关闭自动连接与自动重连，由调用方手动连接。
    /// </summary>
    /// <param name="builder">客户端构建器。</param>
    /// <returns>客户端构建器。</returns>
    public static IMqttZeroClientBuilder UseManualConnect(
        this IMqttZeroClientBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options =>
            {
                options.ConnectOnStart = false;
                options.Reconnect.Enabled = false;
            });
        return builder;
    }

    /// <summary>
    /// 把 handler 注册写入注册表选项。
    /// </summary>
    private static void AddRegistration(
        IMqttZeroClientBuilder builder,
        MqttZeroClientHandlerRegistration registration)
    {
        string name = builder.Name;
        builder.Services.Configure<MqttZeroClientRegistryOptions>(
            options =>
            {
                if (!options.Handlers.TryGetValue(
                    name,
                    out List<MqttZeroClientHandlerRegistration>? handlers))
                {
                    handlers = [];
                    options.Handlers[name] = handlers;
                }

                handlers.Add(registration);
            });
    }
}

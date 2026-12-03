using MqttZero.Client.Registration;
using MqttZero.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client;

/// <summary>
/// 客户端 named options 注册扩展。
/// </summary>
public static class MqttZeroClientBuilderExtensions
{
    /// <summary>
    /// 注册一个类 handler，并在连接建立时订阅指定过滤器。
    /// </summary>
    /// <typeparam name="THandler">handler 类型。</typeparam>
    /// <param name="builder">客户端注册上下文。</param>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="qualityOfService">订阅的服务质量等级。</param>
    /// <param name="noLocal">是否抑制自身发布。</param>
    /// <param name="retainAsPublished">是否保留发布端的 RETAIN 标志。</param>
    /// <param name="retainHandling">保留消息的投递方式。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder AddMessageHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IMqttZeroClientBuilder builder,
        MqttZeroTopicFilter topicFilter,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce,
        bool noLocal = false,
        bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendAtSubscribe)
        where THandler : class, IMqttZeroClientMessageHandler
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(topicFilter);
        return builder.AddMessageHandler<THandler>(new MqttZeroClientSubscription
        {
            TopicFilter = topicFilter,
            QualityOfServiceLevel = qualityOfService,
            NoLocal = noLocal,
            RetainAsPublished = retainAsPublished,
            RetainHandling = retainHandling
        });
    }

    /// <summary>
    /// 注册一个类 handler，并在连接建立时订阅指定请求。
    /// </summary>
    /// <typeparam name="THandler">handler 类型。</typeparam>
    /// <param name="builder">客户端注册上下文。</param>
    /// <param name="subscription">订阅请求。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder AddMessageHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IMqttZeroClientBuilder builder,
        MqttZeroClientSubscription subscription)
        where THandler : class, IMqttZeroClientMessageHandler
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(subscription);
        builder.Services.TryAddScoped<THandler>();
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.HandlerRegistrations.Add(
                new MqttZeroClientTypedMessageHandlerRegistration
                {
                    Subscription = subscription,
                    HandlerType = typeof(THandler),
                    Factory = static provider =>
                        provider.GetRequiredService<THandler>()
                }));
        return builder;
    }

    /// <summary>
    /// 注册一个单例 handler 实例。
    /// </summary>
    /// <param name="builder">客户端注册上下文。</param>
    /// <param name="handler">handler 实例。</param>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="qualityOfService">订阅的服务质量等级。</param>
    /// <param name="noLocal">是否抑制自身发布。</param>
    /// <param name="retainAsPublished">是否保留发布端的 RETAIN 标志。</param>
    /// <param name="retainHandling">保留消息的投递方式。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder AddMessageHandler(
        this IMqttZeroClientBuilder builder,
        IMqttZeroClientMessageHandler handler,
        MqttZeroTopicFilter topicFilter,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce,
        bool noLocal = false,
        bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendAtSubscribe)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(topicFilter);
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.HandlerRegistrations.Add(
                new MqttZeroClientInstanceMessageHandlerRegistration
                {
                    Subscription = new MqttZeroClientSubscription
                    {
                        TopicFilter = topicFilter,
                        QualityOfServiceLevel = qualityOfService,
                        NoLocal = noLocal,
                        RetainAsPublished = retainAsPublished,
                        RetainHandling = retainHandling
                    },
                    Handler = handler
                }));
        return builder;
    }

    /// <summary>
    /// 注册一个委托 handler。
    /// </summary>
    /// <param name="builder">客户端注册上下文。</param>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="handler">处理回调。</param>
    /// <param name="qualityOfService">订阅的服务质量等级。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder AddMessageHandler(
        this IMqttZeroClientBuilder builder,
        MqttZeroTopicFilter topicFilter,
        Func<MqttZeroClientMessageContext, CancellationToken, ValueTask> handler,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(topicFilter);
        ArgumentNullException.ThrowIfNull(handler);
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.HandlerRegistrations.Add(
                new MqttZeroClientDelegateMessageHandlerRegistration
                {
                    Subscription = new MqttZeroClientSubscription
                    {
                        TopicFilter = topicFilter,
                        QualityOfServiceLevel = qualityOfService
                    },
                    Handler = handler
                }));
        return builder;
    }

    /// <summary>
    /// 注册发布拦截器实例。
    /// </summary>
    /// <param name="builder">客户端注册上下文。</param>
    /// <param name="interceptor">拦截器实例。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder AddPublishInterceptor(
        this IMqttZeroClientBuilder builder,
        IMqttZeroClientPublishInterceptor interceptor)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(interceptor);
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.PublishInterceptors.Add(_ => interceptor));
        return builder;
    }

    /// <summary>
    /// 注册瞬态发布拦截器。
    /// </summary>
    /// <typeparam name="TInterceptor">拦截器类型。</typeparam>
    /// <param name="builder">客户端注册上下文。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder AddPublishInterceptor<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TInterceptor>(
        this IMqttZeroClientBuilder builder)
        where TInterceptor : class, IMqttZeroClientPublishInterceptor
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddTransient<TInterceptor>();
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.PublishInterceptors.Add(
                static provider => provider.GetRequiredService<TInterceptor>()));
        return builder;
    }

    /// <summary>
    /// 注册连接 Observer 实例。
    /// </summary>
    /// <param name="builder">客户端注册上下文。</param>
    /// <param name="observer">Observer 实例。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder AddConnectionObserver(
        this IMqttZeroClientBuilder builder,
        IMqttZeroClientConnectionObserver observer)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(observer);
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.ConnectionObservers.Add(_ => observer));
        return builder;
    }

    /// <summary>
    /// 注册瞬态连接 Observer。
    /// </summary>
    /// <typeparam name="TObserver">Observer 类型。</typeparam>
    /// <param name="builder">客户端注册上下文。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder AddConnectionObserver<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TObserver>(
        this IMqttZeroClientBuilder builder)
        where TObserver : class, IMqttZeroClientConnectionObserver
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddTransient<TObserver>();
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.ConnectionObservers.Add(
                static provider => provider.GetRequiredService<TObserver>()));
        return builder;
    }

    /// <summary>
    /// 使用自定义传输实例。
    /// </summary>
    /// <param name="builder">客户端注册上下文。</param>
    /// <param name="transport">传输实例。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder UseTransport(
        this IMqttZeroClientBuilder builder,
        IMqttZeroClientTransport transport)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(transport);
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.TransportFactory = _ => transport);
        return builder;
    }

    /// <summary>
    /// 注册瞬态自定义传输。
    /// </summary>
    /// <typeparam name="TTransport">传输类型。</typeparam>
    /// <param name="builder">客户端注册上下文。</param>
    /// <returns>同一个构建器。</returns>
    public static IMqttZeroClientBuilder UseTransport<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TTransport>(
        this IMqttZeroClientBuilder builder)
        where TTransport : class, IMqttZeroClientTransport
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddTransient<TTransport>();
        builder.Services.Configure<MqttZeroClientOptions>(
            builder.Name,
            options => options.TransportFactory =
                static provider => provider.GetRequiredService<TTransport>());
        return builder;
    }
}

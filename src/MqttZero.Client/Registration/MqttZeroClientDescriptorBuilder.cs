using MqttZero.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client.Registration;

/// <summary>
/// 把注册写入 descriptor 的构建器实现；DI 后端会额外注册 handler 类型。
/// </summary>
internal sealed class MqttZeroClientDescriptorBuilder : IMqttZeroClientBuilder
{
    private readonly MqttZeroClientDescriptor _descriptor;
    private readonly IServiceCollection _services;

    /// <summary>
    /// 初始化构建器。
    /// </summary>
    public MqttZeroClientDescriptorBuilder(
        MqttZeroClientDescriptor descriptor,
        IServiceCollection services)
    {
        _descriptor = descriptor;
        _services = services;
    }

    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    public string Name
    {
        get
        {
            return _descriptor.Name;
        }
    }

    /// <summary>
    /// 注册一个消息处理器。
    /// </summary>
    public IMqttZeroClientBuilder AddMessageHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        string topicFilter,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce,
        bool noLocal = false,
        bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendAtSubscribe)
        where THandler : class, IMqttZeroClientHandler
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        return AddMessageHandler<THandler>(new MqttZeroClientSubscription
        {
            TopicFilter = topicFilter,
            QualityOfServiceLevel = qualityOfService,
            NoLocal = noLocal,
            RetainAsPublished = retainAsPublished,
            RetainHandling = retainHandling
        });
    }

    /// <summary>
    /// 注册一个消息处理器。
    /// </summary>
    public IMqttZeroClientBuilder AddMessageHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        MqttZeroClientSubscription subscription)
        where THandler : class, IMqttZeroClientHandler
    {
        ArgumentNullException.ThrowIfNull(subscription);
        _services.AddScoped<THandler>();
        _descriptor.Handlers.Add(new MqttZeroClientTypedHandlerRegistration
        {
            Subscription = subscription,
            HandlerType = typeof(THandler),
            Factory = static provider => provider.GetRequiredService<THandler>()
        });
        return this;
    }

    /// <summary>
    /// 注册一个消息处理器。
    /// </summary>
    public IMqttZeroClientBuilder AddMessageHandler(
        IMqttZeroClientHandler handler,
        string topicFilter,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce,
        bool noLocal = false,
        bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendAtSubscribe)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(topicFilter);
        _descriptor.Handlers.Add(new MqttZeroClientInstanceHandlerRegistration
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
        });
        return this;
    }

    /// <summary>
    /// 注册一个消息处理器。
    /// </summary>
    public IMqttZeroClientBuilder AddMessageHandler(
        string topicFilter,
        Func<MqttZeroClientMessageContext, CancellationToken, ValueTask> handler,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        ArgumentNullException.ThrowIfNull(handler);
        _descriptor.Handlers.Add(new MqttZeroClientDelegateHandlerRegistration
        {
            Subscription = new MqttZeroClientSubscription
            {
                TopicFilter = topicFilter,
                QualityOfServiceLevel = qualityOfService
            },
            Handler = handler
        });
        return this;
    }

    /// <summary>
    /// 注册发布拦截器。
    /// </summary>
    public IMqttZeroClientBuilder AddPublishInterceptor(
        IMqttZeroClientPublishInterceptor interceptor)
    {
        ArgumentNullException.ThrowIfNull(interceptor);
        _descriptor.PublishInterceptors.Add(_ => interceptor);
        return this;
    }

    /// <summary>
    /// 从容器解析并注册发布拦截器。
    /// </summary>
    public IMqttZeroClientBuilder AddPublishInterceptor<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TInterceptor>()
        where TInterceptor : class, IMqttZeroClientPublishInterceptor
    {
        _services.TryAddSingleton<TInterceptor>();
        _descriptor.PublishInterceptors.Add(
            static provider => provider.GetRequiredService<TInterceptor>());
        return this;
    }

    /// <summary>
    /// 注册连接拦截器。
    /// </summary>
    public IMqttZeroClientBuilder AddConnectionInterceptor(
        IMqttZeroClientConnectionInterceptor interceptor)
    {
        ArgumentNullException.ThrowIfNull(interceptor);
        _descriptor.ConnectionInterceptors.Add(_ => interceptor);
        return this;
    }

    /// <summary>
    /// 从容器解析并注册连接拦截器。
    /// </summary>
    public IMqttZeroClientBuilder AddConnectionInterceptor<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TInterceptor>()
        where TInterceptor : class, IMqttZeroClientConnectionInterceptor
    {
        _services.TryAddSingleton<TInterceptor>();
        _descriptor.ConnectionInterceptors.Add(
            static provider => provider.GetRequiredService<TInterceptor>());
        return this;
    }

    /// <summary>
    /// 使用自定义传输。
    /// </summary>
    public IMqttZeroClientBuilder UseTransport(IMqttZeroClientTransport transport)
    {
        ArgumentNullException.ThrowIfNull(transport);
        _descriptor.Transport = _ => transport;
        return this;
    }

    /// <summary>
    /// 从容器解析并使用自定义传输。
    /// </summary>
    public IMqttZeroClientBuilder UseTransport<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TTransport>()
        where TTransport : class, IMqttZeroClientTransport
    {
        _services.TryAddSingleton<TTransport>();
        _descriptor.Transport = static provider =>
            provider.GetRequiredService<TTransport>();
        return this;
    }
}

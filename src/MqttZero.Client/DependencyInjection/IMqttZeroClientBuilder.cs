using MqttZero.Protocol;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 单条客户端的注册能力。
/// </summary>
public interface IMqttZeroClientBuilder
{
    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    string Name { get; }

    /// <summary>
    /// 注册一个类 handler，并在连接建立时订阅指定过滤器。
    /// </summary>
    /// <typeparam name="THandler">handler 类型。</typeparam>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="qualityOfService">订阅的服务质量等级。</param>
    /// <param name="noLocal">是否抑制自身发布。</param>
    /// <param name="retainAsPublished">是否保留发布端的 RETAIN 标志。</param>
    /// <param name="retainHandling">保留消息的投递方式。</param>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder AddMessageHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        string topicFilter,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce,
        bool noLocal = false,
        bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendAtSubscribe)
        where THandler : class, IMqttZeroClientHandler;

    /// <summary>
    /// 注册一个类 handler，并在连接建立时订阅指定请求。
    /// </summary>
    /// <typeparam name="THandler">handler 类型。</typeparam>
    /// <param name="subscription">订阅请求。</param>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder AddMessageHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        MqttZeroClientSubscription subscription)
        where THandler : class, IMqttZeroClientHandler;

    /// <summary>
    /// 注册一个单例 handler 实例。
    /// </summary>
    /// <param name="handler">handler 实例。</param>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="qualityOfService">订阅的服务质量等级。</param>
    /// <param name="noLocal">是否抑制自身发布。</param>
    /// <param name="retainAsPublished">是否保留发布端的 RETAIN 标志。</param>
    /// <param name="retainHandling">保留消息的投递方式。</param>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder AddMessageHandler(
        IMqttZeroClientHandler handler,
        string topicFilter,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce,
        bool noLocal = false,
        bool retainAsPublished = false,
        MqttRetainHandling retainHandling = MqttRetainHandling.SendAtSubscribe);

    /// <summary>
    /// 注册一个委托 handler。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="handler">处理回调。</param>
    /// <param name="qualityOfService">订阅的服务质量等级。</param>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder AddMessageHandler(
        string topicFilter,
        Func<MqttZeroClientMessageContext, CancellationToken, ValueTask> handler,
        MqttQualityOfServiceLevel qualityOfService = MqttQualityOfServiceLevel.AtLeastOnce);

    /// <summary>
    /// 注册发布拦截器。
    /// </summary>
    /// <param name="interceptor">拦截器实例。</param>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder AddPublishInterceptor(
        IMqttZeroClientPublishInterceptor interceptor);

    /// <summary>
    /// 从容器解析并注册发布拦截器。
    /// </summary>
    /// <typeparam name="TInterceptor">拦截器类型。</typeparam>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder AddPublishInterceptor<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TInterceptor>()
        where TInterceptor : class, IMqttZeroClientPublishInterceptor;

    /// <summary>
    /// 注册连接拦截器。
    /// </summary>
    /// <param name="interceptor">拦截器实例。</param>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder AddConnectionInterceptor(
        IMqttZeroClientConnectionInterceptor interceptor);

    /// <summary>
    /// 从容器解析并注册连接拦截器。
    /// </summary>
    /// <typeparam name="TInterceptor">拦截器类型。</typeparam>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder AddConnectionInterceptor<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TInterceptor>()
        where TInterceptor : class, IMqttZeroClientConnectionInterceptor;

    /// <summary>
    /// 使用自定义传输。
    /// </summary>
    /// <param name="transport">传输实例。</param>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder UseTransport(IMqttZeroClientTransport transport);

    /// <summary>
    /// 从容器解析并使用自定义传输。
    /// </summary>
    /// <typeparam name="TTransport">传输类型。</typeparam>
    /// <returns>同一个构建器。</returns>
    IMqttZeroClientBuilder UseTransport<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TTransport>()
        where TTransport : class, IMqttZeroClientTransport;
}

namespace MqttZero.Client.Interceptors;

/// <summary>
/// 在发布写出前拦截发布。
/// </summary>
public interface IMqttZeroClientPublishInterceptor
{
    /// <summary>
    /// 拦截一次发布。
    /// </summary>
    /// <param name="context">可修改的发布上下文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>是否继续发布。</returns>
    ValueTask<MqttZeroClientInterceptionResult> InterceptAsync(
        MqttZeroClientPublishContext context,
        CancellationToken cancellationToken);
}

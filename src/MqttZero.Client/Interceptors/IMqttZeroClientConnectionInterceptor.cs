using MqttZero.Protocol;

namespace MqttZero.Client.Interceptors;

/// <summary>
/// 在发起连接前拦截连接。
/// </summary>
public interface IMqttZeroClientConnectionInterceptor
{
    /// <summary>
    /// 拦截一次连接。
    /// </summary>
    /// <param name="context">连接上下文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>是否继续连接。</returns>
    ValueTask<MqttZeroClientInterceptionResult> InterceptAsync(
        MqttZeroClientConnectionContext context,
        CancellationToken cancellationToken);
}

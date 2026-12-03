namespace MqttZero.Client;

/// <summary>
/// 观察客户端连接生命周期。
/// </summary>
public interface IMqttZeroClientConnectionObserver
{
    /// <summary>
    /// 客户端连接和初始订阅全部完成后调用。
    /// </summary>
    /// <param name="context">连接建立上下文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示通知完成的任务。</returns>
    ValueTask OnConnectedAsync(
        MqttZeroClientConnectedContext context,
        CancellationToken cancellationToken);

    /// <summary>
    /// 已建立的连接结束时调用。
    /// </summary>
    /// <param name="context">连接断开上下文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示通知完成的任务。</returns>
    ValueTask OnDisconnectedAsync(
        MqttZeroClientDisconnectedContext context,
        CancellationToken cancellationToken);
}

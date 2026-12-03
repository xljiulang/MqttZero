namespace MqttZero.Client.Handlers;

/// <summary>
/// 处理订阅到的应用消息。
/// </summary>
public interface IMqttZeroClientHandler
{
    /// <summary>
    /// 处理一条应用消息。
    /// </summary>
    /// <param name="context">消息上下文。</param>
    /// <param name="cancellationToken">连接关闭时取消的令牌。</param>
    /// <returns>表示异步处理的任务。</returns>
    ValueTask HandleAsync(
        MqttZeroClientMessageContext context,
        CancellationToken cancellationToken);
}

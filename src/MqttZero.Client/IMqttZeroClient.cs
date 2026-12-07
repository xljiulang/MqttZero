
using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 一条 MQTT 客户端连接。
/// </summary>
public interface IMqttZeroClient : IAsyncDisposable
{
    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    string Name { get; }

    /// <summary>
    /// 获取客户端标识。
    /// </summary>
    string ClientId { get; }

    /// <summary>
    /// 获取当前连接状态。
    /// </summary>
    MqttZeroClientState State { get; }

    /// <summary>
    /// 获取 Broker 是否恢复了已有会话。
    /// </summary>
    bool SessionPresent { get; }

    /// <summary>
    /// 获取当前使用的传输类型。
    /// </summary>
    MqttZeroTransportKind TransportKind { get; }

    /// <summary>
    /// 获取客户端接受的最大报文字节数。
    /// </summary>
    uint MaximumPacketSize { get; }

    /// <summary>
    /// 建立连接。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    ValueTask<MqttZeroClientConnectResult> ConnectAsync(
        CancellationToken cancellationToken = default);

    /// <summary>
    /// 优雅断开当前连接；之后仍可显式再次连接。
    /// </summary>
    /// <param name="options">断开参数。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    ValueTask DisconnectAsync(
        MqttZeroClientDisconnectOptions? options = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// 发布一条消息。
    /// </summary>
    /// <param name="message">待发布的消息。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>发布确认结果。</returns>
    ValueTask<MqttZeroClientPublishResult> PublishAsync(
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// 订阅主题过滤器。
    /// </summary>
    /// <param name="subscriptions">订阅请求。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>订阅确认结果。</returns>
    ValueTask<IReadOnlyList<MqttZeroSubscriptionResult>> SubscribeAsync(
        IReadOnlyList<MqttZeroClientSubscriptionOptions> subscriptions,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// 退订主题过滤器。
    /// </summary>
    /// <param name="topicFilters">主题过滤器。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>按输入顺序排列的逐项退订结果。</returns>
    ValueTask<IReadOnlyList<MqttZeroUnsubscriptionResult>> UnsubscribeAsync(
        IReadOnlyList<MqttZeroTopicFilter> topicFilters,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// 发送 PINGREQ 并等待 PINGRESP。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    ValueTask PingAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// 获取诊断快照。
    /// </summary>
    /// <returns>诊断快照。</returns>
    MqttZeroClientDiagnosticsSnapshot GetDiagnostics();
}

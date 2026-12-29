using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks;

internal interface IBenchmarkMqttClient : IAsyncDisposable
{
    bool IsConnected { get; }

    BenchmarkDeliveryTracker Delivery { get; }

    long ReceivedMessageCount { get; }

    /// <summary>
    /// 获取已写出、但可能尚未收到确认的 PUBLISH 数量。
    /// </summary>
    long SentMessageCount { get; }

    ValueTask ConnectAsync(
        string clientId,
        CancellationToken cancellationToken);

    ValueTask SubscribeAsync(
        string topicFilter,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        CancellationToken cancellationToken);

    ValueTask PublishAsync(
        string topic,
        ReadOnlyMemory<byte> payload,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        uint? messageExpiryInterval = null,
        CancellationToken cancellationToken = default);

    ValueTask DisconnectAsync(CancellationToken cancellationToken);
}

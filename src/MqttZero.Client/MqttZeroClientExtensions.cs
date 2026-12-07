using MqttZero.Protocol;
using MqttZero.Memory;
using MqttZero.IO;
using System.Buffers;
using System.IO.Pipelines;


namespace MqttZero.Client;

/// <summary>
/// 客户端发布便捷扩展。
/// </summary>
public static class MqttZeroClientExtensions
{
    /// <summary>
    /// 用负载序列发布一条消息。
    /// </summary>
    /// <param name="client">MQTT 客户端。</param>
    /// <param name="topic">主题名。</param>
    /// <param name="payload">负载。</param>
    /// <param name="qualityOfService">服务质量等级。</param>
    /// <param name="retain">是否作为保留消息发布。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>发布确认结果。</returns>
    public static ValueTask<MqttZeroClientPublishResult> PublishAsync(
        this IMqttZeroClient client,
        string topic,
        ReadOnlySequence<byte> payload,
        MqttQualityOfServiceLevel qualityOfService,
        bool retain = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        return client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = topic,
                Payload = payload,
                QualityOfServiceLevel = qualityOfService,
                Retain = retain
            },
            cancellationToken);
    }

    /// <summary>
    /// 用单段负载发布一条消息。
    /// </summary>
    /// <param name="client">MQTT 客户端。</param>
    /// <param name="topic">主题名。</param>
    /// <param name="payload">负载。</param>
    /// <param name="qualityOfService">服务质量等级。</param>
    /// <param name="retain">是否作为保留消息发布。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>发布确认结果。</returns>
    public static ValueTask<MqttZeroClientPublishResult> PublishAsync(
        this IMqttZeroClient client,
        string topic,
        ReadOnlyMemory<byte> payload,
        MqttQualityOfServiceLevel qualityOfService,
        bool retain = false,
        CancellationToken cancellationToken = default)
    {
        return client.PublishAsync(
            topic,
            new ReadOnlySequence<byte>(payload),
            qualityOfService,
            retain,
            cancellationToken);
    }

    /// <summary>
    /// 用管道负载工厂发布一条消息。
    /// </summary>
    /// <param name="client">MQTT 客户端。</param>
    /// <param name="topic">主题名。</param>
    /// <param name="payloadFactory">写入负载的回调。</param>
    /// <param name="qualityOfService">服务质量等级。</param>
    /// <param name="retain">是否作为保留消息发布。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>发布确认结果。</returns>
    public static async ValueTask<MqttZeroClientPublishResult> PublishAsync(
        this IMqttZeroClient client,
        string topic,
        Func<PipeWriter, ValueTask> payloadFactory,
        MqttQualityOfServiceLevel qualityOfService,
        bool retain = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(payloadFactory);
        if (client.State != MqttZeroClientState.Connected)
        {
            throw new MqttZeroClientException(
                $"The MQTT client '{client.Name}' is not connected.");
        }

        uint outboundMaximum = client is MqttZeroClient implementation
            ? implementation.MaximumOutboundPacketSize
            : uint.MaxValue;
        int maximumPacketSize = (int)Math.Min(outboundMaximum, int.MaxValue);
        ArrayPool<byte> arrayPool = ResolveArrayPool(client);
        await using MqttZeroPayloadOwner owner =
            await MqttZeroPayloadOwnerFactory.CreateMultiSegmentAsync(
                async writer =>
                {
                    MqttZeroLimitedPipeWriter limitedWriter = new(
                        writer,
                        maximumPacketSize);
                    await payloadFactory(limitedWriter).ConfigureAwait(false);
                    await limitedWriter
                        .FlushAsync(cancellationToken)
                        .ConfigureAwait(false);
                },
                arrayPool,
                cancellationToken).ConfigureAwait(false);
        return await client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = topic,
                Payload = owner.Payload,
                QualityOfServiceLevel = qualityOfService,
                Retain = retain
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// 用流发布一条消息；调用方保留流的所有权。
    /// </summary>
    /// <param name="client">MQTT 客户端。</param>
    /// <param name="topic">主题名。</param>
    /// <param name="payload">负载流。</param>
    /// <param name="qualityOfService">服务质量等级。</param>
    /// <param name="retain">是否作为保留消息发布。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>发布确认结果。</returns>
    public static ValueTask<MqttZeroClientPublishResult> PublishAsync(
        this IMqttZeroClient client,
        string topic,
        Stream payload,
        MqttQualityOfServiceLevel qualityOfService,
        bool retain = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        ArrayPool<byte> arrayPool = ResolveArrayPool(client);
        return client.PublishAsync(
            topic,
            writer => MqttZeroStreamCopy.CopyToPipeAsync(
                payload,
                writer,
                arrayPool,
                cancellationToken),
            qualityOfService,
            retain,
            cancellationToken);
    }

    /// <summary>
    /// 解析客户端使用的数组池。
    /// </summary>
    /// <param name="client">客户端。</param>
    /// <returns>数组池。</returns>
    private static ArrayPool<byte> ResolveArrayPool(
        IMqttZeroClient client)
    {
        return client is MqttZeroClient concrete
            ? concrete.ArrayPool
            : ArrayPool<byte>.Shared;
    }
}

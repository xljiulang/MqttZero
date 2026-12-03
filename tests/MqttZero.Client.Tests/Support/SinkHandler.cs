
using System.Buffers;

namespace MqttZero.Client.Tests.Support;

internal sealed class SinkHandler : IMqttZeroClientHandler
{
    private readonly MessageSink _sink;

    public SinkHandler(MessageSink sink)
    {
        _sink = sink;
    }

    public ValueTask HandleAsync(
        MqttZeroClientMessageContext context,
        CancellationToken cancellationToken)
    {
        MqttZeroClientMessageContext snapshot = new()
        {
            ClientName = context.ClientName,
            ClientId = context.ClientId,
            Topic = context.Topic,
            Payload = new ReadOnlySequence<byte>(context.Payload.ToArray()),
            QualityOfService = context.QualityOfService,
            Retain = context.Retain,
            Duplicate = context.Duplicate,
            UserProperties = context.UserProperties,
            ContentType = context.ContentType,
            ResponseTopic = context.ResponseTopic,
            CorrelationData = context.CorrelationData,
            SubscriptionIdentifiers = context.SubscriptionIdentifiers,
            ReceivedAt = context.ReceivedAt
        };
        return _sink.WriteAsync(snapshot);
    }
}

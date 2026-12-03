
using System.Buffers;

namespace MqttZero.Client.Tests.Support;

internal sealed class SinkHandler : IMqttZeroClientMessageHandler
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
            Client = context.Client,
            Topic = context.Topic,
            Payload = new ReadOnlySequence<byte>(context.Payload.ToArray()),
            QualityOfServiceLevel = context.QualityOfServiceLevel,
            Retain = context.Retain,
            Duplicate = context.Duplicate,
            Properties = context.Properties,
            SubscriptionIdentifiers = context.SubscriptionIdentifiers,
            ReceivedAt = context.ReceivedAt
        };
        return _sink.WriteAsync(snapshot);
    }
}

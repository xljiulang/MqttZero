using MqttZero.Client.Handlers;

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
        return _sink.WriteAsync(context);
    }
}

using System.Threading.Channels;
using MqttZero.Client.Handlers;

namespace MqttZero.Client.Tests.Support;

internal sealed class MessageSink
{
    private readonly Channel<MqttZeroClientMessageContext> _channel =
        Channel.CreateUnbounded<MqttZeroClientMessageContext>();

    public ValueTask WriteAsync(MqttZeroClientMessageContext context)
    {
        return _channel.Writer.TryWrite(context)
            ? ValueTask.CompletedTask
            : _channel.Writer.WriteAsync(context);
    }

    public async ValueTask<MqttZeroClientMessageContext> ReadAsync(
        CancellationToken cancellationToken)
    {
        return await _channel.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
    }
}

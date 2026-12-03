using MqttZero.Client.Handlers;
using Microsoft.Extensions.Logging;

namespace MqttZero.Client.Sample;

internal sealed class SampleHandler : IMqttZeroClientHandler
{
    private readonly ILogger<SampleHandler> _logger;

    public SampleHandler(ILogger<SampleHandler> logger)
    {
        _logger = logger;
    }

    public ValueTask HandleAsync(
        MqttZeroClientMessageContext context,
        CancellationToken cancellationToken)
    {
        SampleLogging.Received(_logger, context.Topic, context.Payload.Length);
        return ValueTask.CompletedTask;
    }
}

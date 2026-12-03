using Microsoft.Extensions.Logging;

namespace MqttZero.Client.Sample;

internal static partial class SampleLogging
{
    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Information,
        Message = "Received {Topic} with {Length} payload bytes.")]
    public static partial void Received(ILogger logger, string topic, long length);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Warning,
        Message = "Publish failed; waiting for the client to reconnect.")]
    public static partial void PublishFailed(ILogger logger, Exception exception);
}

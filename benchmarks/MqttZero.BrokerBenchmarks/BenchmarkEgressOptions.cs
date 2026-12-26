using MqttZero.Server;
using MqttZero.Server.Clients;
using System.Globalization;

namespace MqttZero.BrokerBenchmarks;

internal sealed record BenchmarkEgressOptions(
    int OutboundBatchBytes,
    int OutboundBatchMessages,
    string PublishWriteLayout = "auto")
{
    private const int DefaultBytes = 512 * 1024;
    private const int DefaultMessages = 128;

    public static BenchmarkEgressOptions Parse(
        IReadOnlyDictionary<string, string> arguments)
    {
        ArgumentNullException.ThrowIfNull(arguments);
        return new BenchmarkEgressOptions(
            ParsePositive(arguments, "outbound-batch-bytes", DefaultBytes),
            ParsePositive(
                arguments,
                "outbound-batch-messages",
                DefaultMessages),
            ParsePublishWriteLayout(arguments));
    }

    public void ApplyTo(MqttZeroOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.OutboundBatchBytes = OutboundBatchBytes;
        options.OutboundBatchMessages = OutboundBatchMessages;
        options.PublishWriteModeOverride =
            ResolvePublishWriteMode(PublishWriteLayout);
    }

    private static string ParsePublishWriteLayout(
        IReadOnlyDictionary<string, string> arguments)
    {
        if (!arguments.TryGetValue(
                "publish-write-layout",
                out string? value) ||
            string.IsNullOrWhiteSpace(value))
        {
            return "auto";
        }

        string normalized = value.Trim().ToLowerInvariant();
        _ = ResolvePublishWriteMode(normalized);
        return normalized;
    }

    private static MqttZeroPublishWriteMode? ResolvePublishWriteMode(
        string layout)
    {
        return layout switch
        {
            "auto" => null,
            "single-span" => MqttZeroPublishWriteMode.SingleSpan,
            "header-then-payload" =>
                MqttZeroPublishWriteMode.HeaderThenPayload,
            "streaming" => MqttZeroPublishWriteMode.StreamingEncode,
            _ => throw new ArgumentOutOfRangeException(
                nameof(layout),
                layout,
                "Expected auto, single-span, header-then-payload or streaming.")
        };
    }

    private static int ParsePositive(
        IReadOnlyDictionary<string, string> arguments,
        string name,
        int defaultValue)
    {
        if (!arguments.TryGetValue(name, out string? value))
        {
            return defaultValue;
        }

        if (!int.TryParse(
                value,
                NumberStyles.Integer,
                CultureInfo.InvariantCulture,
                out int parsed) ||
            parsed <= 0)
        {
            throw new ArgumentOutOfRangeException(
                name,
                value,
                "The value must be greater than zero.");
        }

        return parsed;
    }
}

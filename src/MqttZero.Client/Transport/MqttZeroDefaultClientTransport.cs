using System.IO.Pipelines;

namespace MqttZero.Client.Transport;

/// <summary>
/// 按端点方案选择内置传输：mqtt/mqtts 走 TCP，ws/wss 走 WebSocket。
/// </summary>
public sealed class MqttZeroDefaultClientTransport : IMqttZeroClientTransport
{
    /// <inheritdoc />
    public ValueTask<IDuplexPipe> ConnectAsync(
        MqttZeroClientTransportContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.EndPoint.Scheme.ToLowerInvariant() switch
        {
            "mqtt" or "mqtts" => new MqttZeroTcpClientTransport()
                .ConnectAsync(context, cancellationToken),
            "ws" or "wss" => new MqttZeroWebSocketClientTransport()
                .ConnectAsync(context, cancellationToken),
            _ => throw new NotSupportedException(
                $"The endpoint scheme '{context.EndPoint.Scheme}' is not supported by the default transport.")
        };
    }
}

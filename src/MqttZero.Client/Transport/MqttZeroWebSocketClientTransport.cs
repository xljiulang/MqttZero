using System.IO.Pipelines;
using System.Net.WebSockets;

namespace MqttZero.Client.Transport;

/// <summary>
/// 基于 WebSocket 的 MQTT 客户端传输；使用 <c>mqtt</c> 子协议。
/// </summary>
public sealed class MqttZeroWebSocketClientTransport : IMqttZeroClientTransport
{
    /// <inheritdoc />
    public async ValueTask<IDuplexPipe> ConnectAsync(
        MqttZeroClientTransportContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ClientWebSocket webSocket = new();
        try
        {
            webSocket.Options.AddSubProtocol("mqtt");
            webSocket.Options.KeepAliveInterval = Timeout.InfiniteTimeSpan;
            if (context.Tls.ClientCertificates != null)
            {
                webSocket.Options.ClientCertificates =
                    context.Tls.ClientCertificates;
            }

            if (context.Tls.RemoteCertificateValidationCallback != null)
            {
                webSocket.Options.RemoteCertificateValidationCallback =
                    context.Tls.RemoteCertificateValidationCallback;
            }

            context.ConfigureWebSocket?.Invoke(webSocket.Options);
            await webSocket.ConnectAsync(context.EndPoint, cancellationToken)
                .ConfigureAwait(false);
            return new MqttZeroWebSocketDuplexPipe(webSocket);
        }
        catch
        {
            webSocket.Dispose();
            throw;
        }
    }
}

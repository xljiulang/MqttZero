using System.IO.Pipelines;
using System.Net.Security;
using System.Net.Sockets;

namespace MqttZero.Client.Transport;

/// <summary>
/// 基于 TCP（可选 TLS）的客户端传输。
/// </summary>
public sealed class MqttZeroTcpClientTransport : IMqttZeroClientTransport
{
    private const int DefaultMqttPort = 1883;
    private const int DefaultMqttsPort = 8883;

    /// <inheritdoc />
    public async ValueTask<IDuplexPipe> ConnectAsync(
        MqttZeroClientTransportContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        Uri endPoint = context.EndPoint;
        bool secure = IsSecureScheme(endPoint);
        int port = ResolvePort(endPoint, secure);
        Socket socket = new(SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true
        };

        try
        {
            await socket.ConnectAsync(endPoint.Host, port, cancellationToken)
                .ConfigureAwait(false);
            Stream stream = new NetworkStream(socket, ownsSocket: true);
            if (secure)
            {
                stream = await AuthenticateAsync(stream, context, cancellationToken)
                    .ConfigureAwait(false);
            }

            return new MqttZeroStreamDuplexPipe(stream);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    /// <summary>
    /// 判断端点是否使用 TLS。
    /// </summary>
    private static bool IsSecureScheme(Uri endPoint)
    {
        return string.Equals(endPoint.Scheme, "mqtts", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// 解析端点端口。
    /// </summary>
    private static int ResolvePort(Uri endPoint, bool secure)
    {
        if (endPoint.Port > 0)
        {
            return endPoint.Port;
        }

        return secure ? DefaultMqttsPort : DefaultMqttPort;
    }

    /// <summary>
    /// 建立 TLS 会话。
    /// </summary>
    private static async ValueTask<Stream> AuthenticateAsync(
        Stream inner,
        MqttZeroClientTransportContext context,
        CancellationToken cancellationToken)
    {
        SslStream sslStream = new(inner, leaveInnerStreamOpen: false);
        SslClientAuthenticationOptions authenticationOptions = new()
        {
            TargetHost = context.Tls.TargetHost ?? context.EndPoint.Host
        };
        if (context.Tls.EnabledSslProtocols.HasValue)
        {
            authenticationOptions.EnabledSslProtocols =
                context.Tls.EnabledSslProtocols.Value;
        }

        if (context.Tls.ClientCertificates != null)
        {
            authenticationOptions.ClientCertificates =
                context.Tls.ClientCertificates;
        }

        if (context.Tls.RemoteCertificateValidationCallback != null)
        {
            authenticationOptions.RemoteCertificateValidationCallback =
                context.Tls.RemoteCertificateValidationCallback;
        }

        await sslStream.AuthenticateAsClientAsync(authenticationOptions, cancellationToken)
            .ConfigureAwait(false);
        return sslStream;
    }
}

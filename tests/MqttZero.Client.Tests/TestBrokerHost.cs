using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MqttZero.AspNetCore;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace MqttZero.Client.Tests;

internal sealed class TestBrokerHost : IAsyncDisposable
{
    private readonly WebApplication _application;

    private TestBrokerHost(WebApplication application, int port, string? certificateThumbprint)
    {
        _application = application;
        Port = port;
        CertificateThumbprint = certificateThumbprint;
    }

    public int Port { get; }

    public string? CertificateThumbprint { get; }

    public static Task<TestBrokerHost> StartTcpAsync()
    {
        return StartAsync(webSocket: false);
    }

    public static Task<TestBrokerHost> StartWebSocketAsync()
    {
        return StartAsync(webSocket: true, secure: false);
    }

    public static Task<TestBrokerHost> StartSecureWebSocketAsync()
    {
        return StartAsync(webSocket: true, secure: true);
    }

    public async ValueTask DisposeAsync()
    {
        await _application.StopAsync().ConfigureAwait(false);
        await _application.DisposeAsync().ConfigureAwait(false);
    }

    private static async Task<TestBrokerHost> StartAsync(bool webSocket, bool secure = false)
    {
        int port = GetFreePort();
        string? certificateThumbprint = null;
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        if (secure)
        {
            X509Certificate2 certificate = CreateSelfSignedCertificate();
            certificateThumbprint = certificate.Thumbprint;
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(
                    IPAddress.Loopback,
                    port,
                    listen => listen.UseHttps(certificate));
            });
        }
        else if (webSocket)
        {
            builder.WebHost.UseUrls($"http://127.0.0.1:{port}");
        }
        else
        {
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(
                    IPAddress.Loopback,
                    port,
                    listen => listen.UseMqttZero());
            });
        }

        builder.Services.AddMqttZero();
        WebApplication application = builder.Build();
        if (webSocket)
        {
            application.UseWebSockets();
            application.MapMqttZero("/mqtt");
        }

        await application.StartAsync(TestContext.Current.CancellationToken)
            .ConfigureAwait(false);
        return new TestBrokerHost(application, port, certificateThumbprint);
    }

    private static X509Certificate2 CreateSelfSignedCertificate()
    {
        using RSA rsa = RSA.Create(2048);
        CertificateRequest request = new(
            "CN=localhost",
            rsa,
            HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1);
        using X509Certificate2 certificate = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddDays(-1),
            DateTimeOffset.UtcNow.AddDays(1));
        byte[] pfx = certificate.Export(X509ContentType.Pfx, "mqttzero");
        return X509CertificateLoader.LoadPkcs12(pfx, "mqttzero");
    }

    private static int GetFreePort()
    {
        using Socket socket = new(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        IPEndPoint? endPoint = socket.LocalEndPoint as IPEndPoint;
        return endPoint?.Port ?? throw new InvalidOperationException(
            "The test socket did not expose a local endpoint.");
    }
}

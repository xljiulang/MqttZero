using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MqttZero.AspNetCore;
using System.Net;
using System.Net.Sockets;

namespace MqttZero.Client.Tests;

internal sealed class TestBrokerHost : IAsyncDisposable
{
    private readonly WebApplication _application;

    private TestBrokerHost(WebApplication application, int port)
    {
        _application = application;
        Port = port;
    }

    public int Port { get; }

    public static Task<TestBrokerHost> StartTcpAsync()
    {
        return StartAsync(webSocket: false);
    }

    public static Task<TestBrokerHost> StartWebSocketAsync()
    {
        return StartAsync(webSocket: true);
    }

    public async ValueTask DisposeAsync()
    {
        await _application.StopAsync().ConfigureAwait(false);
        await _application.DisposeAsync().ConfigureAwait(false);
    }

    private static async Task<TestBrokerHost> StartAsync(bool webSocket)
    {
        int port = GetFreePort();
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        if (webSocket)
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
        return new TestBrokerHost(application, port);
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

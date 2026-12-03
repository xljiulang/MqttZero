using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using MqttZero.Client.DependencyInjection;
using MqttZero.Client.Handlers;
using MqttZero.Client.Hosting;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Buffers;
using System.Text;
using System.Threading.Channels;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientFactoryTests
{
    [Fact(Timeout = 30_000)]
    public async Task PublishesThroughDelegateHandlers()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        Channel<MqttZeroClientMessageContext> channel =
            Channel.CreateUnbounded<MqttZeroClientMessageContext>();
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient(
            "edge",
            options =>
            {
                options.EndPoint = new Uri($"mqtt://127.0.0.1:{broker.Port}");
                options.ProtocolVersion = MqttProtocolVersion.V500;
                options.ConnectOnStart = false;
                options.Reconnect.Enabled = false;
            })
            .AddMessageHandler(
                "test/#",
                (context, token) =>
                {
                    MqttZeroClientMessageContext snapshot = new()
                    {
                        ClientName = context.ClientName,
                        ClientId = context.ClientId,
                        Topic = context.Topic,
                        Payload = context.Payload.ToArray(),
                        QualityOfService = context.QualityOfService,
                        ReceivedAt = context.ReceivedAt
                    };
                    return channel.Writer.WriteAsync(snapshot, token);
                });
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClient client = provider.GetClient("edge");
        await client.ConnectAsync(cancellationToken);
        await client.PublishAsync(
            "test/direct",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("hello")),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await channel.Reader
            .ReadAsync(cancellationToken);
        Assert.Equal("test/direct", received.Topic);
        Assert.Equal("hello", Encoding.UTF8.GetString(received.Payload.ToArray()));
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishesThroughInstanceHandlers()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        MessageSink sink = new();
        SinkHandler handler = new(sink);
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient(
            "edge",
            options =>
            {
                options.EndPoint = new Uri($"mqtt://127.0.0.1:{broker.Port}");
                options.ProtocolVersion = MqttProtocolVersion.V500;
                options.ConnectOnStart = false;
                options.Reconnect.Enabled = false;
            })
            .AddMessageHandler(handler, "test/#");
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClient client = provider.GetClient("edge");
        await client.ConnectAsync(cancellationToken);
        await client.PublishAsync(
            "test/instance",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("instance")),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await sink.ReadAsync(cancellationToken);
        Assert.Equal("test/instance", received.Topic);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishesThroughTypedHandlers()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500);
        IMqttZeroClient client = provider.GetClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);
        await client.PublishAsync(
            "test/typed",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("typed")),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await sink.ReadAsync(cancellationToken);
        Assert.Equal("test/typed", received.Topic);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task ResolvesGenericInterceptorsAndTransports()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient(
            "edge",
            options =>
            {
                options.EndPoint = new Uri($"mqtt://127.0.0.1:{broker.Port}");
                options.ProtocolVersion = MqttProtocolVersion.V500;
                options.ConnectOnStart = false;
                options.Reconnect.Enabled = false;
            })
            .AddPublishInterceptor<CountingPublishInterceptor>()
            .UseTransport<AbortableTransport>();
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClient client = provider.GetClient("edge");
        await client.ConnectAsync(cancellationToken);

        await client.PublishAsync(
            "test/generic",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("generic")),
            MqttQualityOfServiceLevel.AtMostOnce,
            cancellationToken: cancellationToken);

        CountingPublishInterceptor interceptor =
            provider.GetRequiredService<CountingPublishInterceptor>();
        Assert.Equal(1, interceptor.Count);
        AbortableTransport transport = provider.GetRequiredService<AbortableTransport>();
        Assert.True(transport.HasPipe);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task StopsClientsWhenTheContainerIsDisposed()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500);
        IMqttZeroClient client = provider.GetClient("edge");
        await client.ConnectAsync(cancellationToken);
        await provider.DisposeAsync();
        Assert.Equal(MqttZeroClientState.Stopped, client.State);
    }

    [Fact(Timeout = 30_000)]
    public async Task ReportsHealthThroughTheFactory()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient(options =>
        {
            options.EndPoint = new Uri($"mqtt://127.0.0.1:{broker.Port}");
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.ConnectOnStart = false;
            options.Reconnect.Enabled = false;
        });
        services.AddHealthChecks().AddMqttZeroClientHealthCheck();
        await using ServiceProvider provider = services.BuildServiceProvider();
        HealthCheckService healthChecks =
            provider.GetRequiredService<HealthCheckService>();
        IMqttZeroClient client = provider.GetRequiredService<IMqttZeroClient>();
        Assert.Equal(
            HealthStatus.Unhealthy,
            (await healthChecks.CheckHealthAsync(cancellationToken)).Status);
        await client.ConnectAsync(cancellationToken);
        Assert.Equal(
            HealthStatus.Healthy,
            (await healthChecks.CheckHealthAsync(cancellationToken)).Status);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }
}

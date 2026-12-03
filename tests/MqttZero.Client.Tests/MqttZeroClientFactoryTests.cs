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
    public async Task PublishesThroughDelegateHandlersWithoutDi()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        Channel<MqttZeroClientMessageContext> channel =
            Channel.CreateUnbounded<MqttZeroClientMessageContext>();
        await using MqttZeroClientFactory factory = new();
        factory.AddDefaultClient(options =>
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

        Assert.True(factory.HasDefaultClient);
        IMqttZeroClient client = factory.GetClient();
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

        await factory.DisposeAsync();
        Assert.Equal(MqttZeroClientState.Stopped, client.State);
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishesThroughInstanceHandlersWithoutDi()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        MessageSink sink = new();
        SinkHandler handler = new(sink);
        await using MqttZeroClientFactory factory = new();
        factory.AddClient("edge", options =>
        {
            options.EndPoint = new Uri($"mqtt://127.0.0.1:{broker.Port}");
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.ConnectOnStart = false;
            options.Reconnect.Enabled = false;
        })
        .AddMessageHandler(handler, "test/#");

        IMqttZeroClient client = factory.GetClient("edge");
        await client.ConnectAsync(cancellationToken);
        await client.PublishAsync(
            "test/instance",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("instance")),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken);
        Assert.Equal("test/instance", received.Topic);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishesThroughTypedHandlersWithAScopeFactory()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<MessageSink>();
        services.AddScoped<SinkHandler>();
        await using ServiceProvider provider = services.BuildServiceProvider();
        await using MqttZeroClientFactory factory = new(
            scopeFactory: provider.GetRequiredService<IServiceScopeFactory>());
        factory.AddClient("edge", options =>
        {
            options.EndPoint = new Uri($"mqtt://127.0.0.1:{broker.Port}");
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.ConnectOnStart = false;
            options.Reconnect.Enabled = false;
        })
        .AddMessageHandler<SinkHandler>("test/#");

        IMqttZeroClient client = factory.GetClient("edge");
        await client.ConnectAsync(cancellationToken);
        await client.PublishAsync(
            "test/typed",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("typed")),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MessageSink sink = provider.GetRequiredService<MessageSink>();
        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken);
        Assert.Equal("test/typed", received.Topic);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact]
    public void RejectsRegistrationAfterTheClientIsCreated()
    {
        MqttZeroClientFactory factory = new();
        factory.AddClient("edge", options =>
        {
            options.EndPoint = new Uri("mqtt://127.0.0.1:1883");
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.ConnectOnStart = false;
            options.Reconnect.Enabled = false;
        });
        _ = factory.GetClient("edge");
        Assert.Throws<InvalidOperationException>(
            () => factory.AddClient("edge", options => options.ClientId = "late"));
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
        using ServiceProvider provider = services.BuildServiceProvider();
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

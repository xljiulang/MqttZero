using Microsoft.Extensions.DependencyInjection;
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
            })
            .AddMessageHandler(
                "test/#",
                (context, token) =>
                {
                    MqttZeroClientMessageContext snapshot = new()
                    {
                        Client = context.Client,
                        Topic = context.Topic,
                        Payload = new ReadOnlySequence<byte>(context.Payload.ToArray()),
                        QualityOfServiceLevel = context.QualityOfServiceLevel,
                        ReceivedAt = context.ReceivedAt
                    };
                    return channel.Writer.WriteAsync(snapshot, token);
                });
        await using ServiceProvider provider = services.BuildServiceProvider();
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);
        await client.PublishAsync(
            "test/direct",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("hello")),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await channel.Reader
            .ReadAsync(cancellationToken);
        Assert.Same(client, received.Client);
        Assert.Equal("edge", received.Client.Name);
        Assert.Equal(client.ClientId, received.Client.ClientId);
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
            })
            .AddMessageHandler(handler, "test/#");
        await using ServiceProvider provider = services.BuildServiceProvider();
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);
        await client.PublishAsync(
            "test/instance",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("instance")),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await sink.ReadAsync(cancellationToken);
        Assert.Same(client, received.Client);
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
        await using IMqttZeroClient client = provider.CreateClient("edge");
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
    public async Task ContainerDisposalDoesNotOwnTransientClients()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);
        await provider.DisposeAsync();
        Assert.Equal(MqttZeroClientState.Connected, client.State);
    }
}

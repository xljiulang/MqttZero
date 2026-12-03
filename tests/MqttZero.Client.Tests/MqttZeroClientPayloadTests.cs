using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Buffers;
using System.Threading.Channels;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientPayloadTests
{
    private const int LargePayloadSize = 64 * 1024;

    [Fact(Timeout = 30_000)]
    public async Task ReceivesLargePayloadWithoutCopyingIt()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        Channel<PayloadSnapshot> channel = Channel.CreateUnbounded<PayloadSnapshot>();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            topicFilter: null,
            configure: builder => builder.AddMessageHandler(
                "test/#",
                (context, token) => channel.Writer.WriteAsync(CreateSnapshot(context), token)));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);

        byte[] payload = CreatePayload(0, LargePayloadSize);
        await PublishAsync(client, "test/large", payload, cancellationToken);

        PayloadSnapshot received = await channel.Reader.ReadAsync(cancellationToken);
        Assert.Equal("test/large", received.Topic);
        Assert.Equal(LargePayloadSize, received.Length);
        Assert.False(received.IsSingleSegment);
        Assert.Equal(payload, received.Payload);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task KeepsConsecutivePayloadsIndependent()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        Channel<PayloadSnapshot> channel = Channel.CreateUnbounded<PayloadSnapshot>();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            topicFilter: null,
            configure: builder => builder.AddMessageHandler(
                "test/#",
                (context, token) => channel.Writer.WriteAsync(CreateSnapshot(context), token)));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);

        byte[] first = CreatePayload(1, 16 * 1024);
        byte[] second = CreatePayload(2, 4 * 1024);
        await PublishAsync(client, "test/first", first, cancellationToken);
        await PublishAsync(client, "test/second", second, cancellationToken);

        PayloadSnapshot firstReceived = await channel.Reader.ReadAsync(cancellationToken);
        PayloadSnapshot secondReceived = await channel.Reader.ReadAsync(cancellationToken);
        Assert.Equal("test/first", firstReceived.Topic);
        Assert.Equal(first, firstReceived.Payload);
        Assert.Equal("test/second", secondReceived.Topic);
        Assert.Equal(second, secondReceived.Payload);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task KeepsPayloadReadableAfterAwaitingInsideTheHandler()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        Channel<PayloadSnapshot> channel = Channel.CreateUnbounded<PayloadSnapshot>();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            topicFilter: null,
            configure: builder => builder.AddMessageHandler(
                "test/#",
                async (context, token) =>
                {
                    await Task.Yield();
                    await channel.Writer.WriteAsync(CreateSnapshot(context), token);
                }));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);

        byte[] first = CreatePayload(3, 32 * 1024);
        byte[] second = CreatePayload(4, 8 * 1024);
        await PublishAsync(client, "test/awaited", first, cancellationToken);
        PayloadSnapshot firstReceived = await channel.Reader.ReadAsync(cancellationToken);
        Assert.Equal(first, firstReceived.Payload);

        await PublishAsync(client, "test/awaited", second, cancellationToken);
        PayloadSnapshot secondReceived = await channel.Reader.ReadAsync(cancellationToken);
        Assert.Equal(second, secondReceived.Payload);
        Assert.Equal(first, firstReceived.Payload);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private static byte[] CreatePayload(int seed, int length)
    {
        byte[] payload = new byte[length];
        for (int index = 0; index < payload.Length; index++)
        {
            payload[index] = (byte)((index + seed) % 251);
        }

        return payload;
    }

    private static PayloadSnapshot CreateSnapshot(MqttZeroClientMessageContext context)
    {
        return new PayloadSnapshot(
            context.Topic,
            context.Payload.Length,
            context.Payload.IsSingleSegment,
            context.Payload.ToArray());
    }

    private static ValueTask<MqttZeroClientPublishResult> PublishAsync(
        IMqttZeroClient client,
        string topic,
        byte[] payload,
        CancellationToken cancellationToken)
    {
        return client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = topic,
                Payload = new ReadOnlySequence<byte>(payload),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
            },
            cancellationToken);
    }

    private sealed record PayloadSnapshot(string Topic, long Length, bool IsSingleSegment, byte[] Payload);
}

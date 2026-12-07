using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientSubscriptionResultTests
{
    [Fact(Timeout = 30_000)]
    public async Task GroupsSubscriptionsBySubscriptionIdentifier()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, cancellationToken);

        Task<IReadOnlyList<MqttZeroSubscriptionResult>> subscribing = client
            .SubscribeAsync(
                [
                    CreateSubscription("without-id", null),
                    CreateSubscription("id-1-a", 1),
                    CreateSubscription("id-1-b", 1)
                ],
                cancellationToken)
            .AsTask();

        MqttSubscribePacket withoutIdentifier =
            Assert.IsType<MqttSubscribePacket>(
                await transport.ReadAsync(
                    MqttProtocolVersion.V500,
                    TimeSpan.FromSeconds(5),
                    cancellationToken));
        Assert.Null(withoutIdentifier.SubscriptionIdentifier);
        await SendSubAckAsync(
            transport,
            withoutIdentifier,
            [0],
            cancellationToken);

        MqttSubscribePacket withIdentifier = Assert.IsType<MqttSubscribePacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        Assert.Equal((uint)1, withIdentifier.SubscriptionIdentifier);
        Assert.Equal(2, withIdentifier.Subscriptions.Count);
        await SendSubAckAsync(
            transport,
            withIdentifier,
            [1, 2],
            cancellationToken);

        IReadOnlyList<MqttZeroSubscriptionResult> result = await subscribing;
        Assert.Equal(
            ["without-id", "id-1-a", "id-1-b"],
            result.Select(static reason => reason.TopicFilter.Value));
        Assert.Equal(
            [
                MqttReasonCode.Success,
                MqttReasonCode.GrantedQos1,
                MqttReasonCode.GrantedQos2
            ],
            result.Select(static reason => reason.ReasonCode));
    }

    [Fact(Timeout = 30_000)]
    public async Task ReturnsPerFilterUnsubscribeResults()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, cancellationToken);

        Task<IReadOnlyList<MqttZeroUnsubscriptionResult>> unsubscribing =
            client.UnsubscribeAsync(
                ["accepted/#", "rejected/#"],
                cancellationToken).AsTask();
        MqttUnsubscribePacket packet = Assert.IsType<MqttUnsubscribePacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        Assert.Equal(2, packet.TopicFilters.Count);
        await transport.SendAsync(
            new MqttUnsubAckPacket
            {
                PacketIdentifier = packet.PacketIdentifier,
                ReasonCodes = new byte[]
                {
                    (byte)MqttReasonCode.Success,
                    (byte)MqttReasonCode.NotAuthorized
                }
            },
            MqttProtocolVersion.V500,
            cancellationToken);

        IReadOnlyList<MqttZeroUnsubscriptionResult> results =
            await unsubscribing;
        Assert.True(results[0].Succeeded);
        Assert.False(results[1].Succeeded);
        Assert.Equal("accepted/#", results[0].TopicFilter.Value);
        Assert.Equal("rejected/#", results[1].TopicFilter.Value);
    }

    private static async Task ConnectAsync(
        ScriptedClientTransport transport,
        IMqttZeroClient client,
        CancellationToken cancellationToken)
    {
        Task connecting = client.ConnectAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            MqttProtocolVersion.V500,
            cancellationToken);
        await connecting;
    }

    private static MqttZeroClientSubscriptionOptions CreateSubscription(
        string filter,
        uint? identifier)
    {
        return new MqttZeroClientSubscriptionOptions
        {
            TopicFilter = filter,
            SubscriptionIdentifier = identifier
        };
    }

    private static async Task SendSubAckAsync(
        ScriptedClientTransport transport,
        MqttSubscribePacket packet,
        byte[] reasonCodes,
        CancellationToken cancellationToken)
    {
        await transport.SendAsync(
            new MqttSubAckPacket
            {
                PacketIdentifier = packet.PacketIdentifier,
                ReasonCodes = reasonCodes
            },
            MqttProtocolVersion.V500,
            cancellationToken);
    }
}

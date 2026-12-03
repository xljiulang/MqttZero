using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientConnectResultTests
{
    [Fact(Timeout = 10_000)]
    public async Task ReturnsCompleteConnAckSnapshot()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        Task<MqttZeroClientConnectResult> connecting =
            client.ConnectAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket
            {
                ReasonCode = MqttReasonCode.Success,
                SessionPresent = true,
                MaximumQos = MqttQualityOfServiceLevel.AtLeastOnce,
                ReceiveMaximum = 17,
                MaximumPacketSize = 4096,
                RetainAvailable = false,
                WildcardSubscriptionAvailable = false,
                SubscriptionIdentifierAvailable = false,
                SharedSubscriptionAvailable = false,
                TopicAliasMaximum = 9,
                SessionExpiryInterval = 60,
                ServerKeepAlive = 30,
                AssignedClientIdentifier = "assigned",
                ServerReference = "server",
                ResponseInformation = "response",
                ReasonString = "reason",
                AuthenticationMethod = "method",
                AuthenticationData = new byte[] { 1, 2, 3 },
                UserProperties = [new MqttUserProperty("name", "value")]
            },
            MqttProtocolVersion.V500,
            cancellationToken);

        MqttZeroClientConnectResult result = await connecting;

        Assert.True(result.SessionPresent);
        Assert.Equal(MqttQualityOfServiceLevel.AtLeastOnce, result.MaximumQoS);
        Assert.Equal((ushort)17, result.ReceiveMaximum);
        Assert.Equal((uint)4096, result.MaximumPacketSize);
        Assert.False(result.RetainAvailable);
        Assert.False(result.WildcardSubscriptionAvailable);
        Assert.False(result.SubscriptionIdentifiersAvailable);
        Assert.False(result.SharedSubscriptionAvailable);
        Assert.Equal((ushort)9, result.TopicAliasMaximum);
        Assert.Equal((uint?)60, result.SessionExpiryInterval);
        Assert.Equal((ushort?)30, result.ServerKeepAlive);
        Assert.Equal("assigned", result.AssignedClientIdentifier);
        Assert.Equal("server", result.ServerReference);
        Assert.Equal("response", result.ResponseInformation);
        Assert.Equal("reason", result.ReasonString);
        Assert.Equal("method", result.AuthenticationMethod);
        Assert.Equal([1, 2, 3], result.AuthenticationData!.Value.ToArray());
        MqttUserProperty userProperty = Assert.Single(result.UserProperties);
        Assert.Equal("name", userProperty.Name);
        Assert.Equal("value", userProperty.Value);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 10_000)]
    public async Task AppliesProtocolDefaultsWhenPropertiesAreAbsent()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V311,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        Task<MqttZeroClientConnectResult> connecting =
            client.ConnectAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V311,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            MqttProtocolVersion.V311,
            cancellationToken);

        MqttZeroClientConnectResult result = await connecting;

        Assert.Equal(MqttQualityOfServiceLevel.ExactlyOnce, result.MaximumQoS);
        Assert.Equal(ushort.MaxValue, result.ReceiveMaximum);
        Assert.Equal(uint.MaxValue, result.MaximumPacketSize);
        Assert.True(result.RetainAvailable);
        Assert.True(result.WildcardSubscriptionAvailable);
        Assert.True(result.SubscriptionIdentifiersAvailable);
        Assert.True(result.SharedSubscriptionAvailable);
        Assert.Equal((ushort)0, result.TopicAliasMaximum);
        Assert.Null(result.AuthenticationData);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }
}

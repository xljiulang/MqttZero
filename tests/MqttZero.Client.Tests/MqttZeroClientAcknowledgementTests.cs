using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientAcknowledgementTests
{
    [Theory(Timeout = 10_000)]
    [InlineData(MqttProtocolVersion.V500)]
    [InlineData(MqttProtocolVersion.V311)]
    public async Task AcknowledgesInboundQosOneWithPubAck(MqttProtocolVersion version)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            version,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, version, cancellationToken);

        await transport.SendAsync(
            new MqttPublishPacket
            {
                TopicName = new ReadOnlySequence<byte>("ack/topic"u8.ToArray()),
                Payload = new ReadOnlySequence<byte>("value"u8.ToArray()),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
                PacketIdentifier = 7
            },
            version,
            cancellationToken);

        ReadOnlyMemory<byte> bytes = await transport.ReadRawAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(new byte[] { 0x40, 0x02, 0x00, 0x07 },
            bytes.ToArray());
        MqttPubAckPacket ack = Assert.IsType<MqttPubAckPacket>(
            Decode(bytes, version));
        Assert.Equal((ushort)7, ack.PacketIdentifier);
        Assert.Equal(MqttReasonCode.Success, ack.ReasonCode);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 10_000)]
    public async Task AcknowledgesInboundQosTwoWithPubRecAndPubComp()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, MqttProtocolVersion.V500, cancellationToken);

        await transport.SendAsync(
            new MqttPublishPacket
            {
                TopicName = new ReadOnlySequence<byte>("ack/topic"u8.ToArray()),
                Payload = new ReadOnlySequence<byte>("value"u8.ToArray()),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.ExactlyOnce,
                PacketIdentifier = 9
            },
            MqttProtocolVersion.V500,
            cancellationToken);

        ReadOnlyMemory<byte> pubRecBytes = await transport.ReadRawAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(new byte[] { 0x50, 0x02, 0x00, 0x09 },
            pubRecBytes.ToArray());
        MqttPubRecPacket pubRec = Assert.IsType<MqttPubRecPacket>(
            Decode(pubRecBytes, MqttProtocolVersion.V500));
        Assert.Equal((ushort)9, pubRec.PacketIdentifier);

        await transport.SendAsync(
            new MqttPubRelPacket
            {
                PacketIdentifier = 9,
                ReasonCode = MqttReasonCode.Success
            },
            MqttProtocolVersion.V500,
            cancellationToken);

        ReadOnlyMemory<byte> pubCompBytes = await transport.ReadRawAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(new byte[] { 0x70, 0x02, 0x00, 0x09 },
            pubCompBytes.ToArray());
        MqttPubCompPacket pubComp = Assert.IsType<MqttPubCompPacket>(
            Decode(pubCompBytes, MqttProtocolVersion.V500));
        Assert.Equal((ushort)9, pubComp.PacketIdentifier);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private static async Task ConnectAsync(
        ScriptedClientTransport transport,
        IMqttZeroClient client,
        MqttProtocolVersion version,
        CancellationToken cancellationToken)
    {
        Task connecting = client.ConnectAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                version,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            version,
            cancellationToken);
        await connecting;
    }

    private static MqttPacket Decode(
        ReadOnlyMemory<byte> bytes,
        MqttProtocolVersion version)
    {
        if (!MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes),
                version,
                out MqttPacket? packet,
                out _))
        {
            throw new InvalidOperationException("The ack packet could not be decoded.");
        }

        return packet ?? throw new InvalidOperationException(
            "The ack packet decoded to null.");
    }
}

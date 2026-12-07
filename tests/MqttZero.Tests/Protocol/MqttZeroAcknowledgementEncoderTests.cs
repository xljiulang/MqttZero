using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Tests.Protocol;

public sealed class MqttZeroAcknowledgementEncoderTests
{
    [Theory]
    [InlineData(MqttProtocolVersion.V311, (int)MqttPacketType.PubAck, 0)]
    [InlineData(MqttProtocolVersion.V311, (int)MqttPacketType.PubRec, 0)]
    [InlineData(MqttProtocolVersion.V311, (int)MqttPacketType.PubRel, 0)]
    [InlineData(MqttProtocolVersion.V311, (int)MqttPacketType.PubComp, 0)]
    [InlineData(MqttProtocolVersion.V500, (int)MqttPacketType.PubAck, 0)]
    [InlineData(MqttProtocolVersion.V500, (int)MqttPacketType.PubRec, 0)]
    [InlineData(MqttProtocolVersion.V500, (int)MqttPacketType.PubRel, 0)]
    [InlineData(MqttProtocolVersion.V500, (int)MqttPacketType.PubComp, 0)]
    [InlineData(MqttProtocolVersion.V500, (int)MqttPacketType.PubAck, 1)]
    [InlineData(MqttProtocolVersion.V500, (int)MqttPacketType.PubRec, 1)]
    [InlineData(MqttProtocolVersion.V500, (int)MqttPacketType.PubRel, 1)]
    [InlineData(MqttProtocolVersion.V500, (int)MqttPacketType.PubComp, 1)]
    public void EncoderMatchesTheControlPacketCodec(
        MqttProtocolVersion version,
        int packetTypeValue,
        int reasonCodeValue)
    {
        MqttPacketType packetType = (MqttPacketType)packetTypeValue;
        MqttReasonCode reasonCode = ResolveReasonCode(
            packetType,
            reasonCodeValue);
        MqttPacket packet = CreatePacket(packetType, reasonCode);
        ArrayBufferWriter<byte> expected = new();
        MqttPacketCodec.Encode(packet, version, expected);

        int length = MqttZeroAcknowledgementEncoder.GetLength(
            version,
            reasonCode);
        Assert.Equal(expected.WrittenCount, length);
        Assert.Equal(
            MqttPacketCodec.GetEncodedLength(packet, version),
            length);

        byte[] actual = new byte[length];
        MqttZeroAcknowledgementEncoder.Write(
            actual,
            packetType,
            PacketIdentifier,
            reasonCode,
            version);
        Assert.Equal(expected.WrittenMemory.ToArray(), actual);
    }

    [Fact]
    public void Version311IgnoresTheReasonCode()
    {
        byte[] actual = new byte[4];
        MqttZeroAcknowledgementEncoder.Write(
            actual,
            MqttPacketType.PubAck,
            PacketIdentifier,
            MqttReasonCode.UnspecifiedError,
            MqttProtocolVersion.V311);
        Assert.Equal(
            new byte[]
            {
                MqttPacketHeader.GetFirstByte(MqttPacketType.PubAck),
                2,
                0x12,
                0x34
            },
            actual);
        Assert.Equal(
            4,
            MqttZeroAcknowledgementEncoder.GetLength(
                MqttProtocolVersion.V311,
                MqttReasonCode.UnspecifiedError));
    }

    private const ushort PacketIdentifier = 0x1234;

    private static MqttReasonCode ResolveReasonCode(
        MqttPacketType packetType,
        int reasonCodeValue)
    {
        if (reasonCodeValue == 0)
        {
            return MqttReasonCode.Success;
        }

        return packetType is MqttPacketType.PubAck or MqttPacketType.PubRec
            ? MqttReasonCode.UnspecifiedError
            : MqttReasonCode.PacketIdentifierNotFound;
    }

    private static MqttPacket CreatePacket(
        MqttPacketType packetType,
        MqttReasonCode reasonCode)
    {
        return packetType switch
        {
            MqttPacketType.PubAck => new MqttPubAckPacket
            {
                PacketIdentifier = PacketIdentifier,
                ReasonCode = reasonCode
            },
            MqttPacketType.PubRec => new MqttPubRecPacket
            {
                PacketIdentifier = PacketIdentifier,
                ReasonCode = reasonCode
            },
            MqttPacketType.PubRel => new MqttPubRelPacket
            {
                PacketIdentifier = PacketIdentifier,
                ReasonCode = reasonCode
            },
            _ => new MqttPubCompPacket
            {
                PacketIdentifier = PacketIdentifier,
                ReasonCode = reasonCode
            }
        };
    }
}

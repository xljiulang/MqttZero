using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Tests.Protocol
{
    public sealed class V311PacketCodecTests
    {
        [Fact]
        public void EncodesV311ConnAckWithoutProperties()
        {
            ArrayBufferWriter<byte> writer = new();

            MqttPacketCodec.Encode(
                new MqttConnAckPacket
                {
                    SessionPresent = true,
                    ReasonCode = MqttReasonCode.Success
                },
                MqttProtocolVersion.V311,
                writer);

            Assert.Equal(
                new byte[] { 0x20, 0x02, 0x01, 0x00 },
                writer.WrittenSpan.ToArray());
        }

        [Fact]
        public void EncodesV311PubAckWithoutReasonCode()
        {
            ArrayBufferWriter<byte> writer = new();

            MqttPacketCodec.Encode(
                new MqttPubAckPacket
                {
                    PacketIdentifier = 7,
                    ReasonCode = MqttReasonCode.Success
                },
                MqttProtocolVersion.V311,
                writer);

            Assert.Equal(
                new byte[] { 0x40, 0x02, 0x00, 0x07 },
                writer.WrittenSpan.ToArray());
        }

        [Fact]
        public void EncodesV311SubAckWithReturnCodes()
        {
            ArrayBufferWriter<byte> writer = new();

            MqttPacketCodec.Encode(
                new MqttSubAckPacket
                {
                    PacketIdentifier = 3,
                    ReasonCodes = new byte[] { 0x01, 0x80 }
                },
                MqttProtocolVersion.V311,
                writer);

            Assert.Equal(
                new byte[] { 0x90, 0x04, 0x00, 0x03, 0x01, 0x80 },
                writer.WrittenSpan.ToArray());
        }

        [Fact]
        public void EncodesV311DisconnectWithoutPayload()
        {
            ArrayBufferWriter<byte> writer = new();

            MqttPacketCodec.Encode(
                new MqttDisconnectPacket
                {
                    ReasonCode = MqttReasonCode.Success
                },
                MqttProtocolVersion.V311,
                writer);

            Assert.Equal(
                new byte[] { 0xE0, 0x00 },
                writer.WrittenSpan.ToArray());
        }

        [Fact]
        public void EncodesV311UnsubAckWithoutReasonCodes()
        {
            ArrayBufferWriter<byte> writer = new();

            MqttPacketCodec.Encode(
                new MqttUnsubAckPacket
                {
                    PacketIdentifier = 5,
                    ReasonCodes = new byte[] { 0x00 }
                },
                MqttProtocolVersion.V311,
                writer);

            Assert.Equal(
                new byte[] { 0xB0, 0x02, 0x00, 0x05 },
                writer.WrittenSpan.ToArray());
        }

        [Fact]
        public void DecodesV311UnsubAckWithoutReasonCodes()
        {
            ReadOnlySequence<byte> sequence = new(
                new byte[] { 0xB0, 0x02, 0x00, 0x05 });

            Assert.True(
                MqttPacketCodec.TryDecode(
                    sequence,
                    MqttProtocolVersion.V311,
                    out MqttPacket? packet,
                    out long consumed));

            MqttUnsubAckPacket unsubAck =
                Assert.IsType<MqttUnsubAckPacket>(packet);
            Assert.Equal(5, unsubAck.PacketIdentifier);
            Assert.Empty(unsubAck.ReasonCodes.Span.ToArray());
            Assert.Equal(4, consumed);
        }

        [Fact]
        public void DecodesV311PublishWithoutProperties()
        {
            ReadOnlySequence<byte> sequence = new(
                new byte[]
                {
                    0x30, 0x06,
                    0x00, 0x03, (byte)'a', (byte)'/', (byte)'b',
                    (byte)'x'
                });

            Assert.True(
                MqttPacketCodec.TryDecode(
                    sequence,
                    MqttProtocolVersion.V311,
                    out MqttPacket? packet,
                    out long consumed));

            MqttPublishPacket publish = Assert.IsType<MqttPublishPacket>(packet);
            Assert.Equal(8, consumed);
            Assert.Equal("a/b", System.Text.Encoding.UTF8.GetString(
                publish.TopicName.ToArray()));
            Assert.Equal("x", System.Text.Encoding.UTF8.GetString(
                publish.Payload.ToArray()));
        }

        [Fact]
        public void RejectsV311AcknowledgementWithReasonCode()
        {
            ReadOnlySequence<byte> sequence = new(
                new byte[] { 0x40, 0x03, 0x00, 0x01, 0x00 });

            Assert.False(
                MqttPacketCodec.TryDecode(
                    sequence,
                    MqttProtocolVersion.V311,
                    out _,
                    out _));
        }

        [Fact]
        public void RoundTripsV311Connect()
        {
            MqttConnectPacket connect = new()
            {
                ProtocolVersion = MqttProtocolVersion.V311,
                CleanStart = true,
                KeepAliveSeconds = 30,
                ClientId = new ReadOnlySequence<byte>(
                    "v311-client"u8.ToArray()),
                HasUserName = true,
                UserName = new ReadOnlySequence<byte>("user"u8.ToArray()),
                HasPassword = true,
                Password = new ReadOnlySequence<byte>("secret"u8.ToArray())
            };
            ArrayBufferWriter<byte> writer = new();

            MqttPacketCodec.Encode(connect, MqttProtocolVersion.V311, writer);

            Assert.True(
                MqttPacketCodec.TryDecode(
                    new ReadOnlySequence<byte>(writer.WrittenMemory),
                    MqttProtocolVersion.V311,
                    out MqttPacket? decoded,
                    out long consumed));

            MqttConnectPacket roundTripped =
                Assert.IsType<MqttConnectPacket>(decoded);
            Assert.Equal(writer.WrittenCount, consumed);
            Assert.Equal(MqttProtocolVersion.V311, roundTripped.ProtocolVersion);
            Assert.True(roundTripped.CleanStart);
            Assert.Equal(30, roundTripped.KeepAliveSeconds);
            Assert.Equal(
                "v311-client",
                System.Text.Encoding.UTF8.GetString(
                    roundTripped.ClientId.ToArray()));
            Assert.Equal(
                "user",
                System.Text.Encoding.UTF8.GetString(
                    roundTripped.UserName.ToArray()));
            Assert.Null(roundTripped.SessionExpiryInterval);
        }

        [Fact]
        public void UnknownVersionDecodesOnlyConnect()
        {
            MqttConnectPacket connect = new()
            {
                ProtocolVersion = MqttProtocolVersion.V311,
                CleanStart = true,
                ClientId = new ReadOnlySequence<byte>(
                    "unknown-version"u8.ToArray())
            };
            ArrayBufferWriter<byte> connectWriter = new();
            MqttPacketCodec.Encode(
                connect,
                MqttProtocolVersion.V311,
                connectWriter);

            Assert.True(
                MqttPacketCodec.TryDecode(
                    new ReadOnlySequence<byte>(connectWriter.WrittenMemory),
                    MqttProtocolVersion.Unknown,
                    out MqttPacket? decodedConnect,
                    out _));
            Assert.Equal(
                MqttProtocolVersion.V311,
                Assert.IsType<MqttConnectPacket>(decodedConnect)
                    .ProtocolVersion);

            ArrayBufferWriter<byte> publishWriter = new();
            MqttPacketCodec.Encode(
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>("a"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("b"u8.ToArray()),
                    QualityOfServiceLevel =
                        MqttQualityOfServiceLevel.AtLeastOnce,
                    PacketIdentifier = 1
                },
                MqttProtocolVersion.V500,
                publishWriter);

            Assert.False(
                MqttPacketCodec.TryDecode(
                    new ReadOnlySequence<byte>(publishWriter.WrittenMemory),
                    MqttProtocolVersion.Unknown,
                    out _,
                    out _));
        }

        [Fact]
        public void UnknownVersionCannotEncode()
        {
            ArrayBufferWriter<byte> writer = new();

            Assert.Throws<ArgumentException>(
                () => MqttPacketCodec.Encode(
                    new MqttPingReqPacket(),
                    MqttProtocolVersion.Unknown,
                    writer));
        }
    }
}

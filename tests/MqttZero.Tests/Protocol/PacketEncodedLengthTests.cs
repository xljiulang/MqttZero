using MqttZero.Protocol;
using MqttZero.Tests.Support;
using System.Buffers;

namespace MqttZero.Tests.Protocol;

public sealed class PacketEncodedLengthTests
{
    [Theory]
    [InlineData(MqttProtocolVersion.V500, MqttQualityOfServiceLevel.AtMostOnce, false)]
    [InlineData(MqttProtocolVersion.V500, MqttQualityOfServiceLevel.AtLeastOnce, true)]
    [InlineData(MqttProtocolVersion.V311, MqttQualityOfServiceLevel.AtMostOnce, false)]
    [InlineData(MqttProtocolVersion.V311, MqttQualityOfServiceLevel.AtLeastOnce, true)]
    public void LengthBasedPublishLengthMatchesTheView(
        MqttProtocolVersion version,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        bool withProperties)
    {
        MqttPublishProperties properties = withProperties
            ? new MqttPublishProperties
            {
                ContentType = "text/plain",
                UserProperties = [new MqttUserProperty("trace", "value")]
            }
            : MqttPublishProperties.Empty;
        ReadOnlySequence<byte> encodedProperties =
            version.SupportsProperties()
                ? MqttPublishPropertiesCodec.Encode(properties)
                : ReadOnlySequence<byte>.Empty;
        int propertyLength = version.SupportsProperties()
            ? MqttPublishPropertiesCodec.GetMessagePropertiesLength(
                properties,
                Array.Empty<uint>(),
                null)
            : 0;
        MqttZeroPublishView view = new(
            Utf8("devices/a"),
            encodedProperties,
            Utf8("payload"),
            qualityOfServiceLevel,
            qualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce ? (ushort)0 : (ushort)7,
            false,
            false,
            null,
            null,
            ReadOnlyMemory<uint>.Empty,
            null);

        int expected = MqttPublishPacketCodec.GetEncodedLength(
            view,
            version,
            propertyLength);
        int actual = MqttPublishPacketCodec.GetEncodedLength(
            (int)view.Topic.Length,
            propertyLength,
            (int)view.Payload.Length,
            qualityOfServiceLevel,
            version);

        Assert.Equal(expected, actual);
    }

    [Fact]
    public void CalculatedLengthMatchesEverySupportedPacket()
    {
        MqttPacket[] packets =
        [
            new MqttConnectPacket
            {
                ClientId = Utf8("client"),
                CleanStart = true,
                HasUserName = true,
                UserName = Utf8("user"),
                HasWill = true,
                WillTopic = Utf8("will/topic"),
                WillPayload = Utf8("offline")
            },
            new MqttConnAckPacket(),
            new MqttPublishPacket
            {
                TopicName = Utf8("devices/a"),
                Payload = Utf8("payload"),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
                PacketIdentifier = 7,
                Properties = new MqttPublishProperties
                {
                    ContentType = "text/plain",
                    UserProperties =
                    [
                        new MqttUserProperty("trace", "value")
                    ]
                }
            },
            new MqttPubAckPacket
            {
                PacketIdentifier = 1,
                ReasonCode = MqttReasonCode.NotAuthorized,
                ReasonString = "blocked"
            },
            new MqttPubRecPacket
            {
                PacketIdentifier = 2,
                ReasonCode = MqttReasonCode.NotAuthorized,
                ReasonString = "blocked"
            },
            new MqttPubRelPacket
            {
                PacketIdentifier = 3
            },
            new MqttPubCompPacket
            {
                PacketIdentifier = 4
            },
            new MqttSubscribePacket
            {
                PacketIdentifier = 5,
                Subscriptions =
                [
                    new MqttSubscriptionRequest
                    {
                        TopicFilter = Utf8("devices/#"),
                        QualityOfServiceLevel =
                            MqttQualityOfServiceLevel.AtLeastOnce
                    },
                    new MqttSubscriptionRequest
                    {
                        TopicFilter = Utf8("alerts/+"),
                        NoLocal = true
                    }
                ]
            },
            new MqttSubAckPacket
            {
                PacketIdentifier = 5,
                ReasonCodes = new ReadOnlyMemory<byte>([0x00, 0x01])
            },
            new MqttUnsubscribePacket
            {
                PacketIdentifier = 6,
                TopicFilters =
                [
                    Utf8("devices/#"),
                    Utf8("alerts/+")
                ]
            },
            new MqttUnsubAckPacket
            {
                PacketIdentifier = 6,
                ReasonCodes = new ReadOnlyMemory<byte>([0x00, 0x00])
            },
            new MqttPingReqPacket(),
            new MqttPingRespPacket(),
            new MqttDisconnectPacket
            {
                ReasonCode = MqttReasonCode.ServerShuttingDown,
                ReasonString = "shutdown"
            }
        ];

        foreach (MqttProtocolVersion version in new[]
        {
            MqttProtocolVersion.V311,
            MqttProtocolVersion.V500
        })
        {
            foreach (MqttPacket packet in packets)
            {
                byte[] encoded = ProtocolPacketTestHelper.Encode(
                    packet,
                    version);
                Assert.Equal(
                    encoded.Length,
                    MqttPacketCodec.GetEncodedLength(packet, version));
            }
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(127)]
    [InlineData(128)]
    [InlineData(16_383)]
    [InlineData(16_384)]
    public void PublishLengthHandlesVariableByteIntegerBoundaries(
        int payloadLength)
    {
        MqttPublishPacket packet = new()
        {
            TopicName = Utf8("boundary"),
            Payload = new ReadOnlySequence<byte>(
                new byte[payloadLength])
        };
        byte[] encoded = ProtocolPacketTestHelper.Encode(
            packet,
            MqttProtocolVersion.V500);

        Assert.Equal(
            encoded.Length,
            MqttPacketCodec.GetEncodedLength(
                packet,
                MqttProtocolVersion.V500));
    }

    [Fact]
    public void SegmentedPublishLengthIsAllocationFreeAfterWarmup()
    {
        SequenceSegment first = new(new byte[32 * 1024]);
        SequenceSegment second = new(new byte[32 * 1024]);
        first.SetNext(second);
        MqttPublishPacket packet = new()
        {
            TopicName = Utf8("large/payload"),
            Payload = new ReadOnlySequence<byte>(
                first,
                0,
                second,
                second.Memory.Length),
            QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
            PacketIdentifier = 1
        };
        for (int index = 0; index < 16; index++)
        {
            _ = MqttPacketCodec.GetEncodedLength(
                packet,
                MqttProtocolVersion.V500);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        int length = MqttPacketCodec.GetEncodedLength(
            packet,
            MqttProtocolVersion.V500);

        Assert.True(length > 64 * 1024);
        Assert.Equal(
            0,
            GC.GetAllocatedBytesForCurrentThread() - before);
    }

    private static ReadOnlySequence<byte> Utf8(string value)
    {
        return new ReadOnlySequence<byte>(
            System.Text.Encoding.UTF8.GetBytes(value));
    }
}

using MqttZero.Protocol;
using MqttZero.Tests.Support;
using System.Buffers;

namespace MqttZero.Tests.Protocol
{
    public sealed class ProtocolValidationTests
    {
        [Fact]
        public void FastPublishDecoderRejectsQosThree()
        {
            byte[] bytes =
            [
                0x36, 0x06,
                0x00, 0x01, (byte)'a',
                0x00, 0x01,
                0x00
            ];

            Assert.False(MqttPublishPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void PublishDecoderRejectsInvalidUtf8Topic()
        {
            byte[] bytes =
            [
                0x30, 0x04,
                0x00, 0x01, 0x80,
                0x00
            ];

            Assert.False(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void PublishDecoderRejectsWildcardTopicName()
        {
            byte[] bytes =
            [
                0x30, 0x06,
                0x00, 0x03, (byte)'a', (byte)'/', (byte)'+',
                0x00
            ];

            Assert.False(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void QosOnePublishRejectsZeroPacketIdentifier()
        {
            byte[] bytes =
            [
                0x32, 0x08,
                0x00, 0x03, (byte)'a', (byte)'/', (byte)'b',
                0x00, 0x00,
                0x00
            ];

            Assert.False(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void SubscribeRejectsInvalidWildcardFilter()
        {
            byte[] bytes =
            [
                0x82, 0x0B,
                0x00, 0x01,
                0x00,
                0x00, 0x05, (byte)'a', (byte)'/', (byte)'#', (byte)'/', (byte)'b',
                0x00
            ];

            Assert.False(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void PublishEncoderPreservesMultiSegmentTopic()
        {
            SequenceSegment first = new("devices/"u8.ToArray());
            SequenceSegment second = new("a"u8.ToArray());
            first.SetNext(second);
            ReadOnlySequence<byte> topic = new(
                first,
                0,
                second,
                second.Memory.Length);
            MqttPublishPacket packet = new()
            {
                TopicName = topic,
                Payload = new ReadOnlySequence<byte>("value"u8.ToArray())
            };

            byte[] encoded = ProtocolPacketTestHelper.Encode(packet);

            Assert.True(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(encoded), MqttProtocolVersion.V500,
                out MqttPacket? decoded,
                out _));
            Assert.Equal(
                "devices/a",
                System.Text.Encoding.UTF8.GetString(
                    Assert.IsType<MqttPublishPacket>(decoded).TopicName.ToArray()));
        }

        [Fact]
        public void PublishDecoderRejectsSegmentedWildcardTopic()
        {
            byte[] bytes =
            [
                0x30, 0x06,
                0x00, 0x03, (byte)'a', (byte)'/', (byte)'+',
                0x00
            ];
            ReadOnlySequence<byte> source = Split(
                bytes,
                splitAt: 4);

            Assert.False(MqttPacketCodec.TryDecode(
                source,
                MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void SubscribeDecoderRejectsSegmentedInvalidFilter()
        {
            byte[] bytes =
            [
                0x82, 0x0B,
                0x00, 0x01,
                0x00,
                0x00, 0x05,
                (byte)'a', (byte)'/', (byte)'#', (byte)'/', (byte)'b',
                0x00
            ];
            ReadOnlySequence<byte> source = Split(
                bytes,
                splitAt: 8);

            Assert.False(MqttPacketCodec.TryDecode(
                source,
                MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void ConnectEncoderPreservesMultiSegmentClientId()
        {
            SequenceSegment first = new("client-"u8.ToArray());
            SequenceSegment second = new("id"u8.ToArray());
            first.SetNext(second);
            ReadOnlySequence<byte> clientId = new(
                first,
                0,
                second,
                second.Memory.Length);
            MqttConnectPacket packet = new()
            {
                ClientId = clientId,
                CleanStart = true
            };

            byte[] encoded = ProtocolPacketTestHelper.Encode(packet);

            Assert.True(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(encoded), MqttProtocolVersion.V500,
                out MqttPacket? decoded,
                out _));
            Assert.Equal(
                "client-id",
                System.Text.Encoding.UTF8.GetString(
                    Assert.IsType<MqttConnectPacket>(decoded).ClientId.ToArray()));
        }

        [Fact]
        public void ConnAckPacketExposesAssignedClientIdentifier()
        {
            Assert.NotNull(typeof(MqttConnAckPacket).GetProperty(
                "AssignedClientIdentifier"));
        }

        [Fact]
        public void PubAckRejectsReasonCodeInvalidForThePacket()
        {
            byte[] bytes = [0x40, 0x04, 0x00, 0x01, 0x01, 0x00];

            Assert.False(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void PubRelRejectsReasonCodeInvalidForThePacket()
        {
            byte[] bytes = [0x62, 0x04, 0x00, 0x01, 0x01, 0x00];

            Assert.False(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void ConnectDecoderRejectsWildcardWillTopic()
        {
            byte[] bytes =
            [
                0x10, 0x16,
                0x00, 0x04, (byte)'M', (byte)'Q', (byte)'T', (byte)'T',
                0x05,
                0x06,
                0x00, 0x00,
                0x00,
                0x00, 0x01, (byte)'c',
                0x00,
                0x00, 0x03, (byte)'a', (byte)'/', (byte)'+',
                0x00, 0x00
            ];

            Assert.False(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void ConnectEncoderRejectsWildcardWillTopic()
        {
            MqttConnectPacket packet = new()
            {
                ClientId = new ReadOnlySequence<byte>("client"u8.ToArray()),
                CleanStart = true,
                HasWill = true,
                WillTopic = new ReadOnlySequence<byte>("will/+"u8.ToArray())
            };

            Assert.Throws<ArgumentException>(
                () => ProtocolPacketTestHelper.Encode(packet));
        }

        [Theory]
        [InlineData("ascii", 5)]
        [InlineData("设备", 6)]
        [InlineData("a😀", 5)]
        public void TryGetUtf8ByteCountReturnsStrictUtf8Length(
            string value,
            int expected)
        {
            Assert.True(MqttZeroProtocolValidator.TryGetUtf8ByteCount(
                value,
                out int byteCount));
            Assert.Equal(expected, byteCount);
        }

        [Fact]
        public void TryGetUtf8ByteCountRejectsNul()
        {
            Assert.False(MqttZeroProtocolValidator.TryGetUtf8ByteCount(
                "a\0b",
                out _));
        }

        [Fact]
        public void TryGetUtf8ByteCountRejectsUnpairedHighSurrogate()
        {
            Assert.False(MqttZeroProtocolValidator.TryGetUtf8ByteCount(
                new string(['a', '\uD800']),
                out _));
        }

        [Fact]
        public void TryGetUtf8ByteCountRejectsUnpairedLowSurrogate()
        {
            Assert.False(MqttZeroProtocolValidator.TryGetUtf8ByteCount(
                new string(['a', '\uDC00']),
                out _));
        }

        [Fact]
        public void ValidateUtf8StringAcceptsMaximumMqttByteLength()
        {
            MqttZeroProtocolValidator.ValidateUtf8String(
                new string('a', ushort.MaxValue),
                "value");
        }

        [Fact]
        public void ValidateUtf8StringRejectsMoreThanMaximumMqttByteLength()
        {
            Assert.Throws<ArgumentException>(
                () => MqttZeroProtocolValidator.ValidateUtf8String(
                    new string('a', ushort.MaxValue + 1),
                    "value"));
        }

        [Fact]
        public void WireTopicValidatorsRejectMoreThanMaximumMqttByteLength()
        {
            ReadOnlySequence<byte> oversized =
                new(Enumerable.Repeat((byte)'a', ushort.MaxValue + 1).ToArray());

            Assert.False(MqttZeroProtocolValidator.IsValidTopicName(oversized));
            Assert.False(MqttZeroProtocolValidator.IsValidTopicFilter(oversized));
        }

        [Fact]
        public void SingleSegmentTopicValidationIsAllocationFreeAfterWarmup()
        {
            ReadOnlySequence<byte> topic =
                new(Enumerable.Repeat((byte)'a', ushort.MaxValue).ToArray());
            for (int index = 0; index < 16; index++)
            {
                _ = MqttZeroProtocolValidator.IsValidTopicName(topic);
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            bool valid = MqttZeroProtocolValidator.IsValidTopicName(topic);

            Assert.True(valid);
            Assert.Equal(
                0,
                GC.GetAllocatedBytesForCurrentThread() - before);
        }

        [Fact]
        public void ValidatePublishPropertiesRejectsInvalidUserProperty()
        {
            Assert.Throws<ArgumentException>(
                () => MqttZeroProtocolValidator.ValidatePublishProperties(
                    new MqttPublishProperties
                    {
                        UserProperties =
                        [
                            new MqttUserProperty(
                                "name",
                                new string(['b', '\uD800']))
                        ]
                    },
                    "message"));
        }

        [Theory]
        [InlineData("$share/group/topic", true)]
        [InlineData("$share/group/#", true)]
        [InlineData("$share/group", false)]
        [InlineData("topic/#", false)]
        public void IsSharedTopicFilterUsesWirePrefix(
            string value,
            bool expected)
        {
            Assert.Equal(
                expected,
                MqttZeroProtocolValidator.IsSharedTopicFilter(
                    new ReadOnlySequence<byte>(
                        System.Text.Encoding.UTF8.GetBytes(value))));
        }

        [Fact]
        public void IsSharedTopicFilterIsAllocationFreeAfterWarmup()
        {
            ReadOnlySequence<byte> filter =
                new("$share/group/devices/#"u8.ToArray());
            for (int index = 0; index < 16; index++)
            {
                _ = MqttZeroProtocolValidator.IsSharedTopicFilter(filter);
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            bool result =
                MqttZeroProtocolValidator.IsSharedTopicFilter(filter);

            Assert.True(result);
            Assert.Equal(
                0,
                GC.GetAllocatedBytesForCurrentThread() - before);
        }

        [Fact]
        public void ValidateSubscriptionOptionsRejectsSharedNoLocal()
        {
            MqttZeroTopicFilter filter = new("$share/group/topic");

            Assert.Throws<ArgumentException>(
                () => MqttZeroProtocolValidator.ValidateSubscriptionOptions(
                    filter,
                    noLocal: true,
                    "subscription"));
        }

        [Fact]
        public void ValidateSubscriptionOptionsAcceptsNormalNoLocal()
        {
            MqttZeroTopicFilter filter = new("topic/#");

            MqttZeroProtocolValidator.ValidateSubscriptionOptions(
                filter,
                noLocal: true,
                "subscription");
        }

        [Theory]
        [InlineData((byte)0x03, (ushort)1)]
        [InlineData((byte)0x01, (ushort)0)]
        [InlineData((byte)0x02, (ushort)0)]
        public void PublishEncoderRejectsInvalidQosAndPacketIdentifier(
            byte qos,
            ushort packetIdentifier)
        {
            MqttPublishPacket packet = new()
            {
                TopicName = new ReadOnlySequence<byte>("devices/a"u8.ToArray()),
                Payload = new ReadOnlySequence<byte>("value"u8.ToArray()),
                QualityOfServiceLevel = (MqttQualityOfServiceLevel)qos,
                PacketIdentifier = packetIdentifier
            };

            Assert.Throws<ArgumentException>(
                () => ProtocolPacketTestHelper.Encode(packet));
        }

        [Fact]
        public void SubscriptionAcknowledgementEncodersRejectInvalidReasonCodes()
        {
            MqttSubAckPacket subAck = new()
            {
                PacketIdentifier = 1,
                ReasonCodes = new ReadOnlyMemory<byte>([0x03])
            };
            MqttUnsubAckPacket unsubAck = new()
            {
                PacketIdentifier = 1,
                ReasonCodes = new ReadOnlyMemory<byte>([0x01])
            };

            Assert.Throws<ArgumentException>(
                () => ProtocolPacketTestHelper.Encode(subAck));
            Assert.Throws<ArgumentException>(
                () => ProtocolPacketTestHelper.Encode(unsubAck));
        }

        private static ReadOnlySequence<byte> Split(
            byte[] bytes,
            int splitAt)
        {
            SequenceSegment first = new(bytes.AsMemory(0, splitAt));
            SequenceSegment second = new(bytes.AsMemory(splitAt));
            first.SetNext(second);
            return new ReadOnlySequence<byte>(
                first,
                0,
                second,
                second.Memory.Length);
        }
    }
}

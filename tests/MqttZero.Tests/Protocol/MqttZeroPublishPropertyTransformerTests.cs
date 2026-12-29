using MqttZero.Protocol;
using MqttZero.Tests.Support;
using System.Buffers;

namespace MqttZero.Tests.Protocol
{
    public sealed class MqttZeroPublishPropertyTransformerTests
    {
        private static readonly byte[] PayloadFormat = [0x01, 0x01];
        private static readonly byte[] MessageExpiry = [0x02, 0x00, 0x00, 0x00, 0x3C];
        private static readonly byte[] ResponseTopic = [0x08, 0x00, 0x02, (byte)'r', (byte)'t'];
        private static readonly byte[] CorrelationData = [0x09, 0x00, 0x02, 0x11, 0x22];
        private static readonly byte[] TopicAlias = [0x23, 0x00, 0x03];
        private static readonly byte[] SubscriptionIdentifier = [0x0B, 0x07];
        private static readonly byte[] UserProperty =
            [0x26, 0x00, 0x01, (byte)'k', 0x00, 0x01, (byte)'v'];

        [Fact]
        public void AnalyzeExcludesMessageExpiryAndKeepsOtherProperties()
        {
            byte[] properties = Combine(
                PayloadFormat,
                MessageExpiry,
                ResponseTopic,
                CorrelationData,
                UserProperty);

            Assert.True(MqttZeroPublishPropertyTransformer.TryAnalyze(
                new ReadOnlySequence<byte>(properties),
                out MqttPublishPropertyLayout layout));

            Assert.True(layout.IsValid);
            Assert.True(layout.HasMessageExpiry);
            Assert.False(layout.HasSubscriptionIdentifier);
            Assert.False(layout.HasTopicAlias);
            Assert.Equal(properties.Length - MessageExpiry.Length, layout.LengthWithoutMessageExpiry);
        }

        [Fact]
        public void AnalyzeReportsScalarProperties()
        {
            byte[] properties = Combine(
                MessageExpiry,
                TopicAlias,
                SubscriptionIdentifier,
                PayloadFormat);

            Assert.True(MqttZeroPublishPropertyTransformer.TryAnalyze(
                new ReadOnlySequence<byte>(properties),
                out MqttPublishPropertyLayout layout));

            Assert.True(layout.HasMessageExpiry);
            Assert.True(layout.HasTopicAlias);
            Assert.True(layout.HasSubscriptionIdentifier);
            Assert.Equal(properties.Length - MessageExpiry.Length, layout.LengthWithoutMessageExpiry);
        }

        [Fact]
        public void WriteReplacesMessageExpiryInItsOriginalPosition()
        {
            byte[] properties = Combine(
                PayloadFormat,
                MessageExpiry,
                ResponseTopic,
                UserProperty);
            Assert.True(MqttZeroPublishPropertyTransformer.TryAnalyze(
                new ReadOnlySequence<byte>(properties),
                out MqttPublishPropertyLayout layout));
            ArrayBufferWriter<byte> writer = new();

            MqttZeroPublishPropertyTransformer.WriteWithoutMessageExpiry(
                writer,
                new ReadOnlySequence<byte>(properties),
                layout,
                5);

            byte[] expected = Combine(
                PayloadFormat,
                [0x02, 0x00, 0x00, 0x00, 0x05],
                ResponseTopic,
                UserProperty);
            Assert.Equal(expected, writer.WrittenSpan.ToArray());
        }

        [Fact]
        public void WriteAppendsMessageExpiryWhenPropertyWasMissing()
        {
            byte[] properties = Combine(PayloadFormat, CorrelationData);
            Assert.True(MqttZeroPublishPropertyTransformer.TryAnalyze(
                new ReadOnlySequence<byte>(properties),
                out MqttPublishPropertyLayout layout));
            Span<byte> destination = stackalloc byte[properties.Length + 5];

            int written = MqttZeroPublishPropertyTransformer.WriteWithoutMessageExpiry(
                destination,
                new ReadOnlySequence<byte>(properties),
                layout,
                12);

            byte[] expected = Combine(
                properties,
                [0x02, 0x00, 0x00, 0x00, 0x0C]);
            Assert.Equal(expected, destination[..written].ToArray());
        }

        [Fact]
        public void WriteOmitsMessageExpiryWhenNoRemainingIntervalExists()
        {
            byte[] properties = Combine(MessageExpiry, PayloadFormat);
            Assert.True(MqttZeroPublishPropertyTransformer.TryAnalyze(
                new ReadOnlySequence<byte>(properties),
                out MqttPublishPropertyLayout layout));
            ArrayBufferWriter<byte> writer = new();

            MqttZeroPublishPropertyTransformer.WriteWithoutMessageExpiry(
                writer,
                new ReadOnlySequence<byte>(properties),
                layout,
                null);

            Assert.Equal(PayloadFormat, writer.WrittenSpan.ToArray());
        }

        [Fact]
        public void AnalyzeHandlesSegmentedVariableLengthProperties()
        {
            byte[] properties = Combine(MessageExpiry, UserProperty, SubscriptionIdentifier);
            ReadOnlySequence<byte> segmented = CreateSegmentedSequence(properties, 4);

            Assert.True(MqttZeroPublishPropertyTransformer.TryAnalyze(
                segmented,
                out MqttPublishPropertyLayout layout));

            Assert.True(layout.HasMessageExpiry);
            Assert.True(layout.HasSubscriptionIdentifier);
            Assert.False(layout.HasTopicAlias);
            Assert.Equal(
                properties.Length - MessageExpiry.Length,
                layout.LengthWithoutMessageExpiry);
        }

        [Fact]
        public void WriteRejectsMalformedProperties()
        {
            byte[] properties = [0x02, 0x00, 0x00];

            Assert.False(MqttZeroPublishPropertyTransformer.TryAnalyze(
                new ReadOnlySequence<byte>(properties),
                out MqttPublishPropertyLayout layout));
            Assert.False(layout.IsValid);
            Assert.Throws<ArgumentException>(() =>
                MqttZeroPublishPropertyTransformer.WriteWithoutMessageExpiry(
                    new ArrayBufferWriter<byte>(),
                    new ReadOnlySequence<byte>(properties),
                    layout,
                    1));
        }

        [Fact]
        public void SegmentedPropertiesEncodeIdenticallyToSingleSegment()
        {
            byte[] properties = Combine(
                MessageExpiry,
                ResponseTopic,
                TopicAlias,
                SubscriptionIdentifier,
                UserProperty);
            ReadOnlySequence<byte> single = new(properties);
            ReadOnlySequence<byte> segmented = CreateSegmentedSequence(properties, 10);
            MqttZeroPublishView singleView = CreateView(single);
            MqttZeroPublishView segmentedView = CreateView(segmented);

            Assert.True(MqttZeroPublishPropertyTransformer.TryAnalyze(
                single,
                out MqttPublishPropertyLayout singleLayout));
            Assert.True(MqttZeroPublishPropertyTransformer.TryAnalyze(
                segmented,
                out MqttPublishPropertyLayout segmentedLayout));
            Assert.Equal(singleLayout.LengthWithoutMessageExpiry, segmentedLayout.LengthWithoutMessageExpiry);
            Assert.Equal(singleLayout.HasSubscriptionIdentifier, segmentedLayout.HasSubscriptionIdentifier);
            Assert.Equal(singleLayout.HasTopicAlias, segmentedLayout.HasTopicAlias);

            ArrayBufferWriter<byte> singleWriter = new();
            ArrayBufferWriter<byte> segmentedWriter = new();
            MqttPublishPacketCodec.EncodeStreaming(singleView, MqttProtocolVersion.V500, singleWriter);
            MqttPublishPacketCodec.EncodeStreaming(segmentedView, MqttProtocolVersion.V500, segmentedWriter);

            Assert.Equal(singleWriter.WrittenSpan.ToArray(), segmentedWriter.WrittenSpan.ToArray());
        }

        private static MqttZeroPublishView CreateView(ReadOnlySequence<byte> properties)
        {
            return new MqttZeroPublishView(
                new ReadOnlySequence<byte>("segmented/topic"u8.ToArray()),
                properties,
                new ReadOnlySequence<byte>("value"u8.ToArray()),
                MqttQualityOfServiceLevel.AtLeastOnce,
                7,
                false,
                false,
                30,
                null,
                ReadOnlyMemory<uint>.Empty,
                3);
        }

        private static ReadOnlySequence<byte> CreateSegmentedSequence(
            byte[] bytes,
            int segmentCount)
        {
            if (segmentCount <= 1)
            {
                return new ReadOnlySequence<byte>(bytes);
            }

            int segmentLength = (bytes.Length + segmentCount - 1) / segmentCount;
            SequenceSegment? first = null;
            SequenceSegment? last = null;
            for (int offset = 0; offset < bytes.Length; offset += segmentLength)
            {
                int length = Math.Min(segmentLength, bytes.Length - offset);
                SequenceSegment segment = new(bytes.AsMemory(offset, length));
                if (first == null)
                {
                    first = segment;
                }
                else
                {
                    last!.SetNext(segment);
                }

                last = segment;
            }

            return new ReadOnlySequence<byte>(first!, 0, last!, last!.Memory.Length);
        }

        private static byte[] Combine(params byte[][] values)
        {
            int length = values.Sum(static value => value.Length);
            byte[] result = new byte[length];
            int offset = 0;
            foreach (byte[] value in values)
            {
                value.CopyTo(result, offset);
                offset += value.Length;
            }

            return result;
        }
    }
}

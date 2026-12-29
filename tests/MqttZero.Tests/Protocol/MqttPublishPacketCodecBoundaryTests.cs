using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Tests.Protocol
{
    public sealed class MqttPublishPacketCodecBoundaryTests
    {
        [Fact]
        public void RejectsPropertyThatIsNotAllowedForPublish()
        {
            byte[] bytes =
            [
                0x30, 0x09,
                0x00, 0x01, (byte)'a',
                0x05, 0x11, 0x00, 0x00, 0x00, 0x01
            ];

            Assert.False(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes), MqttProtocolVersion.V500,
                out _,
                out _));
        }

        [Fact]
        public void EncodesRawPropertiesAndAppendsMissingScalars()
        {
            MqttZeroPublishView view = new(
                new ReadOnlySequence<byte>("properties/topic"u8.ToArray()),
                new ReadOnlySequence<byte>([0x01, 0x01]),
                new ReadOnlySequence<byte>("value"u8.ToArray()),
                MqttQualityOfServiceLevel.AtMostOnce,
                0,
                false,
                false,
                null,
                9,
                3);
            ArrayBufferWriter<byte> writer = new();

            MqttPublishPacketCodec.EncodeStreaming(view, MqttProtocolVersion.V500, writer);

            Assert.True(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(writer.WrittenMemory), MqttProtocolVersion.V500,
                out MqttPacket? packet,
                out _));
            MqttPublishPacket publish = Assert.IsType<MqttPublishPacket>(packet);
            Assert.Equal(9U, publish.SubscriptionIdentifier);
            Assert.Equal((ushort)3, publish.TopicAlias);
        }

        [Fact]
        public void EncodeHeaderThenPayloadUsesPreencodedHeaderForSmallPayload()
        {
            MqttZeroPublishView view = new(
                new ReadOnlySequence<byte>("small/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>("value"u8.ToArray()),
                MqttQualityOfServiceLevel.AtLeastOnce,
                7,
                true,
                true,
                null,
                null,
                null);
            ArrayBufferWriter<byte> writer = new();
            MqttZeroScratchWriter headerWriter = new();

            int encodedLength = MqttPublishPacketCodec.EncodeHeaderThenPayload(
                view, MqttProtocolVersion.V500,
                MqttPublishPacketCodec.CreateWritePlan(
                    view,
                    MqttProtocolVersion.V500),
                headerWriter,
                writer);

            Assert.Equal(writer.WrittenCount, encodedLength);
            Assert.True(MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(writer.WrittenMemory), MqttProtocolVersion.V500,
                out MqttPacket? packet,
                out _));
            MqttPublishPacket publish = Assert.IsType<MqttPublishPacket>(packet);
            Assert.True(publish.Duplicate);
            Assert.True(publish.Retain);
        }

        [Fact]
        public void EncodeHeaderThenPayloadLetsKestrelChooseSpanSize()
        {
            MqttZeroPublishView view = new(
                new ReadOnlySequence<byte>("large/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[8 * 1024]),
                MqttQualityOfServiceLevel.AtMostOnce,
                0,
                false,
                false,
                null,
                null,
                null);
            RecordingBufferWriter writer = new(16 * 1024);
            MqttZeroScratchWriter headerWriter = new();

            _ = MqttPublishPacketCodec.EncodeHeaderThenPayload(
                view, MqttProtocolVersion.V500,
                MqttPublishPacketCodec.CreateWritePlan(
                    view,
                    MqttProtocolVersion.V500),
                headerWriter,
                writer);

            Assert.Equal(0, writer.PositiveSizeHintCount);
        }

        [Theory]
        [InlineData(8 * 1024)]
        [InlineData(64 * 1024)]
        public void EncodeDoesNotRequestPayloadSizedSpans(int payloadSize)
        {
            MqttZeroPublishView view = new(
                new ReadOnlySequence<byte>("large/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[payloadSize]),
                MqttQualityOfServiceLevel.AtLeastOnce,
                7,
                false,
                false,
                null,
                null,
                null);
            RecordingBufferWriter writer = new(payloadSize + 1024);

            MqttPublishPacketCodec.EncodeStreaming(view, MqttProtocolVersion.V500, writer);

            Assert.InRange(writer.MaximumSizeHint, 0, 5);
        }

        [Fact]
        public void EncodeWritesMultiplePayloadSegmentsByKestrelSpan()
        {
            byte[] first = new byte[8 * 1024];
            byte[] second = new byte[8 * 1024];
            ReadOnlySequence<byte> payload = CreateSequence(first, second);
            MqttZeroPublishView view = new(
                new ReadOnlySequence<byte>("segmented/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                payload,
                MqttQualityOfServiceLevel.ExactlyOnce,
                9,
                false,
                false,
                null,
                null,
                null);
            RecordingBufferWriter writer = new(32 * 1024);

            MqttPublishPacketCodec.EncodeStreaming(view, MqttProtocolVersion.V500, writer);

            Assert.InRange(writer.MaximumSizeHint, 0, 5);
            Assert.Equal(
                MqttPublishPacketCodec.GetEncodedLength(view, MqttProtocolVersion.V500),
                writer.WrittenCount);
        }

        [Fact]
        public void EncodeUsesPooledSegmentsWithoutAllocationAfterWarmup()
        {
            byte[] payloadBytes = new byte[64 * 1024];
            MqttZeroPublishView view = new(
                new ReadOnlySequence<byte>("allocation/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(payloadBytes),
                MqttQualityOfServiceLevel.AtLeastOnce,
                11,
                false,
                false,
                null,
                null,
                null);
            FixedSegmentBufferWriter writer = new();
            MqttPublishPacketCodec.EncodeStreaming(view, MqttProtocolVersion.V500, writer);
            writer.Reset();

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int index = 0; index < 100; index++)
            {
                MqttPublishPacketCodec.EncodeStreaming(view, MqttProtocolVersion.V500, writer);
                writer.Reset();
            }

            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.Equal(0, allocated);
        }

        [Fact]
        public void EncodedLengthIncludesRewrittenExpiryAndScalars()
        {
            MqttZeroPublishView view = new(
                new ReadOnlySequence<byte>("length/topic"u8.ToArray()),
                new ReadOnlySequence<byte>(
                    [0x02, 0x00, 0x00, 0x00, 0x3C, 0x01, 0x01]),
                new ReadOnlySequence<byte>("value"u8.ToArray()),
                MqttQualityOfServiceLevel.AtMostOnce,
                0,
                false,
                false,
                30,
                5,
                null);

            int length = MqttPublishPacketCodec.GetEncodedLength(view, MqttProtocolVersion.V500);
            ArrayBufferWriter<byte> writer = new();
            MqttPublishPacketCodec.EncodeStreaming(view, MqttProtocolVersion.V500, writer);

            Assert.Equal(writer.WrittenCount, length);
        }

        [Fact]
        public void FastCodecRoundTripsMultipleSubscriptionIdentifiers()
        {
            MqttZeroPublishView source = new(
                new ReadOnlySequence<byte>("multiple/ids"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>("value"u8.ToArray()),
                MqttQualityOfServiceLevel.AtMostOnce,
                0,
                false,
                false,
                null,
                null,
                new uint[] { 7, 9 },
                null);
            ArrayBufferWriter<byte> writer = new();

            MqttPublishPacketCodec.EncodeStreaming(source, MqttProtocolVersion.V500, writer);
            Assert.True(MqttPublishPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(writer.WrittenMemory), MqttProtocolVersion.V500,
                out MqttZeroPublishView decoded,
                out _));

            Assert.Equal(new uint[] { 7, 9 }, decoded.SubscriptionIdentifiers.ToArray());
        }

        private static ReadOnlySequence<byte> CreateSequence(
            byte[] first,
            byte[] second)
        {
            Segment firstSegment = new(first);
            Segment lastSegment = firstSegment.Append(second);
            return new ReadOnlySequence<byte>(
                firstSegment,
                0,
                lastSegment,
                lastSegment.Memory.Length);
        }

        private sealed class Segment : ReadOnlySequenceSegment<byte>
        {
            public Segment(ReadOnlyMemory<byte> memory)
            {
                Memory = memory;
            }

            public Segment Append(ReadOnlyMemory<byte> memory)
            {
                Segment segment = new(memory)
                {
                    RunningIndex = RunningIndex + Memory.Length
                };
                Next = segment;
                return segment;
            }
        }

        private sealed class RecordingBufferWriter : IBufferWriter<byte>
        {
            private readonly byte[] _buffer;
            private int _written;

            public RecordingBufferWriter(int capacity)
            {
                _buffer = new byte[capacity];
            }

            public int WrittenCount => _written;

            public int PositiveSizeHintCount { get; private set; }

            public int MaximumSizeHint { get; private set; }

            public void Advance(int count)
            {
                _written += count;
            }

            public Memory<byte> GetMemory(int sizeHint = 0)
            {
                RecordSizeHint(sizeHint);
                return _buffer.AsMemory(_written);
            }

            public Span<byte> GetSpan(int sizeHint = 0)
            {
                RecordSizeHint(sizeHint);
                return _buffer.AsSpan(_written);
            }

            private void RecordSizeHint(int sizeHint)
            {
                MaximumSizeHint = Math.Max(MaximumSizeHint, sizeHint);
                if (sizeHint > 0)
                {
                    PositiveSizeHintCount++;
                }
            }
        }

        private sealed class FixedSegmentBufferWriter : IBufferWriter<byte>
        {
            private const int SegmentSize = 4096;
            private readonly byte[][] _segments;
            private int _segmentIndex;
            private int _segmentOffset;

            public FixedSegmentBufferWriter()
            {
                _segments = new byte[32][];
                for (int index = 0; index < _segments.Length; index++)
                {
                    _segments[index] = new byte[SegmentSize];
                }
            }

            public void Advance(int count)
            {
                _segmentOffset += count;
                if (_segmentOffset == SegmentSize)
                {
                    _segmentIndex++;
                    _segmentOffset = 0;
                }
            }

            public Memory<byte> GetMemory(int sizeHint = 0)
            {
                if (_segmentIndex >= _segments.Length)
                {
                    throw new InvalidOperationException(
                        "The fixed buffer writer capacity was exceeded.");
                }

                return _segments[_segmentIndex].AsMemory(_segmentOffset);
            }

            public Span<byte> GetSpan(int sizeHint = 0)
            {
                if (_segmentIndex >= _segments.Length)
                {
                    throw new InvalidOperationException(
                        "The fixed buffer writer capacity was exceeded.");
                }

                return _segments[_segmentIndex].AsSpan(_segmentOffset);
            }

            public void Reset()
            {
                _segmentIndex = 0;
                _segmentOffset = 0;
            }
        }
    }
}

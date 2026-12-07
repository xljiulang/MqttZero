using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Tests.Protocol;

public sealed class MqttZeroPublishWritePlanTests
{
    [Theory]
    [InlineData(MqttProtocolVersion.V311, 32, 1)]
    [InlineData(MqttProtocolVersion.V311, 64 * 1024, 4)]
    [InlineData(MqttProtocolVersion.V500, 32, 1)]
    [InlineData(MqttProtocolVersion.V500, 64 * 1024, 4)]
    public void WholePacketPlanEncodingMatchesStreamingEncode(
        MqttProtocolVersion version,
        int payloadSize,
        int segmentCount)
    {
        byte[] payload = new byte[payloadSize];
        for (int index = 0; index < payload.Length; index++)
        {
            payload[index] = (byte)index;
        }

        MqttPublishPacket packet = new()
        {
            TopicName = new ReadOnlySequence<byte>(
                "plans/contiguous"u8.ToArray()),
            Payload = CreateSegmentedSequence(payload, segmentCount),
            QualityOfServiceLevel =
                MqttQualityOfServiceLevel.AtLeastOnce,
            PacketIdentifier = 17,
            MessageExpiryInterval = 60,
            SubscriptionIdentifier = 7
        };
        ArrayBufferWriter<byte> sourceWriter = new();
        MqttPacketCodec.Encode(packet, version, sourceWriter);
        Assert.True(MqttPublishPacketCodec.TryDecode(
            new ReadOnlySequence<byte>(sourceWriter.WrittenMemory),
            version,
            out MqttZeroPublishView view,
            out _));

        MqttZeroPublishWritePlan plan =
            MqttPublishPacketCodec.CreateWritePlan(view, version);
        ArrayBufferWriter<byte> expected = new(plan.EncodedLength);
        _ = MqttPublishPacketCodec.Encode(view, version, expected);
        RecordingBufferWriter actual = new(plan.EncodedLength);

        int encodedLength =
            MqttPublishPacketCodec.EncodeWholePacketToWriter(
                view,
                version,
                plan,
                new MqttZeroScratchWriter(),
                actual);

        Assert.Equal(plan.EncodedLength, encodedLength);
        Assert.Equal(expected.WrittenSpan.ToArray(), actual.WrittenSpan);
        Assert.Equal([plan.EncodedLength], actual.SizeHints);
        Assert.Equal(1, actual.AdvanceCount);
    }

    [Theory]
    [InlineData(MqttProtocolVersion.V311, MqttQualityOfServiceLevel.AtMostOnce, 0)]
    [InlineData(MqttProtocolVersion.V311, MqttQualityOfServiceLevel.AtLeastOnce, 8192)]
    [InlineData(MqttProtocolVersion.V500, MqttQualityOfServiceLevel.AtMostOnce, 0)]
    [InlineData(MqttProtocolVersion.V500, MqttQualityOfServiceLevel.ExactlyOnce, 4096)]
    public void PlanLengthsStayConsistent(
        MqttProtocolVersion version,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        int payloadSize)
    {
        MqttZeroPublishView view = CreateView(
            qualityOfServiceLevel,
            payloadSize);

        MqttZeroPublishWritePlan plan =
            MqttPublishPacketCodec.CreateWritePlan(view, version);
        int remainingLengthSize =
            MqttZeroWireFormat.GetVariableByteIntegerSize(
                (uint)plan.RemainingLength);
        int bodyHeaderLength = plan.RemainingLength - payloadSize;

        Assert.Equal(
            MqttPublishPacketCodec.GetEncodedLength(view, version),
            plan.EncodedLength);
        Assert.Equal(
            payloadSize,
            plan.EncodedLength - plan.HeaderLength);
        Assert.Equal(
            plan.HeaderLength + payloadSize,
            plan.EncodedLength);
        Assert.Equal(
            1 + remainingLengthSize + bodyHeaderLength,
            plan.HeaderLength);
    }

    [Fact]
    public void ExplicitPropertyLengthPlanMatchesTheViewPlan()
    {
        MqttZeroPublishView view = new(
            new ReadOnlySequence<byte>("plans/properties"u8.ToArray()),
            ReadOnlySequence<byte>.Empty,
            new ReadOnlySequence<byte>(new byte[256]),
            MqttQualityOfServiceLevel.AtLeastOnce,
            11,
            false,
            false,
            messageExpiryInterval: 30,
            subscriptionIdentifier: null,
            topicAlias: null);

        MqttZeroPublishWritePlan viewPlan =
            MqttPublishPacketCodec.CreateWritePlan(
                view,
                MqttProtocolVersion.V500);
        MqttZeroPublishWritePlan explicitPlan =
            MqttPublishPacketCodec.CreateWritePlan(
                view,
                MqttProtocolVersion.V500,
                viewPlan.PropertyLength);

        Assert.Equal(viewPlan, explicitPlan);

        MqttZeroPublishWritePlan v311 = MqttPublishPacketCodec.CreateWritePlan(
            view,
            MqttProtocolVersion.V311,
            propertyLength: 99);
        Assert.Equal(0, v311.PropertyLength);
        Assert.Equal(
            MqttPublishPacketCodec.CreateWritePlan(
                view,
                MqttProtocolVersion.V311),
            v311);
    }

    private static MqttZeroPublishView CreateView(
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        int payloadSize)
    {
        return new MqttZeroPublishView(
            new ReadOnlySequence<byte>("plans/invariants"u8.ToArray()),
            ReadOnlySequence<byte>.Empty,
            new ReadOnlySequence<byte>(new byte[payloadSize]),
            qualityOfServiceLevel,
            qualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce
                ? (ushort)0
                : (ushort)9,
            duplicate: false,
            retain: false,
            messageExpiryInterval: null,
            subscriptionIdentifier: null,
            topicAlias: null);
    }

    [Fact]
    public void WholePacketPlanEncodingDoesNotAllocateAfterWarmup()
    {
        byte[] payload = new byte[64 * 1024];
        MqttZeroPublishView view = new(
            new ReadOnlySequence<byte>(
                "plans/allocation"u8.ToArray()),
            ReadOnlySequence<byte>.Empty,
            CreateSegmentedSequence(payload, segmentCount: 4),
            MqttQualityOfServiceLevel.AtLeastOnce,
            17,
            false,
            false,
            null,
            null,
            null);
        RecordingBufferWriter destination =
            new(payload.Length + 1024);
        MqttZeroScratchWriter headerWriter = new();

        for (int index = 0; index < 10; index++)
        {
            destination.Reset();
            MqttZeroPublishWritePlan plan =
                MqttPublishPacketCodec.CreateWritePlan(
                    view,
                    MqttProtocolVersion.V500);
            _ = MqttPublishPacketCodec.EncodeWholePacketToWriter(
                view,
                MqttProtocolVersion.V500,
                plan,
                headerWriter,
                destination);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 100; index++)
        {
            destination.Reset();
            MqttZeroPublishWritePlan plan =
                MqttPublishPacketCodec.CreateWritePlan(
                    view,
                    MqttProtocolVersion.V500);
            _ = MqttPublishPacketCodec.EncodeWholePacketToWriter(
                view,
                MqttProtocolVersion.V500,
                plan,
                headerWriter,
                destination);
        }

        Assert.Equal(
            0,
            GC.GetAllocatedBytesForCurrentThread() - before);
    }

    private static ReadOnlySequence<byte> CreateSegmentedSequence(
        byte[] bytes,
        int segmentCount)
    {
        if (segmentCount == 1)
        {
            return new ReadOnlySequence<byte>(bytes);
        }

        int segmentLength =
            (bytes.Length + segmentCount - 1) / segmentCount;
        SequenceSegment? first = null;
        SequenceSegment? last = null;
        for (int offset = 0; offset < bytes.Length; offset += segmentLength)
        {
            int length = Math.Min(segmentLength, bytes.Length - offset);
            SequenceSegment segment =
                new(bytes.AsMemory(offset, length));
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

        return new ReadOnlySequence<byte>(
            first!,
            0,
            last!,
            last!.Memory.Length);
    }

    private sealed class RecordingBufferWriter : IBufferWriter<byte>
    {
        private readonly byte[] _buffer;
        private int _written;

        public RecordingBufferWriter(int capacity)
        {
            _buffer = new byte[capacity];
        }

        public ReadOnlySpan<byte> WrittenSpan =>
            _buffer.AsSpan(0, _written);

        public int AdvanceCount { get; private set; }

        public List<int> SizeHints { get; } = [];

        public void Advance(int count)
        {
            _written += count;
            AdvanceCount++;
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            return _buffer.AsMemory(_written);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            if (sizeHint > 0)
            {
                SizeHints.Add(sizeHint);
            }

            return _buffer.AsSpan(_written);
        }

        public void Reset()
        {
            _written = 0;
            AdvanceCount = 0;
            SizeHints.Clear();
        }
    }

    private sealed class SequenceSegment : ReadOnlySequenceSegment<byte>
    {
        public SequenceSegment(ReadOnlyMemory<byte> memory)
        {
            Memory = memory;
        }

        public void SetNext(SequenceSegment next)
        {
            next.RunningIndex = RunningIndex + Memory.Length;
            Next = next;
        }
    }
}

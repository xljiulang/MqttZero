using MqttZero.Protocol;
using MqttZero.Tests.Support;
using System.Buffers;
using System.Text;

namespace MqttZero.Tests.Protocol
{
    public sealed class MqttZeroUtf8ValidationTests
    {
        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        public void AcceptsFourByteRuneSplitAcrossSegments(int firstSegmentLength)
        {
            byte[] bytes = Encoding.UTF8.GetBytes("😀");
            ReadOnlySequence<byte> sequence = CreateSegments(
                bytes.AsMemory(0, firstSegmentLength),
                bytes.AsMemory(firstSegmentLength));

            Assert.True(MqttZeroProtocolValidator.IsValidUtf8(sequence));
        }

        [Fact]
        public void AcceptsTwoByteRuneSplitAcrossSegments()
        {
            byte[] bytes = Encoding.UTF8.GetBytes("é");
            ReadOnlySequence<byte> sequence = CreateSegments(
                bytes.AsMemory(0, 1),
                bytes.AsMemory(1));

            Assert.True(MqttZeroProtocolValidator.IsValidUtf8(sequence));
        }

        [Fact]
        public void RejectsInvalidContinuationAcrossSegments()
        {
            ReadOnlySequence<byte> sequence = CreateSegments(
                new byte[] { 0xC3 },
                new byte[] { 0x28 });

            Assert.False(MqttZeroProtocolValidator.IsValidUtf8(sequence));
        }

        [Fact]
        public void RejectsLoneContinuationAtSegmentStart()
        {
            ReadOnlySequence<byte> sequence = CreateSegments(
                new byte[] { (byte)'a' },
                new byte[] { 0x80 });

            Assert.False(MqttZeroProtocolValidator.IsValidUtf8(sequence));
        }

        [Fact]
        public void RejectsRuneTruncatedAtSequenceEnd()
        {
            ReadOnlySequence<byte> sequence = CreateSegments(
                new byte[] { (byte)'a', 0xF0 },
                new byte[] { 0x9F });

            Assert.False(MqttZeroProtocolValidator.IsValidUtf8(sequence));
        }

        [Fact]
        public void RejectsNulInLaterSegment()
        {
            ReadOnlySequence<byte> sequence = CreateSegments(
                new byte[] { (byte)'a' },
                new byte[] { (byte)'b', 0x00 });

            Assert.False(MqttZeroProtocolValidator.IsValidUtf8(sequence));
        }

        [Fact]
        public void ValidatesTopicNamesAcrossSegments()
        {
            byte[] topic = Encoding.UTF8.GetBytes("设备/状态");
            ReadOnlySequence<byte> valid = CreateSegments(
                topic.AsMemory(0, 4),
                topic.AsMemory(4));
            ReadOnlySequence<byte> wildcard = CreateSegments(
                "device/"u8.ToArray(),
                "sta+te"u8.ToArray());

            Assert.True(MqttZeroProtocolValidator.IsValidTopicName(valid));
            Assert.False(MqttZeroProtocolValidator.IsValidTopicName(wildcard));
        }

        [Theory]
        [InlineData(1)]
        [InlineData(3)]
        [InlineData(7)]
        public void ValidatesTopicFiltersAcrossSegments(int splitAt)
        {
            byte[] filter = Encoding.UTF8.GetBytes("devices/+/状态");
            ReadOnlySequence<byte> sequence = CreateSegments(
                filter.AsMemory(0, splitAt),
                filter.AsMemory(splitAt));

            Assert.True(MqttZeroProtocolValidator.IsValidTopicFilter(sequence));
        }

        [Fact]
        public void RejectsMultiLevelWildcardBeforeTheLastLevel()
        {
            ReadOnlySequence<byte> sequence = CreateSegments(
                "devices/"u8.ToArray(),
                "#/state"u8.ToArray());

            Assert.False(MqttZeroProtocolValidator.IsValidTopicFilter(sequence));
        }

        [Fact]
        public void ValidatesSharedSubscriptionFiltersAcrossSegments()
        {
            byte[] filter = Encoding.UTF8.GetBytes("$share/组/devices/+");
            ReadOnlySequence<byte> valid = CreateSegments(
                filter.AsMemory(0, 9),
                filter.AsMemory(9));
            ReadOnlySequence<byte> wildcardGroup = CreateSegments(
                "$share/gr"u8.ToArray(),
                "oup+/devices"u8.ToArray());

            Assert.True(MqttZeroProtocolValidator.IsValidTopicFilter(valid));
            Assert.False(MqttZeroProtocolValidator.IsValidTopicFilter(wildcardGroup));
        }

        private static ReadOnlySequence<byte> CreateSegments(
            params ReadOnlyMemory<byte>[] segments)
        {
            if (segments.Length == 1)
            {
                return new ReadOnlySequence<byte>(segments[0]);
            }

            SequenceSegment? first = null;
            SequenceSegment? last = null;
            foreach (ReadOnlyMemory<byte> segment in segments)
            {
                SequenceSegment current = new(segment);
                if (first == null)
                {
                    first = current;
                }
                else
                {
                    last!.SetNext(current);
                }

                last = current;
            }

            return new ReadOnlySequence<byte>(first!, 0, last!, last!.Memory.Length);
        }
    }
}

using MqttZero.Memory;
using MqttZero.Protocol;
using System.Buffers;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Memory
{
    public sealed class MessageLeaseTests
    {
        [Fact]
        public void BorrowedMultiSegmentPayloadIsOnlyVisibleThroughTheSequence()
        {
            ReadOnlySequence<byte> payload = CreateSequence(
                new byte[4],
                new byte[4]);
            MqttZeroMessageLease lease = MqttZeroMessageLease.BorrowFrom(
                new ReadOnlySequence<byte>("lease/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                payload,
                MqttQualityOfServiceLevel.AtMostOnce,
                retain: false,
                messageExpiryInterval: null,
                subscriptionIdentifier: null);
            try
            {
                Assert.True(lease.IsBorrowed);
                Assert.Equal(8, lease.PayloadSequence.Length);
                Assert.True(lease.Payload.IsEmpty);

                lease.EnsureOwned();

                Assert.False(lease.IsBorrowed);
                Assert.Equal(8, lease.Payload.Length);
                Assert.Equal(8, lease.PayloadSequence.Length);
            }
            finally
            {
                lease.Release();
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void CopyFromPropertiesMatchesEncodedSequence(bool withProperties)
        {
            MqttPublishProperties properties = CreateProperties(withProperties);
            ReadOnlySequence<byte> topic = new("lease/topic"u8.ToArray());
            ReadOnlySequence<byte> payload = new(new byte[32]);

            using MqttZeroMessageLease expected = MqttZeroMessageLease.CopyFrom(
                topic,
                MqttPublishPropertiesCodec.Encode(properties),
                payload,
                MqttQualityOfServiceLevel.AtLeastOnce,
                retain: true,
                properties.MessageExpiryInterval,
                subscriptionIdentifier: null);
            using MqttZeroMessageLease actual = MqttZeroMessageLease.CopyFrom(
                topic,
                properties,
                payload,
                MqttQualityOfServiceLevel.AtLeastOnce,
                retain: true,
                properties.MessageExpiryInterval,
                subscriptionIdentifier: null);

            Assert.False(actual.IsBorrowed);
            Assert.Equal(expected.Topic.ToArray(), actual.Topic.ToArray());
            Assert.Equal(expected.Properties.ToArray(), actual.Properties.ToArray());
            Assert.Equal(expected.Payload.ToArray(), actual.Payload.ToArray());
        }

        [Fact]
        public void CopyFromPropertiesDoesNotAllocateAfterWarmup()
        {
            MqttPublishProperties properties = CreateProperties(withProperties: true);
            ReadOnlySequence<byte> topic = new("lease/topic"u8.ToArray());
            ReadOnlySequence<byte> payload = new(new byte[64]);

            for (int index = 0; index < 32; index++)
            {
                MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                    topic,
                    properties,
                    payload,
                    MqttQualityOfServiceLevel.AtLeastOnce,
                    retain: false,
                    properties.MessageExpiryInterval,
                    subscriptionIdentifier: null);
                lease.Release();
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int index = 0; index < 1_000; index++)
            {
                MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                    topic,
                    properties,
                    payload,
                    MqttQualityOfServiceLevel.AtLeastOnce,
                    retain: false,
                    properties.MessageExpiryInterval,
                    subscriptionIdentifier: null);
                lease.Release();
            }

            Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        [Fact]
        public void InvalidPropertiesDoNotLeakTheSlab()
        {
            using MqttZeroBufferPool pool = new(1024 * 1024, ArrayPool<byte>.Shared);
            MqttPublishProperties properties = new()
            {
                ContentType = "application/json",
                ResponseTopic = "invalid/+"
            };
            long before = pool.GetSnapshot().RentedBytes;

            Assert.Throws<ArgumentException>(() => MqttZeroMessageLease.CopyFrom(
                new ReadOnlySequence<byte>("lease/topic"u8.ToArray()),
                properties,
                new ReadOnlySequence<byte>(new byte[16]),
                MqttQualityOfServiceLevel.AtMostOnce,
                retain: false,
                messageExpiryInterval: null,
                subscriptionIdentifier: null,
                pool));

            Assert.Equal(before, pool.GetSnapshot().RentedBytes);
        }

        private static MqttPublishProperties CreateProperties(
            bool withProperties)
        {
            return withProperties
                ? new MqttPublishProperties
                {
                    PayloadFormatIndicator = MqttPayloadFormatIndicator.Utf8,
                    MessageExpiryInterval = 30,
                    ContentType = "application/json",
                    CorrelationData = "correlation"u8.ToArray(),
                    UserProperties =
                    [
                        new MqttUserProperty("trace", "first"),
                        new MqttUserProperty("trace", "second")
                    ]
                }
                : MqttPublishProperties.Empty;
        }

        private static ReadOnlySequence<byte> CreateSequence(
            byte[] first,
            byte[] second)
        {
            SequenceSegment firstSegment = new(first, 0);
            SequenceSegment secondSegment = new(second, first.Length);
            firstSegment.SetNext(secondSegment);
            return new ReadOnlySequence<byte>(
                firstSegment,
                0,
                secondSegment,
                second.Length);
        }

        private sealed class SequenceSegment : ReadOnlySequenceSegment<byte>
        {
            public SequenceSegment(byte[] memory, long runningIndex)
            {
                Memory = memory;
                RunningIndex = runningIndex;
            }

            public void SetNext(SequenceSegment next)
            {
                Next = next;
            }
        }
    }
}

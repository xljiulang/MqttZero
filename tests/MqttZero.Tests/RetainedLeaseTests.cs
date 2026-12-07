using MqttZero.Server;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Tests.Support;
using System.Buffers;

namespace MqttZero.Tests
{
    public sealed class RetainedLeaseTests
    {
        [Fact]
        public async Task ClearingRetainedMessageReleasesPooledLease()
        {
            using TrackingArrayPool bufferPool = new();
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions(),
                TimeProvider.System,
                arrayPool: bufferPool);
            await broker.StartAsync(TestContext.Current.CancellationToken);

            await broker.PublishAsync(
                "retained/topic",
                new ReadOnlySequence<byte>("retained-payload"u8.ToArray()),
                MqttQualityOfServiceLevel.AtMostOnce,
                true,
                TestContext.Current.CancellationToken);
            Assert.True(bufferPool.OutstandingBytes > 0);

            await broker.PublishAsync(
                "retained/topic",
                new ReadOnlySequence<byte>("replacement"u8.ToArray()),
                MqttQualityOfServiceLevel.AtMostOnce,
                true,
                TestContext.Current.CancellationToken);

            await broker.PublishAsync(
                "retained/topic",
                ReadOnlySequence<byte>.Empty,
                MqttQualityOfServiceLevel.AtMostOnce,
                true,
                TestContext.Current.CancellationToken);

            Assert.Equal(0, bufferPool.OutstandingBytes);
            await broker.DisposeAsync();
        }
    }
}

using MqttZero.Server;
using MqttZero.Memory;
using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Tests
{
    public sealed class RetainedLeaseTests
    {
        [Fact]
        public async Task ClearingRetainedMessageReleasesPooledLease()
        {
            using MqttZeroMemoryPool bufferPool = new(MqttZeroMemoryPoolLayout.Default);
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions(),
                TimeProvider.System,
                bufferPool: bufferPool);
            await broker.StartAsync(TestContext.Current.CancellationToken);

            await broker.PublishAsync(
                "retained/topic",
                new ReadOnlySequence<byte>("retained-payload"u8.ToArray()),
                MqttQualityOfServiceLevel.AtMostOnce,
                true,
                TestContext.Current.CancellationToken);
            Assert.True(bufferPool.RentedBytes > 0);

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

            Assert.Equal(0, bufferPool.RentedBytes);
            await broker.DisposeAsync();
        }
    }
}

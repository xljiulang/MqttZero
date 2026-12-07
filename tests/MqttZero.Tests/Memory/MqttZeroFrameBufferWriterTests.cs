using MqttZero.Server.Memory;

namespace MqttZero.Tests.Memory
{
    public sealed class MqttZeroFrameBufferWriterTests
    {
        [Fact]
        public void AdvanceTracksWrittenMemory()
        {
            MqttZeroFrameBufferWriter writer = new(4);
            Span<byte> span = writer.GetSpan(4);
            "test"u8.CopyTo(span);
            writer.Advance(4);

            Assert.Equal("test"u8.ToArray(), writer.WrittenMemory.ToArray());
        }

        [Fact]
        public void AdvanceOverCapacityThrowsWithoutChangingWrittenMemory()
        {
            using MqttZeroFrameBufferWriter writer = new(1);

            Assert.Throws<ArgumentOutOfRangeException>(() => writer.Advance(1025));
            Assert.Empty(writer.WrittenMemory.ToArray());
        }

        [Fact]
        public void DisposeIsIdempotent()
        {
            MqttZeroFrameBufferWriter writer = new(1);

            writer.Dispose();
            writer.Dispose();

            Assert.Empty(writer.WrittenMemory.ToArray());
        }

        [Fact]
        public void ResetReusesCapacityWhenSufficient()
        {
            using MqttZeroFrameBufferWriter writer = new(8);
            writer.GetSpan(8);
            writer.Advance(8);

            writer.Reset(4);

            Assert.Equal(0, writer.WrittenCount);
            Assert.True(writer.GetSpan(8).Length >= 8);
        }
    }
}

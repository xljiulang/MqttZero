using MqttZero.Server;
using MqttZero.Server.Clients;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Tests.Support;
using System.Buffers;
using System.Net;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Broker
{
    public sealed class WebSocketFragmentationTests
    {
        [Fact]
        public async Task WebSocketPublishUsesOneContiguousPipeSpan()
        {
            AllocationPipeWriter writer = new(16 * 1024);
            MqttZeroBrokerClientConnection connection = new(
                writer,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.WebSocket,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroMessageLease lease = MqttZeroMessageLease.BorrowFrom(
                new ReadOnlySequence<byte>("frame/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[8192]),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                null,
                null);
            try
            {
                await connection.SendPublishAsync(
                    lease,
                    MqttQualityOfServiceLevel.AtMostOnce,
                    false,
                    null,
                    0,
                    false,
                    TestContext.Current.CancellationToken);

                Assert.Equal(0, writer.WriteAsyncCount);
                Assert.Equal(1, writer.PositiveMemoryHintCount);
                Assert.Equal(1, writer.AdvanceCount);
                Assert.Equal(1, writer.FlushCount);
            }
            finally
            {
                lease.Release();
                await connection.DisposeAsync();
            }
        }
    }
}


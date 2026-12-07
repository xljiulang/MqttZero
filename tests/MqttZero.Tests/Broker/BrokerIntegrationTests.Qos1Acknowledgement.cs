using Microsoft.AspNetCore.Builder;
using MQTTnet;
using MqttZero.Protocol;
using MqttZero.Server.Clients;
using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace MqttZero.Tests.Broker
{
    public sealed partial class BrokerIntegrationTests
    {
        [Fact(Timeout = 30_000)]
        public async Task Qos1FastPathEchoesEveryPublishPacketIdentifier()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            using TcpClient client = new();
            await client.ConnectAsync(
                IPAddress.Loopback,
                port,
                cancellationToken);
            NetworkStream stream = client.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>(
                        "qos1-ack-identity"u8.ToArray()),
                    CleanStart = true
                },
                cancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(stream, cancellationToken));

            for (ushort packetIdentifier = 1;
                packetIdentifier <= 200;
                packetIdentifier++)
            {
                await SendPacketAsync(
                    stream,
                    new MqttPublishPacket
                    {
                        TopicName = new ReadOnlySequence<byte>(
                            "qos1/ack-identity"u8.ToArray()),
                        Payload = new ReadOnlySequence<byte>(
                            "value"u8.ToArray()),
                        QualityOfServiceLevel =
                            MqttQualityOfServiceLevel.AtLeastOnce,
                        PacketIdentifier = packetIdentifier
                    },
                    cancellationToken);
                MqttPubAckPacket acknowledgement =
                    Assert.IsType<MqttPubAckPacket>(
                        await ReadPacketAsync(stream, cancellationToken));
                Assert.Equal(packetIdentifier, acknowledgement.PacketIdentifier);
                Assert.Equal(
                    MqttReasonCode.Success,
                    acknowledgement.ReasonCode);
            }
        }

        [Fact]
        public async Task AcknowledgementSendersRejectZeroPacketIdentifier()
        {
            await using MemoryStream output = new();
            await using MqttZeroBrokerClientConnection connection = new(
                PipeWriter.Create(output),
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;

            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                () => connection.SendPubAckAsync(
                    0,
                    MqttReasonCode.Success,
                    cancellationToken).AsTask());
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                () => connection.SendPubRecAsync(
                    0,
                    MqttReasonCode.Success,
                    cancellationToken).AsTask());
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                () => connection.SendPubRelAsync(
                    0,
                    MqttReasonCode.Success,
                    cancellationToken).AsTask());
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                () => connection.SendPubCompAsync(
                    0,
                    MqttReasonCode.Success,
                    cancellationToken).AsTask());
            Assert.Equal(0, output.Length);
        }
    }
}

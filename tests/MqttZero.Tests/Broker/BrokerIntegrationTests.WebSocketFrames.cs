using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MqttZero.AspNetCore;
using MqttZero.Protocol;
using MqttZero.Server;
using MqttZero.Tests.Support;
using System.Buffers;

namespace MqttZero.Tests.Broker;

public sealed partial class BrokerIntegrationTests
{
    [Theory(Timeout = 30_000)]
    [InlineData(8 * 1024)]
    [InlineData(64 * 1024)]
    [InlineData(128 * 1024)]
    public async Task WebSocketPublishArrivesInOneFrame(int payloadSize)
    {
        int port = GetFreePort();
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls($"http://127.0.0.1:{port}");
        builder.Services.AddMqttZero();

        await using WebApplication app = builder.Build();
        app.UseWebSockets();
        app.MapMqttZero("/mqtt");
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        await app.StartAsync(cancellationToken);
        try
        {
            using RawWebSocketClient ws =
                await RawWebSocketClient.ConnectAsync(
                    port,
                    "/mqtt",
                    cancellationToken);
            await ws.SendBinaryAsync(
                Encode(
                    new MqttConnectPacket
                    {
                        ClientId = new ReadOnlySequence<byte>(
                            System.Text.Encoding.UTF8.GetBytes(
                                $"ws-frame-{payloadSize}"))
                    }),
                cancellationToken);
            RawWebSocketFrame connAck =
                await ws.ReadFrameAsync(cancellationToken);
            Assert.Equal(0x20, connAck.Payload[0]);

            await ws.SendBinaryAsync(
                Encode(
                    new MqttSubscribePacket
                    {
                        PacketIdentifier = 1,
                        Subscriptions =
                        [
                            new MqttSubscriptionRequest
                            {
                                TopicFilter = new ReadOnlySequence<byte>(
                                    "ws/frame"u8.ToArray())
                            }
                        ]
                    }),
                cancellationToken);
            RawWebSocketFrame subAck =
                await ws.ReadFrameAsync(cancellationToken);
            Assert.Equal(0x90, subAck.Payload[0]);

            IMqttZeroBroker broker =
                app.Services.GetRequiredService<IMqttZeroBroker>();
            await broker.PublishAsync(
                new MqttZeroPublishMessage
                {
                    Topic = "ws/frame",
                    Payload = new ReadOnlySequence<byte>(
                        new byte[payloadSize]),
                    QualityOfServiceLevel =
                        MqttQualityOfServiceLevel.AtMostOnce
                },
                cancellationToken);

            RawWebSocketFrame publish =
                await ws.ReadFrameAsync(cancellationToken);
            MqttZeroPublishView view = new(
                new ReadOnlySequence<byte>("ws/frame"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[payloadSize]),
                MqttQualityOfServiceLevel.AtMostOnce,
                0,
                false,
                false,
                null,
                null,
                null);
            int expectedLength = MqttPublishPacketCodec.GetEncodedLength(
                view,
                MqttProtocolVersion.V500);

            Assert.True(publish.Fin);
            Assert.Equal(0x30, publish.Payload[0] & 0xF0);
            Assert.Equal(expectedLength, publish.Payload.Length);
        }
        finally
        {
            await app.StopAsync(cancellationToken);
        }
    }

    private static byte[] Encode(MqttPacket packet)
    {
        ArrayBufferWriter<byte> writer = new();
        MqttPacketCodec.Encode(
            packet,
            MqttProtocolVersion.V500,
            writer);
        return writer.WrittenSpan.ToArray();
    }
}

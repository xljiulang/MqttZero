using MqttZero.Protocol;
using System.Net;
using System.Net.Sockets;
using TouchSocket.Core;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class TouchSocketBrokerHostTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(8)]
    public void PublishConcurrencyRemainsSerialized(int processorCount)
    {
        Assert.Equal(
            1,
            TouchSocketBrokerHost.ResolvePublishConcurrency(processorCount));
    }

    [Fact]
    public void ConfigDisablesNagle()
    {
        TouchSocket.Core.TouchSocketConfig config =
            TouchSocketBrokerHost.CreateConfig(
                port: 1883,
                publishConcurrency: 1);

        Assert.True(config.GetNoDelay());
    }

    [Fact(Timeout = 30_000)]
    public async Task StartsAndAcceptsRawClients()
    {
        int port = GetFreePort();
        using CancellationTokenSource lifetime =
            CancellationTokenSource.CreateLinkedTokenSource(
                TestContext.Current.CancellationToken);
        lifetime.CancelAfter(TimeSpan.FromSeconds(25));
        Task host = TouchSocketBrokerHost.RunAsync(port, lifetime.Token);
        RawMqttClient? subscriber = null;
        RawMqttClient? publisher = null;
        try
        {
            subscriber = await ConnectWithRetryAsync(
                port,
                "touchsocket-subscriber",
                lifetime.Token);
            await subscriber.SubscribeAsync(
                "bench/touchsocket",
                MqttQualityOfServiceLevel.AtLeastOnce,
                lifetime.Token);
            publisher = await ConnectWithRetryAsync(
                port,
                "touchsocket-publisher",
                lifetime.Token);

            await publisher.PublishAsync(
                "bench/touchsocket",
                new byte[64 * 1024],
                MqttQualityOfServiceLevel.AtLeastOnce,
                cancellationToken: lifetime.Token);

            await WaitUntilAsync(
                () => subscriber.ReceivedMessageCount == 1,
                lifetime.Token);
            Assert.Equal(1, subscriber.ReceivedMessageCount);
        }
        finally
        {
            if (publisher != null)
            {
                await publisher.DisposeAsync();
            }

            if (subscriber != null)
            {
                await subscriber.DisposeAsync();
            }

            await lifetime.CancelAsync();
            await host;
        }
    }

    private static async Task<RawMqttClient> ConnectWithRetryAsync(
        int port,
        string clientId,
        CancellationToken cancellationToken)
    {
        Exception? last = null;
        for (int attempt = 0; attempt < 100; attempt++)
        {
            RawMqttClient client = new(
                new RawMqttClientOptions
                {
                    Port = port,
                    ClientId = clientId,
                    ProtocolVersion = MqttProtocolVersion.V500
                });
            try
            {
                await client.ConnectAsync(clientId, cancellationToken);
                return client;
            }
            catch (Exception exception)
                when (exception is SocketException or IOException)
            {
                last = exception;
                await client.DisposeAsync();
                await Task.Delay(
                    TimeSpan.FromMilliseconds(50),
                    cancellationToken);
            }
        }

        throw new InvalidOperationException(
            $"The TouchSocket broker did not accept connections on port {port}.",
            last);
    }

    private static async Task WaitUntilAsync(
        Func<bool> condition,
        CancellationToken cancellationToken)
    {
        for (int attempt = 0; attempt < 100; attempt++)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(
                TimeSpan.FromMilliseconds(50),
                cancellationToken);
        }

        throw new InvalidOperationException(
            "The TouchSocket broker did not deliver the message in time.");
    }

    private static int GetFreePort()
    {
        TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
        finally
        {
            listener.Stop();
        }
    }
}

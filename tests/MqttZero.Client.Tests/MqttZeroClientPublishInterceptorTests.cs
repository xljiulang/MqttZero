using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Interceptors;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientPublishInterceptorTests
{
    [Fact(Timeout = 30_000)]
    public async Task PublishInterceptorContextExposesTheCurrentClient()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        CapturingPublishInterceptor interceptor = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            configure: builder => builder.AddPublishInterceptor(interceptor));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);

        await client.PublishAsync(
            "test/interceptor",
            "payload"u8.ToArray(),
            MqttQualityOfServiceLevel.AtMostOnce,
            cancellationToken: cancellationToken);

        Assert.Same(client, interceptor.Client);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private sealed class CapturingPublishInterceptor
        : IMqttZeroClientPublishInterceptor
    {
        public IMqttZeroClient? Client { get; private set; }

        public ValueTask<MqttZeroClientInterceptionResult> InterceptAsync(
            MqttZeroClientPublishContext context,
            CancellationToken cancellationToken)
        {
            Client = context.Client;
            return ValueTask.FromResult(MqttZeroClientInterceptionResult.Continue);
        }
    }
}

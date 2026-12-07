using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Transport;
using MqttZero.Memory;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests.Support;

internal static class ClientTestHost
{
    public static ServiceProvider Build(
        int port,
        MqttProtocolVersion version,
        string name = "edge",
        string? topicFilter = "test/#",
        bool webSocket = false,
        bool secureWebSocket = false,
        string? expectedServerThumbprint = null,
        IMqttZeroClientTransport? transport = null,
        IMqttZeroArrayPoolFactory? arrayPoolFactory = null,
        Action<IMqttZeroClientBuilder>? configure = null,
        Action<MqttZeroClientOptions>? configureOptions = null)
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<MessageSink>();
        if (arrayPoolFactory != null)
        {
            services.AddSingleton(arrayPoolFactory);
        }

        string scheme = secureWebSocket
            ? "wss"
            : webSocket
                ? "ws"
                : "mqtt";
        string path = webSocket ? "/mqtt" : string.Empty;
        IMqttZeroClientBuilder builder = services.AddMqttZeroClient(
            name,
            options =>
            {
                options.EndPoint = new Uri($"{scheme}://127.0.0.1:{port}{path}");
                options.ProtocolVersion = version;
                options.ClientId = $"{name}-{Guid.NewGuid():N}";
                if (secureWebSocket)
                {
                    options.Tls.RemoteCertificateValidationCallback =
                        (_, certificate, _, _) =>
                            certificate != null &&
                            string.Equals(
                                certificate.GetCertHashString(),
                                expectedServerThumbprint,
                                StringComparison.OrdinalIgnoreCase);
                }

                configureOptions?.Invoke(options);
            });
        if (topicFilter != null)
        {
            builder.AddMessageHandler<SinkHandler>(topicFilter);
        }

        if (transport != null)
        {
            builder.UseTransport(transport);
        }

        configure?.Invoke(builder);
        return services.BuildServiceProvider();
    }

    public static IMqttZeroClient CreateClient(
        this IServiceProvider provider,
        string name)
    {
        return provider
            .GetRequiredService<IMqttZeroClientFactory>()
            .CreateClient(name);
    }
}

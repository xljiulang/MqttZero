using MqttZero.Client;
using MqttZero.Client.DependencyInjection;
using MqttZero.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MqttZero.Client.Sample;

HostApplicationBuilder builder = Host.CreateApplicationBuilder(args);
builder.Services
    .AddMqttZeroClient("sample", options =>
    {
        options.EndPoint = new Uri("mqtt://127.0.0.1:1883");
        options.ClientId = "mqttzero-client-sample";
        options.ProtocolVersion = MqttProtocolVersion.V500;
        options.KeepAlive = TimeSpan.FromSeconds(30);
    })
    .AddMessageHandler<SampleHandler>("samples/#");
builder.Services.AddHostedService<SamplePublisher>();

IHost host = builder.Build();
await host.RunAsync();

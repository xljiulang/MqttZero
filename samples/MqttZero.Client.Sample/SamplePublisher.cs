using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MqttZero.Protocol;
using System.Buffers;
using System.Globalization;
using System.Text;


namespace MqttZero.Client.Sample;

internal sealed class SamplePublisher : BackgroundService
{
    private readonly IMqttZeroClientFactory _factory;
    private readonly ILogger<SamplePublisher> _logger;

    public SamplePublisher(
        IMqttZeroClientFactory factory,
        ILogger<SamplePublisher> logger)
    {
        _factory = factory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await using IMqttZeroClient client = _factory.CreateClient("sample");
        await client.ConnectAsync(stoppingToken).ConfigureAwait(false);
        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken).ConfigureAwait(false);
            string value = DateTimeOffset.UtcNow.ToString(
                "O",
                CultureInfo.InvariantCulture);
            try
            {
                await client.PublishAsync(
                    new MqttZeroPublishMessage
                    {
                        Topic = "samples/time",
                        Payload = new ReadOnlySequence<byte>(
                            Encoding.UTF8.GetBytes(value)),
                        QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
                    },
                    stoppingToken).ConfigureAwait(false);
            }
            catch (MqttZeroClientException exception)
            {
                SampleLogging.PublishFailed(_logger, exception);
            }
        }
    }
}

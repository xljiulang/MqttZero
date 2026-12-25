using MqttZero.BrokerBenchmarks;
using MqttZero.Server;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class BenchmarkEgressOptionsTests
{
    [Fact]
    public void ParseUsesProductionDefaults()
    {
        BenchmarkEgressOptions options = BenchmarkEgressOptions.Parse(
            new Dictionary<string, string>(
                StringComparer.OrdinalIgnoreCase));

        Assert.Equal(512 * 1024, options.OutboundBatchBytes);
        Assert.Equal(128, options.OutboundBatchMessages);
    }

    [Fact]
    public void ParseReadsExplicitBatchValues()
    {
        BenchmarkEgressOptions options = BenchmarkEgressOptions.Parse(
            new Dictionary<string, string>(
                StringComparer.OrdinalIgnoreCase)
            {
                ["outbound-batch-bytes"] = "262144",
                ["outbound-batch-messages"] = "64"
            });

        Assert.Equal(256 * 1024, options.OutboundBatchBytes);
        Assert.Equal(64, options.OutboundBatchMessages);
    }

    [Theory]
    [InlineData("outbound-batch-bytes", "0")]
    [InlineData("outbound-batch-messages", "0")]
    public void ParseRejectsNonPositiveValues(
        string name,
        string value)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            BenchmarkEgressOptions.Parse(
                new Dictionary<string, string>(
                    StringComparer.OrdinalIgnoreCase)
                {
                    [name] = value
                }));
    }

    [Fact]
    public void ApplyOverridesBrokerOptions()
    {
        BenchmarkEgressOptions benchmarkOptions = new(
            OutboundBatchBytes: 256 * 1024,
            OutboundBatchMessages: 64);
        MqttZeroOptions brokerOptions = new();

        benchmarkOptions.ApplyTo(brokerOptions);

        Assert.Equal(256 * 1024, brokerOptions.OutboundBatchBytes);
        Assert.Equal(64, brokerOptions.OutboundBatchMessages);
    }
}

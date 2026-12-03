using MqttZero.BrokerBenchmarks;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class BenchmarkBrokerListTests
{
    [Fact]
    public void UsesTheDefaultBrokersWhenTheValueIsEmpty()
    {
        Assert.Equal(["mqttzero", "mqttnet"], BenchmarkBrokerList.Parse(null));
        Assert.Equal(["mqttzero", "mqttnet"], BenchmarkBrokerList.Parse(" "));
    }

    [Fact]
    public void ParsesCommaSeparatedBrokers()
    {
        Assert.Equal(
            ["mqttzero", "mqttnet", "touchsocket"],
            BenchmarkBrokerList.Parse(" mqttzero , mqttnet ,touchsocket "));
    }

    [Fact]
    public void RejectsUnknownBrokers()
    {
        ArgumentException exception = Assert.Throws<ArgumentException>(
            () => BenchmarkBrokerList.Parse("mqttzero,mosquitto"));
        Assert.Contains("mosquitto", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void RejectsEmptyLists()
    {
        Assert.Throws<ArgumentException>(
            () => BenchmarkBrokerList.Parse(",,"));
    }
}

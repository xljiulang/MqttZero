using MqttZero.BrokerBenchmarks;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class BenchmarkCpuAffinityTests
{
    private static readonly string[] ExpectedBrokerPrefix =
        ["taskset", "-c", "0-1", "dotnet"];

    [Fact]
    public void CreateTrimsConfiguredCpuSets()
    {
        BenchmarkCpuAffinity affinity = BenchmarkCpuAffinity.Create(
            " 0-1 ",
            " 2-3 ");

        Assert.Equal("0-1", affinity.BrokerCpuSet);
        Assert.Equal("2-3", affinity.ClientCpuSet);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("0-1")]
    [InlineData("0,2")]
    [InlineData("0-1,3")]
    public void AcceptsTasksetCpuListSyntax(string cpuSet)
    {
        BenchmarkCpuAffinity affinity =
            BenchmarkCpuAffinity.Create(cpuSet, null);

        Assert.Equal(cpuSet, affinity.BrokerCpuSet);
    }

    [Theory]
    [InlineData("0;rm")]
    [InlineData("1-0")]
    [InlineData("0,")]
    [InlineData("-1")]
    [InlineData("0 1")]
    public void RejectsMalformedCpuSets(string cpuSet)
    {
        Assert.Throws<ArgumentException>(
            () => BenchmarkCpuAffinity.Create(cpuSet, null));
    }

    [Fact]
    public void BrokerPrefixOnlyExistsWhenCpuSetIsConfigured()
    {
        Assert.Empty(BenchmarkCpuAffinity.Create(null, "2-3")
            .CreateBrokerPrefix());
        Assert.Equal(
            ExpectedBrokerPrefix,
            BenchmarkCpuAffinity.Create("0-1", "2-3")
                .CreateBrokerPrefix());
    }
}

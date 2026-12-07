using MqttZero.Protocol;

namespace MqttZero.Tests.Protocol;

public sealed class MqttZeroTopicAliasMapTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(256)]
    [InlineData(257)]
    [InlineData(ushort.MaxValue)]
    public void AliasesRoundTrip(ushort alias)
    {
        MqttZeroTopicAliasMap<string> map = new();
        Assert.False(map.TryGet(alias, out _));

        map.Set(alias, "sensors/temperature");

        Assert.True(map.TryGet(alias, out string? topic));
        Assert.Equal("sensors/temperature", topic);
    }

    [Fact]
    public void SetOverwritesThePreviousEntry()
    {
        MqttZeroTopicAliasMap<string> map = new();
        map.Set(3, "first");
        map.Set(3, "second");

        Assert.True(map.TryGet(3, out string? topic));
        Assert.Equal("second", topic);
    }

    [Fact]
    public void ClearDropsEveryAlias()
    {
        MqttZeroTopicAliasMap<string> map = new();
        map.Set(5, "small");
        map.Set(300, "large");

        map.Clear();

        Assert.False(map.TryGet(5, out _));
        Assert.False(map.TryGet(300, out _));
    }
}

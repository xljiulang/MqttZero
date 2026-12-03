using MqttZero.Protocol;

namespace MqttZero.Tests.Protocol;

public sealed class MqttZeroTopicFilterTests
{
    [Theory]
    [InlineData("devices/+/state", "devices/a/state", true)]
    [InlineData("devices/+/state", "devices/a/x", false)]
    [InlineData("devices/#", "devices/a/state", true)]
    [InlineData("devices/#", "devices", true)]
    [InlineData("devices/+", "devices", false)]
    [InlineData("#", "devices/a", true)]
    [InlineData("#", "$SYS/uptime", false)]
    [InlineData("+/uptime", "$SYS/uptime", false)]
    [InlineData("$SYS/#", "$SYS/uptime", true)]
    [InlineData("$share/group/devices/+", "devices/a", true)]
    [InlineData("$share/group/devices/+", "devices/a/b", false)]
    [InlineData("$share//devices/+", "devices/a", false)]
    public void MatchesTopicFilters(string topicFilter, string topic, bool expected)
    {
        Assert.Equal(expected, MqttZeroTopicFilter.Matches(topicFilter, topic));
    }

    [Theory]
    [InlineData("$share/group/devices/+", "devices/+")]
    [InlineData("devices/+", "devices/+")]
    public void NormalizesSharedFilters(string topicFilter, string expected)
    {
        Assert.Equal(expected, MqttZeroTopicFilter.Normalize(topicFilter));
    }

    [Fact]
    public void ParsesSharedGroups()
    {
        Assert.True(MqttZeroTopicFilter.TryGetSharedGroup(
            "$share/group/devices/+",
            out string group,
            out string filter));
        Assert.Equal("group", group);
        Assert.Equal("devices/+", filter);

        Assert.False(MqttZeroTopicFilter.TryGetSharedGroup(
            "devices/+",
            out _,
            out _));
        Assert.False(MqttZeroTopicFilter.TryGetSharedGroup(
            "$share/group/",
            out _,
            out _));
    }

    [Theory]
    [InlineData("devices/+/state", true)]
    [InlineData("devices/#", true)]
    [InlineData("devices/a#", false)]
    [InlineData("devices/#/state", false)]
    [InlineData("devices/a+", false)]
    [InlineData("", false)]
    public void ValidatesFilters(string topicFilter, bool expected)
    {
        Assert.Equal(expected, MqttZeroTopicFilter.IsValid(topicFilter));
    }

    [Theory]
    [InlineData("$share/group/devices/+", true)]
    [InlineData("devices/+", false)]
    public void DetectsSharedFilters(string topicFilter, bool expected)
    {
        Assert.Equal(expected, MqttZeroTopicFilter.IsShared(topicFilter));
    }
}

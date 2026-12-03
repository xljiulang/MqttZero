using MqttZero.Client.Handlers;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientTopicMatcherTests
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
    public void MatchesTopicFilters(string topicFilter, string topic, bool expected)
    {
        Assert.Equal(expected, MqttZeroClientTopicMatcher.Matches(topicFilter, topic));
    }

    [Theory]
    [InlineData("$share/group/devices/+", "devices/+")]
    [InlineData("devices/+", "devices/+")]
    public void NormalizesSharedFilters(string topicFilter, string expected)
    {
        Assert.Equal(expected, MqttZeroClientTopicMatcher.NormalizeFilter(topicFilter));
    }
}

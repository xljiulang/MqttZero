using MQTTnet;
using MqttZero.Protocol;

namespace MqttZero.Tests.Protocol;

public sealed class MqttZeroTopicFilterTests
{
    [Theory]
    [InlineData("devices/+/state", "devices/a/state", true)]
    [InlineData("devices/+/state", "devices/a/x", false)]
    [InlineData("devices/#", "devices/a/state", true)]
    [InlineData("devices/#", "devices", true)]
    [InlineData("devices/#", "devices/", true)]
    [InlineData("devices/+", "devices", false)]
    [InlineData("devices/+", "devices/", true)]
    [InlineData("devices/+/state", "devices//state", true)]
    [InlineData("devices/+/#", "devices/a", true)]
    [InlineData("devices/+/#", "devices", false)]
    [InlineData("+/+", "/", true)]
    [InlineData("+/#", "sport", true)]
    [InlineData("#", "devices/a", true)]
    [InlineData("#", "$SYS/uptime", false)]
    [InlineData("+/uptime", "$SYS/uptime", false)]
    [InlineData("$SYS/#", "$SYS/uptime", true)]
    [InlineData("$SYS/#", "$SYS", true)]
    [InlineData("$share/group/devices/+", "devices/a", true)]
    [InlineData("$share/group/devices/+", "devices/a/b", false)]
    [InlineData("$share//devices/+", "devices/a", false)]
    [InlineData("$share/group/#", "$SYS/uptime", false)]
    [InlineData("$share/group/$SYS/#", "$SYS/uptime", true)]
    [InlineData("$share/group/devices/#/state", "devices/a/state", false)]
    [InlineData("devices/#/state", "devices/a/state", false)]
    [InlineData("devices/a#", "devices/a#", false)]
    [InlineData("devices/a+", "devices/a+", false)]
    [InlineData("devices/+", "devices/+", false)]
    [InlineData("devices/#", "devices/#", false)]
    [InlineData("#", "devices\0", false)]
    [InlineData("devices\0", "devices\0", false)]
    [InlineData("$share/gr+oup/devices/#", "devices/a", false)]
    [InlineData("$share/gr#oup/devices/#", "devices/a", false)]
    public void MatchesTopicFilters(string topicFilter, string topic, bool expected)
    {
        Assert.Equal(expected, MqttZeroTopicFilter.Matches(topicFilter, topic));
    }

    [Fact]
    public void RejectsInvalidUtf16TopicNames()
    {
        string topic = $"devices/{(char)0xD800}";

        Assert.False(MqttZeroTopicFilter.Matches("#", topic));
    }

    [Fact]
    public void MatchesMqttnetForValidNonSharedFilters()
    {
        string[] filters =
        [
            "sport/tennis/player1",
            "sport/tennis/player1/#",
            "sport/+/player1",
            "sport/#",
            "+",
            "+/+",
            "/+",
            "/#",
            "sport/",
            "$SYS/#",
            "$SYS/+/status"
        ];
        string[] topics =
        [
            "sport",
            "sport/tennis",
            "sport/tennis/player1",
            "sport/tennis/player1/ranking",
            "finance",
            "$SYS",
            "$SYS/system/status"
        ];

        foreach (string filter in filters)
        {
            foreach (string topic in topics)
            {
                bool expected = MqttTopicFilterComparer.Compare(
                    topic,
                    filter) == MqttTopicFilterCompareResult.IsMatch;
                Assert.True(
                    expected == MqttZeroTopicFilter.Matches(filter, topic),
                    $"Filter '{filter}' and topic '{topic}' disagree with MQTTnet.");
            }
        }
    }

    [Theory]
    [InlineData("$share/group/devices/+", "devices/+")]
    [InlineData("devices/+", "devices/+")]
    [InlineData("$share/group/devices/#/state", "$share/group/devices/#/state")]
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
        Assert.False(MqttZeroTopicFilter.TryGetSharedGroup(
            "$share/gr+oup/devices/#",
            out _,
            out _));
        Assert.False(MqttZeroTopicFilter.TryGetSharedGroup(
            "$share/gr#oup/devices/#",
            out _,
            out _));
        Assert.False(MqttZeroTopicFilter.TryGetSharedGroup(
            "$share/group/devices/#/state",
            out _,
            out _));
    }

    [Theory]
    [InlineData("devices/+/state", true)]
    [InlineData("devices/#", true)]
    [InlineData("devices/a#", false)]
    [InlineData("devices/#/state", false)]
    [InlineData("devices/a+", false)]
    [InlineData("$share/group/devices/+", true)]
    [InlineData("$share/group/devices/#", true)]
    [InlineData("$share/gr+oup/devices/+", false)]
    [InlineData("$share/gr#oup/devices/+", false)]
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

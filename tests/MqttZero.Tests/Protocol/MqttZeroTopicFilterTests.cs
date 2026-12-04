using MQTTnet;
using MqttZero.Protocol;
using System.Buffers;
using System.Globalization;
using System.Text.Json;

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
    [InlineData("$share/group/#", "$SYS/uptime", false)]
    [InlineData("$share/group/$SYS/#", "$SYS/uptime", true)]
    [InlineData("#", "devices\0", false)]
    public void MatchesTopicFilters(string value, string topic, bool expected)
    {
        MqttZeroTopicFilter filter = new(value);

        Assert.Equal(expected, filter.Matches(topic));
    }

    [Theory]
    [InlineData("devices/+/state", "devices/a/state", true)]
    [InlineData("devices/#", "devices/a/state", true)]
    [InlineData("devices/+", "devices", false)]
    [InlineData("#", "$SYS/uptime", false)]
    [InlineData("$share/group/devices/+", "devices/a", true)]
    public void MatchesValidatedMatchesMatchesForValidTopics(
        string value,
        string topic,
        bool expected)
    {
        MqttZeroTopicFilter filter = new(value);

        Assert.Equal(expected, filter.MatchesValidated(topic.AsSpan()));
    }

    [Fact]
    public void MatchesValidatedRejectsEmptyTopic()
    {
        MqttZeroTopicFilter filter = new("#");

        Assert.False(filter.MatchesValidated(ReadOnlySpan<char>.Empty));
    }

    [Theory]
    [InlineData("$share//devices/+")]
    [InlineData("$share/group/devices/#/state")]
    [InlineData("$share/gr+oup/devices/#")]
    [InlineData("$share/gr#oup/devices/#")]
    [InlineData("devices/#/state")]
    [InlineData("devices/a#")]
    [InlineData("devices/a+")]
    [InlineData("")]
    public void RejectsInvalidFilters(string value)
    {
        Assert.Throws<FormatException>(() => new MqttZeroTopicFilter(value));
        Assert.False(MqttZeroTopicFilter.TryParse(
            value,
            CultureInfo.InvariantCulture,
            out MqttZeroTopicFilter? filter));
        Assert.Null(filter);
    }

    [Fact]
    public void RejectsNullAndInvalidUtf16()
    {
        Assert.Throws<ArgumentNullException>(
            () => new MqttZeroTopicFilter(null!));
        Assert.False(MqttZeroTopicFilter.TryParse(
            null,
            CultureInfo.InvariantCulture,
            out _));
        Assert.False(MqttZeroTopicFilter.TryParse(
            $"devices/{(char)0xD800}",
            CultureInfo.InvariantCulture,
            out _));
        Assert.False(MqttZeroTopicFilter.TryParse(
            (ReadOnlySpan<char>)$"devices/{(char)0xD800}",
            CultureInfo.InvariantCulture,
            out _));
        Assert.False(new MqttZeroTopicFilter("#").Matches(
            $"devices/{(char)0xD800}"));
    }

    [Fact]
    public void RejectsFiltersWhoseUtf8EncodingExceedsMqttStringLimit()
    {
        string maximumAscii = new('a', ushort.MaxValue);
        MqttZeroTopicFilter maximum = new(maximumAscii);

        Assert.Equal(ushort.MaxValue, maximum.Value.Length);
        Assert.Throws<FormatException>(
            () => new MqttZeroTopicFilter(maximumAscii + "a"));
        Assert.False(MqttZeroTopicFilter.TryParse(
            maximumAscii + "a",
            CultureInfo.InvariantCulture,
            out _));
    }

    [Theory]
    [InlineData(2)]
    [InlineData(4)]
    public void RejectsMultibyteFiltersWhoseEncodedLengthExceedsMqttLimit(
        int suffixBytes)
    {
        string suffix = suffixBytes == 2 ? "é" : "😀";
        int maximumAsciiCount = ushort.MaxValue - suffixBytes;
        MqttZeroTopicFilter maximum =
            new(new string('a', maximumAsciiCount) + suffix);

        Assert.Equal(ushort.MaxValue, System.Text.Encoding.UTF8.GetByteCount(
            maximum.Value));
        Assert.Throws<FormatException>(
            () => new MqttZeroTopicFilter(
                new string('a', maximumAsciiCount + 1) + suffix));
    }

    [Fact]
    public void MatchesRejectsTopicsWhoseUtf8EncodingExceedsMqttLimit()
    {
        MqttZeroTopicFilter filter = "#";

        Assert.True(filter.Matches(new string('a', ushort.MaxValue)));
        Assert.False(filter.Matches(new string('a', ushort.MaxValue + 1)));
    }

    [Fact]
    public void StrongAndWireFilterValidatorsAgree()
    {
        string[] values =
        [
            "#",
            "+",
            "/",
            "a//b",
            "devices/+/state",
            "devices/#",
            "$share/group/devices/+",
            "$share/group/$SYS/#",
            "$share//devices",
            "$share/group",
            "$share/group/",
            "devices/#/state",
            "devices/a+",
            "devices/a#",
            "devices\0"
        ];

        foreach (string value in values)
        {
            bool strongValid = MqttZeroTopicFilter.TryParse(
                value,
                CultureInfo.InvariantCulture,
                out _);
            bool wireValid = MqttZeroProtocolValidator.IsValidTopicFilter(
                new ReadOnlySequence<byte>(
                    System.Text.Encoding.UTF8.GetBytes(value)));

            Assert.Equal(strongValid, wireValid);
        }
    }

    [Fact]
    public void ExposesSharedFilterParts()
    {
        MqttZeroTopicFilter filter = "$share/group/devices/+";

        Assert.Equal("$share/group/devices/+", filter.Value);
        Assert.Equal("devices/+", filter.MatchFilter);
        Assert.True(filter.IsShared);
        Assert.Equal("group", filter.SharedGroup);
        Assert.Equal(filter.Value, filter.ToString());

        MqttZeroTopicFilter ordinary = "devices/+";
        Assert.Equal("devices/+", ordinary.MatchFilter);
        Assert.False(ordinary.IsShared);
        Assert.Null(ordinary.SharedGroup);
    }

    [Fact]
    public void ParsesWithParsableAndSpanParsableContracts()
    {
        MqttZeroTopicFilter parsed = MqttZeroTopicFilter.Parse(
            "devices/#",
            CultureInfo.InvariantCulture);
        MqttZeroTopicFilter parsedSpan = MqttZeroTopicFilter.Parse(
            "devices/#".AsSpan(),
            CultureInfo.InvariantCulture);

        Assert.Equal("devices/#", parsed.Value);
        Assert.Equal(parsed, parsedSpan);
        Assert.True(MqttZeroTopicFilter.TryParse(
            "devices/#".AsSpan(),
            CultureInfo.InvariantCulture,
            out MqttZeroTopicFilter? spanResult));
        Assert.Equal(parsed, spanResult);
    }

    [Fact]
    public void UsesOrdinalValueEquality()
    {
        MqttZeroTopicFilter first = "devices/#";
        MqttZeroTopicFilter second = "devices/#";
        MqttZeroTopicFilter differentCase = "Devices/#";
        MqttZeroTopicFilter shared = "$share/group/devices/#";

        Assert.Equal(first, second);
        Assert.Equal(first.GetHashCode(), second.GetHashCode());
        Assert.NotEqual(first, differentCase);
        Assert.NotEqual(first, shared);
        Assert.True(first.CompareTo(differentCase) > 0);
    }

    [Fact]
    public void SerializesAsAString()
    {
        MqttZeroTopicFilter filter = "$share/group/devices/+";

        string json = JsonSerializer.Serialize(filter);
        MqttZeroTopicFilter? roundTrip =
            JsonSerializer.Deserialize<MqttZeroTopicFilter>(json);
        using JsonDocument document = JsonDocument.Parse(json);

        Assert.Equal(filter.Value, document.RootElement.GetString());
        Assert.Equal(filter, roundTrip);
        Assert.Throws<JsonException>(
            () => JsonSerializer.Deserialize<MqttZeroTopicFilter>("\"devices/#/state\""));
    }

    [Fact]
    public void MatchingAnExistingFilterDoesNotAllocate()
    {
        MqttZeroTopicFilter filter = "$share/group/devices/+/state";
        string topic = "devices/sensor/state";
        for (int index = 0; index < 100; index++)
        {
            _ = filter.Matches(topic);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 1_000; index++)
        {
            if (!filter.Matches(topic))
            {
                throw new InvalidOperationException("The topic filter stopped matching.");
            }
        }

        Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);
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

        foreach (string filterValue in filters)
        {
            MqttZeroTopicFilter filter = filterValue;
            foreach (string topic in topics)
            {
                bool expected = MqttTopicFilterComparer.Compare(
                    topic,
                    filterValue) == MqttTopicFilterCompareResult.IsMatch;
                Assert.True(
                    expected == filter.Matches(topic),
                    $"Filter '{filterValue}' and topic '{topic}' disagree with MQTTnet.");
            }
        }
    }
}

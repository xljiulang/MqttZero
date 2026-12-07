using MqttZero.Protocol;

namespace MqttZero.Tests.Protocol;

public sealed class MqttZeroPacketMapTests
{
    [Fact]
    public void IndexerAddsAndOverwritesWithoutDoubleCounting()
    {
        MqttZeroPacketMap<string> map = new();
        map[7] = "first";
        Assert.Equal(1, map.Count);
        Assert.Equal("first", map[7]);

        map[7] = "second";
        Assert.Equal(1, map.Count);
        Assert.Equal("second", map[7]);
    }

    [Fact]
    public void TryAddRejectsDuplicates()
    {
        MqttZeroPacketMap<string> map = new();
        Assert.True(map.TryAdd(3, "value"));
        Assert.False(map.TryAdd(3, "other"));
        Assert.Equal(1, map.Count);
        Assert.Equal("value", map[3]);
    }

    [Fact]
    public void AddRejectsDuplicates()
    {
        MqttZeroPacketMap<string> map = new();
        map.Add(5, "value");
        Assert.Throws<ArgumentException>(() => map.Add(5, "other"));
        Assert.Equal(1, map.Count);
    }

    [Fact]
    public void RemoveAndClearTrackTheCount()
    {
        MqttZeroPacketMap<string> map = new();
        map[1] = "one";
        map[2] = "two";

        Assert.True(map.ContainsKey(1));
        Assert.True(map.Remove(1));
        Assert.False(map.Remove(1));
        Assert.Equal(1, map.Count);

        Assert.True(map.Remove(2, out string? removed));
        Assert.Equal("two", removed);
        Assert.Equal(0, map.Count);

        map[9] = "nine";
        map.Clear();
        Assert.Equal(0, map.Count);
        Assert.False(map.TryGetValue(9, out _));
    }

    [Fact]
    public void ValuesEnumeratesEveryEntry()
    {
        MqttZeroPacketMap<string> map = new();
        map[4] = "four";
        map[6] = "six";

        string[] values = [.. map.Values];
        Assert.Equal(2, values.Length);
        Assert.Contains("four", values);
        Assert.Contains("six", values);

        List<KeyValuePair<ushort, string>> pairs = [.. map];
        Assert.Equal(2, pairs.Count);
    }
}

using System.Buffers;

using MqttZero.Server.Memory;

namespace MqttZero.Server.Clients;

/// <summary>
/// 入站主题别名到主题的映射表。
/// </summary>
internal sealed class MqttZeroTopicAliasTable : IDisposable
{
    private Dictionary<ushort, MqttZeroPooledTopicAlias>? _largeAliases;
    private MqttZeroPooledTopicAlias?[]? _smallAliases;

    /// <summary>
    /// 释放。
    /// </summary>
    public void Dispose()
    {
        if (_largeAliases != null)
        {
            _largeAliases = null;
        }

        if (_smallAliases != null)
        {
            _smallAliases = null;
        }
    }

    /// <summary>
    /// 设置。
    /// </summary>
    /// <param name="alias">别名。</param>
    /// <param name="topic">主题。</param>
    public void Set(ushort alias, ReadOnlySequence<byte> topic)
    {
        int length = checked((int)topic.Length);
        if (alias <= 256)
        {
            _smallAliases ??= new MqttZeroPooledTopicAlias?[257];
            SetEntry(ref _smallAliases[alias], topic, length);
            return;
        }

        _largeAliases ??= [];
        _largeAliases.TryGetValue(
            alias,
            out MqttZeroPooledTopicAlias? existing);
        MqttZeroPooledTopicAlias replacement = CreateEntry(
            existing,
            topic,
            length);
        _largeAliases[alias] = replacement;
    }

    /// <summary>
    /// 尝试Get。
    /// </summary>
    /// <param name="alias">别名。</param>
    /// <param name="topic">主题。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public bool TryGet(ushort alias, out ReadOnlyMemory<byte> topic)
    {
        MqttZeroPooledTopicAlias? entry;
        if (alias <= 256)
        {
            entry = _smallAliases?[alias];
        }
        else
        {
            entry = _largeAliases?.GetValueOrDefault(alias);
        }

        if (entry != null)
        {
            topic = entry.Buffer.AsMemory(0, entry.Length);
            return true;
        }

        topic = ReadOnlyMemory<byte>.Empty;
        return false;
    }

    /// <summary>
    /// 创建条目。
    /// </summary>
    /// <param name="existing">对应的 existing。</param>
    /// <param name="topic">主题。</param>
    /// <param name="length">长度。</param>
    /// <returns>对应的结果。</returns>
    private static MqttZeroPooledTopicAlias CreateEntry(
        MqttZeroPooledTopicAlias? existing,
        ReadOnlySequence<byte> topic,
        int length)
    {
        MqttZeroPooledTopicAlias entry =
            existing != null && existing.Buffer.Length >= length
                ? existing
                : new MqttZeroPooledTopicAlias(
                    new byte[length],
                    length);
        topic.CopyTo(entry.Buffer);
        entry.Length = length;
        return entry;
    }

    /// <summary>
    /// 设置条目。
    /// </summary>
    /// <param name="entry">条目。</param>
    /// <param name="topic">主题。</param>
    /// <param name="length">长度。</param>
    private static void SetEntry(
        ref MqttZeroPooledTopicAlias? entry,
        ReadOnlySequence<byte> topic,
        int length)
    {
        if (entry == null || entry.Buffer.Length < length)
        {
            entry = new MqttZeroPooledTopicAlias(
                new byte[length],
                length);
        }

        topic.CopyTo(entry.Buffer);
        entry.Length = length;
    }
}

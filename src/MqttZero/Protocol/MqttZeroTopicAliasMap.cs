using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Protocol;

/// <summary>
/// 入站 Topic Alias 到条目的映射，客户端与服务端共用。
/// </summary>
/// <typeparam name="T">条目类型。</typeparam>
internal sealed class MqttZeroTopicAliasMap<T>
    where T : class
{
    private const int SmallAliasCapacity = 257;

    private Dictionary<ushort, T>? _largeAliases;
    private T?[]? _smallAliases;

    /// <summary>
    /// 尝试获取别名对应的条目。
    /// </summary>
    /// <param name="alias">别名。</param>
    /// <param name="value">对应条目。</param>
    /// <returns>存在时为 <see langword="true"/>。</returns>
    public bool TryGet(ushort alias, [NotNullWhen(true)] out T? value)
    {
        T? entry = alias < SmallAliasCapacity
            ? _smallAliases?[alias]
            : _largeAliases?.GetValueOrDefault(alias);
        if (entry != null)
        {
            value = entry;
            return true;
        }

        value = null;
        return false;
    }

    /// <summary>
    /// 设置别名对应的条目。
    /// </summary>
    /// <param name="alias">别名。</param>
    /// <param name="value">条目。</param>
    public void Set(ushort alias, T value)
    {
        if (alias < SmallAliasCapacity)
        {
            (_smallAliases ??= new T?[SmallAliasCapacity])[alias] = value;
            return;
        }

        (_largeAliases ??= [])[alias] = value;
    }

    /// <summary>
    /// 清空全部别名并释放引用。
    /// </summary>
    public void Clear()
    {
        _largeAliases = null;
        _smallAliases = null;
    }
}

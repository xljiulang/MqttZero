using System.Collections;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Protocol;

/// <summary>
/// 报文标识符到会话条目的映射，客户端与服务端共用。
/// </summary>
/// <typeparam name="T">条目类型。</typeparam>
internal sealed class MqttZeroPacketMap<T> :
    IEnumerable<KeyValuePair<ushort, T>>
    where T : notnull
{
    private readonly Dictionary<ushort, T> _items = [];
    private int _count;

    /// <summary>
    /// 获取当前条目数量。
    /// </summary>
    public int Count
    {
        get
        {
            return Volatile.Read(ref _count);
        }
    }

    /// <summary>
    /// 获取全部条目值。
    /// </summary>
    public IEnumerable<T> Values
    {
        get
        {
            return _items.Values;
        }
    }

    /// <summary>
    /// 按报文标识符获取或设置条目。
    /// </summary>
    /// <param name="key">报文标识符。</param>
    /// <returns>对应条目。</returns>
    public T this[ushort key]
    {
        get
        {
            return _items[key];
        }
        set
        {
            if (!_items.ContainsKey(key))
            {
                _items[key] = value;
                Interlocked.Increment(ref _count);
                return;
            }

            _items[key] = value;
        }
    }

    /// <summary>
    /// 添加条目；键已存在时抛出异常。
    /// </summary>
    /// <param name="key">报文标识符。</param>
    /// <param name="value">条目。</param>
    public void Add(ushort key, T value)
    {
        _items.Add(key, value);
        Interlocked.Increment(ref _count);
    }

    /// <summary>
    /// 尝试添加条目；键已存在时不覆盖并返回 <see langword="false"/>。
    /// </summary>
    /// <param name="key">报文标识符。</param>
    /// <param name="value">条目。</param>
    /// <returns>添加成功时为 <see langword="true"/>。</returns>
    public bool TryAdd(ushort key, T value)
    {
        if (!_items.TryAdd(key, value))
        {
            return false;
        }

        Interlocked.Increment(ref _count);
        return true;
    }

    /// <summary>
    /// 判断报文标识符是否存在。
    /// </summary>
    /// <param name="key">报文标识符。</param>
    /// <returns>存在时为 <see langword="true"/>。</returns>
    public bool ContainsKey(ushort key)
    {
        return _items.ContainsKey(key);
    }

    /// <summary>
    /// 尝试获取条目。
    /// </summary>
    /// <param name="key">报文标识符。</param>
    /// <param name="value">对应条目。</param>
    /// <returns>存在时为 <see langword="true"/>。</returns>
    public bool TryGetValue(ushort key, [MaybeNullWhen(false)] out T value)
    {
        return _items.TryGetValue(key, out value);
    }

    /// <summary>
    /// 移除条目。
    /// </summary>
    /// <param name="key">报文标识符。</param>
    /// <returns>移除成功时为 <see langword="true"/>。</returns>
    public bool Remove(ushort key)
    {
        if (!_items.Remove(key))
        {
            return false;
        }

        Interlocked.Decrement(ref _count);
        return true;
    }

    /// <summary>
    /// 移除条目并返回原值。
    /// </summary>
    /// <param name="key">报文标识符。</param>
    /// <param name="value">被移除的条目。</param>
    /// <returns>移除成功时为 <see langword="true"/>。</returns>
    public bool Remove(ushort key, [MaybeNullWhen(false)] out T value)
    {
        if (!_items.Remove(key, out value))
        {
            return false;
        }

        Interlocked.Decrement(ref _count);
        return true;
    }

    /// <summary>
    /// 清空全部条目。
    /// </summary>
    public void Clear()
    {
        _items.Clear();
        Volatile.Write(ref _count, 0);
    }

    /// <summary>
    /// 获取枚举器。
    /// </summary>
    /// <returns>枚举器。</returns>
    public IEnumerator<KeyValuePair<ushort, T>> GetEnumerator()
    {
        return _items.GetEnumerator();
    }

    /// <inheritdoc/>
    IEnumerator IEnumerable.GetEnumerator()
    {
        return GetEnumerator();
    }
}

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 保存线程可复用的单个字节数组。
/// </summary>
internal sealed class MqttZeroKestrelByteArraySlot
{
    private byte[]? _array;

    /// <summary>
    /// 获取当前是否保存数组。
    /// </summary>
    public bool HasArray => Volatile.Read(ref _array) != null;

    /// <summary>
    /// 尝试保存数组。
    /// </summary>
    /// <param name="array">字节数组。</param>
    /// <returns>成功时为 <see langword="true"/>。</returns>
    public bool TryOffer(byte[] array)
    {
        return Interlocked.CompareExchange(
            ref _array,
            array,
            null) == null;
    }

    /// <summary>
    /// 取出当前数组。
    /// </summary>
    /// <returns>字节数组或 <see langword="null"/>。</returns>
    public byte[]? Take()
    {
        return Interlocked.Exchange(ref _array, null);
    }
}

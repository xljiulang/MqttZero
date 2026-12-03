using System.Buffers;

using MqttZero.Server.Memory;

namespace MqttZero.Server.Memory;

/// <summary>
/// 不保留缓存的 ArrayPool 适配器。
/// </summary>
internal sealed class MqttZeroNoCacheArrayPool : ArrayPool<byte>
{
    /// <summary>
    /// 获取无缓存池的单例。
    /// </summary>
    public static MqttZeroNoCacheArrayPool Instance { get; } = new();

    /// <summary>
    /// 初始化 MqttZeroNoCacheArrayPool 的新实例。
    /// </summary>
    private MqttZeroNoCacheArrayPool()
    {
    }

    /// <summary>
    /// 分配一个不小于请求长度的新数组。
    /// </summary>
    /// <param name="minimumLength">最小长度。</param>
    /// <returns>字节数组。</returns>
    public override byte[] Rent(int minimumLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(minimumLength);
        return new byte[minimumLength];
    }

    /// <summary>
    /// 丢弃数组，并在请求时清零。
    /// </summary>
    /// <param name="array">调用方归还的数组，不能为 null。</param>
    /// <param name="clearArray">是否在丢弃前清零数组。</param>
    public override void Return(byte[] array, bool clearArray = false)
    {
        ArgumentNullException.ThrowIfNull(array);
        if (clearArray)
        {
            Array.Clear(array);
        }
    }
}

using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 表示可复用的 Kestrel 固定内存块所有者。
/// </summary>
internal sealed class MqttZeroKestrelMemoryPoolBlock : IMemoryOwner<byte>
{
    private readonly MqttZeroKestrelBlockMemoryPool _pool;
    private byte[] _buffer = [];
    private int _disposed;

    /// <summary>
    /// 初始化 Kestrel 内存块。
    /// </summary>
    /// <param name="pool">所属池。</param>
    public MqttZeroKestrelMemoryPoolBlock(
        MqttZeroKestrelBlockMemoryPool pool)
    {
        _pool = pool;
    }

    /// <summary>
    /// 获取固定块内存。
    /// </summary>
    public Memory<byte> Memory => _buffer;

    /// <summary>
    /// 激活内存块。
    /// </summary>
    /// <param name="buffer">底层数组。</param>
    public void Activate(byte[] buffer)
    {
        _buffer = buffer;
        Volatile.Write(ref _disposed, 0);
    }

    /// <summary>
    /// 分离当前数组。
    /// </summary>
    /// <returns>底层数组。</returns>
    public byte[] Detach()
    {
        byte[] buffer = _buffer;
        _buffer = [];
        return buffer;
    }

    /// <summary>
    /// 幂等归还内存块。
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _pool.ReturnBlock(this);
        }
    }
}

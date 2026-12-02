using Microsoft.AspNetCore.Connections;
using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 创建共享预算的 Kestrel 固定块内存池。
/// </summary>
internal sealed class MqttZeroKestrelMemoryPoolFactory :
    IMemoryPoolFactory<byte>,
    IDisposable
{
    /// <summary>
    /// 启用实验池的 AppContext 开关。
    /// </summary>
    public const string AppContextSwitchName = "MqttZero.KestrelMemoryPool";

    private const int MaximumPoolCapacity = 32 * 1024;

    private readonly MqttZeroKestrelMemoryPoolBudget _budget;
    private readonly HashSet<MqttZeroKestrelBlockMemoryPool> _pools = [];
    private readonly object _gate = new();
    private readonly int _poolCapacity;
    private int _disposed;

    /// <summary>
    /// 初始化使用默认预算的工厂。
    /// </summary>
    public MqttZeroKestrelMemoryPoolFactory()
        : this(512L * 1024 * 1024)
    {
    }

    /// <summary>
    /// 初始化 Kestrel 固定块池工厂。
    /// </summary>
    /// <param name="maximumBytes">最大字节预算。</param>
    public MqttZeroKestrelMemoryPoolFactory(long maximumBytes)
    {
        _budget = new MqttZeroKestrelMemoryPoolBudget(maximumBytes);
        _poolCapacity = (int)Math.Min(
            MaximumPoolCapacity,
            Math.Max(1, maximumBytes / 4096));
    }

    /// <summary>
    /// 获取预算耗尽后的回退次数。
    /// </summary>
    public long FallbackCount => _budget.FallbackCount;

    /// <summary>
    /// 创建固定块池。
    /// </summary>
    /// <param name="options">所有者选项。</param>
    /// <returns>固定块池。</returns>
    public MemoryPool<byte> Create(MemoryPoolOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        MqttZeroKestrelBlockMemoryPool pool = new(
            this,
            _budget,
            _poolCapacity);
        lock (_gate)
        {
            _pools.Add(pool);
        }

        return pool;
    }

    /// <summary>
    /// 注销已释放的池。
    /// </summary>
    /// <param name="pool">已释放的池。</param>
    public void Unregister(MqttZeroKestrelBlockMemoryPool pool)
    {
        lock (_gate)
        {
            _pools.Remove(pool);
        }
    }

    /// <summary>
    /// 释放全部池。
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        MqttZeroKestrelBlockMemoryPool[] pools;
        lock (_gate)
        {
            pools = [.. _pools];
        }

        foreach (MqttZeroKestrelBlockMemoryPool pool in pools)
        {
            pool.Dispose();
        }
    }
}

using Microsoft.AspNetCore.Connections;
using MqttZero.Memory;
using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 为所有 Kestrel IOQueue 提供固定 128 KiB 静态缓冲池。
/// </summary>
internal sealed class MqttZeroKestrelMemoryPoolFactory :
    IMemoryPoolFactory<byte>
{
    /// <summary>
    /// 启用静态池的 AppContext 开关名。
    /// </summary>
    internal const string AppContextSwitchName = "MqttZero.KestrelMemoryPool";

    /// <summary>
    /// 获取进程级唯一 Kestrel MemoryPool。
    /// </summary>
    /// <param name="options">所有者选项。</param>
    /// <returns>Kestrel MemoryPool 静态实例。</returns>
    public MemoryPool<byte> Create(MemoryPoolOptions? options = null)
    {
        return MqttZeroMemoryPool.Shared;
    }
}

using MqttZero.Memory;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Toolchains.InProcess.Emit;
using MqttZero.AspNetCore.Transport;
using System.Buffers;

namespace MqttZero.Benchmarks;

/// <summary>
/// 比较超过自建块上限时自建池包装器与 Shared 的 Rent/Dispose。
/// </summary>
[Config(typeof(Config))]
public class KestrelMemoryPoolFallbackBenchmarks
{
    private static readonly int FallbackSize =
        MqttZeroMemoryPoolLayout.Default.MaximumBufferSize + 1;
    private readonly MemoryPool<byte> _sharedPool =
        MemoryPool<byte>.Shared;
    private MemoryPool<byte> _customPool = null!;

    /// <summary>
    /// 初始化进程级自建池包装器。
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _customPool = new MqttZeroKestrelMemoryPoolFactory().Create();
    }

    /// <summary>
    /// 释放自建池包装器。
    /// </summary>
    [GlobalCleanup]
    public void Cleanup()
    {
        _customPool.Dispose();
    }

    /// <summary>
    /// 测量自建池包装器的 Shared fallback。
    /// </summary>
    [Benchmark(Baseline = true)]
    public void CustomFallbackRentReturn()
    {
        using IMemoryOwner<byte> owner = _customPool.Rent(FallbackSize);
    }

    /// <summary>
    /// 测量直接使用 Shared MemoryPool 的同一请求。
    /// </summary>
    [Benchmark]
    public void SharedFallbackRentReturn()
    {
        using IMemoryOwner<byte> owner = _sharedPool.Rent(FallbackSize);
    }

    /// <summary>
    /// 配置与主 Kestrel 池基准一致的 MediumRun。
    /// </summary>
    public sealed class Config : ManualConfig
    {
        /// <summary>初始化 BenchmarkDotNet 配置。</summary>
        public Config()
        {
            AddJob(Job.MediumRun.WithToolchain(
                InProcessEmitToolchain.Instance));
            AddDiagnoser(MemoryDiagnoser.Default);
        }
    }
}

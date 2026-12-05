using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Toolchains.InProcess.Emit;
using Microsoft.Extensions.Options;
using MqttZero.AspNetCore;
using MqttZero.AspNetCore.Transport;
using System.Buffers;

namespace MqttZero.Benchmarks;

/// <summary>
/// 比较 MQTTZero Kestrel MemoryPool 与共享 MemoryPool 的 Rent/Dispose 热路径。
/// </summary>
[Config(typeof(Config))]
public class KestrelMemoryPoolBenchmarks
{
    private MqttZeroKestrelMemoryPoolFactory _factory = null!;
    private MemoryPool<byte> _customPool = null!;

    /// <summary>
    /// 获取或设置本次测量的缓冲区大小。
    /// </summary>
    [Params(1024, 8192, 65536)]
    public int PayloadSize { get; set; }

    /// <summary>
    /// 初始化进程级自建池。
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        _factory = new MqttZeroKestrelMemoryPoolFactory(
            Options.Create(new MqttZeroKestrelMemoryPoolOptions()));
        _customPool = _factory.Create();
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
    /// 测量自建池的 Rent/Dispose。
    /// </summary>
    [Benchmark(Baseline = true)]
    public void CustomRentReturn()
    {
        using IMemoryOwner<byte> owner = _customPool.Rent(PayloadSize);
    }

    /// <summary>
    /// 测量共享 MemoryPool 的 Rent/Dispose。
    /// </summary>
    [Benchmark]
    public void SharedRentReturn()
    {
        using IMemoryOwner<byte> owner = MemoryPool<byte>.Shared.Rent(
            PayloadSize);
    }

    /// <summary>
    /// 配置单个进程内 ShortRun，避免工作区中的历史检出触发项目搜索冲突。
    /// </summary>
    public sealed class Config : ManualConfig
    {
        /// <summary>初始化 BenchmarkDotNet 配置。</summary>
        public Config()
        {
            AddJob(Job.ShortRun.WithToolchain(
                InProcessEmitToolchain.Instance));
            AddDiagnoser(MemoryDiagnoser.Default);
        }
    }
}

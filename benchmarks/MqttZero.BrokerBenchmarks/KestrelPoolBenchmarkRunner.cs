using MqttZero.AspNetCore.Transport;
using System.Buffers;
using System.Diagnostics;

namespace MqttZero.BrokerBenchmarks;

/// <summary>运行 Kestrel 自建池与 Shared 的 Rent/Return 微基准。</summary>
internal static class KestrelPoolBenchmarkRunner
{
    private const double MinimumThroughputRatio = 0.97;

    /// <summary>运行微基准。</summary>
    /// <param name="payloadSize">每次租用的大小。</param>
    /// <param name="iterationsPerThread">每个线程的测量次数。</param>
    /// <param name="warmupIterationsPerThread">每个线程的预热次数。</param>
    /// <param name="threads">并发线程数。</param>
    /// <param name="rounds">正式轮次。</param>
    /// <returns>微基准结果。</returns>
    internal static KestrelPoolBenchmarkResult Run(
        int payloadSize,
        int iterationsPerThread,
        int warmupIterationsPerThread,
        int threads,
        int rounds)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(payloadSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            iterationsPerThread);
        ArgumentOutOfRangeException.ThrowIfNegative(
            warmupIterationsPerThread);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(threads);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(rounds);

        MqttZeroKestrelBlockBufferPool pool =
            MqttZeroKestrelBlockBufferPool.Shared;
        double[] custom = new double[rounds];
        double[] shared = new double[rounds];
        long customAllocated = 0;
        long sharedAllocated = 0;
        for (int round = 0; round < rounds; round++)
        {
            if (round % 2 == 0)
            {
                WorkMeasurement customResult = MeasureCustom(
                    pool,
                    payloadSize,
                    iterationsPerThread,
                    warmupIterationsPerThread,
                    threads);
                WorkMeasurement sharedResult = MeasureShared(
                    payloadSize,
                    iterationsPerThread,
                    warmupIterationsPerThread,
                    threads);
                custom[round] = customResult.NanosecondsPerOperation;
                shared[round] = sharedResult.NanosecondsPerOperation;
                customAllocated = Math.Max(
                    customAllocated,
                    customResult.AllocatedBytes);
                sharedAllocated = Math.Max(
                    sharedAllocated,
                    sharedResult.AllocatedBytes);
            }
            else
            {
                WorkMeasurement sharedResult = MeasureShared(
                    payloadSize,
                    iterationsPerThread,
                    warmupIterationsPerThread,
                    threads);
                WorkMeasurement customResult = MeasureCustom(
                    pool,
                    payloadSize,
                    iterationsPerThread,
                    warmupIterationsPerThread,
                    threads);
                custom[round] = customResult.NanosecondsPerOperation;
                shared[round] = sharedResult.NanosecondsPerOperation;
                customAllocated = Math.Max(
                    customAllocated,
                    customResult.AllocatedBytes);
                sharedAllocated = Math.Max(
                    sharedAllocated,
                    sharedResult.AllocatedBytes);
            }
        }

        Array.Sort(custom);
        Array.Sort(shared);
        double customMedian = custom[custom.Length / 2];
        double sharedMedian = shared[shared.Length / 2];
        double throughputRatio = sharedMedian / customMedian;
        return new KestrelPoolBenchmarkResult(
            payloadSize,
            threads,
            iterationsPerThread,
            warmupIterationsPerThread,
            rounds,
            customMedian,
            sharedMedian,
            throughputRatio,
            customAllocated,
            sharedAllocated,
            throughputRatio >= MinimumThroughputRatio &&
            customAllocated == 0 &&
            sharedAllocated == 0);
    }

    private static WorkMeasurement MeasureCustom(
        MqttZeroKestrelBlockBufferPool pool,
        int payloadSize,
        int iterations,
        int warmupIterations,
        int threads)
    {
        return RunThreads(threads, _ =>
        {
            WarmCustom(
                pool,
                payloadSize,
                warmupIterations);
            return MeasureCustomThread(
                pool,
                payloadSize,
                iterations);
        });
    }

    private static WorkMeasurement MeasureShared(
        int payloadSize,
        int iterations,
        int warmupIterations,
        int threads)
    {
        return RunThreads(threads, _ =>
        {
            WarmShared(payloadSize, warmupIterations);
            return MeasureSharedThread(payloadSize, iterations);
        });
    }

    private static void WarmCustom(
        MqttZeroKestrelBlockBufferPool pool,
        int payloadSize,
        int iterations)
    {
        for (int index = 0; index < iterations; index++)
        {
            if (pool.TryRent(payloadSize, out byte[] buffer))
            {
                pool.Return(buffer);
            }
            else
            {
                byte[] fallback = ArrayPool<byte>.Shared.Rent(payloadSize);
                ArrayPool<byte>.Shared.Return(fallback);
            }
        }
    }

    private static WorkMeasurement MeasureCustomThread(
        MqttZeroKestrelBlockBufferPool pool,
        int payloadSize,
        int iterations)
    {
        long beforeAllocated = GC.GetAllocatedBytesForCurrentThread();
        long started = Stopwatch.GetTimestamp();
        for (int index = 0; index < iterations; index++)
        {
            if (pool.TryRent(payloadSize, out byte[] buffer))
            {
                pool.Return(buffer);
            }
            else
            {
                byte[] fallback = ArrayPool<byte>.Shared.Rent(payloadSize);
                ArrayPool<byte>.Shared.Return(fallback);
            }
        }

        long ticks = Stopwatch.GetTimestamp() - started;
        long allocated = GC.GetAllocatedBytesForCurrentThread() -
            beforeAllocated;
        return new WorkMeasurement(
            ToNanosecondsPerOperation(ticks, iterations),
            allocated);
    }

    private static void WarmShared(
        int payloadSize,
        int iterations)
    {
        for (int index = 0; index < iterations; index++)
        {
            byte[] buffer = ArrayPool<byte>.Shared.Rent(payloadSize);
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static WorkMeasurement MeasureSharedThread(
        int payloadSize,
        int iterations)
    {
        long beforeAllocated = GC.GetAllocatedBytesForCurrentThread();
        long started = Stopwatch.GetTimestamp();
        for (int index = 0; index < iterations; index++)
        {
            byte[] buffer = ArrayPool<byte>.Shared.Rent(payloadSize);
            ArrayPool<byte>.Shared.Return(buffer);
        }

        long ticks = Stopwatch.GetTimestamp() - started;
        long allocated = GC.GetAllocatedBytesForCurrentThread() -
            beforeAllocated;
        return new WorkMeasurement(
            ToNanosecondsPerOperation(ticks, iterations),
            allocated);
    }

    private static WorkMeasurement RunThreads(
        int threadCount,
        Func<int, WorkMeasurement> action)
    {
        double[] ticks = new double[threadCount];
        long[] allocated = new long[threadCount];
        Thread[] threads = new Thread[threadCount];
        for (int index = 0; index < threads.Length; index++)
        {
            int threadIndex = index;
            threads[index] = new Thread(() =>
            {
                WorkMeasurement measurement = action(threadIndex);
                ticks[threadIndex] = measurement.NanosecondsPerOperation;
                allocated[threadIndex] = measurement.AllocatedBytes;
            });
            threads[index].Start();
        }

        foreach (Thread thread in threads)
        {
            thread.Join();
        }

        return new WorkMeasurement(
            ticks.Average(),
            allocated.Sum());
    }

    private static double ToNanosecondsPerOperation(
        long ticks,
        int iterations)
    {
        return ticks * (1_000_000_000d / Stopwatch.Frequency) /
            iterations;
    }

    private readonly record struct WorkMeasurement(
        double NanosecondsPerOperation,
        long AllocatedBytes);
}

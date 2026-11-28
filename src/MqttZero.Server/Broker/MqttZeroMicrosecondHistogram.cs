using System.Buffers;

namespace MqttZero.Server.Broker;

/// <summary>
/// 使用固定桶记录微秒级值和消息数的并发直方图。
/// </summary>
internal sealed class MqttZeroMicrosecondHistogram : IDisposable
{
    private const int LinearMaximumValue = 10_000;
    private const int OverflowValue = 1_000_001;
    private const int TailSubdivisionsPerOctave = 16;
    private static readonly long[] TailUpperBoundMicroseconds =
        CreateTailUpperBounds();
    private static readonly int BucketCount =
        LinearMaximumValue +
        1 +
        TailUpperBoundMicroseconds.Length +
        1;

    private readonly ArrayPool<int> _pool;
    private int[]? _buckets;
    private long _count;

    /// <summary>
    /// 初始化 MqttZeroMicrosecondHistogram 的新实例。
    /// </summary>
    public MqttZeroMicrosecondHistogram()
        : this(ArrayPool<int>.Shared)
    {
    }

    /// <summary>
    /// 使用指定数组池初始化 MqttZeroMicrosecondHistogram 的新实例。
    /// </summary>
    /// <param name="pool">数组池。</param>
    internal MqttZeroMicrosecondHistogram(ArrayPool<int> pool)
    {
        _pool = pool ?? throw new ArgumentNullException(nameof(pool));
        _buckets = _pool.Rent(BucketCount);
        Array.Clear(_buckets);
    }

    /// <summary>
    /// 记录 Stopwatch 时钟滴答，并转换为最接近的较大微秒值。
    /// </summary>
    /// <param name="ticks">Stopwatch 时钟滴答。</param>
    public void RecordTicks(long ticks)
    {
        double elapsedMicroseconds = ticks <= 0
            ? 0
            : ticks * 1_000_000d /
                System.Diagnostics.Stopwatch.Frequency;
        long microseconds = elapsedMicroseconds >= OverflowValue
            ? OverflowValue
            : (long)Math.Ceiling(elapsedMicroseconds);
        RecordValue(microseconds);
    }

    /// <summary>
    /// 获取指定百分位对应的微秒桶上界。
    /// </summary>
    /// <param name="percentile">取值范围为 (0, 1] 的百分位。</param>
    /// <returns>微秒值；空直方图返回零。</returns>
    public double GetPercentileMicroseconds(double percentile)
    {
        return GetPercentileValue(percentile);
    }

    /// <summary>
    /// 记录非负整数值。
    /// </summary>
    /// <param name="value">要记录的值。</param>
    internal void RecordValue(long value)
    {
        int[] buckets = GetBuckets();
        int bucket = GetBucketIndex(Math.Max(0, value));
        Interlocked.Increment(ref buckets[bucket]);
        Interlocked.Increment(ref _count);
    }

    /// <summary>
    /// 获取指定百分位对应的值。
    /// </summary>
    /// <param name="percentile">取值范围为 (0, 1] 的百分位。</param>
    /// <returns>值；空直方图返回零。</returns>
    internal long GetPercentileValue(double percentile)
    {
        if (percentile <= 0 || percentile > 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(percentile),
                "Percentile must be in the range (0, 1].");
        }

        int[] buckets = GetBuckets();
        long count = Interlocked.Read(ref _count);
        if (count == 0)
        {
            return 0;
        }

        long target = Math.Max(
            1,
            (long)Math.Ceiling(count * percentile));
        long cumulative = 0;
        for (int index = 0; index < BucketCount; index++)
        {
            cumulative += Volatile.Read(ref buckets[index]);
            if (cumulative >= target)
            {
                return GetBucketRepresentative(index);
            }
        }

        return OverflowValue;
    }

    /// <summary>
    /// 清空所有桶和计数，同时保留已租借的数组。
    /// </summary>
    public void Clear()
    {
        int[] buckets = GetBuckets();
        Array.Clear(buckets, 0, BucketCount);
        Interlocked.Exchange(ref _count, 0);
    }

    /// <summary>
    /// 清空并归还租借的数组。
    /// </summary>
    public void Dispose()
    {
        int[]? buckets = Interlocked.Exchange(ref _buckets, null);
        if (buckets == null)
        {
            return;
        }

        Interlocked.Exchange(ref _count, 0);
        _pool.Return(buckets, clearArray: true);
    }

    /// <summary>
    /// 创建几何尾桶上界。
    /// </summary>
    /// <returns>按升序排列的微秒上界。</returns>
    private static long[] CreateTailUpperBounds()
    {
        const long MaximumValue = 1_000_000;
        int count = (int)Math.Ceiling(
            Math.Log2(
                MaximumValue /
                (double)LinearMaximumValue) *
            TailSubdivisionsPerOctave);
        long[] bounds = new long[count];
        long previous = LinearMaximumValue;
        for (int index = 0; index < count; index++)
        {
            double upperBound =
                LinearMaximumValue *
                Math.Pow(
                    2,
                    (index + 1d) /
                    TailSubdivisionsPerOctave);
            long bound = Math.Max(
                previous + 1,
                (long)Math.Ceiling(upperBound));
            if (index == count - 1)
            {
                bound = MaximumValue;
            }

            bounds[index] = bound;
            previous = bound;
        }

        return bounds;
    }

    /// <summary>
    /// 获取固定桶数组。
    /// </summary>
    /// <returns>固定桶数组。</returns>
    private int[] GetBuckets()
    {
        int[]? buckets = Volatile.Read(ref _buckets);
        ObjectDisposedException.ThrowIf(buckets == null, this);
        return buckets;
    }

    /// <summary>
    /// 获取值对应的桶索引。
    /// </summary>
    /// <param name="value">非负值。</param>
    /// <returns>桶索引。</returns>
    private static int GetBucketIndex(long value)
    {
        if (value <= LinearMaximumValue)
        {
            return (int)value;
        }
        if (value > 1_000_000)
        {
            return BucketCount - 1;
        }

        int tailIndex = Array.BinarySearch(
            TailUpperBoundMicroseconds,
            value);
        if (tailIndex < 0)
        {
            tailIndex = ~tailIndex;
        }

        return LinearMaximumValue + 1 + tailIndex;
    }

    /// <summary>
    /// 获取桶的代表值。
    /// </summary>
    /// <param name="bucket">桶索引。</param>
    /// <returns>桶代表值。</returns>
    private static long GetBucketRepresentative(int bucket)
    {
        if (bucket <= LinearMaximumValue)
        {
            return bucket;
        }
        if (bucket >= BucketCount - 1)
        {
            return OverflowValue;
        }

        return TailUpperBoundMicroseconds[
            bucket - LinearMaximumValue - 1];
    }
}

namespace MqttZero.Server.Scheduling;

/// <summary>
/// 分片工作项的基类。
/// </summary>
internal abstract class MqttZeroShardWork
{
    /// <summary>
    /// Enqueued时间戳。
    /// </summary>
    internal long EnqueuedTimestamp { get; private set; }

    /// <summary>
    /// 获取或设置 IsLowPriority。
    /// </summary>
    public virtual bool IsLowPriority
    {
        get
        {
            return false;
        }
    }

    /// <summary>
    /// 执行。
    /// </summary>
    /// <param name="shard">分片。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    public abstract ValueTask ExecuteAsync(
        MqttZeroEventLoop shard,
        CancellationToken cancellationToken);

    /// <summary>
    /// 释放。
    /// </summary>
    public virtual void Release()
    {
    }

    /// <summary>
    /// 处理 MarkEnqueued 的逻辑。
    /// </summary>
    internal void MarkEnqueued()
    {
        EnqueuedTimestamp = System.Diagnostics.Stopwatch.GetTimestamp();
    }
}

using MqttZero.Protocol;
using System.Diagnostics;
using System.Threading.Tasks.Sources;

namespace MqttZero.Client;

/// <summary>
/// 可池化的确认等待器。
/// </summary>
internal sealed class MqttZeroClientAcknowledgementWaiter : IValueTaskSource<MqttPacket>
{
    private ManualResetValueTaskSourceCore<MqttPacket> _core;
    private int _completed;
    private int _version;

    /// <summary>
    /// 获取等待器的版本号。
    /// </summary>
    public int Version
    {
        get
        {
            return _version;
        }
    }

    /// <summary>
    /// 获取登记时的计时器刻度。
    /// </summary>
    public long StartedTimestamp { get; private set; }

    /// <summary>
    /// 刷新等待开始时间；重传时重置超时基准，不改变版本号。
    /// </summary>
    public void Touch()
    {
        StartedTimestamp = Stopwatch.GetTimestamp();
    }

    /// <summary>
    /// 重置等待器以复用。
    /// </summary>
    public void Reset()
    {
        _core.Reset();
        _version++;
        _completed = 0;
        StartedTimestamp = Stopwatch.GetTimestamp();
    }

    /// <summary>
    /// 获取等待结果的值任务。
    /// </summary>
    public ValueTask<MqttPacket> AsValueTask()
    {
        return new ValueTask<MqttPacket>(this, _core.Version);
    }

    /// <summary>
    /// 尝试设置确认结果。
    /// </summary>
    public bool TrySetResult(int version, MqttPacket packet)
    {
        if (version != _version ||
            Interlocked.Exchange(ref _completed, 1) != 0)
        {
            return false;
        }

        _core.SetResult(packet);
        return true;
    }

    /// <summary>
    /// 尝试设置失败结果。
    /// </summary>
    public bool TrySetException(int version, Exception exception)
    {
        if (version != _version ||
            Interlocked.Exchange(ref _completed, 1) != 0)
        {
            return false;
        }

        _core.SetException(exception);
        return true;
    }

    /// <summary>
    /// 获取等待结果。
    /// </summary>
    public MqttPacket GetResult(short token)
    {
        return _core.GetResult(token);
    }

    /// <summary>
    /// 获取等待状态。
    /// </summary>
    public ValueTaskSourceStatus GetStatus(short token)
    {
        return _core.GetStatus(token);
    }

    /// <summary>
    /// 注册完成回调。
    /// </summary>
    public void OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags)
    {
        _core.OnCompleted(continuation, state, token, flags);
    }
}

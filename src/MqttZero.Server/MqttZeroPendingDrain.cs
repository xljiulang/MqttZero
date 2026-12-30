using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace MqttZero.Server;

/// <summary>
/// 记录当前连接阶段的待完成数量并提供无分配排空等待。
/// </summary>
internal sealed class MqttZeroPendingDrain : IValueTaskSource
{
    private readonly object _gate = new();
    private ManualResetValueTaskSourceCore<bool> _completion = new()
    {
        RunContinuationsAsynchronously = true
    };
    private int _countMirror;
    private int _outstanding;
    private bool _waiting;

    /// <summary>
    /// 获取尚未完成的工作项数量。
    /// </summary>
    public int Count
    {
        get
        {
            return Volatile.Read(ref _countMirror);
        }
    }

    /// <summary>
    /// 登记一个尚未完成的工作项。
    /// </summary>
    public void Begin()
    {
        lock (_gate)
        {
            _outstanding++;
            Volatile.Write(ref _countMirror, _outstanding);
        }
    }

    /// <summary>
    /// 完成一个已登记的工作项。
    /// </summary>
    public void Complete()
    {
        bool completeWaiter = false;
        lock (_gate)
        {
            if (_outstanding == 0)
            {
                throw new InvalidOperationException(
                    "No pending drain operation can be completed.");
            }

            _outstanding--;
            Volatile.Write(ref _countMirror, _outstanding);
            completeWaiter = _outstanding == 0 && _waiting;
        }

        if (completeWaiter)
        {
            _completion.SetResult(true);
        }
    }

    /// <summary>
    /// 等待当前所有工作项完成。
    /// </summary>
    /// <returns>排空时完成的 ValueTask。</returns>
    public ValueTask WaitAsync()
    {
        short version;
        lock (_gate)
        {
            if (_outstanding == 0)
            {
                return ValueTask.CompletedTask;
            }

            if (_waiting)
            {
                throw new InvalidOperationException(
                    "Only one drain waiter can be active.");
            }

            _waiting = true;
            _completion.Reset();
            version = _completion.Version;
        }

        return new ValueTask(this, version);
    }

    /// <inheritdoc/>
    public void GetResult(short token)
    {
        try
        {
            _ = _completion.GetResult(token);
        }
        finally
        {
            lock (_gate)
            {
                _waiting = false;
            }
        }
    }

    /// <inheritdoc/>
    public ValueTaskSourceStatus GetStatus(short token)
    {
        return _completion.GetStatus(token);
    }

    /// <inheritdoc/>
    public void OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags)
    {
        _completion.OnCompleted(
            continuation,
            state,
            token,
            flags);
    }
}

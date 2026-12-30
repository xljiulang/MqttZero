using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace MqttZero.Client;

/// <summary>
/// 池化的客户端操作等待器。
/// </summary>
internal sealed class MqttZeroClientOperationWaiter<T> :
    IValueTaskSource<T>
{
    private static readonly ConcurrentStack<MqttZeroClientOperationWaiter<T>> Pool = new();

    private ManualResetValueTaskSourceCore<T> _completion = new()
    {
        RunContinuationsAsynchronously = true
    };
    private int _completed;
    private int _returned;

    /// <summary>
    /// 初始化一个空的池化等待器。
    /// </summary>
    private MqttZeroClientOperationWaiter()
    {
    }

    /// <summary>
    /// 当前等待是否已经获得成功或失败结果。
    /// </summary>
    public bool IsCompleted
    {
        get
        {
            return Volatile.Read(ref _completed) != 0;
        }
    }

    /// <summary>
    /// 租用一个等待器。
    /// </summary>
    public static MqttZeroClientOperationWaiter<T> Rent()
    {
        if (!Pool.TryPop(out MqttZeroClientOperationWaiter<T>? waiter) ||
            waiter is null)
        {
            waiter = new MqttZeroClientOperationWaiter<T>();
        }

        waiter._completed = 0;
        waiter._returned = 0;
        waiter._completion.Reset();
        return waiter;
    }

    /// <summary>
    /// 获取等待结果的 ValueTask。
    /// </summary>
    public ValueTask<T> AsValueTask()
    {
        return new ValueTask<T>(this, _completion.Version);
    }

    /// <summary>
    /// 尝试设置成功结果。
    /// </summary>
    public bool TrySetResult(T result)
    {
        if (Interlocked.Exchange(ref _completed, 1) != 0)
        {
            return false;
        }

        _completion.SetResult(result);
        return true;
    }

    /// <summary>
    /// 尝试设置失败结果。
    /// </summary>
    public bool TrySetException(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (Interlocked.Exchange(ref _completed, 1) != 0)
        {
            return false;
        }

        _completion.SetException(exception);
        return true;
    }

    /// <summary>
    /// 在调用者不再引用等待结果后归还池。
    /// </summary>
    public void Return()
    {
        if (Interlocked.Exchange(ref _returned, 1) == 0)
        {
            Pool.Push(this);
        }
    }

    /// <inheritdoc/>
    public T GetResult(short token)
    {
        return _completion.GetResult(token);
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

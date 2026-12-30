using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace MqttZero.Server.Scheduling;

/// <summary>
/// 池化跨线程分片调用并返回无分配 ValueTask。
/// </summary>
internal sealed class MqttZeroShardInvocation<T> :
    MqttZeroShardWork,
    IValueTaskSource<T>
{
    private static readonly ConcurrentStack<MqttZeroShardInvocation<T>> Pool = new();

    private ManualResetValueTaskSourceCore<T> _completion = new()
    {
        RunContinuationsAsynchronously = true
    };
    private Func<CancellationToken, ValueTask<T>>? _operation;
    private CancellationTokenRegistration _cancellationRegistration;
    private int _completionState;
    private int _executed;
    private int _consumed;
    private int _returned;

    /// <summary>
    /// 获取当前类型池中的调用状态数量。
    /// </summary>
    internal static int PoolCountForTest
    {
        get
        {
            return Pool.Count;
        }
    }

    /// <summary>
    /// 初始化一个空的池化调用状态。
    /// </summary>
    private MqttZeroShardInvocation()
    {
    }

    /// <summary>
    /// 获取供调用者等待的结果。
    /// </summary>
    public ValueTask<T> Completion
    {
        get
        {
            return new ValueTask<T>(this, _completion.Version);
        }
    }

    /// <summary>
    /// 租用调用状态并绑定要执行的操作。
    /// </summary>
    public static MqttZeroShardInvocation<T> Rent(
        Func<CancellationToken, ValueTask<T>> operation)
    {
        ArgumentNullException.ThrowIfNull(operation);
        if (!Pool.TryPop(out MqttZeroShardInvocation<T>? invocation) ||
            invocation is null)
        {
            invocation = new MqttZeroShardInvocation<T>();
        }

        invocation._operation = operation;
        invocation._executed = 0;
        invocation._consumed = 0;
        invocation._returned = 0;
        invocation._completionState = 0;
        invocation._cancellationRegistration = default;
        invocation._completion.Reset();
        return invocation;
    }

    /// <summary>
    /// 等待调用结果，并允许只取消调用者等待。
    /// </summary>
    public ValueTask<T> WaitAsync(CancellationToken cancellationToken)
    {
        ValueTask<T> completion = Completion;
        if (!cancellationToken.CanBeCanceled)
        {
            return completion;
        }

        _cancellationRegistration = cancellationToken.Register(
            static state =>
            {
                if (state is not MqttZeroShardInvocation<T> invocation)
                {
                    return;
                }

                invocation.CancelWait();
            },
            this);
        if (Volatile.Read(ref _completionState) == 2)
        {
            _cancellationRegistration.Dispose();
            _cancellationRegistration = default;
        }

        return completion;
    }

    /// <summary>
    /// 在调用未入队时归还状态。
    /// </summary>
    public void Discard()
    {
        _operation = null;
        _cancellationRegistration.Dispose();
        _cancellationRegistration = default;
    }

    /// <inheritdoc/>
    public override async ValueTask ExecuteAsync(
        MqttZeroEventLoop shard,
        CancellationToken cancellationToken)
    {
        Func<CancellationToken, ValueTask<T>> operation = _operation ??
            throw new InvalidOperationException(
                "The shard invocation operation is unavailable.");
        try
        {
            T result = await operation(cancellationToken)
                .ConfigureAwait(false);
            if (Interlocked.CompareExchange(
                    ref _completionState,
                    1,
                    0) == 0)
            {
                _cancellationRegistration.Dispose();
                _cancellationRegistration = default;
                _completion.SetResult(result);
            }
        }
        catch (Exception exception)
        {
            if (Interlocked.CompareExchange(
                    ref _completionState,
                    1,
                    0) == 0)
            {
                _cancellationRegistration.Dispose();
                _cancellationRegistration = default;
                _completion.SetException(exception);
            }
        }
        finally
        {
            _operation = null;
            Interlocked.Exchange(ref _executed, 1);
            ReturnIfBothCompleted();
        }
    }

    /// <inheritdoc/>
    public T GetResult(short token)
    {
        try
        {
            return _completion.GetResult(token);
        }
        finally
        {
            Interlocked.Exchange(ref _consumed, 1);
            ReturnIfBothCompleted();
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

    /// <summary>
    /// 在执行与结果消费都完成后归还调用状态。
    /// </summary>
    private void ReturnIfBothCompleted()
    {
        if (Volatile.Read(ref _executed) != 0 &&
            Volatile.Read(ref _consumed) != 0)
        {
            ReturnPool();
        }
    }

    /// <summary>
    /// 将调用状态归还到类型对应的池。
    /// </summary>
    private void ReturnPool()
    {
        if (Interlocked.Exchange(ref _returned, 1) == 0)
        {
            _cancellationRegistration.Dispose();
            _cancellationRegistration = default;
            Pool.Push(this);
        }
    }

    /// <summary>
    /// 仅取消调用者等待，不取消已经入队的分片工作。
    /// </summary>
    private void CancelWait()
    {
        if (Interlocked.CompareExchange(
                ref _completionState,
                2,
                0) == 0)
        {
            _completion.SetException(
                new OperationCanceledException());
        }
    }
}

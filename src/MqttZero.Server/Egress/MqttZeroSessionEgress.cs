using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Clients;
using MqttZero.Server.Observers;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using System.Diagnostics;
using System.IO.Pipelines;

namespace MqttZero.Server.Egress;

/// <summary>
/// 会话出站的所有者，管理待发送、在途、控制帧与 flush 生命周期。
/// </summary>
internal sealed class MqttZeroSessionEgress : IAsyncDisposable
{
    private const int MaximumControlQueueLength = 1024;

    private readonly Queue<MqttZeroEgressControlFrame> _controlQueue = new();
    private readonly List<MqttZeroEgressControlFrame> _controlBatch = [];
    private readonly MqttZeroClientConnection? _connection;
    private readonly Func<CancellationToken, ValueTask<bool>> _drainData;
    private readonly Action<Exception> _faulted;
    private readonly MqttZeroEgressFlushOperation _flushOperation;
    private readonly MqttZeroEgressBatchPolicy _batchPolicy = new();
    private readonly MqttZeroEgressScheduler _scheduler;
    private readonly MqttZeroSessionState? _session;
    private readonly MqttZeroSessionEgressServices? _services;
    private readonly MqttZeroSessionEgressBufferState _stateData = new();
    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Func<IReadOnlyList<MqttZeroEgressControlFrame>, CancellationToken, ValueTask> _writeControls;
    private int _controlSignaled;
    private int _dataSignaled;
    private int _executing;
    private Exception? _flushFailure;
    private int _flushPending;
    private long _pendingAdaptiveFlushStartedTimestampTicks;
    private long _pendingFlushStartedTimestampTicks;
    private long _pendingFlushEncodedBytes;
    private long _pendingOutputStartedTimestampTicks;
    private TaskCompletionSource? _flushStopWaiter;
    private int _ready;
    private long _readyTimestampTicks;
    private int _reportedAdaptiveDowngradeCount;
    private int _reportedAdaptiveUpgradeCount;
    private int _resumePending;
    private int _state = (int)MqttZeroSessionEgressState.Idle;
    private int _stopping;

    /// <summary>
    /// 初始化 MqttZeroSessionEgress 的新实例。
    /// </summary>
    /// <param name="scheduler">调度器。</param>
    /// <param name="writeControls">写入控制。</param>
    /// <param name="drainData">排空数据。</param>
    /// <param name="faulted">故障回调。</param>
    internal MqttZeroSessionEgress(
        MqttZeroEgressScheduler scheduler,
        Func<
            IReadOnlyList<MqttZeroEgressControlFrame>,
            CancellationToken,
            ValueTask> writeControls,
        Func<CancellationToken, ValueTask<bool>> drainData,
        Action<Exception> faulted)
    {
        _scheduler = scheduler ??
            throw new ArgumentNullException(nameof(scheduler));
        _writeControls = writeControls ??
            throw new ArgumentNullException(nameof(writeControls));
        _drainData = drainData ??
            throw new ArgumentNullException(nameof(drainData));
        _faulted = faulted ?? throw new ArgumentNullException(nameof(faulted));
        _flushOperation = new MqttZeroEgressFlushOperation(
            OnFlushCompleted);
    }

    /// <summary>
    /// 初始化 MqttZeroSessionEgress 的新实例。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="scheduler">调度器。</param>
    /// <param name="services">服务。</param>
    /// <param name="faulted">故障回调。</param>
    internal MqttZeroSessionEgress(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        MqttZeroEgressScheduler scheduler,
        MqttZeroSessionEgressServices services,
        Action<Exception> faulted)
    {
        _session = session ??
            throw new ArgumentNullException(nameof(session));
        _connection = connection ??
            throw new ArgumentNullException(nameof(connection));
        _scheduler = scheduler ??
            throw new ArgumentNullException(nameof(scheduler));
        _services = services ??
            throw new ArgumentNullException(nameof(services));
        _faulted = faulted ?? throw new ArgumentNullException(nameof(faulted));
        _resumePending = 1;
        _writeControls = connection.WriteEncodedControlBatchAsync;
        _drainData = DrainOwnedAsync;
        _flushOperation = new MqttZeroEgressFlushOperation(
            OnFlushCompleted);
    }

    /// <summary>
    /// State 的值。
    /// </summary>
    internal MqttZeroSessionEgressState State
    {
        get
        {
            return (MqttZeroSessionEgressState)Volatile.Read(
                ref _state);
        }
    }

    /// <summary>
    /// IsStopping 的值。
    /// </summary>
    internal bool IsStopping
    {
        get
        {
            return Volatile.Read(ref _stopping) != 0;
        }
    }

    /// <summary>
    /// StateData 的值。
    /// </summary>
    internal MqttZeroSessionEgressBufferState StateData
    {
        get
        {
            return _stateData;
        }
    }

    /// <summary>
    /// 当前 Egress 使用的诊断计数器。
    /// </summary>
    internal MqttZeroFanoutDiagnostics? Diagnostics
    {
        get
        {
            return _scheduler.Diagnostics;
        }
    }

    /// <summary>
    /// 获取当前连接使用的批次策略。
    /// </summary>
    internal MqttZeroEgressBatchPolicy LargeMessageBatchPolicy
    {
        get
        {
            return _batchPolicy;
        }
    }

    /// <summary>
    /// 通知。
    /// </summary>
    internal void Signal()
    {
        if (IsStopping)
        {
            return;
        }

        if (Volatile.Read(ref _flushPending) != 0)
        {
            Volatile.Write(ref _dataSignaled, 1);
            return;
        }

        Volatile.Write(ref _dataSignaled, 1);
        Schedule();
    }

    /// <summary>
    /// 执行 BeginFlush 对应的处理。
    /// </summary>
    /// <param name="flush">对应的 flush。</param>
    /// <param name="encodedBytes">本次 Flush 的编码字节数。</param>
    /// <param name="flushStartedTimestampTicks">Flush 开始时间戳。</param>
    /// <param name="outputStartedTimestampTicks">输出路径开始时间戳。</param>
    /// <param name="observeLargeMessageBatch">是否记录大消息 Flush 样本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    internal bool BeginFlush(
        ValueTask<FlushResult> flush,
        long encodedBytes = 0,
        long flushStartedTimestampTicks = 0,
        long outputStartedTimestampTicks = 0,
        bool observeLargeMessageBatch = false)
    {
        MqttZeroFanoutDiagnostics? diagnostics =
            _scheduler.Diagnostics;
        long now = observeLargeMessageBatch || diagnostics != null
            ? Stopwatch.GetTimestamp()
            : 0;
        if (diagnostics != null)
        {
            if (flushStartedTimestampTicks == 0)
            {
                flushStartedTimestampTicks = now;
            }

            if (outputStartedTimestampTicks == 0)
            {
                outputStartedTimestampTicks = flushStartedTimestampTicks;
            }
        }

        if (observeLargeMessageBatch &&
            flushStartedTimestampTicks == 0)
        {
            flushStartedTimestampTicks = now;
        }

        if (flush.IsCompletedSuccessfully)
        {
            FlushResult result = flush.GetAwaiter().GetResult();
            if (result.IsCompleted)
            {
                throw new IOException(
                    "The MQTT output writer completed during flush.");
            }

            diagnostics?.RecordEgressSynchronousFlush(
                Stopwatch.GetTimestamp() -
                flushStartedTimestampTicks);
            diagnostics?.RecordEgressOutput(
                Stopwatch.GetTimestamp() -
                outputStartedTimestampTicks);
            if (observeLargeMessageBatch)
            {
                ObserveLargeMessageFlush(flushStartedTimestampTicks);
            }

            return true;
        }

        if (Interlocked.Exchange(ref _flushPending, 1) != 0)
        {
            throw new InvalidOperationException(
                "The connection already has a pending flush.");
        }

        Volatile.Write(
            ref _state,
            (int)MqttZeroSessionEgressState.FlushPending);
        Volatile.Write(ref _pendingFlushEncodedBytes, encodedBytes);
        Volatile.Write(
            ref _pendingFlushStartedTimestampTicks,
            flushStartedTimestampTicks);
        Volatile.Write(
            ref _pendingAdaptiveFlushStartedTimestampTicks,
            observeLargeMessageBatch
                ? flushStartedTimestampTicks
                : 0);
        Volatile.Write(
            ref _pendingOutputStartedTimestampTicks,
            outputStartedTimestampTicks);
        diagnostics?.RecordEgressFlushStarted(encodedBytes);
        try
        {
            _flushOperation.Start(flush);
        }
        catch
        {
            long pendingBytes = Interlocked.Exchange(
                ref _pendingFlushEncodedBytes,
                0);
            diagnostics?.RecordEgressFlushCompleted(pendingBytes);

            Volatile.Write(ref _pendingFlushStartedTimestampTicks, 0);
            Volatile.Write(
                ref _pendingAdaptiveFlushStartedTimestampTicks,
                0);
            Volatile.Write(ref _pendingOutputStartedTimestampTicks, 0);
            Volatile.Write(ref _flushPending, 0);
            Volatile.Write(
                ref _state,
                (int)MqttZeroSessionEgressState.Idle);
            if (observeLargeMessageBatch)
            {
                _batchPolicy.ObserveFailure();
            }

            throw;
        }

        return false;
    }

    /// <summary>
    /// 投递控制。
    /// </summary>
    /// <param name="frame">帧。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <param name="waitForWrite">wait写入。</param>
    /// <param name="coalesceOnShard">coalesceOn分片。</param>
    /// <returns>异步操作的结果。</returns>
    internal async ValueTask<bool> PostControlAsync(
        MqttZeroEgressControlFrame frame,
        CancellationToken cancellationToken,
        bool waitForWrite = true,
        bool coalesceOnShard = false)
    {
        ArgumentNullException.ThrowIfNull(frame);
        ThrowIfStopping();
        cancellationToken.ThrowIfCancellationRequested();
        MqttZeroFanoutDiagnostics? diagnostics = _services?.Diagnostics;
        if (_scheduler.Shard.IsCurrent &&
            !coalesceOnShard &&
            Volatile.Read(ref _flushPending) == 0)
        {
            diagnostics?.RecordControlFrame(direct: true);
            await ExecuteControlDirectAsync(
                frame,
                cancellationToken).ConfigureAwait(false);
            return false;
        }

        diagnostics?.RecordControlFrame(direct: false);
        if (_scheduler.Shard.IsCurrent)
        {
            frame.MarkForActorRelease();
            EnqueueControl(frame);
            return true;
        }

        if (waitForWrite)
        {
            await _scheduler.Shard.InvokeAsync(
                _ =>
                {
                    EnqueueControl(frame);
                    return ValueTask.FromResult(true);
                },
                CancellationToken.None).ConfigureAwait(false);
            await frame.WaitAsync().ConfigureAwait(false);
            return false;
        }

        frame.MarkForActorRelease();
        MqttZeroControlPostWork work =
            MqttZeroControlPostWork.Rent(this, frame);
        try
        {
            if (!_scheduler.Shard.TryEnqueue(work))
            {
                await _scheduler.Shard.EnqueueAsync(
                    work,
                    CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            work.Release();
            frame.Fail(exception);
            frame.ReleaseIfActorOwned();
            return false;
        }

        return true;
    }

    /// <summary>
    /// 受理控制From分片。
    /// </summary>
    /// <param name="frame">帧。</param>
    internal void AcceptControlFromShard(MqttZeroEgressControlFrame frame)
    {
        ArgumentNullException.ThrowIfNull(frame);
        EnqueueControl(frame);
    }

    /// <summary>
    /// 停止。
    /// </summary>
    /// <returns>表示异步操作的任务。</returns>
    internal async ValueTask StopAsync()
    {
        if (Interlocked.Exchange(ref _stopping, 1) == 0)
        {
            bool ownsShard = _scheduler.Shard.IsCurrent;
            Volatile.Write(
                ref _state,
                (int)MqttZeroSessionEgressState.Stopping);
            if (ownsShard &&
                Volatile.Read(ref _flushPending) != 0)
            {
                await WaitForPendingFlushAsync().ConfigureAwait(false);
            }

            if (ownsShard)
            {
                await _scheduler
                    .SignalAndDrainCurrentShardAsync(this)
                    .ConfigureAwait(false);
            }
            else
            {
                _scheduler.Signal(this);
            }
        }

        await _stopped.Task.ConfigureAwait(false);
    }

    /// <summary>
    /// 释放。
    /// </summary>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask DisposeAsync()
    {
        await StopAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// 执行。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal async ValueTask ExecuteAsync(CancellationToken cancellationToken)
    {
        Exception? flushFailure = Interlocked.Exchange(
            ref _flushFailure,
            null);
        if (flushFailure != null)
        {
            Volatile.Write(ref _stopping, 1);
            Volatile.Write(
                ref _state,
                (int)MqttZeroSessionEgressState.Stopping);
            FailQueuedControls(flushFailure);
            _faulted(flushFailure);
            TryCompleteStop();
            return;
        }

        if (Volatile.Read(ref _stopping) != 0)
        {
            _stateData.ReleaseStoppedMessages();
            FailQueuedControls(
                new ObjectDisposedException(nameof(MqttZeroSessionEgress)));
            TryCompleteStop();
            return;
        }

        if (Volatile.Read(ref _flushPending) != 0)
        {
            return;
        }

        Volatile.Write(
            ref _state,
            (int)MqttZeroSessionEgressState.Draining);
        Volatile.Write(ref _controlSignaled, 0);
        bool dataSignaled = Interlocked.Exchange(
            ref _dataSignaled,
            0) != 0;
        try
        {
            int controlFramesSinceDataPass = 0;
            while (_controlQueue.Count > 0)
            {
                _controlBatch.Clear();
                int batchSize = MqttZeroEgressFairness.GetControlBatchSize(
                    _controlQueue.Count);
                while (_controlQueue.Count > 0 &&
                    _controlBatch.Count < batchSize)
                {
                    _controlBatch.Add(_controlQueue.Dequeue());
                }

                controlFramesSinceDataPass += _controlBatch.Count;
                await RunControlBatchAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (MqttZeroEgressFairness.ShouldDrainData(
                        controlFramesSinceDataPass,
                        dataSignaled ||
                            Volatile.Read(ref _dataSignaled) != 0))
                {
                    bool hasMoreData = await _drainData(cancellationToken)
                        .ConfigureAwait(false);
                    if (hasMoreData)
                    {
                        Volatile.Write(ref _dataSignaled, 1);
                    }

                    controlFramesSinceDataPass = 0;
                }
            }

            if (Volatile.Read(ref _stopping) == 0 &&
                (dataSignaled ||
                    Volatile.Read(ref _dataSignaled) != 0))
            {
                bool hasMoreData = await _drainData(cancellationToken)
                    .ConfigureAwait(false);
                if (hasMoreData)
                {
                    Volatile.Write(ref _dataSignaled, 1);
                }
            }
        }
        catch (Exception exception)
        {
            FailQueuedControls(exception);
            _faulted(exception);
        }
        finally
        {
            Volatile.Write(
                ref _state,
                Volatile.Read(ref _stopping) != 0
                    ? (int)MqttZeroSessionEgressState.Stopping
                    : Volatile.Read(ref _flushPending) != 0
                        ? (int)MqttZeroSessionEgressState.FlushPending
                        : (int)MqttZeroSessionEgressState.Idle);
        }
    }

    /// <summary>
    /// 尝试MarkReady。
    /// </summary>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    internal bool TryMarkReady()
    {
        return Interlocked.CompareExchange(ref _ready, 1, 0) == 0;
    }

    /// <summary>
    /// 记录 Actor 进入就绪队列的时间。
    /// </summary>
    /// <param name="timestampTicks">时间戳时钟滴答。</param>
    internal void MarkReady(long timestampTicks)
    {
        Volatile.Write(ref _readyTimestampTicks, timestampTicks);
    }

    /// <summary>
    /// 读取并清理 Actor 的就绪时间。
    /// </summary>
    /// <returns>就绪时间；尚无可读取值时返回零。</returns>
    internal long ConsumeReadyTimestampTicks()
    {
        return Interlocked.Exchange(ref _readyTimestampTicks, 0);
    }

    /// <summary>
    /// 执行 MarkExecuting 对应的处理。
    /// </summary>
    internal void MarkExecuting()
    {
        Volatile.Write(ref _executing, 1);
        Volatile.Write(ref _ready, 0);
        Thread.MemoryBarrier();
    }

    /// <summary>
    /// 执行 OnExecutionReleased 对应的处理。
    /// </summary>
    internal void OnExecutionReleased()
    {
        Volatile.Write(ref _executing, 0);
        Thread.MemoryBarrier();
        if (Volatile.Read(ref _stopping) != 0)
        {
            _stateData.ReleaseStoppedMessages();
            TryCompleteStop();
            return;
        }

        if (Volatile.Read(ref _flushPending) == 0 &&
            (Volatile.Read(ref _controlSignaled) != 0 ||
                _controlQueue.Count > 0 ||
                Volatile.Read(ref _dataSignaled) != 0))
        {
            Schedule();
        }
    }

    /// <summary>
    /// 排空Owned。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private async ValueTask<bool> DrainOwnedAsync(
        CancellationToken cancellationToken)
    {
        MqttZeroSessionEgressServices services = _services ??
            throw new InvalidOperationException(
                "The session egress owner is not attached to broker services.");
        MqttZeroSessionState session = _session ??
            throw new InvalidOperationException(
                "The session egress owner has no session.");
        MqttZeroClientConnection connection = _connection ??
            throw new InvalidOperationException(
                "The session egress owner has no connection.");
        if (Volatile.Read(ref _resumePending) == 0 &&
            session.PendingMessages.Count == 0)
        {
            services.Diagnostics.RecordEgressEmptyDataDrain();
            return false;
        }

        long started = Stopwatch.GetTimestamp();
        try
        {
            if (Interlocked.Exchange(ref _resumePending, 0) != 0)
            {
                await ResumeInflightMessagesAsync(
                    session,
                    connection,
                    _stateData.OutboundBatch,
                    cancellationToken).ConfigureAwait(false);
            }

            return await DrainQueuedMessagesAsync(
                session,
                connection,
                services,
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            services.Diagnostics.RecordEgressDrainTiming(
                Stopwatch.GetTimestamp() - started);
        }
    }

    /// <summary>
    /// Resume在途消息。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="batch">批次。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private static async ValueTask ResumeInflightMessagesAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        List<MqttZeroQueuedMessage> batch,
        CancellationToken cancellationToken)
    {
        batch.Clear();
        foreach (MqttZeroQueuedMessage message in session.InflightMessages.Values)
        {
            if (message.State == MqttZeroOutboundState.AwaitPubComp)
            {
                await connection.SendPubRelWithoutWaitingAsync(
                    message.PacketIdentifier,
                    cancellationToken).ConfigureAwait(false);
            }
            else
            {
                batch.Add(message);
            }
        }

        if (batch.Count == 0)
        {
            return;
        }

        try
        {
            await connection.SendPublishBatchAsync(
                batch,
                cancellationToken,
                duplicate: true).ConfigureAwait(false);
        }
        finally
        {
            batch.Clear();
        }
    }

    /// <summary>
    /// 排空Queued消息。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="services">服务。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    /// <remarks>
    /// 必须在会话所属分片上调用，方法内的所有权断言会拒绝跨分片执行；批次循环留在本方法内以复用时间预算计算。
    /// </remarks>
    private async ValueTask<bool> DrainQueuedMessagesAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        MqttZeroSessionEgressServices services,
        CancellationToken cancellationToken)
    {
        MqttZeroShardOwnership.EnsureCurrent(
            session.ShardId,
            nameof(DrainQueuedMessagesAsync),
            services.Diagnostics);
        while (true)
        {
            long batchStartedTimestamp =
                services.TimeProvider.GetTimestamp();
            long batchDurationTicks = Math.Max(
                1,
                (long)(
                    services.Options.OutboundBatchDuration.TotalSeconds *
                    services.TimeProvider.TimestampFrequency));
            int maximumBytes = services.Options.OutboundBatchBytes;
            int maximumMessages = services.Options.OutboundBatchMessages;
            int activeConnectionCount = services.ActiveConnectionCount;
            if (session.PendingMessages.Count > 0)
            {
                MqttZeroQueuedMessage head = session.PendingMessages[0];
                int encodedLength = head.EncodedLength;
                if (!head.IsEncodedLengthValidFor(
                        connection.MaximumPacketSize))
                {
                    encodedLength = connection.GetPublishEncodedLength(
                        head.Lease,
                        head.QualityOfServiceLevel,
                        head.Retain,
                        head.SubscriptionIdentifiers);
                }

                (maximumBytes, maximumMessages) =
                    _batchPolicy.Resolve(
                        encodedLength,
                        activeConnectionCount,
                        session.PendingMessages.Count,
                        maximumBytes,
                        maximumMessages);
                if (MqttZeroEgressBatchPolicy.IsLarge(encodedLength) &&
                    activeConnectionCount is not (> 0 and <= 2))
                {
                    RecordAdaptiveLargeMessageDecision(
                        services.Diagnostics,
                        maximumMessages);
                }
            }

            MqttZeroEgressBatchBudget budget = new(
                maximumBytes,
                maximumMessages,
                batchStartedTimestamp + batchDurationTicks);
            List<MqttZeroQueuedMessage> expired =
                _stateData.ExpiredMessages;
            List<MqttZeroQueuedMessage> batch =
                _stateData.OutboundBatch;
            bool diagnosticsEnabled = services.Diagnostics.Enabled;
            services.Diagnostics.RecordPendingQueueDepth(
                session.PendingMessages.Count);
            services.Diagnostics.RecordInflightQueueDepth(
                session.InflightMessages.Count);
            _stateData.SelectBatch(
                session,
                connection,
                services.Options,
                services.TimeProvider,
                services.Diagnostics,
                ref budget,
                out MqttZeroQueuedMessage? next,
                out bool hasNext,
                out bool nextTooLarge,
                out _);
            services.RescheduleMessageExpiry(session);

            for (int index = 0; index < expired.Count; index++)
            {
                MqttZeroQueuedMessage expiredMessage = expired[index];
                try
                {
                    await services.DeleteMessageAsync(
                        session.ClientId,
                        expiredMessage.MessageId,
                        cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    for (int restore = expired.Count - 1;
                        restore >= index;
                        restore--)
                    {
                        session.PendingMessages.Prepend(
                            expired[restore]);
                    }

                    throw;
                }

                await services.NotifyDroppedAsync(
                    session,
                    expiredMessage.Lease,
                    MqttZeroMessageDropReason.Expired,
                    cancellationToken).ConfigureAwait(false);
                expiredMessage.Release();
            }

            expired.Clear();
            if (nextTooLarge && next is { } tooLarge)
            {
                try
                {
                    await services.DeleteMessageAsync(
                        session.ClientId,
                        tooLarge.MessageId,
                        cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    session.PendingMessages.Prepend(tooLarge);

                    throw;
                }

                await services.NotifyDroppedAsync(
                    session,
                    tooLarge.Lease,
                    MqttZeroMessageDropReason.PacketTooLarge,
                    cancellationToken).ConfigureAwait(false);
                tooLarge.Release();
                continue;
            }

            if (!hasNext)
            {
                services.RescheduleMessageExpiry(session);
                return false;
            }

            if (batch.Count > 0)
            {
                if (services.MessageStoreEnabled)
                {
                    for (int index = 0; index < batch.Count; index++)
                    {
                        MqttZeroQueuedMessage message = batch[index];
                        if (message.QualityOfServiceLevel ==
                            MqttQualityOfServiceLevel.AtMostOnce)
                        {
                            continue;
                        }

                        try
                        {
                            await services.TransitionQueuedToOutboundAsync(
                                message,
                                session.ClientId,
                                cancellationToken).ConfigureAwait(false);
                        }
                        catch
                        {
                            for (int restore = batch.Count - 1;
                                restore >= index;
                                restore--)
                            {
                                MqttZeroQueuedMessage restoreMessage =
                                    batch[restore];
                                if (restoreMessage.QualityOfServiceLevel !=
                                    MqttQualityOfServiceLevel.AtMostOnce)
                                {
                                    session.InflightMessages.Remove(
                                        restoreMessage.PacketIdentifier);
                                }

                                session.PendingMessages.Prepend(
                                    restoreMessage);
                            }

                            batch.Clear();
                            throw;
                        }
                    }
                }

                bool qosZeroMessagesReleased = false;
                try
                {
                    long outputStarted = diagnosticsEnabled
                        ? Stopwatch.GetTimestamp()
                        : 0;
                    services.Diagnostics.RecordEgressDataBatch(
                        batch.Count,
                        budget.EncodedBytes);
                    services.Diagnostics.RecordEgressFlushStart();
                    long encodeStarted = diagnosticsEnabled
                        ? Stopwatch.GetTimestamp()
                        : 0;
                    int encodedBytes =
                        await connection.EncodePublishBatchAsync(
                            batch,
                            cancellationToken).ConfigureAwait(false);
                    bool encoded = encodedBytes > 0;
                    if (diagnosticsEnabled)
                    {
                        services.Diagnostics.RecordPublishEncode(
                            Stopwatch.GetTimestamp() - encodeStarted);
                    }

                    if (!encoded)
                    {
                        long writeStarted = diagnosticsEnabled
                            ? Stopwatch.GetTimestamp()
                            : 0;
                        await connection.SendPublishBatchAsync(
                            batch,
                            cancellationToken).ConfigureAwait(false);
                        if (diagnosticsEnabled)
                        {
                            services.Diagnostics.RecordPublishWrite(
                                Stopwatch.GetTimestamp() - writeStarted);
                        }
                    }

                    services.Diagnostics.RecordEncodedPublishes(
                        batch.Count);
                    bool flushPending = false;
                    bool observeLargeMessageBatch =
                        activeConnectionCount > 2 &&
                        MqttZeroEgressBatchPolicy.IsLarge(
                            batch[0].EncodedLength);
                    if (connection.AllowPacketFragmentation)
                    {
                        long flushStarted = diagnosticsEnabled ||
                            observeLargeMessageBatch
                            ? Stopwatch.GetTimestamp()
                            : 0;
                        flushPending = !BeginFlush(
                            connection.FlushOutputAsync(
                                cancellationToken),
                            encodedBytes,
                            flushStarted,
                            outputStarted,
                            observeLargeMessageBatch);
                    }

                    MqttZeroSessionEgressBufferState.ReleaseQosZeroMessages(
                        batch);
                    qosZeroMessagesReleased = true;
                    if (flushPending)
                    {
                        services.Diagnostics.RecordFlushWait();
                        batch.Clear();
                        services.RescheduleMessageExpiry(session);
                        return session.PendingMessages.Count > 0;
                    }
                }
                catch
                {
                    if (!qosZeroMessagesReleased)
                    {
                        MqttZeroSessionEgressBufferState.ReleaseQosZeroMessages(
                            batch);
                    }

                    batch.Clear();
                    throw;
                }

                batch.Clear();
                services.RescheduleMessageExpiry(session);
                return session.PendingMessages.Count > 0;
            }
        }
    }

    /// <summary>
    /// 执行 OnFlushCompleted 对应的处理。
    /// </summary>
    /// <param name="exception">异常。</param>
    private void OnFlushCompleted(Exception? exception)
    {
        long adaptiveFlushStarted = Interlocked.Exchange(
            ref _pendingAdaptiveFlushStartedTimestampTicks,
            0);
        if (adaptiveFlushStarted != 0)
        {
            if (exception == null)
            {
                ObserveLargeMessageFlush(adaptiveFlushStarted);
            }
            else
            {
                _batchPolicy.ObserveFailure();
            }
        }

        MqttZeroFanoutDiagnostics? diagnostics =
            _scheduler.Diagnostics;
        if (diagnostics != null)
        {
            long flushStarted = Interlocked.Exchange(
                ref _pendingFlushStartedTimestampTicks,
                0);
            long outputStarted = Interlocked.Exchange(
                ref _pendingOutputStartedTimestampTicks,
                0);
            if (flushStarted != 0 || outputStarted != 0)
            {
                long now = Stopwatch.GetTimestamp();
                if (flushStarted != 0)
                {
                    diagnostics.RecordEgressAsynchronousFlush(
                        now - flushStarted);
                }

                if (outputStarted != 0)
                {
                    diagnostics.RecordEgressOutput(
                        now - outputStarted);
                }
            }
        }

        long pendingBytes = Interlocked.Exchange(
            ref _pendingFlushEncodedBytes,
            0);
        diagnostics?.RecordEgressFlushCompleted(
            pendingBytes);

        Volatile.Write(ref _flushPending, 0);
        if (exception != null)
        {
            Volatile.Write(ref _flushFailure, exception);
        }

        TaskCompletionSource? flushStopWaiter = Interlocked.Exchange(
            ref _flushStopWaiter,
            null);
        flushStopWaiter?.TrySetResult();
        if (Volatile.Read(ref _stopping) != 0 ||
            Volatile.Read(ref _flushFailure) != null ||
            Volatile.Read(ref _controlSignaled) != 0 ||
            Volatile.Read(ref _dataSignaled) != 0)
        {
            _scheduler.Signal(this);
            return;
        }

        Volatile.Write(
            ref _state,
            (int)MqttZeroSessionEgressState.Idle);
    }

    private void ObserveLargeMessageFlush(long startedTimestampTicks)
    {
        long elapsedMicroseconds = (long)Stopwatch.GetElapsedTime(
            startedTimestampTicks).TotalMicroseconds;
        _batchPolicy.ObserveFlush(elapsedMicroseconds);
    }

    private void RecordAdaptiveLargeMessageDecision(
        MqttZeroFanoutDiagnostics diagnostics,
        int targetMessages)
    {
        bool upgraded =
            _batchPolicy.UpgradeCount >
            _reportedAdaptiveUpgradeCount;
        bool downgraded =
            _batchPolicy.DowngradeCount >
            _reportedAdaptiveDowngradeCount;
        _reportedAdaptiveUpgradeCount =
            _batchPolicy.UpgradeCount;
        _reportedAdaptiveDowngradeCount =
            _batchPolicy.DowngradeCount;
        diagnostics.RecordEgressLargeMessageBatchDecision(
            targetMessages,
            _batchPolicy.FlushEwmaMicroseconds,
            upgraded,
            downgraded);
    }

    /// <summary>
    /// 等待待处理Flush。
    /// </summary>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask WaitForPendingFlushAsync()
    {
        TaskCompletionSource waiter = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        if (Interlocked.CompareExchange(
                ref _flushStopWaiter,
                waiter,
                null) != null)
        {
            throw new InvalidOperationException(
                "The session egress owner already has a flush stop waiter.");
        }

        if (Volatile.Read(ref _flushPending) == 0)
        {
            Interlocked.CompareExchange(
                ref _flushStopWaiter,
                null,
                waiter);
            return;
        }

        await waiter.Task.ConfigureAwait(false);
    }

    /// <summary>
    /// 运行控制批次。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask RunControlBatchAsync(
        CancellationToken cancellationToken)
    {
        MqttZeroFanoutDiagnostics? diagnostics = _services?.Diagnostics;
        bool measure = diagnostics is { Enabled: true };
        long started = measure ? Stopwatch.GetTimestamp() : 0;
        try
        {
            if (measure && diagnostics != null)
            {
                for (int index = 0; index < _controlBatch.Count; index++)
                {
                    MqttZeroEgressControlFrame frame =
                        _controlBatch[index];
                    long queuedTimestampTicks =
                        frame.Qos1PubAckQueuedTimestampTicks;
                    if (queuedTimestampTicks != 0)
                    {
                        diagnostics.RecordQos1PubAckQueueWait(
                            started - queuedTimestampTicks);
                    }
                }
            }

            await _writeControls(_controlBatch, cancellationToken)
                .ConfigureAwait(false);
            if (diagnostics is { Enabled: true } enabled)
            {
                long completed = Stopwatch.GetTimestamp();
                enabled.RecordControlBatch(
                    _controlBatch.Count,
                    completed - started);
                for (int index = 0; index < _controlBatch.Count; index++)
                {
                    if (_controlBatch[index]
                            .Qos1PublishReceivedTimestampTicks != 0)
                    {
                        enabled.RecordQos1PubAckWrite(
                            completed - started);
                    }
                }
            }

            for (int index = 0; index < _controlBatch.Count; index++)
            {
                MqttZeroEgressControlFrame frame = _controlBatch[index];
                frame.Complete();
                frame.ReleaseIfActorOwned();
            }
        }
        catch (Exception exception)
        {
            for (int index = 0; index < _controlBatch.Count; index++)
            {
                MqttZeroEgressControlFrame frame = _controlBatch[index];
                frame.Fail(exception);
                frame.ReleaseIfActorOwned();
            }

            throw;
        }
        finally
        {
            _controlBatch.Clear();
        }
    }

    /// <summary>
    /// 执行控制Direct。
    /// </summary>
    /// <param name="frame">帧。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask ExecuteControlDirectAsync(
        MqttZeroEgressControlFrame frame,
        CancellationToken cancellationToken)
    {
        _controlBatch.Clear();
        _controlBatch.Add(frame);
        try
        {
            await RunControlBatchAsync(cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            _controlBatch.Clear();
        }
    }

    /// <summary>
    /// 入队控制。
    /// </summary>
    /// <param name="frame">帧。</param>
    private void EnqueueControl(MqttZeroEgressControlFrame frame)
    {
        ThrowIfStopping();
        if (_controlQueue.Count >= MaximumControlQueueLength)
        {
            InvalidOperationException exception = new(
                "The outbound control queue is full.");
            frame.Fail(exception);
            FailQueuedControls(exception);
            _faulted(exception);
            throw exception;
        }

        _controlQueue.Enqueue(frame);
        Volatile.Write(ref _controlSignaled, 1);
        Schedule();
    }

    /// <summary>
    /// 调度。
    /// </summary>
    private void Schedule()
    {
        if (IsStopping)
        {
            TryCompleteStop();
            return;
        }

        _scheduler.Signal(this);
    }

    /// <summary>
    /// 标记失败Queued控制。
    /// </summary>
    /// <param name="exception">异常。</param>
    private void FailQueuedControls(Exception exception)
    {
        while (_controlQueue.Count > 0)
        {
            MqttZeroEgressControlFrame frame = _controlQueue.Dequeue();
            frame.Fail(exception);
            frame.ReleaseIfActorOwned();
        }

        for (int index = 0; index < _controlBatch.Count; index++)
        {
            MqttZeroEgressControlFrame frame = _controlBatch[index];
            frame.Fail(exception);
            frame.ReleaseIfActorOwned();
        }

        _controlBatch.Clear();
    }

    /// <summary>
    /// 抛出IfStopping。
    /// </summary>
    private void ThrowIfStopping()
    {
        ObjectDisposedException.ThrowIf(
            IsStopping,
            this);
    }

    /// <summary>
    /// 尝试CompleteStop。
    /// </summary>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private bool TryCompleteStop()
    {
        if (!IsStopping ||
            Volatile.Read(ref _executing) != 0 ||
            Volatile.Read(ref _ready) != 0 ||
            Volatile.Read(ref _flushPending) != 0 ||
            _controlQueue.Count != 0)
        {
            return false;
        }

        _stateData.ReleaseStoppedMessages();
        Volatile.Write(
            ref _state,
            (int)MqttZeroSessionEgressState.Stopped);
        _stopped.TrySetResult();
        return true;
    }
}

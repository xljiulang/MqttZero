using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Clients;
using MqttZero.Server.Egress;
using MqttZero.Server.Retained;
using MqttZero.Server.Routing;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text;

namespace MqttZero.Server;

/// <summary>
/// MQTT 5 Broker 主体，按连接、会话、路由、投递与生命周期拆成多个分部文件。
/// </summary>
internal sealed partial class MqttZeroBroker
{
    /// <summary>
    /// 启动 Broker 与维护调度器。
    /// </summary>
    /// <param name="cancellationToken">A token that cancels startup.</param>
    /// <returns>A task representing startup.</returns>
    public async ValueTask StartAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (State == MqttZeroBrokerState.Running)
            {
                return;
            }

            if (State == MqttZeroBrokerState.Stopping)
            {
                throw new InvalidOperationException("The MQTTZero broker is stopping.");
            }

            int shardCount = MqttZeroShardCountResolver.Resolve(
                _options.EventLoopShardCount);
            _sessionShardMap = new MqttZeroSessionShardMap(
                shardCount,
                _arrayPool);
            _routeEpochs.ResetToEmpty();
            _sharedGroupCursors.PruneTo([]);
            int shardQueueCapacity = Math.Max(
                1024,
                _options.MaxMessageQueueLength / shardCount);
            MqttZeroShardSet shardSet = new(
                shardCount,
                shardQueueCapacity,
                _arrayPool,
                _fanoutDiagnostics,
                _timeProvider,
                _options.KeepAliveCheckInterval,
                ProcessTimerNodeAsync);
            MqttZeroRoutePlannerLanes? routePlannerLanes = null;
            MqttZeroRoutePlanBufferPool? fanoutPlanBuffers = null;
            try
            {
                routePlannerLanes = new MqttZeroRoutePlannerLanes(shardCount);
                fanoutPlanBuffers = new MqttZeroRoutePlanBufferPool(
                    shardCount);
                MqttZeroFanoutDispatcher fanoutDispatcher = new(
                    shardSet,
                    DeliverPlannedAsync,
                    HandleFanoutFailure,
                    _fanoutDiagnostics);
                _routePlannerLanes = routePlannerLanes;
                _fanoutPlanBuffers = fanoutPlanBuffers;
                _fanoutDispatcher = fanoutDispatcher;
                _shardSet = shardSet;
                await RestorePersistenceAsync(cancellationToken).ConfigureAwait(false);
                _connectionsDrained = CreateDrainSignal();
                Volatile.Write(ref _stopping, 0);
                Volatile.Write(ref _state, (int)MqttZeroBrokerState.Running);
            }
            catch
            {
                _fanoutDispatcher = null;
                _routePlannerLanes = null;
                _fanoutPlanBuffers = null;
                _shardSet = null;
                _sessionShardMap = null;
                routePlannerLanes?.Dispose();
                fanoutPlanBuffers?.Dispose();
                await shardSet.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <summary>
    /// 停止 Broker：停定时器、断开连接、排空分片并释放资源。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask StopAsync(CancellationToken cancellationToken = default)
    {
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (State is MqttZeroBrokerState.Stopped or MqttZeroBrokerState.Created)
            {
                return;
            }

            Volatile.Write(ref _stopping, 1);
            Volatile.Write(ref _state, (int)MqttZeroBrokerState.Stopping);
            await StopTimersAsync().ConfigureAwait(false);
            await CancelAcceptedConnectionsAsync().ConfigureAwait(false);
            await CloseActiveSessionsAsync(cancellationToken).ConfigureAwait(false);
            await WaitForConnectionDrainAsync(cancellationToken).ConfigureAwait(false);
            await DisposeSchedulingAsync(cancellationToken).ConfigureAwait(false);
            ReleaseRetainedAndSessions();
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <summary>
    /// 停止所有分片上的时间轮。
    /// </summary>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask StopTimersAsync()
    {
        MqttZeroShardSet? activeShards = Volatile.Read(ref _shardSet);
        if (activeShards != null)
        {
            await activeShards.StopTimersAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 取消所有已受理但尚未完成 CONNECT 的连接。
    /// </summary>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask CancelAcceptedConnectionsAsync()
    {
        CancellationTokenSource[] acceptedConnections;
        lock (_sessionGate)
        {
            acceptedConnections = _acceptedConnections.Values.ToArray();
        }

        foreach (CancellationTokenSource accepted in acceptedConnections)
        {
            try
            {
                await accepted.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    /// <summary>
    /// 停止每个会话的出站并关闭其连接。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask CloseActiveSessionsAsync(CancellationToken cancellationToken)
    {
        foreach (MqttZeroSessionState session in _sessions.Values)
        {
            MqttZeroBrokerClientConnection? connection = session.Connection;
            MqttZeroSessionEgress? egress = session.TakeEgress();
            if (egress != null)
            {
                connection?.Abort();
                await StopEgressAsync(egress).ConfigureAwait(false);
            }

            if (connection == null || connection.IsClosed)
            {
                continue;
            }

            try
            {
                await connection.CloseAsync(MqttReasonCode.ServerShuttingDown, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
            }
        }
    }

    /// <summary>
    /// 等待所有连接读循环退出；取消失败时强制断开再等待。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask WaitForConnectionDrainAsync(CancellationToken cancellationToken)
    {
        Task drained = _connectionsDrained.Task;
        if (Volatile.Read(ref _activeConnectionCount) <= 0)
        {
            return;
        }

        try
        {
            await drained.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            AbortConnectionsForShutdown();
            await WaitForConnectionsToDrainAsync(drained).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 排空分片、释放调度器与路由缓冲区。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask DisposeSchedulingAsync(CancellationToken cancellationToken)
    {
        MqttZeroShardSet? shardSet = _shardSet;
        if (shardSet != null)
        {
            foreach (MqttZeroSessionState session in _sessions.Values)
            {
                MqttZeroSessionEgress? egress = session.TakeEgress();
                await StopEgressAsync(egress).ConfigureAwait(false);
            }

            await shardSet.DisposeAsync().ConfigureAwait(false);
            _shardSet = null;
            // Fanout 和分片停止后不会再产生新的入队；同步释放停止窗口内落进队列的消息。
            foreach (MqttZeroSessionState session in _sessions.Values)
            {
                ReleaseSessionMessagesCore(session);
            }
        }

        _fanoutDispatcher = null;
        MqttZeroRoutePlanBufferPool? fanoutPlanBuffers = _fanoutPlanBuffers;
        _fanoutPlanBuffers = null;
        fanoutPlanBuffers?.Dispose();
        MqttZeroRoutePlannerLanes? routePlannerLanes = _routePlannerLanes;
        _routePlannerLanes = null;
        routePlannerLanes?.Dispose();
    }

    /// <summary>
    /// 释放保留消息、清空会话索引与路由快照，并把状态置为已停止。
    /// </summary>
    private void ReleaseRetainedAndSessions()
    {
        foreach (string topic in _retainedMessages.Keys)
        {
            MqttZeroRetainedMessage? removed = RemoveRetainedMessageCore(topic);
            removed?.Release();
        }

        _sessions.Clear();
        _sessionShardMap = null;
        _routeEpochs.ResetToEmpty();
        _sharedGroupCursors.PruneTo([]);
        Volatile.Write(ref _state, (int)MqttZeroBrokerState.Stopped);
    }

    /// <summary>
    /// 中止ConnectionsShutdown。
    /// </summary>
    private void AbortConnectionsForShutdown()
    {
        foreach (MqttZeroSessionState session in _sessions.Values)
        {
            session.Connection?.Abort();
        }
    }

    /// <summary>
    /// 等待ConnectionsTo排空。
    /// </summary>
    /// <param name="drained">对应的 drained。</param>
    /// <returns>表示异步操作的任务。</returns>
    private static async Task WaitForConnectionsToDrainAsync(Task drained)
    {
        try
        {
            await drained.WaitAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
        }
    }
}

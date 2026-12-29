using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Server.Observers;
using MqttZero.Protocol;
using MqttZero.Server.Clients;
using MqttZero.Server.Retained;
using MqttZero.Server.Routing;
using MqttZero.Server.Sessions;
using MqttZero.Server.Storage;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Egress;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text;

using MqttZero.Server.Memory;

namespace MqttZero.Server;

/// <summary>
/// MQTT 5 Broker 主体，按连接、会话、路由、投递与生命周期拆成多个分部文件。
/// </summary>
internal sealed partial class MqttZeroBroker : IMqttZeroBroker, IAsyncDisposable
{
    // Lock hierarchy: _lifecycleGate -> _routeMutationGate, and
    // _retainedMutationGate -> _retainedGate. _sessionGate and _retainedGate
    // are leaves. Every write to one PipeWriter must run through the owning
    // connection's write gate or on its session shard.
    private readonly object _sessionGate = new();
    private ArrayPool<byte> _arrayPool;
    private readonly IMqttZeroPublishInterceptor[] _publishInterceptors;
    private readonly IMqttZeroConnectionInterceptor[] _connectionInterceptors;
    private readonly IMqttZeroSubscribeInterceptor[] _subscribeInterceptors;
    private readonly IMqttZeroEnqueueInterceptor[] _enqueueInterceptors;
    private readonly IMqttZeroConnectionObserver[] _connectionObservers;
    private readonly IMqttZeroDeliveryObserver[] _deliveryObservers;
    private readonly IMqttZeroSessionStore _sessionStore;
    private readonly IMqttZeroMessageStore _messageStore;
    private readonly IMqttZeroRetainedMessageStore _retainedMessageStore;
    private readonly ConcurrentDictionary<string, MqttZeroRetainedMessage> _retainedMessages = new(StringComparer.Ordinal);
    private MqttZeroRetainedTopicTrie _retainedTopicTrie = MqttZeroRetainedTopicTrie.Empty;
    private readonly ConcurrentDictionary<string, MqttZeroSessionState> _sessions = new(StringComparer.Ordinal);
    private readonly MqttZeroSharedGroupCursors _sharedGroupCursors = new();
    private readonly Dictionary<MqttZeroSharedGroupKey, int> _sharedGroupReferences = [];
    private readonly ConcurrentDictionary<long, CancellationTokenSource> _acceptedConnections = new();
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
    private readonly SemaphoreSlim _retainedMutationGate = new(1, 1);
    private readonly SemaphoreSlim _routeMutationGate = new(1, 1);
    private readonly object _retainedGate = new();
    private readonly object _disposeGate = new();
    private MqttZeroFanoutDiagnostics _fanoutDiagnostics = new();
    private readonly MqttZeroRouteEpochManager _routeEpochs;
    private MqttZeroFanoutDispatcher? _fanoutDispatcher;
    private MqttZeroRoutePlanBufferPool? _fanoutPlanBuffers;
    private MqttZeroRoutePlannerLanes? _routePlannerLanes;
    private MqttZeroSessionShardMap? _sessionShardMap;
    private MqttZeroShardSet? _shardSet;
    private readonly MqttZeroOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<MqttZeroBroker> _logger;
    private TaskCompletionSource _connectionsDrained = CreateCompletedDrainSignal();
    private long _nextAcceptedConnectionId;
    private int _activeConnectionCount;
    private int _connectedClientCount;
    private int _disposed;
    private long _publishedWillCount;
    private long _retainedBytes;
    private int _stopping;
    private int _state;
    private long _nextMessageId;
    private long _nextOrderingOrdinal;
    private Task? _disposeTask;

    /// <summary>
    /// 获取下一个消息Id。
    /// </summary>
    /// <returns>计算得到的数值。</returns>
    internal long GetNextMessageId()
    {
        return Interlocked.Increment(ref _nextMessageId);
    }

    /// <summary>
    /// 获取诊断使用的下一个入站发布顺序编号。
    /// </summary>
    /// <returns>递增后的顺序编号。</returns>
    internal long GetNextOrderingOrdinal()
    {
        return Interlocked.Increment(ref _nextOrderingOrdinal);
    }

    /// <summary>
    /// 获取 Broker 配置。
    /// </summary>
    internal MqttZeroOptions Options
    {
        get
        {
            return _options;
        }
    }

    /// <summary>
    /// 获取 Broker 使用的时间提供者。
    /// </summary>
    internal TimeProvider BrokerTimeProvider
    {
        get
        {
            return _timeProvider;
        }
    }

    /// <summary>
    /// 获取 Broker 使用的缓冲区池。
    /// </summary>
    internal ArrayPool<byte> ArrayPool
    {
        get
        {
            return _arrayPool;
        }
    }

    /// <summary>
    /// 分配下一个已受理连接标识。
    /// </summary>
    /// <returns>递增后的连接标识。</returns>
    internal long NextAcceptedConnectionId()
    {
        return Interlocked.Increment(ref _nextAcceptedConnectionId);
    }

    /// <summary>
    /// 创建会话状态。
    /// </summary>
    /// <param name="clientId">客户端Id。</param>
    /// <returns>对应的结果。</returns>
    internal MqttZeroSessionState CreateSessionState(string clientId)
    {
        MqttZeroSessionState session = new(
            clientId,
            _options.MaxMessageQueueLength,
            SessionShardMap.GetShardId(clientId));
        if (_fanoutDiagnostics.Enabled)
        {
            session.OrderingDiagnostics =
                new MqttZeroOrderingDiagnostics(
                    $"session:{clientId}");
        }

        return session;
    }

    /// <summary>
    /// ShardSet 的值。
    /// </summary>
    private MqttZeroShardSet ShardSet
    {
        get
        {
            return Volatile.Read(ref _shardSet) ??
                throw new InvalidOperationException(
                    "The MQTTZero event loop shards are not running.");
        }
    }

    /// <summary>
    /// SessionShardMap 的值。
    /// </summary>
    private MqttZeroSessionShardMap SessionShardMap
    {
        get
        {
            return _sessionShardMap ??
                throw new InvalidOperationException(
                    "The session shard map is not initialized.");
        }
    }

    /// <summary>初始化 Broker 及其扩展管线。</summary>
    /// <param name="options">The broker options accessor.</param>
    /// <param name="timeProvider">The time provider.</param>
    /// <param name="logger">The broker logger.</param>
    /// <param name="publishInterceptors">The ordered publish interceptors.</param>
    /// <param name="connectionInterceptors">The ordered CONNECT interceptors.</param>
    /// <param name="subscribeInterceptors">The ordered subscribe interceptors.</param>
    /// <param name="enqueueInterceptors">The ordered enqueue interceptors.</param>
    /// <param name="connectionObservers">The ordered connection observers.</param>
    /// <param name="deliveryObservers">The ordered delivery observers.</param>
    /// <param name="sessionStore">The session persistence store.</param>
    /// <param name="messageStore">The message persistence store.</param>
    /// <param name="retainedMessageStore">The retained-message persistence store.</param>
    /// <param name="arrayPoolFactory">数组池工厂。</param>
    public MqttZeroBroker(
        IOptions<MqttZeroOptions> options,
        TimeProvider timeProvider,
        ILogger<MqttZeroBroker> logger,
        IEnumerable<IMqttZeroPublishInterceptor> publishInterceptors,
        IEnumerable<IMqttZeroConnectionInterceptor> connectionInterceptors,
        IEnumerable<IMqttZeroSubscribeInterceptor> subscribeInterceptors,
        IEnumerable<IMqttZeroEnqueueInterceptor> enqueueInterceptors,
        IEnumerable<IMqttZeroConnectionObserver> connectionObservers,
        IEnumerable<IMqttZeroDeliveryObserver> deliveryObservers,
        IMqttZeroSessionStore sessionStore,
        IMqttZeroMessageStore messageStore,
        IMqttZeroRetainedMessageStore retainedMessageStore,
        IMqttZeroArrayPoolFactory arrayPoolFactory)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(arrayPoolFactory);
        _options = options.Value ?? throw new ArgumentNullException(nameof(options));
        MqttZeroOptionsValidator.Validate(_options);
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        ArgumentNullException.ThrowIfNull(publishInterceptors);
        _arrayPool = arrayPoolFactory.Create() ??
            throw new InvalidOperationException(
                "The array pool factory returned null.");
        _publishInterceptors = publishInterceptors.ToArray();
        _connectionInterceptors = connectionInterceptors.ToArray();
        _subscribeInterceptors = subscribeInterceptors.ToArray();
        _enqueueInterceptors = enqueueInterceptors.ToArray();
        _connectionObservers = connectionObservers.ToArray();
        _deliveryObservers = deliveryObservers.ToArray();
        _sessionStore = sessionStore ?? throw new ArgumentNullException(nameof(sessionStore));
        _messageStore = messageStore ?? throw new ArgumentNullException(nameof(messageStore));
        _retainedMessageStore = retainedMessageStore ??
            throw new ArgumentNullException(nameof(retainedMessageStore));
        _routeEpochs = new MqttZeroRouteEpochManager(_sharedGroupCursors);
    }

    /// <summary>
    /// 创建。
    /// </summary>
    /// <param name="options">选项。</param>
    /// <param name="timeProvider">时间Provider。</param>
    /// <param name="publishInterceptors">发布Interceptors。</param>
    /// <param name="diagnostics">可选的诊断计数器；测试可注入启用实例。</param>
    /// <param name="deliveryObservers">可选的投递观察者；测试可注入。</param>
    /// <param name="arrayPool">可选的数组池；为空时使用共享实例。</param>
    /// <returns>对应的结果。</returns>
    internal static MqttZeroBroker Create(
        MqttZeroOptions options,
        TimeProvider timeProvider,
        IEnumerable<IMqttZeroPublishInterceptor>? publishInterceptors = null,
        MqttZeroFanoutDiagnostics? diagnostics = null,
        IEnumerable<IMqttZeroDeliveryObserver>? deliveryObservers = null,
        ArrayPool<byte>? arrayPool = null)
    {
        MqttZeroBroker broker = new(
            Microsoft.Extensions.Options.Options.Create(options),
            timeProvider,
            NullLogger<MqttZeroBroker>.Instance,
            publishInterceptors ?? [],
            [],
            [],
            [],
            [],
            deliveryObservers ?? [],
            new MqttZeroNoopSessionStore(),
            new MqttZeroNoopMessageStore(),
            new MqttZeroNoopRetainedMessageStore(),
            new MqttZeroDefaultArrayPoolFactory());
        broker._arrayPool = arrayPool ??
            MqttZeroDefaultArrayPoolFactory.DefaultPool;

        if (diagnostics != null)
        {
            broker._fanoutDiagnostics = diagnostics;
        }

        return broker;
    }

    /// <summary>
    /// 替换 Broker 使用的数组池；仅用于测试在启动前注入独立实例。
    /// </summary>
    /// <param name="pool">数组池。</param>
    internal void UseArrayPool(ArrayPool<byte> pool)
    {
        ArgumentNullException.ThrowIfNull(pool);
        _arrayPool = pool;
    }

    /// <summary>
    /// 获取 Broker 当前的运行状态。
    /// </summary>
    public MqttZeroBrokerState State
    {
        get
        {
            return (MqttZeroBrokerState)Volatile.Read(ref _state);
        }
    }

    /// <summary>
    /// 获取已受理的活跃传输连接数。
    /// </summary>
    public int ActiveConnectionCount
    {
        get
        {
            return Volatile.Read(ref _activeConnectionCount);
        }
    }

    /// <summary>
    /// 获取已连接的 MQTT 客户端数量。
    /// </summary>
    public int ConnectedClientCount
    {
        get
        {
            return Volatile.Read(ref _connectedClientCount);
        }
    }

    /// <summary>
    /// 获取 Broker 创建以来已发布的遗嘱消息数量。
    /// </summary>
    public long PublishedWillCount
    {
        get
        {
            return Volatile.Read(ref _publishedWillCount);
        }
    }

    /// <summary>
    /// ShardCount 的值。
    /// </summary>
    internal int ShardCount
    {
        get
        {
            return Volatile.Read(ref _shardSet)?.Count ?? 0;
        }
    }

    /// <summary>
    /// Shards 的值。
    /// </summary>
    internal MqttZeroShardSet? Shards
    {
        get
        {
            return Volatile.Read(ref _shardSet);
        }
    }

    /// <summary>
    /// RouteEpoch 的值。
    /// </summary>
    internal MqttZeroRouteEpoch RouteEpoch
    {
        get
        {
            return _routeEpochs.Current;
        }
    }

    /// <summary>
    /// RetainedTopicTrieForTest 的值。
    /// </summary>
    internal MqttZeroRetainedTopicTrie RetainedTopicTrieForTest
    {
        get
        {
            return Volatile.Read(ref _retainedTopicTrie);
        }
    }

    /// <summary>
    /// 获取Fanout诊断Test。
    /// </summary>
    internal MqttZeroFanoutDiagnosticsSnapshot
        GetFanoutDiagnosticsForTest()
    {
        return _fanoutDiagnostics.GetSnapshot();
    }

    /// <summary>
    /// 重置Fanout诊断Test。
    /// </summary>
    internal void ResetFanoutDiagnosticsForTest()
    {
        _fanoutDiagnostics.Reset();
    }

    /// <summary>
    /// 获取内存快照Test。
    /// </summary>
    /// <returns>对应的结果。</returns>
    internal MqttZeroBrokerMemorySnapshot GetMemorySnapshotForTest()
    {
        MqttZeroRoutePlanBufferPoolSnapshot routePlans =
            _fanoutPlanBuffers?.GetSnapshot() ??
            new MqttZeroRoutePlanBufferPoolSnapshot(0, 0, 0);
        MqttZeroObjectPoolSnapshot objectPools = new(
            MqttZeroMessageLease.PoolCountForTest,
            MqttZeroQueuedMessage.PoolCountForTest,
            MqttZeroPublishContext.PoolCountForTest,
            MqttZeroInboundPublishOperation.PoolCountForTest,
            MqttZeroInboundShardWork.PoolCountForTest,
            MqttZeroFanoutOperation.PoolCountForTest,
            MqttZeroFanoutBatchWork.PoolCountForTest,
            MqttZeroFanoutScheduledBatch.PoolCountForTest,
            MqttZeroAcknowledgementOperation.PoolCountForTest,
            MqttZeroAcknowledgementShardWork.PoolCountForTest,
            MqttZero.Server.Egress.MqttZeroControlPostWork.PoolCountForTest);
        return new MqttZeroBrokerMemorySnapshot(
            routePlans.AvailableCount,
            routePlans.InUseCount,
            routePlans.RetainedBytes,
            _sharedGroupCursors.Count,
            objectPools,
            Volatile.Read(ref _shardSet)?.PendingTimerCount ?? 0);
    }

    /// <summary>
    /// 停止 Broker 并释放池化资源。
    /// </summary>
    /// <returns>A task representing disposal.</returns>
    public ValueTask DisposeAsync()
    {
        Task disposeTask;
        lock (_disposeGate)
        {
            _disposeTask ??= DisposeCoreAsync().AsTask();
            disposeTask = _disposeTask;
        }

        return new ValueTask(disposeTask);
    }

    /// <summary>
    /// 执行只运行一次的 Broker 停机和资源释放。
    /// </summary>
    /// <returns>表示异步释放的任务。</returns>
    private async ValueTask DisposeCoreAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            await StopAsync().ConfigureAwait(false);
            _fanoutDiagnostics.Dispose();
            _fanoutPlanBuffers?.Dispose();
            _routePlannerLanes?.Dispose();
            _routeMutationGate.Dispose();
        }
        catch
        {
            Volatile.Write(ref _disposed, 0);
            throw;
        }
    }

    /// <summary>
    /// 创建排空Signal。
    /// </summary>
    /// <returns>对应的结果。</returns>
    private static TaskCompletionSource CreateDrainSignal()
    {
        return new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>
    /// 创建Completed排空Signal。
    /// </summary>
    /// <returns>对应的结果。</returns>
    private static TaskCompletionSource CreateCompletedDrainSignal()
    {
        TaskCompletionSource signal = CreateDrainSignal();
        signal.SetResult();
        return signal;
    }
}

using MqttZero.Client.Registration;
using MqttZero.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.ExceptionServices;

namespace MqttZero.Client;

/// <summary>
/// 默认的 MQTT 客户端实现。
/// </summary>
internal sealed class MqttZeroClient : IMqttZeroClient
{
    private readonly string _name;
    private readonly string _clientId;
    private readonly Uri _endPoint;
    private readonly MqttZeroClientOptions _options;
    private readonly AsyncServiceScope _dependencyScope;
    private readonly IMqttZeroClientTransport _transport;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IReadOnlyList<MqttZeroClientMessageHandlerRegistration> _handlers;
    private readonly IReadOnlyList<IMqttZeroClientConnectionObserver> _connectionObservers;
    private readonly MqttZeroClientSubscriptionRegistry _subscriptions;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;
    private readonly ArrayPool<byte> _arrayPool;
    private readonly MqttZeroClientDiagnostics _diagnostics = new();
    private readonly MqttZeroClientProtocolSession _session = new();
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);
    private readonly object _disposeGate = new();
    private readonly object _operationGate = new();
    private MqttZeroClientConnection? _connection;
    private Task? _monitorTask;
    private Task? _disposeTask;
    private MqttZeroClientConnectResult? _connectResult;
    private TaskCompletionSource? _operationsDrained;
    private int _activeOperations;
    private bool _operationsClosed;
    private int _state;
    private int _disposed;

    /// <summary>
    /// 初始化客户端的内部构造函数。
    /// </summary>
    /// <param name="name">客户端名称。</param>
    /// <param name="options">客户端配置。</param>
    /// <param name="transport">传输。</param>
    /// <param name="dependencyScope">依赖作用域。</param>
    /// <param name="scopeFactory">作用域工厂。</param>
    /// <param name="handlers">消息处理器。</param>
    /// <param name="connectionObservers">连接观察者。</param>
    /// <param name="logger">日志。</param>
    /// <param name="timeProvider">时间提供者。</param>
    /// <param name="arrayPool">数组池。</param>
    internal MqttZeroClient(
        string name,
        MqttZeroClientOptions options,
        IMqttZeroClientTransport transport,
        AsyncServiceScope dependencyScope,
        IServiceScopeFactory scopeFactory,
        IReadOnlyList<MqttZeroClientMessageHandlerRegistration> handlers,
        IReadOnlyList<IMqttZeroClientConnectionObserver> connectionObservers,
        ILogger<MqttZeroClient> logger,
        TimeProvider timeProvider,
        ArrayPool<byte> arrayPool)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(arrayPool);
        MqttZeroClientOptionsValidator.Validate(options);
        _name = name;
        _options = options;
        _dependencyScope = dependencyScope;
        _endPoint = options.EndPoint ??
            throw new ArgumentException(
                "MqttZeroClientOptions.EndPoint is required.",
                nameof(options));
        _transport = transport;
        _scopeFactory = scopeFactory;
        _handlers = handlers;
        _connectionObservers = connectionObservers;
        _subscriptions = new MqttZeroClientSubscriptionRegistry(handlers);
        _logger = logger;
        _timeProvider = timeProvider;
        _arrayPool = arrayPool;
        _clientId = options.ClientId ?? $"mqttzero-{Guid.NewGuid():N}";
    }

    /// <summary>
    /// 获取客户端使用的数组池。
    /// </summary>
    internal ArrayPool<byte> ArrayPool
    {
        get
        {
            return _arrayPool;
        }
    }

    /// <summary>
    /// 获取客户端配置。
    /// </summary>
    internal MqttZeroClientOptions Options
    {
        get
        {
            return _options;
        }
    }

    /// <inheritdoc />
    public string Name
    {
        get
        {
            return _name;
        }
    }

    /// <inheritdoc />
    public string ClientId
    {
        get
        {
            return _clientId;
        }
    }

    /// <inheritdoc />
    public MqttZeroClientState State
    {
        get
        {
            return (MqttZeroClientState)Volatile.Read(ref _state);
        }
    }

    /// <inheritdoc />
    public uint MaximumPacketSize
    {
        get
        {
            return _options.MaximumPacketSize;
        }
    }

    /// <inheritdoc />
    public bool SessionPresent
    {
        get
        {
            return Volatile.Read(ref _connection)?.SessionPresent ?? false;
        }
    }

    /// <inheritdoc />
    public MqttZeroTransportKind TransportKind
    {
        get
        {
            return _endPoint.Scheme.ToLowerInvariant() switch
            {
                "mqtt" => MqttZeroTransportKind.Tcp,
                "mqtts" => MqttZeroTransportKind.TcpTls,
                "ws" => MqttZeroTransportKind.WebSocket,
                "wss" => MqttZeroTransportKind.WebSocketTls,
                _ => MqttZeroTransportKind.Custom
            };
        }
    }

    /// <summary>
    /// 获取 Broker 协商后的出站报文上限。
    /// </summary>
    internal uint MaximumOutboundPacketSize
    {
        get
        {
            return Volatile.Read(ref _connection)?.MaximumOutboundPacketSize ??
                uint.MaxValue;
        }
    }

    /// <inheritdoc />
    public async ValueTask<MqttZeroClientConnectResult> ConnectAsync(
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        MqttZeroClientConnectedContext? connectedContext = null;
        MqttZeroClientConnectResult? connectResult = null;
        await _lifecycleLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            if (State == MqttZeroClientState.Connected)
            {
                return _connectResult ??
                    throw new MqttZeroClientException(
                        "The connected MQTT client has no connection result.");
            }

            _connectResult = null;
            SetState(MqttZeroClientState.Connecting);
            MqttZeroClientConnection? connection = null;
            try
            {
                _session.ResetState(new MqttZeroClientException(
                    "A new MQTT connection replaced the previous local session."));
                _subscriptions.ClearActive();
                using (CancellationTokenSource connectTimeout =
                    CancellationTokenSource.CreateLinkedTokenSource(
                        cancellationToken))
                {
                    connectTimeout.CancelAfter(_options.ConnectTimeout);
                    try
                    {
                        connection = await CreateConnectionAsync(connectTimeout.Token)
                            .ConfigureAwait(false);
                        connectResult = await connection
                            .ConnectAsync(connectTimeout.Token)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException exception)
                        when (!cancellationToken.IsCancellationRequested &&
                            connectTimeout.IsCancellationRequested)
                    {
                        throw new MqttZeroClientConnectException(
                            $"Timed out connecting MQTT client '{_name}'.",
                            exception);
                    }
                }

                await SubscribeDesiredAsync(connection, cancellationToken)
                    .ConfigureAwait(false);

                Volatile.Write(ref _connection, connection);
                _connectResult = connectResult;
                OpenOperations();
                SetState(MqttZeroClientState.Connected);
                connectedContext = CreateConnectedContext(connection);
                connection = null;
            }
            catch (Exception exception)
            {
                _session.ResetState(exception);
                _subscriptions.ClearActive();
                SetState(MqttZeroClientState.Disconnected);
                if (connection != null)
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                }

                throw;
            }
        }
        finally
        {
            _lifecycleLock.Release();
        }

        TaskCompletionSource connectedNotifications =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        await _lifecycleLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            MqttZeroClientConnection? connection = Volatile.Read(ref _connection);
            if (connection != null &&
                State == MqttZeroClientState.Connected)
            {
                _monitorTask = MonitorConnectionAsync(
                    connection,
                    connectedNotifications.Task);
            }
        }
        finally
        {
            _lifecycleLock.Release();
        }

        try
        {
            await NotifyConnectedAsync(connectedContext, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            connectedNotifications.TrySetResult();
        }

        return connectResult ??
            throw new MqttZeroClientException(
                "The MQTT connection did not produce a result.");
    }

    /// <inheritdoc />
    public async ValueTask DisconnectAsync(
        MqttZeroClientDisconnectOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        MqttZeroClientDisconnectedContext? disconnectedContext = null;
        Exception? propagatedFailure = null;
        await _lifecycleLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            CloseOperations();
            MqttZeroClientConnection? connection =
                Interlocked.Exchange(ref _connection, null);
            if (connection == null)
            {
                SetState(MqttZeroClientState.Disconnected);
                OpenOperations();
                return;
            }

            SetState(MqttZeroClientState.Disconnected);
            bool graceful = false;
            Exception? failure = null;
            try
            {
                await connection.DisconnectAsync(
                    options ?? new MqttZeroClientDisconnectOptions(),
                    cancellationToken).ConfigureAwait(false);
                graceful = true;
            }
            catch (Exception exception) when (exception is not OutOfMemoryException)
            {
                failure = exception;
                propagatedFailure = exception;
            }

            connection.Close("the client closed the connection");
            CompleteDisconnected(failure);
            await WaitForOperationsAsync().ConfigureAwait(false);
            await DisposeConnectionAsync(connection).ConfigureAwait(false);
            await AwaitMonitorAsync().ConfigureAwait(false);
            disconnectedContext = CreateDisconnectedContext(
                connection,
                graceful,
                failure);
            CompleteDisconnected(failure);
        }
        finally
        {
            _lifecycleLock.Release();
            if (Volatile.Read(ref _disposed) == 0)
            {
                OpenOperations();
            }
        }

        await NotifyDisconnectedAsync(disconnectedContext, cancellationToken)
            .ConfigureAwait(false);
        if (propagatedFailure != null)
        {
            ExceptionDispatchInfo.Capture(propagatedFailure).Throw();
        }
    }

    /// <inheritdoc />
    public async ValueTask<MqttZeroClientPublishResult> PublishAsync(
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(message);
        EnterOperation();
        try
        {
            MqttZeroClientConnection connection = GetConnection();
            return await connection.PublishAsync(message, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            ExitOperation();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<MqttZeroSubscriptionResult>> SubscribeAsync(
        IReadOnlyList<MqttZeroClientSubscriptionOptions> subscriptions,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(subscriptions);
        foreach (MqttZeroClientSubscriptionOptions subscription in subscriptions)
        {
            MqttZeroProtocolValidator.ValidateSubscriptionOptions(
                subscription.TopicFilter,
                subscription.NoLocal,
                nameof(subscription));
        }

        EnterOperation();
        try
        {
            MqttZeroClientConnection connection = GetConnection();
            IReadOnlyList<MqttZeroSubscriptionResult> result = await connection
                .SubscribeAsync(subscriptions, cancellationToken)
                .ConfigureAwait(false);
            _subscriptions.ApplySubscribeResults(subscriptions, result);
            return result;
        }
        finally
        {
            ExitOperation();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<MqttZeroUnsubscriptionResult>>
        UnsubscribeAsync(
        IReadOnlyList<MqttZeroTopicFilter> topicFilters,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(topicFilters);
        EnterOperation();
        try
        {
            MqttZeroClientConnection connection = GetConnection();
            IReadOnlyList<MqttZeroUnsubscriptionResult> results =
                await connection.UnsubscribeAsync(topicFilters, cancellationToken)
                    .ConfigureAwait(false);
            _subscriptions.ApplyUnsubscribeResults(results);
            return results;
        }
        finally
        {
            ExitOperation();
        }
    }

    /// <inheritdoc />
    public async ValueTask PingAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        EnterOperation();
        try
        {
            MqttZeroClientConnection connection = GetConnection();
            await connection.PingAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            ExitOperation();
        }
    }

    /// <inheritdoc />
    public MqttZeroClientDiagnosticsSnapshot GetDiagnostics()
    {
        return _diagnostics.Snapshot(
            State,
            _session.InflightCount);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Task disposeTask;
        lock (_disposeGate)
        {
            _disposeTask ??= DisposeCoreAsync();
            disposeTask = _disposeTask;
        }

        return new ValueTask(disposeTask);
    }

    /// <summary>
    /// 执行一次客户端释放。
    /// </summary>
    private async Task DisposeCoreAsync()
    {
        Interlocked.Exchange(ref _disposed, 1);
        CloseOperations();
        await _lifecycleLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        MqttZeroClientConnection? connection = null;
        MqttZeroClientDisconnectedContext? disconnectedContext = null;
        try
        {
            connection = Interlocked.Exchange(ref _connection, null);
            SetState(MqttZeroClientState.Disconnected);
            if (connection != null)
            {
                Exception? failure = null;
                bool graceful = false;
                try
                {
                    await connection
                        .DisconnectAsync(
                            new MqttZeroClientDisconnectOptions(),
                            CancellationToken.None)
                        .ConfigureAwait(false);
                    graceful = true;
                }
                catch (Exception exception) when (exception is not OutOfMemoryException)
                {
                    failure = exception;
                }

                connection.Close("the client closed the connection");
                CompleteDisconnected(failure);
                await WaitForOperationsAsync().ConfigureAwait(false);
                await DisposeConnectionAsync(connection).ConfigureAwait(false);
                disconnectedContext = CreateDisconnectedContext(
                    connection,
                    graceful,
                    failure);
                CompleteDisconnected(failure);
            }

            await AwaitMonitorAsync().ConfigureAwait(false);
        }
        finally
        {
            _lifecycleLock.Release();
        }

        await NotifyDisconnectedAsync(
            disconnectedContext,
            CancellationToken.None).ConfigureAwait(false);
        await _dependencyScope.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// 建立连接前重新订阅期望过滤器。
    /// </summary>
    private async ValueTask SubscribeDesiredAsync(
        MqttZeroClientConnection connection,
        CancellationToken cancellationToken)
    {
        MqttZeroClientSubscriptionOptions[] subscriptions =
            _subscriptions.SnapshotDesired();
        if (subscriptions.Length == 0)
        {
            return;
        }

        IReadOnlyList<MqttZeroSubscriptionResult> result = await connection
            .SubscribeAsync(subscriptions, cancellationToken)
            .ConfigureAwait(false);
        MqttZeroSubscriptionResult? rejected = result
            .Cast<MqttZeroSubscriptionResult?>()
            .FirstOrDefault(static reason => reason?.Succeeded == false);
        if (rejected.HasValue)
        {
            throw new MqttZeroClientException(
                $"The broker rejected subscription '{rejected.Value.TopicFilter}' with reason code {rejected.Value.ReasonCode}.");
        }

        _subscriptions.ClearActive();
        _subscriptions.ApplySubscribeResults(subscriptions, result);
    }

    /// <summary>
    /// 监视当前连接结束。
    /// </summary>
    private async Task MonitorConnectionAsync(
        MqttZeroClientConnection connection,
        Task connectedNotifications)
    {
        await connection.Completion.ConfigureAwait(false);
        if (Interlocked.CompareExchange(
                ref _connection,
                null,
                connection) != connection)
        {
            return;
        }

        SetState(MqttZeroClientState.Disconnected);
        CloseOperations();
        _subscriptions.ClearActive();
        Exception exception = connection.CloseException ??
            new MqttZeroClientException(
                connection.CloseReason ?? "The MQTT connection closed.");
        CompleteDisconnected(exception);
        await WaitForOperationsAsync().ConfigureAwait(false);
        await DisposeConnectionAsync(connection).ConfigureAwait(false);
        await connectedNotifications.ConfigureAwait(false);
        await NotifyDisconnectedAsync(CreateDisconnectedContext(
            connection,
            graceful: false,
            exception),
            CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// 创建当前客户端的一条连接。
    /// </summary>
    private async ValueTask<MqttZeroClientConnection> CreateConnectionAsync(
        CancellationToken cancellationToken)
    {
        IDuplexPipe pipe = await _transport.ConnectAsync(
            new MqttZeroClientTransportContext
            {
                EndPoint = _endPoint,
                ProtocolVersion = _options.ProtocolVersion,
                Tls = _options.Tls,
                ConfigureWebSocket = _options.ConfigureWebSocket
            },
            cancellationToken).ConfigureAwait(false);
        return new MqttZeroClientConnection(
            this,
            _name,
            _clientId,
            _session,
            _options,
            pipe,
            _scopeFactory,
            _handlers,
            _logger,
            _diagnostics,
            _timeProvider,
            _arrayPool);
    }

    /// <summary>
    /// 获取已连接连接。
    /// </summary>
    private MqttZeroClientConnection GetConnection()
    {
        return Volatile.Read(ref _connection) ??
            throw new MqttZeroClientException(
                $"The MQTT client '{_name}' is not connected.");
    }

    /// <summary>
    /// 清理会话并通知断线。
    /// </summary>
    private void CompleteDisconnected(Exception? exception)
    {
        _subscriptions.ClearActive();
        _session.ResetState(exception ?? new MqttZeroClientException(
            $"The MQTT client '{_name}' disconnected."));
        SetState(MqttZeroClientState.Disconnected);
    }

    /// <summary>
    /// 释放连接。
    /// </summary>
    private static async ValueTask DisposeConnectionAsync(
        MqttZeroClientConnection connection)
    {
        try
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
        }
    }

    /// <summary>
    /// 等待连接监视任务结束。
    /// </summary>
    private async ValueTask AwaitMonitorAsync()
    {
        Task? monitor = _monitorTask;
        _monitorTask = null;
        if (monitor != null)
        {
            try
            {
                await monitor.ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is not OutOfMemoryException)
            {
            }
        }
    }

    /// <summary>
    /// 创建连接建立上下文。
    /// </summary>
    private MqttZeroClientConnectedContext CreateConnectedContext(
        MqttZeroClientConnection connection)
    {
        return new MqttZeroClientConnectedContext
        {
            Client = this,
            EndPoint = _endPoint,
            ProtocolVersion = _options.ProtocolVersion,
            SessionPresent = connection.SessionPresent
        };
    }

    /// <summary>
    /// 创建连接断开上下文。
    /// </summary>
    private MqttZeroClientDisconnectedContext CreateDisconnectedContext(
        MqttZeroClientConnection connection,
        bool graceful,
        Exception? exception)
    {
        return new MqttZeroClientDisconnectedContext
        {
            Client = this,
            EndPoint = _endPoint,
            ProtocolVersion = _options.ProtocolVersion,
            SessionPresent = connection.SessionPresent,
            WasGraceful = graceful,
            Exception = exception
        };
    }

    /// <summary>
    /// 通知连接已建立。
    /// </summary>
    private async ValueTask NotifyConnectedAsync(
        MqttZeroClientConnectedContext? context,
        CancellationToken cancellationToken)
    {
        if (context == null)
        {
            return;
        }

        foreach (IMqttZeroClientConnectionObserver observer in _connectionObservers)
        {
            try
            {
                await observer.OnConnectedAsync(
                    context,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
                when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (Exception exception) when (exception is not OutOfMemoryException)
            {
                _diagnostics.OnError(exception.Message);
                MqttZeroClientLogging.ConnectionObserverFailed(
                    _logger,
                    exception);
            }
        }
    }

    /// <summary>
    /// 通知连接已断开。
    /// </summary>
    private async ValueTask NotifyDisconnectedAsync(
        MqttZeroClientDisconnectedContext? context,
        CancellationToken cancellationToken)
    {
        if (context == null)
        {
            return;
        }

        foreach (IMqttZeroClientConnectionObserver observer in _connectionObservers)
        {
            try
            {
                await observer.OnDisconnectedAsync(
                    context,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
                when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (Exception exception) when (exception is not OutOfMemoryException)
            {
                _diagnostics.OnError(exception.Message);
                MqttZeroClientLogging.ConnectionObserverFailed(
                    _logger,
                    exception);
            }
        }
    }

    /// <summary>
    /// 校验一条订阅请求。
    /// </summary>
    /// <summary>
    /// 更新连接状态。
    /// </summary>
    private void SetState(MqttZeroClientState state)
    {
        Volatile.Write(ref _state, (int)state);
    }

    /// <summary>
    /// 开始一次客户端操作。
    /// </summary>
    private void EnterOperation()
    {
        lock (_operationGate)
        {
            ThrowIfDisposed();
            if (_operationsClosed)
            {
                throw new MqttZeroClientException(
                    $"The MQTT client '{_name}' is disconnecting.");
            }

            _activeOperations++;
        }
    }

    /// <summary>
    /// 结束一次客户端操作。
    /// </summary>
    private void ExitOperation()
    {
        lock (_operationGate)
        {
            _activeOperations--;
            if (_activeOperations == 0)
            {
                _operationsDrained?.TrySetResult();
            }
        }
    }

    /// <summary>
    /// 阻止新的公开操作进入。
    /// </summary>
    private void CloseOperations()
    {
        lock (_operationGate)
        {
            _operationsClosed = true;
            if (_activeOperations == 0)
            {
                _operationsDrained ??= new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                _operationsDrained.TrySetResult();
            }
            else
            {
                _operationsDrained ??= new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }
    }

    /// <summary>
    /// 允许公开操作进入。
    /// </summary>
    private void OpenOperations()
    {
        lock (_operationGate)
        {
            if (_activeOperations == 0)
            {
                _operationsDrained = null;
            }

            _operationsClosed = false;
        }
    }

    /// <summary>
    /// 等待已进入的操作退出。
    /// </summary>
    private async ValueTask WaitForOperationsAsync()
    {
        Task drainedTask;
        lock (_operationGate)
        {
            if (_activeOperations == 0)
            {
                return;
            }

            _operationsDrained ??= new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously);
            drainedTask = _operationsDrained.Task;
        }

        await drainedTask.ConfigureAwait(false);
    }

    /// <summary>
    /// 拒绝已释放客户端的操作。
    /// </summary>
    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
    }
}

using MqttZero.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Buffers;
using System.IO.Pipelines;
using System.Text;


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
    private readonly IMqttZeroClientTransport _transport;
    private readonly IReadOnlyList<MqttZeroClientHandlerRegistration> _handlers;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IReadOnlyList<IMqttZeroClientPublishInterceptor> _publishInterceptors;
    private readonly IReadOnlyList<IMqttZeroClientConnectionInterceptor> _connectionInterceptors;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;
    private readonly MqttZeroClientDiagnostics _diagnostics = new();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly SemaphoreSlim _connectLock = new(1, 1);
    private readonly object _startGate = new();
    private readonly Dictionary<string, MqttZeroClientSubscription> _subscriptions = new(StringComparer.Ordinal);
    private readonly MqttZeroClientSession _session = new();
    private MqttZeroClientConnection? _connection;
    private Task? _runTask;
    private int _state;
    private bool _disposed;

    /// <summary>
    /// 初始化客户端的内部构造函数。
    /// </summary>
    internal MqttZeroClient(
        string name,
        IOptions<MqttZeroClientOptions> options,
        IMqttZeroClientTransport transport,
        IServiceScopeFactory scopeFactory,
        IReadOnlyList<MqttZeroClientHandlerRegistration> handlers,
        IReadOnlyList<IMqttZeroClientPublishInterceptor> publishInterceptors,
        IReadOnlyList<IMqttZeroClientConnectionInterceptor> connectionInterceptors,
        ILogger<MqttZeroClient> logger,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(options);
        MqttZeroClientOptions value = options.Value ??
            throw new ArgumentException(
                "MqttZeroClientOptions value is required.",
                nameof(options));
        MqttZeroClientOptionsValidator.Validate(value);
        _name = name;
        _options = value;
        _endPoint = value.EndPoint ??
            throw new ArgumentException(
                "MqttZeroClientOptions.EndPoint is required.",
                nameof(options));
        _transport = transport;
        _handlers = handlers;
        _scopeFactory = scopeFactory;
        _publishInterceptors = publishInterceptors;
        _connectionInterceptors = connectionInterceptors;
        _logger = logger;
        _timeProvider = timeProvider;
        _clientId = value.ClientId ?? $"mqttzero-{Guid.NewGuid():N}";
        foreach (MqttZeroClientHandlerRegistration registration in handlers)
        {
            _subscriptions.TryAdd(
                registration.Subscription.TopicFilter,
                registration.Subscription);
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

    /// <summary>
    /// 获取客户端接受的最大报文字节数。
    /// </summary>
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
            return _connection?.SessionPresent ?? false;
        }
    }

    /// <inheritdoc />
    public MqttZeroClientTransportKind TransportKind
    {
        get
        {
            return _endPoint.Scheme.ToLowerInvariant() switch
            {
                "mqtt" => MqttZeroClientTransportKind.Tcp,
                "mqtts" => MqttZeroClientTransportKind.Tls,
                "ws" => MqttZeroClientTransportKind.WebSocket,
                "wss" => MqttZeroClientTransportKind.WebSocketTls,
                _ => MqttZeroClientTransportKind.Custom
            };
        }
    }

    /// <inheritdoc />
    public async ValueTask ConnectAsync(CancellationToken cancellationToken = default)
    {
        await _connectLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (State == MqttZeroClientState.Connected)
            {
                return;
            }

            await ConnectOnceAsync(cancellationToken).ConfigureAwait(false);
            StartWatcher();
        }
        finally
        {
            _connectLock.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisconnectAsync(
        MqttZeroClientDisconnectOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        await StopAsync(options ?? new MqttZeroClientDisconnectOptions(), cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<MqttZeroClientPublishResult> PublishAsync(
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        MqttZeroClientConnection connection = _connection ??
            throw new MqttZeroClientException(
                $"The MQTT client '{_name}' is not connected.");
        MqttZeroPublishMessage effective = message;
        if (_publishInterceptors.Count > 0)
        {
            MqttZeroClientPublishContext context = new()
            {
                Message = message,
                ClientName = _name
            };
            foreach (IMqttZeroClientPublishInterceptor interceptor in _publishInterceptors)
            {
                MqttZeroClientInterceptionResult result = await interceptor
                    .InterceptAsync(context, cancellationToken)
                    .ConfigureAwait(false);
                if (result.IsRejected)
                {
                    throw new MqttZeroClientException(
                        $"The publish was rejected by '{interceptor.GetType().Name}': {result.ReasonString ?? result.ReasonCode.ToString()}.");
                }
            }

            effective = context.Message;
        }

        return await connection.PublishAsync(effective, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<MqttZeroClientSubscribeResult> SubscribeAsync(
        IReadOnlyList<MqttZeroClientSubscription> subscriptions,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(subscriptions);
        foreach (MqttZeroClientSubscription subscription in subscriptions)
        {
            ValidateSubscription(subscription);
        }

        MqttZeroClientConnection connection = _connection ??
            throw new MqttZeroClientException(
                $"The MQTT client '{_name}' is not connected.");
        MqttZeroClientSubscribeResult result = await connection
            .SubscribeAsync(subscriptions, cancellationToken)
            .ConfigureAwait(false);
        foreach (MqttZeroClientSubscription subscription in subscriptions)
        {
            _subscriptions[subscription.TopicFilter] = subscription;
        }

        return result;
    }

    /// <inheritdoc />
    public async ValueTask UnsubscribeAsync(
        IReadOnlyList<string> topicFilters,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(topicFilters);
        MqttZeroClientConnection connection = _connection ??
            throw new MqttZeroClientException(
                $"The MQTT client '{_name}' is not connected.");
        await connection.UnsubscribeAsync(topicFilters, cancellationToken)
            .ConfigureAwait(false);
        foreach (string topicFilter in topicFilters)
        {
            _subscriptions.Remove(topicFilter);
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
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        await StopAsync(new MqttZeroClientDisconnectOptions(), CancellationToken.None)
            .ConfigureAwait(false);
        _lifetime.Dispose();
        _connectLock.Dispose();
    }

    /// <summary>
    /// 宿主启动时调用：按配置自动连接。
    /// </summary>
    internal void Start()
    {
        if (!_options.ConnectOnStart)
        {
            return;
        }

        lock (_startGate)
        {
            _runTask ??= Task.Run(RunAsync);
        }
    }

    /// <summary>
    /// 宿主停止时调用：发送 DISCONNECT 并释放连接。
    /// </summary>
    /// <param name="options">断开参数。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal async ValueTask StopAsync(
        MqttZeroClientDisconnectOptions options,
        CancellationToken cancellationToken)
    {
        _lifetime.Cancel();
        MqttZeroClientConnection? connection = Interlocked.Exchange(ref _connection, null);
        if (connection != null)
        {
            try
            {
                await connection.DisconnectAsync(options, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is not OutOfMemoryException)
            {
                _diagnostics.OnError(exception.Message);
            }

            await connection.DisposeAsync().ConfigureAwait(false);
        }

        _session.FailAll(new MqttZeroClientException(
            $"The MQTT client '{_name}' stopped before the acknowledgement arrived."));
        SetState(MqttZeroClientState.Stopped);
    }

    /// <summary>
    /// 校验一条订阅请求。
    /// </summary>
    /// <param name="subscription">订阅请求。</param>
    private static void ValidateSubscription(MqttZeroClientSubscription subscription)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        ReadOnlySequence<byte> filter =
            new(Encoding.UTF8.GetBytes(subscription.TopicFilter));
        if (!MqttZeroProtocolValidator.IsValidTopicFilter(filter) ||
            MqttZeroTopicFilter.Normalize(subscription.TopicFilter).Length == 0)
        {
            throw new ArgumentException(
                $"The topic filter '{subscription.TopicFilter}' is not a valid MQTT filter.",
                nameof(subscription));
        }

        if (subscription.NoLocal &&
            MqttZeroTopicFilter.IsShared(subscription.TopicFilter))
        {
            throw new ArgumentException(
                "A shared subscription cannot set NoLocal.",
                nameof(subscription));
        }
    }

    /// <summary>
    /// 启动并维持连接，失败时按退避重试。
    /// </summary>
    private async Task RunAsync()
    {
        TimeSpan delay = _options.Reconnect.InitialDelay;
        bool connected = false;
        while (!_lifetime.IsCancellationRequested && !connected)
        {
            try
            {
                await ConnectOnceAsync(_lifetime.Token).ConfigureAwait(false);
                connected = true;
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception exception) when (exception is not OutOfMemoryException)
            {
                _diagnostics.OnError(exception.Message);
                MqttZeroClientLogging.ConnectionFailed(_logger, _name, exception);
                if (!_options.Reconnect.Enabled)
                {
                    _session.FailAll(new MqttZeroClientSessionLostException(
                        $"The MQTT client '{_name}' lost its connection and reconnect is disabled."));
                    SetState(MqttZeroClientState.Stopped);
                    return;
                }

                SetState(MqttZeroClientState.Reconnecting);
                MqttZeroClientLogging.Reconnecting(_logger, _name, delay);
                _diagnostics.OnReconnect();
                try
                {
                    await Task.Delay(delay, _lifetime.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }

                delay = NextDelay(delay);
            }
        }

        if (connected)
        {
            await WatchAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 等待当前连接结束并在需要时重连。
    /// </summary>
    private async Task WatchAsync()
    {
        try
        {
            while (!_lifetime.IsCancellationRequested)
            {
                MqttZeroClientConnection? connection = _connection;
                if (connection == null)
                {
                    return;
                }

                await connection.Completion.ConfigureAwait(false);
                if (_lifetime.IsCancellationRequested)
                {
                    return;
                }

                Interlocked.CompareExchange(ref _connection, null, connection);
                await connection.DisposeAsync().ConfigureAwait(false);
                MqttZeroClientLogging.Disconnected(
                    _logger,
                    _name,
                    "the transport closed");
                if (!_options.Reconnect.Enabled)
                {
                    _session.FailAll(new MqttZeroClientSessionLostException(
                        $"The MQTT client '{_name}' lost its connection and reconnect is disabled."));
                    SetState(MqttZeroClientState.Stopped);
                    return;
                }

                SetState(MqttZeroClientState.Reconnecting);
                TimeSpan delay = _options.Reconnect.InitialDelay;
                bool reconnected = false;
                while (!_lifetime.IsCancellationRequested && !reconnected)
                {
                    _diagnostics.OnReconnect();
                    MqttZeroClientLogging.Reconnecting(_logger, _name, delay);
                    try
                    {
                        await Task.Delay(delay, _lifetime.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }

                    try
                    {
                        await ConnectOnceAsync(_lifetime.Token).ConfigureAwait(false);
                        reconnected = true;
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }
                    catch (Exception exception) when (exception is not OutOfMemoryException)
                    {
                        _diagnostics.OnError(exception.Message);
                        MqttZeroClientLogging.ConnectionFailed(_logger, _name, exception);
                        delay = NextDelay(delay);
                    }
                }
            }
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            _diagnostics.OnError(exception.Message);
            MqttZeroClientLogging.ConnectionFailed(_logger, _name, exception);
            _session.FailAll(new MqttZeroClientSessionLostException(
                $"The MQTT client '{_name}' lost its connection: {exception.Message}"));
            SetState(MqttZeroClientState.Stopped);
        }
    }

    /// <summary>
    /// 确保重连监视任务只启动一次。
    /// </summary>
    private void StartWatcher()
    {
        lock (_startGate)
        {
            _runTask ??= Task.Run(WatchAsync);
        }
    }

    /// <summary>
    /// 建立一次连接并恢复订阅。
    /// </summary>
    private async ValueTask ConnectOnceAsync(CancellationToken cancellationToken)
    {
        SetState(MqttZeroClientState.Connecting);
        MqttZeroClientConnectionContext connectionContext = new()
        {
            ClientName = _name,
            EndPoint = _endPoint,
            ProtocolVersion = _options.ProtocolVersion
        };
        foreach (IMqttZeroClientConnectionInterceptor interceptor in _connectionInterceptors)
        {
            MqttZeroClientInterceptionResult result = await interceptor
                .InterceptAsync(connectionContext, cancellationToken)
                .ConfigureAwait(false);
            if (result.IsRejected)
            {
                throw new MqttZeroClientConnectException(
                    $"The connection was rejected by '{interceptor.GetType().Name}': {result.ReasonString ?? result.ReasonCode.ToString()}.");
            }
        }

        IDuplexPipe pipe = await _transport.ConnectAsync(
            new MqttZeroClientTransportContext
            {
                EndPoint = _endPoint,
                ProtocolVersion = _options.ProtocolVersion,
                Tls = _options.Tls,
                ConfigureWebSocket = _options.ConfigureWebSocket
            },
            cancellationToken).ConfigureAwait(false);

        MqttZeroClientConnection connection = new(
            _name,
            _clientId,
            _session,
            _options,
            pipe,
            _scopeFactory,
            _handlers,
            _logger,
            _diagnostics,
            _timeProvider);
        try
        {
            await connection.ConnectAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        _connection = connection;
        _session.SessionPresent = connection.SessionPresent;
        bool resumed = !_options.CleanStart && connection.SessionPresent;
        if (!resumed)
        {
            _session.ResetState(new MqttZeroClientSessionLostException(
                $"The MQTT session for client '{_name}' was not resumed."));
        }
        else
        {
            await connection.ReplayInflightAsync(cancellationToken).ConfigureAwait(false);
        }

        SetState(MqttZeroClientState.Connected);
        MqttZeroClientLogging.Connected(
            _logger,
            _name,
            _endPoint,
            connection.SessionPresent);
        if (!resumed)
        {
            await ResubscribeAsync(connection, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 重新订阅已登记的过滤器。
    /// </summary>
    private async ValueTask ResubscribeAsync(
        MqttZeroClientConnection connection,
        CancellationToken cancellationToken)
    {
        if (_subscriptions.Count == 0)
        {
            return;
        }

        MqttZeroClientSubscription[] subscriptions = [.. _subscriptions.Values];
        MqttZeroClientSubscribeResult result = await connection
            .SubscribeAsync(subscriptions, cancellationToken)
            .ConfigureAwait(false);
        foreach (MqttZeroClientSubscribeReason reason in result.Reasons)
        {
            if (!reason.Succeeded)
            {
                _diagnostics.OnError(
                    $"The broker rejected subscription '{reason.TopicFilter}' with reason code {reason.ReasonCode}.");
            }
        }
    }

    /// <summary>
    /// 计算下一次重连的退避时间。
    /// </summary>
    private TimeSpan NextDelay(TimeSpan delay)
    {
        double milliseconds = delay.TotalMilliseconds * _options.Reconnect.Multiplier;
        return TimeSpan.FromMilliseconds(
            Math.Min(milliseconds, _options.Reconnect.MaxDelay.TotalMilliseconds));
    }

    /// <summary>
    /// 更新连接状态。
    /// </summary>
    private void SetState(MqttZeroClientState state)
    {
        Volatile.Write(ref _state, (int)state);
    }
}

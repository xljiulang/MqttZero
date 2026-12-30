using MqttZero.Protocol;
using MqttZero.Memory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Buffers;

using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Net.Sockets;
using System.Text;


namespace MqttZero.Client;

/// <summary>
/// 一条已建立的客户端连接：读写循环、确认等待与消息分发。
/// </summary>
internal sealed class MqttZeroClientConnection : IAsyncDisposable
{
    private const int ControlWriteRetentionLimit = 4 * 1024;

    private readonly MqttZeroClientOptions _options;
    private readonly MqttProtocolVersion _protocolVersion;
    private readonly IMqttZeroClient _client;
    private readonly string _clientName;
    private readonly string _clientId;
    private readonly IDuplexPipe _pipe;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly MqttZeroClientTypedMessageHandlerGroup[] _typedGroups;
    private readonly MqttZeroClientInstanceMessageHandlerRegistration[] _instances;
    private readonly MqttZeroClientDelegateMessageHandlerRegistration[] _delegates;
    private readonly ILogger _logger;
    private readonly MqttZeroClientDiagnostics _diagnostics;
    private readonly TimeProvider _timeProvider;
    private readonly MqttZeroClientProtocolSession _session;
    private readonly ArrayPool<byte> _arrayPool;
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly SemaphoreSlim _pingLock = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly ConcurrentDictionary<ushort, MqttZeroClientOperationWaiter<MqttPacket>> _controlPending = new();
    private readonly TaskCompletionSource<MqttConnAckPacket> _connAck = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Task _readLoop;
    private readonly MqttZeroTopicAliasMap<string> _inboundTopicAliases = new();
    private readonly MqttZeroScratchWriter _controlWriter = new();
    private readonly Task _ackTimeoutLoop;
    private Task? _keepAliveLoop;
    private SemaphoreSlim? _publishWindow;
    private uint _maximumOutboundPacketSize = uint.MaxValue;
    private MqttQualityOfServiceLevel _maximumQos = MqttQualityOfServiceLevel.ExactlyOnce;
    private bool _retainAvailable = true;
    private bool _wildcardSubscriptionAvailable = true;
    private bool _subscriptionIdentifierAvailable = true;
    private bool _sharedSubscriptionAvailable = true;
    private TimeSpan _effectiveKeepAlive;
    private long _lastWriteTimestamp;
    private long _pingTimestamp;
    private MqttZeroClientOperationWaiter<object?>? _pingResponse;
    private bool _disposed;

    /// <summary>
    /// 初始化连接实例并启动读写循环。
    /// </summary>
    public MqttZeroClientConnection(
        IMqttZeroClient client,
        string clientName,
        string clientId,
        MqttZeroClientProtocolSession session,
        MqttZeroClientOptions options,
        IDuplexPipe pipe,
        IServiceScopeFactory scopeFactory,
        IReadOnlyList<MqttZeroClientMessageHandlerRegistration> handlers,
        ILogger logger,
        MqttZeroClientDiagnostics diagnostics,
        TimeProvider timeProvider,
        ArrayPool<byte> arrayPool)
    {
        _client = client;
        _clientName = clientName;
        _clientId = clientId;
        _session = session;
        _options = options;
        _protocolVersion = options.ProtocolVersion;
        _pipe = pipe;
        _scopeFactory = scopeFactory;
        List<MqttZeroClientTypedMessageHandlerGroup> typedGroups = [];
        List<MqttZeroClientInstanceMessageHandlerRegistration> instances = [];
        List<MqttZeroClientDelegateMessageHandlerRegistration> delegates = [];
        foreach (MqttZeroClientMessageHandlerRegistration registration in handlers)
        {
            switch (registration)
            {
                case MqttZeroClientTypedMessageHandlerRegistration typed:
                    MqttZeroClientTypedMessageHandlerGroup? group = null;
                    foreach (MqttZeroClientTypedMessageHandlerGroup candidate in typedGroups)
                    {
                        if (candidate.HandlerType == typed.HandlerType)
                        {
                            group = candidate;
                            break;
                        }
                    }

                    if (group == null)
                    {
                        group = new MqttZeroClientTypedMessageHandlerGroup
                        {
                            HandlerType = typed.HandlerType,
                            Factory = typed.Factory
                        };
                        typedGroups.Add(group);
                    }

                    group.TopicFilters.Add(typed.Subscription.TopicFilter);
                    break;
                case MqttZeroClientInstanceMessageHandlerRegistration instance:
                    instances.Add(instance);
                    break;
                case MqttZeroClientDelegateMessageHandlerRegistration @delegate:
                    delegates.Add(@delegate);
                    break;
            }
        }

        _typedGroups = [.. typedGroups];
        _instances = [.. instances];
        _delegates = [.. delegates];
        _logger = logger;
        _diagnostics = diagnostics;
        _timeProvider = timeProvider;
        _arrayPool = arrayPool ??
            throw new ArgumentNullException(nameof(arrayPool));
        _lastWriteTimestamp = Stopwatch.GetTimestamp();
        _readLoop = Task.Run(RunReadLoopAsync);
        _ackTimeoutLoop = Task.Run(RunAckTimeoutLoopAsync);
    }

    /// <summary>
    /// 获取连接结束的任务。
    /// </summary>
    public Task Completion
    {
        get
        {
            return _completion.Task;
        }
    }

    /// <summary>
    /// 获取 Broker 是否恢复了已有会话。
    /// </summary>
    public bool SessionPresent { get; private set; }

    /// <summary>
    /// 获取 Broker 公布的接收上限。
    /// </summary>
    public ushort ServerReceiveMaximum { get; private set; } = ushort.MaxValue;

    /// <summary>
    /// 获取 Broker 协商后的出站报文上限。
    /// </summary>
    public uint MaximumOutboundPacketSize
    {
        get
        {
            return _maximumOutboundPacketSize;
        }
    }

    /// <summary>
    /// 获取连接关闭原因。
    /// </summary>
    public string? CloseReason { get; private set; }

    /// <summary>
    /// 获取连接关闭异常。
    /// </summary>
    public Exception? CloseException { get; private set; }

    /// <summary>
    /// 发送 CONNECT 并等待 CONNACK。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask<MqttZeroClientConnectResult> ConnectAsync(
        CancellationToken cancellationToken)
    {
        await WriteAsync(BuildConnectPacket(), cancellationToken).ConfigureAwait(false);

        MqttConnAckPacket connAck;
        try
        {
            connAck = await _connAck.Task
                .WaitAsync(_options.ConnectTimeout, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            throw new MqttZeroClientConnectException(
                $"Timed out waiting for CONNACK from '{_clientName}'.");
        }

        if (connAck.ReasonCode != MqttReasonCode.Success)
        {
            throw new MqttZeroClientConnectException(
                $"The broker rejected client '{_clientName}' with reason code '{connAck.ReasonCode}'.",
                connAck.ReasonCode,
                connAck.ReasonString);
        }

        SessionPresent = connAck.SessionPresent;
        ServerReceiveMaximum = connAck.ReceiveMaximum ?? ushort.MaxValue;
        _maximumOutboundPacketSize = connAck.MaximumPacketSize ?? uint.MaxValue;
        _maximumQos = connAck.MaximumQoS ?? MqttQualityOfServiceLevel.ExactlyOnce;
        _retainAvailable = connAck.RetainAvailable ?? true;
        _wildcardSubscriptionAvailable =
            connAck.WildcardSubscriptionAvailable ?? true;
        _subscriptionIdentifierAvailable =
            connAck.SubscriptionIdentifierAvailable ?? true;
        _sharedSubscriptionAvailable =
            connAck.SharedSubscriptionAvailable ?? true;
        _effectiveKeepAlive = connAck.ServerKeepAlive.HasValue
            ? TimeSpan.FromSeconds(connAck.ServerKeepAlive.Value)
            : _options.KeepAlive;
        int window = Math.Min(
            _options.MaxInflight,
            Math.Max(1, (int)ServerReceiveMaximum));
        _publishWindow = new SemaphoreSlim(window, window);
        if (_effectiveKeepAlive > TimeSpan.Zero)
        {
            _keepAliveLoop = Task.Run(
                RunKeepAliveLoopAsync,
                CancellationToken.None);
        }

        return CreateConnectResult(connAck);
    }

    /// <summary>
    /// 创建稳定的 CONNACK 快照。
    /// </summary>
    private static MqttZeroClientConnectResult CreateConnectResult(
        MqttConnAckPacket connAck)
    {
        return new MqttZeroClientConnectResult
        {
            SessionPresent = connAck.SessionPresent,
            MaximumQoS = connAck.MaximumQoS ??
                MqttQualityOfServiceLevel.ExactlyOnce,
            ReceiveMaximum = connAck.ReceiveMaximum ?? ushort.MaxValue,
            MaximumPacketSize = connAck.MaximumPacketSize ?? uint.MaxValue,
            RetainAvailable = connAck.RetainAvailable ?? true,
            WildcardSubscriptionAvailable =
                connAck.WildcardSubscriptionAvailable ?? true,
            SubscriptionIdentifiersAvailable =
                connAck.SubscriptionIdentifierAvailable ?? true,
            SharedSubscriptionAvailable =
                connAck.SharedSubscriptionAvailable ?? true,
            TopicAliasMaximum = connAck.TopicAliasMaximum ?? 0,
            SessionExpiryInterval = connAck.SessionExpiryInterval,
            ServerKeepAlive = connAck.ServerKeepAlive,
            AssignedClientIdentifier = connAck.AssignedClientIdentifier,
            ServerReference = connAck.ServerReference,
            ResponseInformation = connAck.ResponseInformation,
            ReasonString = connAck.ReasonString,
            AuthenticationMethod = connAck.AuthenticationMethod,
            AuthenticationData = CopyAuthenticationData(
                connAck.AuthenticationData),
            UserProperties = [.. connAck.UserProperties]
        };
    }

    /// <summary>
    /// 复制非空认证数据，避免把协议缺省的空值暴露为“存在”。
    /// </summary>
    private static ReadOnlyMemory<byte>? CopyAuthenticationData(
        ReadOnlyMemory<byte>? value)
    {
        if (!value.HasValue || value.Value.Length == 0)
        {
            return null;
        }

        return value.Value.ToArray();
    }

    /// <summary>
    /// 发布一条消息。
    /// </summary>
    /// <param name="message">待发布的消息。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>发布确认结果。</returns>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<MqttZeroClientPublishResult> PublishAsync(
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        MqttZeroProtocolValidator.ValidatePublishMessage(
            message,
            nameof(message),
            _protocolVersion);
        if ((byte)message.QualityOfServiceLevel > (byte)_maximumQos)
        {
            throw new MqttZeroClientException(
                $"The broker does not support QoS {(byte)message.QualityOfServiceLevel}.");
        }

        if (message.Retain && !_retainAvailable)
        {
            throw new MqttZeroClientException(
                "The broker does not support retained messages.");
        }

        if (message.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce)
        {
            long qosZeroStarted = Stopwatch.GetTimestamp();
            MqttZeroClientPublishResult qosZeroResult =
                await PublishQos0Async(message, cancellationToken)
                    .ConfigureAwait(false);
            _diagnostics.OnPublishAcknowledged(
                Stopwatch.GetElapsedTime(qosZeroStarted).TotalMilliseconds);
            return qosZeroResult;
        }

        SemaphoreSlim window = _publishWindow ??
            throw new MqttZeroClientException("The MQTT client is not connected.");
        using CancellationTokenSource windowCancellation =
            CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                _lifetime.Token);
        await window.WaitAsync(windowCancellation.Token).ConfigureAwait(false);
        long started = Stopwatch.GetTimestamp();
        try
        {
            MqttZeroClientPublishResult result = message.QualityOfServiceLevel switch
            {
                MqttQualityOfServiceLevel.AtLeastOnce => await PublishQos1Async(
                    message,
                    cancellationToken).ConfigureAwait(false),
                _ => await PublishQos2Async(message, cancellationToken)
                    .ConfigureAwait(false)
            };
            _diagnostics.OnPublishAcknowledged(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            return result;
        }
        finally
        {
            window.Release();
        }
    }

    /// <summary>
    /// 订阅主题过滤器。
    /// </summary>
    /// <param name="subscriptions">订阅请求。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>订阅确认结果。</returns>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<IReadOnlyList<MqttZeroSubscriptionResult>> SubscribeAsync(
        IReadOnlyList<MqttZeroClientSubscriptionOptions> subscriptions,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(subscriptions);
        if (subscriptions.Count == 0)
        {
            return [];
        }

        foreach (MqttZeroClientSubscriptionOptions subscription in subscriptions)
        {
            MqttZeroProtocolValidator.ValidateSubscriptionOptions(
                subscription.TopicFilter,
                subscription.NoLocal,
                nameof(subscription));
        }

        MqttZeroClientSubscriptionOptions[] input = [.. subscriptions];
        ValidateSubscriptionCapabilities(input);
        MqttZeroSubscriptionResult[] reasons =
            new MqttZeroSubscriptionResult[input.Length];
        foreach (IGrouping<uint?, (MqttZeroClientSubscriptionOptions Subscription, int Index)> group in
            input
                .Select(static (subscription, index) => (subscription, index))
                .GroupBy(static item => item.subscription.SubscriptionIdentifier))
        {
            (MqttZeroClientSubscriptionOptions Subscription, int Index)[] entries =
                [.. group];
            MqttZeroClientSubscriptionOptions[] batch =
                [.. entries.Select(static item => item.Subscription)];
            IReadOnlyList<MqttZeroSubscriptionResult> batchResult =
                await SubscribeBatchAsync(batch, cancellationToken)
                    .ConfigureAwait(false);
            for (int index = 0; index < entries.Length; index++)
            {
                MqttZeroSubscriptionResult reason = index < batchResult.Count
                    ? batchResult[index]
                    : CreateSubscriptionResult(
                        entries[index].Subscription.TopicFilter,
                        (byte)MqttReasonCode.UnspecifiedError);
                reasons[entries[index].Index] = reason;
            }
        }

        return reasons;
    }

    /// <summary>
    /// 发送一批具有相同 Subscription Identifier 的订阅。
    /// </summary>
    private async ValueTask<IReadOnlyList<MqttZeroSubscriptionResult>> SubscribeBatchAsync(
        MqttZeroClientSubscriptionOptions[] subscriptions,
        CancellationToken cancellationToken)
    {
        ushort packetIdentifier = _session.AllocatePacketIdentifier();
        MqttZeroClientOperationWaiter<MqttPacket>? pending = null;
        try
        {
            pending = AddControlPending(packetIdentifier);
            MqttSubscribePacket packet = new()
            {
                PacketIdentifier = packetIdentifier
            };
            foreach (MqttZeroClientSubscriptionOptions subscription in subscriptions)
            {
                packet.Subscriptions.Add(new MqttSubscriptionRequest
                {
                    TopicFilter = Utf8(subscription.TopicFilter.Value),
                    QualityOfServiceLevel = subscription.QualityOfServiceLevel,
                    NoLocal = subscription.NoLocal,
                    RetainAsPublished = subscription.RetainAsPublished,
                    RetainHandling = subscription.RetainHandling
                });
            }

            uint? subscriptionIdentifier = subscriptions[0].SubscriptionIdentifier;
            if (_protocolVersion == MqttProtocolVersion.V500 &&
                subscriptionIdentifier.HasValue)
            {
                packet.SubscriptionIdentifier = subscriptionIdentifier.Value;
            }

            await WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            MqttSubAckPacket subAck = await WaitForControlAsync<MqttSubAckPacket>(
                pending,
                _options.ResponseTimeout,
                cancellationToken).ConfigureAwait(false);
            byte[] reasonCodes = subAck.ReasonCodes.ToArray();
            MqttZeroSubscriptionResult[] reasons =
                new MqttZeroSubscriptionResult[subscriptions.Length];
            for (int index = 0; index < subscriptions.Length; index++)
            {
                byte reasonCode = index < reasonCodes.Length
                    ? reasonCodes[index]
                    : (byte)MqttReasonCode.UnspecifiedError;
                reasons[index] = CreateSubscriptionResult(
                    subscriptions[index].TopicFilter,
                    reasonCode);
            }

            return reasons;
        }
        finally
        {
            ReturnControlPending(ref pending, packetIdentifier);
            _session.ReleasePacketIdentifier(packetIdentifier);
        }
    }

    /// <summary>
    /// 校验 Broker 是否支持请求的订阅能力。
    /// </summary>
    private void ValidateSubscriptionCapabilities(
        MqttZeroClientSubscriptionOptions[] subscriptions)
    {
        foreach (MqttZeroClientSubscriptionOptions subscription in subscriptions)
        {
            if ((byte)subscription.QualityOfServiceLevel > (byte)_maximumQos)
            {
                throw new MqttZeroClientException(
                    $"The broker does not support QoS {(byte)subscription.QualityOfServiceLevel}.");
            }

            if (subscription.TopicFilter.IsShared &&
                !_sharedSubscriptionAvailable)
            {
                throw new MqttZeroClientException(
                    "The broker does not support shared subscriptions.");
            }

            if (!_wildcardSubscriptionAvailable &&
                subscription.TopicFilter.MatchFilter
                    .AsSpan()
                    .IndexOfAny('+', '#') >= 0)
            {
                throw new MqttZeroClientException(
                    "The broker does not support wildcard subscriptions.");
            }

            if (_protocolVersion == MqttProtocolVersion.V500 &&
                subscription.SubscriptionIdentifier.HasValue &&
                !_subscriptionIdentifierAvailable)
            {
                throw new MqttZeroClientException(
                    "The broker does not support subscription identifiers.");
            }
        }
    }

    /// <summary>
    /// 把 SUBACK 原始字节映射为共享订阅结果。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="reasonCode">SUBACK 原因码字节。</param>
    /// <returns>订阅结果。</returns>
    private static MqttZeroSubscriptionResult CreateSubscriptionResult(
        MqttZeroTopicFilter topicFilter,
        byte reasonCode)
    {
        return reasonCode switch
        {
            0 => new(
                topicFilter,
                MqttQualityOfServiceLevel.AtMostOnce,
                MqttReasonCode.Success),
            1 => new(
                topicFilter,
                MqttQualityOfServiceLevel.AtLeastOnce,
                MqttReasonCode.GrantedQos1),
            2 => new(
                topicFilter,
                MqttQualityOfServiceLevel.ExactlyOnce,
                MqttReasonCode.GrantedQos2),
            0x80 => new(
                topicFilter,
                MqttQualityOfServiceLevel.AtMostOnce,
                MqttReasonCode.UnspecifiedError),
            _ => new(
                topicFilter,
                MqttQualityOfServiceLevel.AtMostOnce,
                (MqttReasonCode)reasonCode)
        };
    }

    /// <summary>
    /// 退订主题过滤器。
    /// </summary>
    /// <param name="topicFilters">主题过滤器。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>按输入顺序排列的逐项退订结果。</returns>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<IReadOnlyList<MqttZeroUnsubscriptionResult>>
        UnsubscribeAsync(
        IReadOnlyList<MqttZeroTopicFilter> topicFilters,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(topicFilters);
        if (topicFilters.Count == 0)
        {
            return [];
        }

        ushort packetIdentifier = _session.AllocatePacketIdentifier();
        MqttZeroClientOperationWaiter<MqttPacket>? pending = null;
        try
        {
            pending = AddControlPending(packetIdentifier);
            MqttUnsubscribePacket packet = new()
            {
                PacketIdentifier = packetIdentifier
            };
            foreach (MqttZeroTopicFilter topicFilter in topicFilters)
            {
                packet.TopicFilters.Add(Utf8(topicFilter.Value));
            }

            await WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            MqttUnsubAckPacket unsubAck = await WaitForControlAsync<MqttUnsubAckPacket>(
                pending,
                _options.ResponseTimeout,
                cancellationToken).ConfigureAwait(false);
            ReadOnlySpan<byte> reasonCodes = unsubAck.ReasonCodes.Span;
            MqttZeroUnsubscriptionResult[] results =
                new MqttZeroUnsubscriptionResult[topicFilters.Count];
            for (int index = 0; index < topicFilters.Count; index++)
            {
                MqttReasonCode reasonCode =
                    _protocolVersion == MqttProtocolVersion.V500
                        ? index < reasonCodes.Length
                            ? (MqttReasonCode)reasonCodes[index]
                            : MqttReasonCode.UnspecifiedError
                        : MqttReasonCode.Success;
                results[index] = new MqttZeroUnsubscriptionResult(
                    topicFilters[index],
                    reasonCode);
            }

            return results;
        }
        finally
        {
            ReturnControlPending(ref pending, packetIdentifier);
            _session.ReleasePacketIdentifier(packetIdentifier);
        }
    }

    /// <summary>
    /// 发送 PINGREQ 并等待 PINGRESP。
    /// </summary>
    public async ValueTask PingAsync(CancellationToken cancellationToken)
    {
        await _pingLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        MqttZeroClientOperationWaiter<object?> response =
            MqttZeroClientOperationWaiter<object?>.Rent();
        try
        {
            if (Interlocked.CompareExchange(
                    ref _pingResponse,
                    response,
                    null) != null)
            {
                throw new InvalidOperationException(
                    "A PINGRESP is already pending.");
            }

            Interlocked.Exchange(ref _pingTimestamp, Stopwatch.GetTimestamp());
            try
            {
                await WriteAsync(new MqttPingReqPacket(), cancellationToken)
                    .ConfigureAwait(false);
                await response.AsValueTask().AsTask()
                    .WaitAsync(_options.ResponseTimeout, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (TimeoutException exception)
            {
                Close("the broker did not answer PINGREQ in time");
                throw new TimeoutException(
                    $"The MQTT client '{_clientName}' did not receive PINGRESP in time.",
                    exception);
            }
        }
        finally
        {
            Interlocked.CompareExchange(ref _pingResponse, null, response);
            Interlocked.Exchange(ref _pingTimestamp, 0);
            if (response.IsCompleted)
            {
                response.Return();
            }
            _pingLock.Release();
        }
    }

    /// <summary>
    /// 发送 DISCONNECT。
    /// </summary>
    /// <param name="options">断开参数。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask DisconnectAsync(
        MqttZeroClientDisconnectOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        MqttZeroProtocolValidator.ValidateUtf8String(
            options.ReasonString,
            nameof(options));
        MqttDisconnectPacket packet = new()
        {
            ReasonCode = options.ReasonCode
        };
        if (_protocolVersion == MqttProtocolVersion.V500)
        {
            packet.ReasonString = options.ReasonString;
            packet.UserProperties = options.UserProperties;
            packet.SessionExpiryInterval = options.SessionExpiryInterval.HasValue
                ? (uint)options.SessionExpiryInterval.Value.TotalSeconds
                : null;
        }

        await WriteAsync(packet, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        Close("the connection was closed");
        await AwaitQuietlyAsync(_readLoop).ConfigureAwait(false);
        if (_keepAliveLoop != null)
        {
            await AwaitQuietlyAsync(_keepAliveLoop).ConfigureAwait(false);
        }

        await AwaitQuietlyAsync(_ackTimeoutLoop).ConfigureAwait(false);
        if (_pipe is IAsyncDisposable disposablePipe)
        {
            await disposablePipe.DisposeAsync().ConfigureAwait(false);
        }

        _writeLock.Dispose();
        _pingLock.Dispose();
        _publishWindow?.Dispose();
        _lifetime.Dispose();
    }

    /// <summary>
    /// 等待任务结束并忽略连接类异常。
    /// </summary>
    private static async Task AwaitQuietlyAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (Exception exception) when (
            exception is OperationCanceledException or IOException or ObjectDisposedException)
        {
        }
    }

    /// <summary>
    /// 把字符串编码为 UTF-8 序列。
    /// </summary>
    private static ReadOnlySequence<byte> Utf8(string value)
    {
        return new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(value));
    }

    /// <summary>
    /// 构造 CONNECT 报文。
    /// </summary>
    private MqttConnectPacket BuildConnectPacket()
    {
        MqttConnectPacket packet = new()
        {
            ProtocolVersion = _protocolVersion,
            CleanStart = _options.CleanStart,
            KeepAliveSeconds = ResolveKeepAliveSeconds(),
            ClientId = Utf8(_clientId),
            HasUserName = _options.UserName != null,
            UserName = Utf8(_options.UserName ?? string.Empty),
            HasPassword = _options.Password != null,
            Password = Utf8(_options.Password ?? string.Empty)
        };

        if (_protocolVersion == MqttProtocolVersion.V500)
        {
            packet.ReceiveMaximum = _options.ReceiveMaximum;
            packet.MaximumPacketSize = _options.MaximumPacketSize;
            packet.TopicAliasMaximum = _options.TopicAliasMaximum;
            packet.SessionExpiryInterval = _options.SessionExpiryInterval.HasValue
                ? (uint)_options.SessionExpiryInterval.Value.TotalSeconds
                : null;
        }

        if (_options.Will != null)
        {
            ApplyWill(packet, _options.Will);
        }

        return packet;
    }

    /// <summary>
    /// 把遗嘱选项写入 CONNECT 报文。
    /// </summary>
    private void ApplyWill(MqttConnectPacket packet, MqttZeroClientWillOptions will)
    {
        packet.HasWill = true;
        packet.WillTopic = Utf8(will.Topic);
        packet.WillPayload = new ReadOnlySequence<byte>(will.Payload);
        packet.WillQualityOfServiceLevel = will.QualityOfServiceLevel;
        packet.WillRetain = will.Retain;
        if (_protocolVersion == MqttProtocolVersion.V500)
        {
            packet.WillDelayInterval = will.DelayInterval ?? 0;
            packet.WillProperties = new MqttPublishProperties
            {
                PayloadFormatIndicator = will.PayloadFormatIndicator,
                MessageExpiryInterval = will.MessageExpiryInterval,
                ContentType = will.ContentType,
                ResponseTopic = will.ResponseTopic,
                CorrelationData = will.CorrelationData,
                UserProperties = will.UserProperties
            };
        }
    }

    /// <summary>
    /// 把保活间隔换算为协议秒数。
    /// </summary>
    private ushort ResolveKeepAliveSeconds()
    {
        if (_options.KeepAlive <= TimeSpan.Zero)
        {
            return 0;
        }

        double seconds = Math.Ceiling(_options.KeepAlive.TotalSeconds);
        return (ushort)Math.Clamp(seconds, 0, ushort.MaxValue);
    }

    /// <summary>
    /// 编码并写出一个报文。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask WriteAsync(
        MqttPacket packet,
        CancellationToken cancellationToken)
    {
        await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _controlWriter.Reset();
            MqttPacketCodec.Encode(packet, _protocolVersion, _controlWriter);
            int encodedLength = _controlWriter.WrittenCount;
            if ((uint)encodedLength > _maximumOutboundPacketSize)
            {
                throw new MqttZeroClientException(
                    $"The MQTT packet size {encodedLength} exceeds the broker limit {_maximumOutboundPacketSize}.");
            }

            Span<byte> destination = _pipe.Output.GetSpan(encodedLength);
            _controlWriter.WrittenMemory.Span.CopyTo(destination);
            _pipe.Output.Advance(encodedLength);
            await FlushOutputAsync(cancellationToken).ConfigureAwait(false);
            if (encodedLength > ControlWriteRetentionLimit)
            {
                _controlWriter.Trim();
            }
        }
        finally
        {
            _writeLock.Release();
        }
    }

    /// <summary>
    /// 冲刷输出管道；连接已关闭时抛出异常并刷新写时间戳。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask FlushOutputAsync(CancellationToken cancellationToken)
    {
        FlushResult result = await _pipe.Output
            .FlushAsync(cancellationToken)
            .ConfigureAwait(false);
        if (result.IsCompleted)
        {
            throw new MqttZeroClientException(
                "The MQTT connection was closed while writing.");
        }

        Interlocked.Exchange(ref _lastWriteTimestamp, Stopwatch.GetTimestamp());
    }

    /// <summary>
    /// 直接写出一个确认报文，避免为每条确认构造报文对象。
    /// </summary>
    /// <param name="packetType">报文类型。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask SendAcknowledgementAsync(
        MqttPacketType packetType,
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        int length = MqttZeroAcknowledgementEncoder.GetLength(
            _protocolVersion,
            reasonCode);
        await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            Span<byte> destination = _pipe.Output.GetSpan(length);
            MqttZeroAcknowledgementEncoder.Write(
                destination,
                packetType,
                packetIdentifier,
                reasonCode,
                _protocolVersion);
            _pipe.Output.Advance(length);
            await FlushOutputAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _writeLock.Release();
        }
    }

    /// <summary>
    /// 登记一个等待控制确认的报文标识符。
    /// </summary>
    private MqttZeroClientOperationWaiter<MqttPacket> AddControlPending(ushort packetIdentifier)
    {
        MqttZeroClientOperationWaiter<MqttPacket> pending = MqttZeroClientOperationWaiter<MqttPacket>.Rent();
        if (!_controlPending.TryAdd(packetIdentifier, pending))
        {
            throw new InvalidOperationException(
                $"The MQTT packet identifier {packetIdentifier} is already pending.");
        }

        return pending;
    }

    /// <summary>
    /// 等待指定类型的控制确认报文。
    /// </summary>
    private static async ValueTask<T> WaitForControlAsync<T>(
        MqttZeroClientOperationWaiter<MqttPacket> pending,
        TimeSpan timeout,
        CancellationToken cancellationToken)
        where T : MqttPacket
    {
        MqttPacket packet = await pending.AsValueTask().AsTask()
            .WaitAsync(timeout, cancellationToken)
            .ConfigureAwait(false);
        return (T)packet;
    }

    /// <summary>
    /// 归还控制确认等待。
    /// </summary>
    private void ReturnControlPending(
        ref MqttZeroClientOperationWaiter<MqttPacket>? pending,
        ushort packetIdentifier)
    {
        if (pending == null)
        {
            return;
        }

        _controlPending.TryRemove(packetIdentifier, out _);
        if (pending.IsCompleted)
        {
            pending.Return();
        }

        pending = null;
    }

    /// <summary>
    /// 等待确认报文；取消时把等待器置为取消。
    /// </summary>
    private static async ValueTask<MqttPacket> WaitForAckAsync(
        MqttZeroClientAcknowledgementWaiter waiter,
        CancellationToken cancellationToken)
    {
        if (cancellationToken.CanBeCanceled)
        {
            using CancellationTokenRegistration registration =
                cancellationToken.Register(static state =>
                {
                    if (state is (MqttZeroClientAcknowledgementWaiter waiter, int version))
                    {
                        waiter.TrySetException(
                            version,
                            new OperationCanceledException(
                                "The MQTT operation was canceled."));
                    }
                }, (waiter, waiter.Version));
            return await waiter.AsValueTask().ConfigureAwait(false);
        }

        return await waiter.AsValueTask().ConfigureAwait(false);
    }

    /// <summary>
    /// 按 QoS 0 发布。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MqttZeroClientPublishResult> PublishQos0Async(
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken)
    {
        await WritePublishAsync(message, 0, duplicate: false, cancellationToken)
            .ConfigureAwait(false);
        _diagnostics.OnPublishSent();
        return new MqttZeroClientPublishResult(0, MqttReasonCode.Success);
    }

    /// <summary>
    /// 按 QoS 1 发布并等待 PUBACK。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MqttZeroClientPublishResult> PublishQos1Async(
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken)
    {
        ushort packetIdentifier = _session.AllocatePacketIdentifier();
        MqttZeroClientAcknowledgementWaiter? waiter = _session.RentWaiter();
        try
        {
            _session.Register(_session.RentPublish(
                packetIdentifier,
                MqttZeroPublishHandshake.InitialStage(message.QualityOfServiceLevel),
                waiter));
            await WritePublishAsync(message, packetIdentifier, duplicate: false, cancellationToken)
                .ConfigureAwait(false);
            _diagnostics.OnPublishSent();
            MqttPacket acknowledgement = await WaitForAckAsync(waiter, cancellationToken)
                .ConfigureAwait(false);
            return new MqttZeroClientPublishResult(
                packetIdentifier,
                ((MqttPubAckPacket)acknowledgement).ReasonCode);
        }
        finally
        {
            if (_session.TryRemove(
                packetIdentifier,
                out MqttZeroClientInflightPublishEntry? entry))
            {
                _session.ReturnPublish(entry);
            }
            if (waiter != null)
            {
                _session.ReturnWaiter(waiter);
            }
        }
    }

    /// <summary>
    /// 按 QoS 2 发布并完成完整握手。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MqttZeroClientPublishResult> PublishQos2Async(
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken)
    {
        ushort packetIdentifier = _session.AllocatePacketIdentifier();
        MqttZeroClientAcknowledgementWaiter? first = _session.RentWaiter();
        MqttZeroClientAcknowledgementWaiter? second = _session.RentWaiter();
        try
        {
            _session.Register(_session.RentPublish(
                packetIdentifier,
                MqttZeroPublishHandshake.InitialStage(message.QualityOfServiceLevel),
                first,
                second));
            await WritePublishAsync(message, packetIdentifier, duplicate: false, cancellationToken)
                .ConfigureAwait(false);
            _diagnostics.OnPublishSent();
            MqttPacket received = await WaitForAckAsync(first, cancellationToken)
                .ConfigureAwait(false);
            MqttPubRecPacket acknowledgement = (MqttPubRecPacket)received;
            if (acknowledgement.ReasonCode >= MqttReasonCode.UnspecifiedError)
            {
                return new MqttZeroClientPublishResult(
                    packetIdentifier,
                    acknowledgement.ReasonCode);
            }

            _session.ReturnWaiter(first);
            first = null;

            await SendAcknowledgementAsync(
                MqttPacketType.PubRel,
                packetIdentifier,
                MqttReasonCode.Success,
                cancellationToken).ConfigureAwait(false);
            MqttPacket completion = await WaitForAckAsync(second, cancellationToken)
                .ConfigureAwait(false);
            return new MqttZeroClientPublishResult(
                packetIdentifier,
                ((MqttPubCompPacket)completion).ReasonCode);
        }
        finally
        {
            if (_session.TryRemove(
                packetIdentifier,
                out MqttZeroClientInflightPublishEntry? entry))
            {
                _session.ReturnPublish(entry);
            }
            if (first != null)
            {
                _session.ReturnWaiter(first);
            }

            if (second != null)
            {
                _session.ReturnWaiter(second);
            }
        }
    }

    /// <summary>
    /// 写出一个 PUBLISH 报文。
    /// </summary>
    private async ValueTask WritePublishAsync(
        MqttZeroPublishMessage message,
        ushort packetIdentifier,
        bool duplicate,
        CancellationToken cancellationToken)
    {
        byte[] topicBuffer = RentTopic(message.Topic, out ReadOnlySequence<byte> topic);
        byte[]? propertiesBuffer = null;
        try
        {
            bool supportsProperties = _protocolVersion == MqttProtocolVersion.V500;
            ReadOnlySequence<byte> properties = ReadOnlySequence<byte>.Empty;
            MqttPublishPropertyLayout propertyLayout =
                MqttPublishPropertyLayout.Invalid;
            if (supportsProperties &&
                !ReferenceEquals(message.Properties, MqttPublishProperties.Empty))
            {
                int propertiesLength = MqttPublishPropertiesCodec.GetMessagePropertiesLength(
                    message.Properties,
                    Array.Empty<uint>(),
                    null);
                propertiesBuffer = _arrayPool.Rent(
                    Math.Max(propertiesLength, 1));
                _ = MqttPublishPropertiesCodec.WriteMessageProperties(
                    message.Properties,
                    Array.Empty<uint>(),
                    null,
                    propertiesBuffer.AsMemory(0, propertiesLength));
                properties = new ReadOnlySequence<byte>(
                    propertiesBuffer.AsMemory(0, propertiesLength));
                propertyLayout = MqttPublishPropertiesCodec.GetMessagePropertyLayout(
                    message.Properties,
                    propertiesLength);
            }

            int propertyLength = supportsProperties
                ? (int)properties.Length
                : 0;
            MqttZeroPublishWritePlan plan;
            {
                MqttZeroPublishView measureView = CreatePublishView(
                    topic,
                    properties,
                    propertyLayout,
                    message,
                    packetIdentifier,
                    duplicate);
                plan = MqttPublishPacketCodec.CreateWritePlan(
                    measureView,
                    _protocolVersion,
                    propertyLength);
            }

            if ((uint)plan.EncodedLength > _maximumOutboundPacketSize)
            {
                throw new MqttZeroClientException(
                    $"The MQTT packet size {plan.EncodedLength} exceeds the broker limit {_maximumOutboundPacketSize}.");
            }

            await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                MqttZeroPublishView view = CreatePublishView(
                    topic,
                    properties,
                    propertyLayout,
                    message,
                    packetIdentifier,
                    duplicate);
                MqttPublishPacketCodec.EncodeStreaming(
                    view,
                    _protocolVersion,
                    _pipe.Output,
                    plan);
                await FlushOutputAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _writeLock.Release();
            }
        }
        finally
        {
            if (propertiesBuffer != null)
            {
                _arrayPool.Return(propertiesBuffer);
            }

            _arrayPool.Return(topicBuffer);
        }
    }

    /// <summary>
    /// 构造发布视图。
    /// </summary>
    private static MqttZeroPublishView CreatePublishView(
        ReadOnlySequence<byte> topic,
        ReadOnlySequence<byte> properties,
        MqttPublishPropertyLayout propertyLayout,
        MqttZeroPublishMessage message,
        ushort packetIdentifier,
        bool duplicate)
    {
        return new MqttZeroPublishView(
            topic,
            properties,
            message.Payload,
            message.QualityOfServiceLevel,
            packetIdentifier,
            duplicate,
            message.Retain,
            message.Properties.MessageExpiryInterval,
            null,
            ReadOnlyMemory<uint>.Empty,
            null,
            propertyLayout);
    }

    /// <summary>
    /// 把主题编码到池化缓冲。
    /// </summary>
    private byte[] RentTopic(
        string topic,
        out ReadOnlySequence<byte> topicSequence)
    {
        int count = MqttZeroTopicCodec.GetByteCount(topic, nameof(topic));
        byte[] buffer = _arrayPool.Rent(Math.Max(count, 1));
        int written = MqttZeroTopicCodec.Encode(topic, buffer);
        topicSequence = new ReadOnlySequence<byte>(buffer.AsMemory(0, written));
        return buffer;
    }

    /// <summary>
    /// 读取并分发入站报文。
    /// </summary>
    private async Task RunReadLoopAsync()
    {
        string reason = "the connection was closed";
        try
        {
            while (!_lifetime.IsCancellationRequested)
            {
                ReadResult result = await _pipe.Input
                    .ReadAsync(_lifetime.Token)
                    .ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;
                if (MqttPacketCodec.TryGetPacketLength(
                        buffer,
                        out long packetLength,
                        out _) &&
                    (ulong)packetLength > _options.MaximumPacketSize)
                {
                    Close(
                        $"the broker declared a {packetLength}-byte packet while the client limit is {_options.MaximumPacketSize}");
                    return;
                }

                while (MqttPacketCodec.TryDecode(
                    buffer,
                    _protocolVersion,
                    out MqttPacket? packet,
                    out long consumed))
                {
                    buffer = buffer.Slice(consumed);
                    if (packet != null)
                    {
                        if ((ulong)consumed > _options.MaximumPacketSize)
                        {
                            Close(
                                $"the broker sent a {consumed}-byte packet while the client limit is {_options.MaximumPacketSize}");
                            return;
                        }

                        await HandlePacketAsync(packet).ConfigureAwait(false);
                    }
                }

                _pipe.Input.AdvanceTo(buffer.Start, buffer.End);
                if (result.IsCanceled || result.IsCompleted)
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception exception) when (
            exception is IOException or SocketException or ObjectDisposedException or
                InvalidOperationException or MqttZeroClientException)
        {
            reason = exception.Message;
        }
        finally
        {
            Close(reason);
        }
    }

    /// <summary>
    /// 处理一个已解码报文。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask HandlePacketAsync(MqttPacket packet)
    {
        switch (packet)
        {
            case MqttConnAckPacket connAck:
                _connAck.TrySetResult(connAck);
                break;
            case MqttPingRespPacket:
                Interlocked.Exchange(ref _pingTimestamp, 0);
                Volatile.Read(ref _pingResponse)?.TrySetResult(null);
                break;
            case MqttPublishPacket publish:
                await HandlePublishAsync(publish).ConfigureAwait(false);
                break;
            case MqttPubAckPacket pubAck:
                CompletePubAck(pubAck);
                break;
            case MqttPubRecPacket pubRec:
                CompletePubRec(pubRec);
                break;
            case MqttPubCompPacket pubComp:
                CompletePubComp(pubComp);
                break;
            case MqttSubAckPacket subAck:
                CompleteControlPending(subAck.PacketIdentifier, subAck);
                break;
            case MqttUnsubAckPacket unsubAck:
                CompleteControlPending(unsubAck.PacketIdentifier, unsubAck);
                break;
            case MqttPubRelPacket pubRel:
                await HandlePubRelAsync(pubRel).ConfigureAwait(false);
                break;
            case MqttDisconnectPacket disconnect:
                _connAck.TrySetException(new MqttZeroClientConnectException(
                    $"The broker disconnected the client with reason code '{disconnect.ReasonCode}'.",
                    disconnect.ReasonCode,
                    disconnect.ReasonString));
                Close($"the broker sent DISCONNECT '{disconnect.ReasonCode}'");
                break;
            case MqttAuthPacket:
                await RejectUnsupportedAuthAsync().ConfigureAwait(false);
                break;
        }
    }

    /// <summary>
    /// 明确拒绝尚未支持的增强认证交换。
    /// </summary>
    private async ValueTask RejectUnsupportedAuthAsync()
    {
        MqttZeroClientConnectException failure = new(
            "MQTT enhanced authentication is not supported by this client.",
            MqttReasonCode.BadAuthenticationMethod,
            null);
        _connAck.TrySetException(failure);
        if (_protocolVersion == MqttProtocolVersion.V500)
        {
            try
            {
                await WriteAsync(
                    new MqttDisconnectPacket
                    {
                        ReasonCode = MqttReasonCode.BadAuthenticationMethod,
                        ReasonString = "MQTT enhanced authentication is not supported."
                    },
                    _lifetime.Token).ConfigureAwait(false);
            }
            catch (Exception exception) when (
                exception is not OutOfMemoryException)
            {
            }
        }

        Close("enhanced authentication is not supported");
    }

    /// <summary>
    /// 完成等待中的控制确认。
    /// </summary>
    private void CompleteControlPending(ushort packetIdentifier, MqttPacket packet)
    {
        if (_controlPending.TryGetValue(
            packetIdentifier,
            out MqttZeroClientOperationWaiter<MqttPacket>? pending))
        {
            pending.TrySetResult(packet);
        }
    }

    /// <summary>
    /// 完成 QoS 1 的 PUBACK。
    /// </summary>
    private void CompletePubAck(MqttPubAckPacket pubAck)
    {
        if (_session.TryGet(pubAck.PacketIdentifier, out MqttZeroClientInflightPublishEntry? entry) &&
                entry.Stage == MqttZeroPublishAcknowledgementStage.AwaitPubAck)
        {
            if (_session.TryRemove(
                pubAck.PacketIdentifier,
                out MqttZeroClientInflightPublishEntry? removed))
            {
                removed.Waiter.TrySetResult(removed.Waiter.Version, pubAck);
                _session.ReturnPublish(removed);
            }
        }
    }

    /// <summary>
    /// 完成 QoS 2 的 PUBREC 并进入等待 PUBCOMP。
    /// </summary>
    private void CompletePubRec(MqttPubRecPacket pubRec)
    {
        if (_session.TryGet(pubRec.PacketIdentifier, out MqttZeroClientInflightPublishEntry? entry) &&
                entry.Stage == MqttZeroPublishAcknowledgementStage.AwaitPubRec &&
            entry.NextWaiter != null)
        {
            MqttZeroClientAcknowledgementWaiter first = entry.Waiter;
            MqttZeroClientAcknowledgementWaiter next = entry.NextWaiter;
            if (_session.TryTransitionToPubComp(
                pubRec.PacketIdentifier,
                next))
            {
                entry.NextWaiter = null;
                first.TrySetResult(first.Version, pubRec);
            }
        }
    }

    /// <summary>
    /// 完成 QoS 2 的 PUBCOMP。
    /// </summary>
    private void CompletePubComp(MqttPubCompPacket pubComp)
    {
        if (_session.TryGet(pubComp.PacketIdentifier, out MqttZeroClientInflightPublishEntry? entry) &&
                entry.Stage == MqttZeroPublishAcknowledgementStage.AwaitPubComp)
        {
            if (_session.TryRemove(
                pubComp.PacketIdentifier,
                out MqttZeroClientInflightPublishEntry? removed))
            {
                removed.Waiter.TrySetResult(removed.Waiter.Version, pubComp);
                _session.ReturnPublish(removed);
            }
        }
    }

    /// <summary>
    /// 处理入站发布并分发。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask HandlePublishAsync(MqttPublishPacket publish)
    {
        if (!TryResolveTopic(publish, out string topic))
        {
            Close("the broker sent an invalid topic alias");
            return;
        }

        _diagnostics.OnPublishReceived();
        bool qos2 = publish.QualityOfServiceLevel == MqttQualityOfServiceLevel.ExactlyOnce;
        if (qos2)
        {
            if (!_session.TryRegisterInboundQos2(publish.PacketIdentifier))
            {
                await SendAcknowledgementAsync(
                    MqttPacketType.PubRec,
                    publish.PacketIdentifier,
                    MqttReasonCode.Success,
                    _lifetime.Token).ConfigureAwait(false);
                return;
            }
        }

        await DispatchAsync(topic, publish.Payload, publish).ConfigureAwait(false);

        if (publish.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtLeastOnce)
        {
            await SendAcknowledgementAsync(
                MqttPacketType.PubAck,
                publish.PacketIdentifier,
                MqttReasonCode.Success,
                _lifetime.Token).ConfigureAwait(false);
        }
        else if (qos2)
        {
            await SendAcknowledgementAsync(
                MqttPacketType.PubRec,
                publish.PacketIdentifier,
                MqttReasonCode.Success,
                _lifetime.Token).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 解析入站发布主题和 Topic Alias。
    /// </summary>
    private bool TryResolveTopic(MqttPublishPacket publish, out string topic)
    {
        if (!publish.TopicAlias.HasValue)
        {
            topic = Encoding.UTF8.GetString(publish.TopicName);
            return !publish.TopicName.IsEmpty;
        }

        ushort alias = publish.TopicAlias.Value;
        if (alias == 0 || alias > _options.TopicAliasMaximum)
        {
            topic = string.Empty;
            return false;
        }

        if (!publish.TopicName.IsEmpty)
        {
            topic = Encoding.UTF8.GetString(publish.TopicName);
            _inboundTopicAliases.Set(alias, topic);
            return true;
        }

        if (_inboundTopicAliases.TryGet(alias, out string? resolved))
        {
            topic = resolved;
            return true;
        }

        topic = string.Empty;
        return false;
    }

    /// <summary>
    /// 完成入站 QoS 2 握手。
    /// </summary>
    private async ValueTask HandlePubRelAsync(MqttPubRelPacket pubRel)
    {
        _session.RemoveInboundQos2(pubRel.PacketIdentifier);

        await SendAcknowledgementAsync(
            MqttPacketType.PubComp,
            pubRel.PacketIdentifier,
            MqttReasonCode.Success,
            _lifetime.Token).ConfigureAwait(false);
    }

    /// <summary>
    /// 把消息分发给匹配的 handler。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask DispatchAsync(
        string topic,
        ReadOnlySequence<byte> payload,
        MqttPublishPacket publish)
    {
        MqttZeroClientMessageContext context = new()
        {
            Client = _client,
            Topic = topic,
            Payload = payload,
            QualityOfServiceLevel = publish.QualityOfServiceLevel,
            Retain = publish.Retain,
            Duplicate = publish.Duplicate,
            Properties = publish.Properties,
            SubscriptionIdentifiers = publish.SubscriptionIdentifiers,
            ReceivedAt = _timeProvider.GetUtcNow()
        };

        // 主题来自 TryDecodePublish 已校验的 UTF-8（无 NUL、无通配符、无代理项），
        // 因此这里不再重复校验，直接走免校验的过滤器匹配。
        IServiceScope? scope = null;
        try
        {
            foreach (MqttZeroClientTypedMessageHandlerGroup group in _typedGroups)
            {
                if (!MatchesAny(group.TopicFilters, topic))
                {
                    continue;
                }

                scope ??= _scopeFactory.CreateScope();
                IMqttZeroClientMessageHandler handler = group.Factory(scope.ServiceProvider);
                await InvokeAsync(handler.HandleAsync, context, topic)
                    .ConfigureAwait(false);
            }

            foreach (MqttZeroClientInstanceMessageHandlerRegistration instance in _instances)
            {
                if (!instance.Subscription.TopicFilter.MatchesValidated(topic.AsSpan()))
                {
                    continue;
                }

                await InvokeAsync(instance.Handler.HandleAsync, context, topic)
                    .ConfigureAwait(false);
            }

            foreach (MqttZeroClientDelegateMessageHandlerRegistration @delegate in _delegates)
            {
                if (!@delegate.Subscription.TopicFilter.MatchesValidated(topic.AsSpan()))
                {
                    continue;
                }

                await InvokeAsync(@delegate.Handler, context, topic)
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            scope?.Dispose();
        }
    }

    /// <summary>
    /// 判断主题是否命中任一过滤器。
    /// </summary>
    private static bool MatchesAny(
        List<MqttZeroTopicFilter> topicFilters,
        string topic)
    {
        foreach (MqttZeroTopicFilter topicFilter in topicFilters)
        {
            if (topicFilter.MatchesValidated(topic.AsSpan()))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// 调用一个 handler 并隔离异常。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask InvokeAsync(
        Func<MqttZeroClientMessageContext, CancellationToken, ValueTask> handler,
        MqttZeroClientMessageContext context,
        string topic)
    {
        try
        {
            await handler(context, _lifetime.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_lifetime.IsCancellationRequested)
        {
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            MqttZeroClientLogging.HandlerFailed(_logger, topic, exception);
            _diagnostics.OnError(exception.Message);
        }
    }

    /// <summary>
    /// 定时发送 PINGREQ 并检测超时。
    /// </summary>
    private async Task RunKeepAliveLoopAsync()
    {
        TimeSpan keepAlive = _effectiveKeepAlive;
        if (keepAlive <= TimeSpan.Zero)
        {
            return;
        }

        TimeSpan interval = TimeSpan.FromMilliseconds(
            Math.Max(100, keepAlive.TotalMilliseconds / 2));
        try
        {
            while (!_lifetime.IsCancellationRequested)
            {
                await Task.Delay(interval, _lifetime.Token).ConfigureAwait(false);
                long now = Stopwatch.GetTimestamp();
                long pingTimestamp = Interlocked.Read(ref _pingTimestamp);
                if (pingTimestamp != 0)
                {
                    if (Stopwatch.GetElapsedTime(pingTimestamp) >= _options.ResponseTimeout)
                    {
                        Close("the broker did not answer PINGREQ in time");
                        return;
                    }

                    continue;
                }

                long lastWrite = Interlocked.Read(ref _lastWriteTimestamp);
                if (Stopwatch.GetElapsedTime(lastWrite) < keepAlive)
                {
                    continue;
                }

                await PingAsync(_lifetime.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception exception) when (
            exception is IOException or SocketException or ObjectDisposedException or
                InvalidOperationException or MqttZeroClientException)
        {
            Close(exception.Message);
        }
    }

    /// <summary>
    /// 周期性检查等待超时的确认。
    /// </summary>
    private async Task RunAckTimeoutLoopAsync()
    {
        TimeSpan timeout = _options.ResponseTimeout;
        if (timeout <= TimeSpan.Zero)
        {
            return;
        }

        TimeSpan interval = TimeSpan.FromMilliseconds(
            Math.Clamp(timeout.TotalMilliseconds / 4, 50, 1_000));
        try
        {
            while (!_lifetime.IsCancellationRequested)
            {
                await Task.Delay(interval, _lifetime.Token).ConfigureAwait(false);
                long now = Stopwatch.GetTimestamp();
                foreach (MqttZeroClientInflightPublishEntry entry in _session.Snapshot())
                {
                    MqttZeroClientAcknowledgementWaiter waiter = entry.Waiter;
                    if (Stopwatch.GetElapsedTime(waiter.StartedTimestamp, now) >= timeout)
                    {
                        _ = _session.TryTimeout(
                            entry.PacketIdentifier,
                            waiter,
                            waiter.Version,
                            new TimeoutException(
                                $"The MQTT client '{_clientName}' did not receive the acknowledgement in time."));
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <summary>
    /// 关闭连接并释放等待中的操作。
    /// </summary>
    internal void Close(string reason)
    {
        if (_lifetime.IsCancellationRequested)
        {
            return;
        }

        CloseReason = reason;
        _lifetime.Cancel();
        _pipe.Input.CancelPendingRead();
        _pipe.Output.CancelPendingFlush();
        MqttZeroClientException failure = new(
            $"The MQTT connection to '{_clientName}' closed: {reason}.");
        CloseException = failure;
        _connAck.TrySetException(failure);
        foreach (KeyValuePair<
            ushort,
            MqttZeroClientOperationWaiter<MqttPacket>> pair in _controlPending)
        {
            pair.Value.TrySetException(new MqttZeroClientSessionLostException(
                $"The MQTT connection to '{_clientName}' was lost before the acknowledgement arrived."));
        }

        Volatile.Read(ref _pingResponse)?.TrySetException(
            new MqttZeroClientSessionLostException(
                $"The MQTT connection to '{_clientName}' was lost before PINGRESP arrived."));

        _completion.TrySetResult();
    }
}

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
    private readonly MqttZeroClientOptions _options;
    private readonly MqttProtocolVersion _protocolVersion;
    private readonly string _clientName;
    private readonly string _clientId;
    private readonly IDuplexPipe _pipe;
    private readonly IServiceScopeFactory? _scopeFactory;
    private readonly MqttZeroClientTypedHandlerGroup[] _typedGroups;
    private readonly MqttZeroClientInstanceHandlerRegistration[] _instances;
    private readonly MqttZeroClientDelegateHandlerRegistration[] _delegates;
    private readonly ILogger _logger;
    private readonly MqttZeroClientDiagnostics _diagnostics;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly ConcurrentDictionary<ushort, MqttZeroClientAckWaiter> _pending = new();
    private readonly MqttZeroBoundedObjectPool<MqttZeroClientAckWaiter> _waiterPool = new(2_048);
    private readonly MqttZeroBoundedObjectPool<MqttPublishPacket> _publishPacketPool = new(1_024);
    private readonly TaskCompletionSource<MqttConnAckPacket> _connAck = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly MqttZeroClientPacketIdentifierSource _packetIdentifiers = new();
    private readonly HashSet<ushort> _inboundQos2 = [];
    private readonly Task _readLoop;
    private readonly Task _keepAliveLoop;
    private readonly Task _ackTimeoutLoop;
    private SemaphoreSlim? _publishWindow;
    private long _lastWriteTimestamp;
    private long _pingTimestamp;
    private int _inflightPublishes;
    private bool _disposed;

    /// <summary>
    /// 初始化连接实例并启动读写循环。
    /// </summary>
    public MqttZeroClientConnection(
        string clientName,
        string clientId,
        MqttZeroClientOptions options,
        IDuplexPipe pipe,
        IServiceScopeFactory? scopeFactory,
        IReadOnlyList<MqttZeroClientHandlerRegistration> handlers,
        ILogger logger,
        MqttZeroClientDiagnostics diagnostics,
        TimeProvider timeProvider)
    {
        _clientName = clientName;
        _clientId = clientId;
        _options = options;
        _protocolVersion = options.ProtocolVersion;
        _pipe = pipe;
        _scopeFactory = scopeFactory;
        List<MqttZeroClientTypedHandlerGroup> typedGroups = [];
        List<MqttZeroClientInstanceHandlerRegistration> instances = [];
        List<MqttZeroClientDelegateHandlerRegistration> delegates = [];
        foreach (MqttZeroClientHandlerRegistration registration in handlers)
        {
            switch (registration)
            {
                case MqttZeroClientTypedHandlerRegistration typed:
                    MqttZeroClientTypedHandlerGroup? group = null;
                    foreach (MqttZeroClientTypedHandlerGroup candidate in typedGroups)
                    {
                        if (candidate.HandlerType == typed.HandlerType)
                        {
                            group = candidate;
                            break;
                        }
                    }

                    if (group == null)
                    {
                        group = new MqttZeroClientTypedHandlerGroup
                        {
                            HandlerType = typed.HandlerType,
                            Factory = typed.Factory
                        };
                        typedGroups.Add(group);
                    }

                    group.TopicFilters.Add(typed.Subscription.TopicFilter);
                    break;
                case MqttZeroClientInstanceHandlerRegistration instance:
                    instances.Add(instance);
                    break;
                case MqttZeroClientDelegateHandlerRegistration @delegate:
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
        _lastWriteTimestamp = Stopwatch.GetTimestamp();
        _readLoop = Task.Run(RunReadLoopAsync);
        _keepAliveLoop = Task.Run(RunKeepAliveLoopAsync);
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
    /// 获取当前未完成的发布数。
    /// </summary>
    public int InflightPublishes
    {
        get
        {
            return Volatile.Read(ref _inflightPublishes);
        }
    }

    /// <summary>
    /// 发送 CONNECT 并等待 CONNACK。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask ConnectAsync(CancellationToken cancellationToken)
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
        int window = Math.Min(
            _options.MaxInflightPublishes,
            Math.Max(1, (int)ServerReceiveMaximum));
        _publishWindow = new SemaphoreSlim(window, window);
    }

    /// <summary>
    /// 发布一条消息。
    /// </summary>
    /// <param name="message">待发布的消息。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>发布确认结果。</returns>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<MqttZeroClientPublishResult> PublishAsync(
        MqttZeroClientPublishMessage message,
        CancellationToken cancellationToken)
    {
        SemaphoreSlim window = _publishWindow ??
            throw new MqttZeroClientException("The MQTT client is not connected.");

        await window.WaitAsync(cancellationToken).ConfigureAwait(false);
        Interlocked.Increment(ref _inflightPublishes);
        long started = Stopwatch.GetTimestamp();
        try
        {
            MqttZeroClientPublishResult result = message.QualityOfService switch
            {
                MqttQualityOfServiceLevel.AtMostOnce => await PublishQos0Async(
                    message,
                    cancellationToken).ConfigureAwait(false),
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
            Interlocked.Decrement(ref _inflightPublishes);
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
    public async ValueTask<MqttZeroClientSubscribeResult> SubscribeAsync(
        IReadOnlyList<MqttZeroClientSubscription> subscriptions,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(subscriptions);
        if (subscriptions.Count == 0)
        {
            return new MqttZeroClientSubscribeResult { Reasons = [] };
        }

        ushort packetIdentifier = _packetIdentifiers.Rent();
        MqttZeroClientAckWaiter? pending = null;
        try
        {
            pending = AddPending(packetIdentifier);
            MqttSubscribePacket packet = new()
            {
                PacketIdentifier = packetIdentifier
            };
            foreach (MqttZeroClientSubscription subscription in subscriptions)
            {
                packet.Subscriptions.Add(new MqttSubscriptionRequest
                {
                    TopicFilter = Utf8(subscription.TopicFilter),
                    QualityOfServiceLevel = subscription.QualityOfService,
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
            MqttSubAckPacket subAck = await WaitForAsync<MqttSubAckPacket>(
                pending,
                cancellationToken).ConfigureAwait(false);
            byte[] reasonCodes = subAck.ReasonCodes.ToArray();
            MqttZeroClientSubscribeReason[] reasons =
                new MqttZeroClientSubscribeReason[subscriptions.Count];
            for (int index = 0; index < subscriptions.Count; index++)
            {
                byte reasonCode = index < reasonCodes.Length
                    ? reasonCodes[index]
                    : (byte)MqttReasonCode.UnspecifiedError;
                reasons[index] = new MqttZeroClientSubscribeReason(
                    subscriptions[index].TopicFilter,
                    reasonCode);
            }

            return new MqttZeroClientSubscribeResult { Reasons = reasons };
        }
        finally
        {
            ReturnWaiter(ref pending, packetIdentifier);
            _packetIdentifiers.Return(packetIdentifier);
        }
    }

    /// <summary>
    /// 退订主题过滤器。
    /// </summary>
    /// <param name="topicFilters">主题过滤器。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask UnsubscribeAsync(
        IReadOnlyList<string> topicFilters,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(topicFilters);
        if (topicFilters.Count == 0)
        {
            return;
        }

        ushort packetIdentifier = _packetIdentifiers.Rent();
        MqttZeroClientAckWaiter? pending = null;
        try
        {
            pending = AddPending(packetIdentifier);
            MqttUnsubscribePacket packet = new()
            {
                PacketIdentifier = packetIdentifier
            };
            foreach (string topicFilter in topicFilters)
            {
                packet.TopicFilters.Add(Utf8(topicFilter));
            }

            await WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            _ = await WaitForAsync<MqttUnsubAckPacket>(pending, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            ReturnWaiter(ref pending, packetIdentifier);
            _packetIdentifiers.Return(packetIdentifier);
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
        Close();
        await AwaitQuietlyAsync(_readLoop).ConfigureAwait(false);
        await AwaitQuietlyAsync(_keepAliveLoop).ConfigureAwait(false);
        await AwaitQuietlyAsync(_ackTimeoutLoop).ConfigureAwait(false);
        if (_pipe is IAsyncDisposable disposablePipe)
        {
            await disposablePipe.DisposeAsync().ConfigureAwait(false);
        }

        _writeLock.Dispose();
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
        packet.WillQualityOfServiceLevel = will.QualityOfService;
        packet.WillRetain = will.Retain;
        if (_protocolVersion == MqttProtocolVersion.V500)
        {
            packet.WillDelayInterval = will.DelayInterval ?? 0;
            packet.WillProperties = new MqttPublishProperties
            {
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
            MqttPacketCodec.Encode(packet, _protocolVersion, _pipe.Output);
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
        finally
        {
            _writeLock.Release();
        }
    }

    /// <summary>
    /// 登记一个等待确认的报文标识符。
    /// </summary>
    private MqttZeroClientAckWaiter AddPending(ushort packetIdentifier)
    {
        MqttZeroClientAckWaiter waiter = _waiterPool.TryRent(
            out MqttZeroClientAckWaiter? rented)
            ? rented
            : new MqttZeroClientAckWaiter();
        waiter.Reset();
        if (!_pending.TryAdd(packetIdentifier, waiter))
        {
            throw new InvalidOperationException(
                $"The MQTT packet identifier {packetIdentifier} is already pending.");
        }

        return waiter;
    }

    /// <summary>
    /// 等待指定类型的确认报文。
    /// </summary>
    private static async ValueTask<T> WaitForAsync<T>(
        MqttZeroClientAckWaiter waiter,
        CancellationToken cancellationToken)
        where T : MqttPacket
    {
        if (cancellationToken.CanBeCanceled)
        {
            using CancellationTokenRegistration registration =
                cancellationToken.Register(static state =>
                {
                    if (state is (MqttZeroClientAckWaiter waiter, int version))
                    {
                        waiter.TrySetException(
                            version,
                            new OperationCanceledException(
                                "The MQTT operation was canceled."));
                    }
                }, (waiter, waiter.Version));
            return (T)await waiter.AsValueTask().ConfigureAwait(false);
        }

        return (T)await waiter.AsValueTask().ConfigureAwait(false);
    }

    /// <summary>
    /// 按 QoS 0 发布。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MqttZeroClientPublishResult> PublishQos0Async(
        MqttZeroClientPublishMessage message,
        CancellationToken cancellationToken)
    {
        byte[] topicBuffer = RentTopic(message.Topic, out ReadOnlySequence<byte> topic);
        MqttPublishPacket packet = RentPublishPacket(message, topic, 0);
        try
        {
            await WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            _diagnostics.OnPublishSent();
            return new MqttZeroClientPublishResult(0, MqttReasonCode.Success);
        }
        finally
        {
            ReturnPublishPacket(packet);
            ArrayPool<byte>.Shared.Return(topicBuffer);
        }
    }

    /// <summary>
    /// 按 QoS 1 发布并等待 PUBACK。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MqttZeroClientPublishResult> PublishQos1Async(
        MqttZeroClientPublishMessage message,
        CancellationToken cancellationToken)
    {
        ushort packetIdentifier = _packetIdentifiers.Rent();
        MqttZeroClientAckWaiter? pending = null;
        byte[] topicBuffer = RentTopic(message.Topic, out ReadOnlySequence<byte> topic);
        MqttPublishPacket packet = RentPublishPacket(message, topic, packetIdentifier);
        try
        {
            pending = AddPending(packetIdentifier);
            await WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            _diagnostics.OnPublishSent();
            MqttPubAckPacket acknowledgement =
                await WaitForAsync<MqttPubAckPacket>(pending, cancellationToken)
                    .ConfigureAwait(false);
            return new MqttZeroClientPublishResult(
                packetIdentifier,
                acknowledgement.ReasonCode);
        }
        finally
        {
            ReturnPublishPacket(packet);
            ArrayPool<byte>.Shared.Return(topicBuffer);
            ReturnWaiter(ref pending, packetIdentifier);
            _packetIdentifiers.Return(packetIdentifier);
        }
    }

    /// <summary>
    /// 按 QoS 2 发布并完成完整握手。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MqttZeroClientPublishResult> PublishQos2Async(
        MqttZeroClientPublishMessage message,
        CancellationToken cancellationToken)
    {
        ushort packetIdentifier = _packetIdentifiers.Rent();
        MqttZeroClientAckWaiter? waiter = null;
        byte[] topicBuffer = RentTopic(message.Topic, out ReadOnlySequence<byte> topic);
        MqttPublishPacket packet = RentPublishPacket(message, topic, packetIdentifier);
        try
        {
            waiter = AddPending(packetIdentifier);
            await WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            _diagnostics.OnPublishSent();
            MqttPubRecPacket acknowledgement =
                await WaitForAsync<MqttPubRecPacket>(waiter, cancellationToken)
                    .ConfigureAwait(false);
            ReturnWaiter(ref waiter, packetIdentifier);
            if (acknowledgement.ReasonCode >= MqttReasonCode.UnspecifiedError)
            {
                return new MqttZeroClientPublishResult(
                    packetIdentifier,
                    acknowledgement.ReasonCode);
            }

            waiter = AddPending(packetIdentifier);
            await WriteAsync(
                new MqttPubRelPacket
                {
                    PacketIdentifier = packetIdentifier,
                    ReasonCode = MqttReasonCode.Success
                },
                cancellationToken).ConfigureAwait(false);
            MqttPubCompPacket completion =
                await WaitForAsync<MqttPubCompPacket>(waiter, cancellationToken)
                    .ConfigureAwait(false);
            return new MqttZeroClientPublishResult(
                packetIdentifier,
                completion.ReasonCode);
        }
        finally
        {
            ReturnPublishPacket(packet);
            ArrayPool<byte>.Shared.Return(topicBuffer);
            ReturnWaiter(ref waiter, packetIdentifier);
            _packetIdentifiers.Return(packetIdentifier);
        }
    }

    /// <summary>
    /// 把主题编码到池化缓冲。
    /// </summary>
    private static byte[] RentTopic(
        string topic,
        out ReadOnlySequence<byte> topicSequence)
    {
        int count = Encoding.UTF8.GetByteCount(topic);
        byte[] buffer = ArrayPool<byte>.Shared.Rent(Math.Max(count, 1));
        int written = Encoding.UTF8.GetBytes(topic, buffer);
        topicSequence = new ReadOnlySequence<byte>(buffer.AsMemory(0, written));
        return buffer;
    }

    /// <summary>
    /// 租用一个 PUBLISH 报文并填充字段。
    /// </summary>
    private MqttPublishPacket RentPublishPacket(
        MqttZeroClientPublishMessage message,
        ReadOnlySequence<byte> topic,
        ushort packetIdentifier)
    {
        MqttPublishPacket packet = _publishPacketPool.TryRent(
            out MqttPublishPacket? rented)
            ? rented
            : new MqttPublishPacket();
        packet.TopicName = topic;
        packet.Payload = message.Payload;
        packet.QualityOfServiceLevel = message.QualityOfService;
        packet.PacketIdentifier = packetIdentifier;
        packet.Retain = message.Retain;
        packet.Duplicate = false;
        packet.TopicAlias = null;
        packet.SubscriptionIdentifiers = Array.Empty<uint>();
        bool hasProperties = _protocolVersion == MqttProtocolVersion.V500 &&
            (message.PayloadFormatIndicator.HasValue ||
                message.MessageExpiryInterval.HasValue ||
                message.ContentType != null ||
                message.ResponseTopic != null ||
                message.CorrelationData.HasValue ||
                message.UserProperties.Count > 0);
        packet.Properties = hasProperties
            ? new MqttPublishProperties
            {
                PayloadFormatIndicator = message.PayloadFormatIndicator,
                MessageExpiryInterval = message.MessageExpiryInterval,
                ContentType = message.ContentType,
                ResponseTopic = message.ResponseTopic,
                CorrelationData = message.CorrelationData,
                UserProperties = message.UserProperties
            }
            : MqttPublishProperties.Empty;
        return packet;
    }

    /// <summary>
    /// 归还 PUBLISH 报文并清理字段。
    /// </summary>
    private void ReturnPublishPacket(MqttPublishPacket packet)
    {
        packet.TopicName = ReadOnlySequence<byte>.Empty;
        packet.Payload = ReadOnlySequence<byte>.Empty;
        packet.Properties = MqttPublishProperties.Empty;
        packet.PacketIdentifier = 0;
        packet.Retain = false;
        packet.Duplicate = false;
        packet.TopicAlias = null;
        packet.SubscriptionIdentifiers = Array.Empty<uint>();
        _publishPacketPool.Return(packet);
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
                while (MqttPacketCodec.TryDecode(
                    buffer,
                    _protocolVersion,
                    out MqttPacket? packet,
                    out long consumed))
                {
                    buffer = buffer.Slice(consumed);
                    if (packet != null)
                    {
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
                break;
            case MqttPublishPacket publish:
                await HandlePublishAsync(publish).ConfigureAwait(false);
                break;
            case MqttPubAckPacket pubAck:
                CompletePending(pubAck.PacketIdentifier, pubAck);
                break;
            case MqttPubRecPacket pubRec:
                CompletePending(pubRec.PacketIdentifier, pubRec);
                break;
            case MqttPubCompPacket pubComp:
                CompletePending(pubComp.PacketIdentifier, pubComp);
                break;
            case MqttSubAckPacket subAck:
                CompletePending(subAck.PacketIdentifier, subAck);
                break;
            case MqttUnsubAckPacket unsubAck:
                CompletePending(unsubAck.PacketIdentifier, unsubAck);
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
        }
    }

    /// <summary>
    /// 完成等待中的确认。
    /// </summary>
    private void CompletePending(ushort packetIdentifier, MqttPacket packet)
    {
        if (_pending.TryGetValue(
            packetIdentifier,
            out MqttZeroClientAckWaiter? pending))
        {
            pending.TrySetResult(pending.Version, packet);
        }
    }

    /// <summary>
    /// 归还等待器并移除登记。
    /// </summary>
    private void ReturnWaiter(
        ref MqttZeroClientAckWaiter? waiter,
        ushort packetIdentifier)
    {
        if (waiter == null)
        {
            return;
        }

        _pending.TryRemove(packetIdentifier, out _);
        _waiterPool.Return(waiter);
        waiter = null;
    }

    /// <summary>
    /// 处理入站发布并分发。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask HandlePublishAsync(MqttPublishPacket publish)
    {
        string topic = Encoding.UTF8.GetString(publish.TopicName);
        _diagnostics.OnPublishReceived();
        bool qos2 = publish.QualityOfServiceLevel == MqttQualityOfServiceLevel.ExactlyOnce;
        if (qos2)
        {
            lock (_inboundQos2)
            {
                if (!_inboundQos2.Add(publish.PacketIdentifier))
                {
                    return;
                }
            }
        }

        int payloadLength = checked((int)publish.Payload.Length);
        byte[] payloadBuffer = ArrayPool<byte>.Shared.Rent(payloadLength);
        try
        {
            publish.Payload.CopyTo(payloadBuffer);
            await DispatchAsync(
                topic,
                payloadBuffer.AsMemory(0, payloadLength),
                publish).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(payloadBuffer);
        }

        if (publish.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtLeastOnce)
        {
            await WriteAsync(
                new MqttPubAckPacket
                {
                    PacketIdentifier = publish.PacketIdentifier,
                    ReasonCode = MqttReasonCode.Success
                },
                _lifetime.Token).ConfigureAwait(false);
        }
        else if (qos2)
        {
            await WriteAsync(
                new MqttPubRecPacket
                {
                    PacketIdentifier = publish.PacketIdentifier,
                    ReasonCode = MqttReasonCode.Success
                },
                _lifetime.Token).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 完成入站 QoS 2 握手。
    /// </summary>
    private async ValueTask HandlePubRelAsync(MqttPubRelPacket pubRel)
    {
        lock (_inboundQos2)
        {
            _inboundQos2.Remove(pubRel.PacketIdentifier);
        }

        await WriteAsync(
            new MqttPubCompPacket
            {
                PacketIdentifier = pubRel.PacketIdentifier,
                ReasonCode = MqttReasonCode.Success
            },
            _lifetime.Token).ConfigureAwait(false);
    }

    /// <summary>
    /// 把消息分发给匹配的 handler。
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask DispatchAsync(
        string topic,
        ReadOnlyMemory<byte> payload,
        MqttPublishPacket publish)
    {
        MqttZeroClientMessageContext context = new()
        {
            ClientName = _clientName,
            ClientId = _clientId,
            Topic = topic,
            Payload = payload,
            QualityOfService = publish.QualityOfServiceLevel,
            Retain = publish.Retain,
            Duplicate = publish.Duplicate,
            UserProperties = publish.Properties.UserProperties,
            ContentType = publish.Properties.ContentType,
            ResponseTopic = publish.Properties.ResponseTopic,
            CorrelationData = publish.Properties.CorrelationData,
            SubscriptionIdentifiers = publish.SubscriptionIdentifiers,
            ReceivedAt = _timeProvider.GetUtcNow()
        };

        IServiceScope? scope = null;
        try
        {
            foreach (MqttZeroClientTypedHandlerGroup group in _typedGroups)
            {
                if (!MatchesAny(group.TopicFilters, topic))
                {
                    continue;
                }

                IServiceScopeFactory scopeFactory = _scopeFactory ??
                    throw new MqttZeroClientException(
                        $"MQTT client '{_clientName}' uses typed handlers but no scope factory is available.");
                scope ??= scopeFactory.CreateScope();
                IMqttZeroClientHandler handler = group.Factory(scope.ServiceProvider);
                await InvokeAsync(handler.HandleAsync, context, topic)
                    .ConfigureAwait(false);
            }

            foreach (MqttZeroClientInstanceHandlerRegistration instance in _instances)
            {
                if (!MqttZeroTopicFilter.Matches(
                    instance.Subscription.TopicFilter,
                    topic))
                {
                    continue;
                }

                await InvokeAsync(instance.Handler.HandleAsync, context, topic)
                    .ConfigureAwait(false);
            }

            foreach (MqttZeroClientDelegateHandlerRegistration @delegate in _delegates)
            {
                if (!MqttZeroTopicFilter.Matches(
                    @delegate.Subscription.TopicFilter,
                    topic))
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
    private static bool MatchesAny(List<string> topicFilters, string topic)
    {
        foreach (string topicFilter in topicFilters)
        {
            if (MqttZeroTopicFilter.Matches(topicFilter, topic))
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
        TimeSpan keepAlive = _options.KeepAlive;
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

                await WriteAsync(new MqttPingReqPacket(), _lifetime.Token)
                    .ConfigureAwait(false);
                Interlocked.Exchange(ref _pingTimestamp, Stopwatch.GetTimestamp());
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
                foreach (KeyValuePair<ushort, MqttZeroClientAckWaiter> pair in _pending)
                {
                    MqttZeroClientAckWaiter waiter = pair.Value;
                    if (Stopwatch.GetElapsedTime(waiter.StartedTimestamp, now) >= timeout)
                    {
                        waiter.TrySetException(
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
    private void Close()
    {
        Close("the connection was closed");
    }

    /// <summary>
    /// 关闭连接并释放等待中的操作。
    /// </summary>
    private void Close(string reason)
    {
        if (_lifetime.IsCancellationRequested)
        {
            return;
        }

        _lifetime.Cancel();
        _pipe.Input.CancelPendingRead();
        _pipe.Output.CancelPendingFlush();
        MqttZeroClientException failure = new(
            $"The MQTT connection to '{_clientName}' closed: {reason}.");
        _connAck.TrySetException(failure);
        foreach (KeyValuePair<ushort, MqttZeroClientAckWaiter> pair in _pending)
        {
            pair.Value.TrySetException(
                pair.Value.Version,
                new MqttZeroClientSessionLostException(
                    $"The MQTT connection to '{_clientName}' was lost before the acknowledgement arrived."));
        }

        _completion.TrySetResult();
    }
}

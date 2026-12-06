using MqttZero.Memory;
using MqttZero.Server.Observers;
using MqttZero.Server.Egress;
using MqttZero.Server.Scheduling;
using MqttZero.Protocol;
using MqttZero.Server.Sessions;
using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Net;

using MqttZero.Server.Memory;

namespace MqttZero.Server.Clients;

/// <summary>
/// 一条 MQTT 客户端连接的读循环、写门与出站协调。
/// </summary>
internal sealed class MqttZeroClientConnection : IAsyncDisposable
{
    private static long NextConnectionId;
    private static readonly TimeSpan WriteGateTimeout = TimeSpan.FromSeconds(2);

    private readonly MqttZeroPacketWriter _bufferWriter = new();
    private readonly MqttZeroBufferPool _bufferPool;
    private readonly CancellationTokenSource _closed = new();
    private readonly MqttZeroEgressControlFramePool _controlFrames;
    private readonly PipeWriter _writer;
    private readonly MqttZeroPipeWriterDiagnostics? _writerDiagnostics;
    private readonly MqttZeroOrderingDiagnostics? _orderingDiagnostics;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly DateTimeOffset _connectedAt;
    private MqttZeroSessionEgress? _egress;
    private MqttZeroTopicAliasTable? _inboundTopicAliases;
    private readonly TimeProvider _timeProvider;
    private int _disposed;
    private int _pendingControlWrites;
    private int _writersInFlight;
    private long _lastPacketReceivedTicks;
    private long _packetsReceived;
    private long _packetsSent;
    private long _bytesReceived;
    private long _bytesSent;
    private long _messagesReceived;
    private long _messagesSent;
    private long _lastWriterDiagnosticsMessages;

    /// <summary>
    /// 初始化 MqttZeroClientConnection 的新实例。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="remoteEndPoint">远端EndPoint。</param>
    /// <param name="isSecure">对应的 isSecure。</param>
    /// <param name="isWebSocket">对应的 isWebSocket。</param>
    /// <param name="keepAliveSeconds">对应的 keepAliveSeconds。</param>
    /// <param name="receiveMaximum">receive最大。</param>
    /// <param name="maximumPacketSize">最大报文大小。</param>
    /// <param name="timeProvider">时间Provider。</param>
    /// <param name="protocolVersion">协议版本。</param>
    /// <param name="bufferPool">缓冲区池。</param>
    /// <param name="allowPacketFragmentation">allow报文Fragmentation。</param>
    /// <param name="requestProblemInformation">对应的 requestProblemInformation。</param>
    /// <param name="requestResponseInformation">对应的 requestResponseInformation。</param>
    /// <param name="shardId">分片Id。</param>
    public MqttZeroClientConnection(
        PipeWriter writer,
        EndPoint? remoteEndPoint,
        bool isSecure,
        bool isWebSocket,
        ushort keepAliveSeconds,
        ushort receiveMaximum,
        uint maximumPacketSize,
        TimeProvider timeProvider,
        MqttProtocolVersion protocolVersion,
        MqttZeroBufferPool? bufferPool = null,
        bool allowPacketFragmentation = true,
        bool requestProblemInformation = true,
        bool requestResponseInformation = false,
        int shardId = 0)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(shardId);
        if (protocolVersion == MqttProtocolVersion.Unknown)
        {
            throw new ArgumentOutOfRangeException(
                nameof(protocolVersion),
                protocolVersion,
                "The MQTT protocol version must be known for a client connection.");
        }

        _bufferPool = bufferPool ?? MqttZeroBufferPool.Shared;
        _controlFrames = new MqttZeroEgressControlFramePool(_bufferPool);
        ConnectionId = Interlocked.Increment(ref NextConnectionId);
        ShardId = shardId;
        if (AppContext.TryGetSwitch(
                MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                out bool diagnosticsEnabled) &&
            diagnosticsEnabled)
        {
            _writerDiagnostics =
                new MqttZeroPipeWriterDiagnostics(writer);
            _writer = _writerDiagnostics;
            _orderingDiagnostics =
                new MqttZeroOrderingDiagnostics(
                    $"connection:{ConnectionId}");
        }
        else
        {
            _writer = writer;
        }
        _timeProvider = timeProvider;
        RemoteEndPoint = remoteEndPoint;
        IsSecure = isSecure;
        IsWebSocket = isWebSocket;
        KeepAliveSeconds = keepAliveSeconds;
        ReceiveMaximum = receiveMaximum;
        MaximumPacketSize = maximumPacketSize;
        AllowPacketFragmentation = allowPacketFragmentation;
        RequestProblemInformation = requestProblemInformation;
        RequestResponseInformation = requestResponseInformation;
        ProtocolVersion = protocolVersion;
        Volatile.Write(
            ref _lastPacketReceivedTicks,
            timeProvider.GetUtcNow().UtcTicks);
        _connectedAt = LastPacketReceivedAt;
    }

    /// <summary>
    /// 远端EndPoint。
    /// </summary>
    public EndPoint? RemoteEndPoint { get; }

    /// <summary>
    /// 连接Id。
    /// </summary>
    internal long ConnectionId { get; }

    /// <summary>
    /// 分片Id。
    /// </summary>
    internal int ShardId { get; set; }

    /// <summary>
    /// 协议版本。
    /// </summary>
    internal MqttProtocolVersion ProtocolVersion { get; }

    /// <summary>
    /// Egress 的值。
    /// </summary>
    internal MqttZeroSessionEgress? Egress
    {
        get
        {
            return _egress;
        }
    }

    /// <summary>
    /// 挂接出站。
    /// </summary>
    /// <param name="egress">出站。</param>
    internal void AttachEgress(MqttZeroSessionEgress egress)
    {
        ArgumentNullException.ThrowIfNull(egress);
        _egress = egress;
    }

    /// <summary>
    /// 判断是否Secure。
    /// </summary>
    public bool IsSecure { get; }

    /// <summary>
    /// 判断是否WebSocket。
    /// </summary>
    public bool IsWebSocket { get; }

    /// <summary>
    /// KeepAliveSeconds 的值。
    /// </summary>
    public ushort KeepAliveSeconds { get; }

    /// <summary>
    /// Receive最大。
    /// </summary>
    public ushort ReceiveMaximum { get; }

    /// <summary>
    /// 最大报文大小。
    /// </summary>
    public uint MaximumPacketSize { get; }

    /// <summary>
    /// Allow报文Fragmentation。
    /// </summary>
    public bool AllowPacketFragmentation { get; }

    /// <summary>
    /// RequestProblemInformation 的值。
    /// </summary>
    public bool RequestProblemInformation { get; }

    /// <summary>
    /// RequestResponseInformation 的值。
    /// </summary>
    public bool RequestResponseInformation { get; }

    /// <summary>
    /// 获取或设置客户端信息；由连接受理流程在握手时赋值，测试可直接构造连接。
    /// </summary>
    public MqttZeroClientConnectionInfo ClientInfo { get; set; } = null!;

    /// <summary>
    /// HasPendingControlWrites 的值。
    /// </summary>
    internal bool HasPendingControlWrites
    {
        get
        {
            return Volatile.Read(ref _pendingControlWrites) > 0;
        }
    }

    /// <summary>
    /// 判断是否Connected客户端Counted。
    /// </summary>
    public bool IsConnectedClientCounted { get; set; }

    /// <summary>
    /// 获取或设置已连接客户端句柄；由连接受理流程在握手时赋值，测试可直接构造连接。
    /// </summary>
    public MqttZeroConnectedClient ConnectedClient { get; set; } = null!;

    /// <summary>
    /// 断开类型。
    /// </summary>
    public MqttZeroDisconnectType DisconnectType { get; set; } = MqttZeroDisconnectType.ConnectionLost;

    /// <summary>
    /// 关闭原因代码。
    /// </summary>
    public MqttReasonCode? CloseReasonCode { get; internal set; }

    /// <summary>
    /// 获取最后一次收到报文的 UTC 时间。底层以单个 tick 值存储，读取方不会读到被撕裂的时间戳。
    /// </summary>
    public DateTimeOffset LastPacketReceivedAt
    {
        get
        {
            return new DateTimeOffset(
                Volatile.Read(ref _lastPacketReceivedTicks),
                TimeSpan.Zero);
        }
    }

    /// <summary>
    /// 判断是否ReadingIncomplete报文。
    /// </summary>
    public bool IsReadingIncompletePacket { get; set; }

    /// <summary>
    /// IsClosed 的值。
    /// </summary>
    internal bool IsClosed
    {
        get
        {
            return Volatile.Read(ref _disposed) != 0 ||
                _closed.IsCancellationRequested;
        }
    }

    /// <summary>
    /// ClosedToken 的值。
    /// </summary>
    public CancellationToken ClosedToken
    {
        get
        {
            return _closed.Token;
        }
    }

    /// <summary>
    /// Mark报文Received。
    /// </summary>
    /// <param name="timeProvider">时间Provider。</param>
    public void MarkPacketReceived(TimeProvider timeProvider)
    {
        Volatile.Write(
            ref _lastPacketReceivedTicks,
            timeProvider.GetUtcNow().UtcTicks);
        Interlocked.Increment(ref _packetsReceived);
    }

    /// <summary>
    /// Mark报文Received。
    /// </summary>
    /// <param name="timeProvider">时间Provider。</param>
    /// <param name="byteCount">字节数量。</param>
    /// <param name="applicationMessage">application消息。</param>
    public void MarkPacketReceived(
        TimeProvider timeProvider,
        long byteCount,
        bool applicationMessage)
    {
        Volatile.Write(
            ref _lastPacketReceivedTicks,
            timeProvider.GetUtcNow().UtcTicks);
        Interlocked.Increment(ref _packetsReceived);
        Interlocked.Add(ref _bytesReceived, byteCount);
        if (applicationMessage)
        {
            Interlocked.Increment(ref _messagesReceived);
        }
    }

    /// <summary>
    /// 获取统计。
    /// </summary>
    /// <returns>对应的结果。</returns>
    public MqttZeroClientStatistics GetStatistics()
    {
        return new MqttZeroClientStatistics
        {
            ConnectedAt = _connectedAt,
            LastPacketReceivedAt = LastPacketReceivedAt,
            PacketsReceived = Interlocked.Read(ref _packetsReceived),
            PacketsSent = Interlocked.Read(ref _packetsSent),
            BytesReceived = Interlocked.Read(ref _bytesReceived),
            BytesSent = Interlocked.Read(ref _bytesSent),
            MessagesReceived = Interlocked.Read(ref _messagesReceived),
            MessagesSent = Interlocked.Read(ref _messagesSent)
        };
    }

    /// <summary>
    /// 设置入站主题别名。
    /// </summary>
    /// <param name="alias">别名。</param>
    /// <param name="topic">主题。</param>
    public void SetInboundTopicAlias(ushort alias, ReadOnlySequence<byte> topic)
    {
        (_inboundTopicAliases ??= new MqttZeroTopicAliasTable(
            _bufferPool)).Set(alias, topic);
    }

    /// <summary>
    /// 尝试Get入站主题别名。
    /// </summary>
    /// <param name="alias">别名。</param>
    /// <param name="topic">主题。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public bool TryGetInboundTopicAlias(ushort alias, out ReadOnlyMemory<byte> topic)
    {
        if (_inboundTopicAliases != null)
        {
            return _inboundTopicAliases.TryGet(alias, out topic);
        }

        topic = ReadOnlyMemory<byte>.Empty;
        return false;
    }

    /// <summary>
    /// 发送。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendAsync(MqttPacket packet, CancellationToken cancellationToken)
    {
        MqttZeroEgressControlFrame? frame;
        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            _bufferWriter.Clear();
            MqttPacketCodec.Encode(packet, ProtocolVersion, _bufferWriter);
            if (_bufferWriter.WrittenCount > MaximumPacketSize)
            {
                throw new InvalidOperationException(
                    "The outbound MQTT packet exceeds the client maximum packet size.");
            }

            frame = TryRentEgressControlFrame(_bufferWriter.WrittenCount);
            if (frame != null)
            {
                Span<byte> destination = frame.Writer.GetSpan(
                    _bufferWriter.WrittenCount);
                _bufferWriter.WrittenMemory.Span.CopyTo(destination);
                frame.Writer.Advance(_bufferWriter.WrittenCount);
            }
            else
            {
                BeginControlWrite();
                try
                {
                    _ = await _writer.WriteAsync(
                        _bufferWriter.WrittenMemory,
                        cancellationToken).ConfigureAwait(false);
                    _ = await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
                    MarkPacketSent(
                        _bufferWriter.WrittenCount,
                        packet is MqttPublishPacket);
                }
                finally
                {
                    EndControlWrite();
                }

                return;
            }
        }

        await PostControlFrameAsync(frame, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// 写入Encoded控制批次。
    /// </summary>
    /// <param name="frames">帧。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal async ValueTask WriteEncodedControlBatchAsync(
        IReadOnlyList<MqttZeroEgressControlFrame> frames,
        CancellationToken cancellationToken)
    {
        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            BeginControlWrite();
            try
            {
                for (int index = 0; index < frames.Count; index++)
                {
                    _ = await _writer.WriteAsync(
                        frames[index].EncodedMemory,
                        cancellationToken).ConfigureAwait(false);
                }

                _ = await _writer.FlushAsync(cancellationToken)
                    .ConfigureAwait(false);
                for (int index = 0; index < frames.Count; index++)
                {
                    MarkPacketSent(frames[index].EncodedLength, false);
                }
            }
            finally
            {
                EndControlWrite();
            }
        }
    }

    /// <summary>
    /// 发送发布。
    /// </summary>
    /// <param name="message">消息。</param>
    /// <param name="duplicate">对应的 duplicate。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendPublishAsync(
        MqttZeroQueuedMessage message,
        bool duplicate,
        CancellationToken cancellationToken)
    {
        await WritePublishPacketAsync(
            message.Lease.TopicSequence,
            message.Lease.PropertiesSequence,
            message.Lease.PayloadSequence,
            message.QualityOfServiceLevel,
            message.PacketIdentifier,
            duplicate,
            message.Retain,
            message.ExpiresAt,
            message.SubscriptionIdentifiers,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// 发送发布批次。
    /// </summary>
    /// <param name="messages">消息。</param>
    /// <param name="useWholePacketSpan">是否使用整包单 Span。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <param name="duplicate">对应的 duplicate。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal async ValueTask SendPublishBatchAsync(
        IReadOnlyList<MqttZeroQueuedMessage> messages,
        bool useWholePacketSpan,
        CancellationToken cancellationToken,
        bool duplicate = false)
    {
        if (messages.Count == 0)
        {
            return;
        }

        if (!AllowPacketFragmentation)
        {
            for (int index = 0; index < messages.Count; index++)
            {
                await SendPublishAsync(
                    messages[index],
                    duplicate,
                    cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        int encodedBytes;
        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            encodedBytes = WritePublishBatch(
                messages,
                useWholePacketSpan,
                duplicate);
            _ = await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        MarkPublishBatchSent(messages.Count, encodedBytes);
    }

    /// <summary>
    /// 编码发布批次。
    /// </summary>
    /// <param name="messages">消息。</param>
    /// <param name="useWholePacketSpan">是否使用整包单 Span。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    internal async ValueTask<int> EncodePublishBatchAsync(
        IReadOnlyList<MqttZeroQueuedMessage> messages,
        bool useWholePacketSpan,
        CancellationToken cancellationToken)
    {
        if (!AllowPacketFragmentation || messages.Count == 0)
        {
            return 0;
        }

        int encodedBytes;
        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            encodedBytes = WritePublishBatch(
                messages,
                useWholePacketSpan);
        }

        MarkPublishBatchSent(messages.Count, encodedBytes);
        return encodedBytes;
    }

    /// <summary>
    /// 写入发布批次。
    /// </summary>
    /// <param name="messages">消息。</param>
    /// <param name="useWholePacketSpan">是否使用整包单 Span。</param>
    /// <param name="duplicate">对应的 duplicate。</param>
    /// <returns>计算得到的数值。</returns>
    private int WritePublishBatch(
        IReadOnlyList<MqttZeroQueuedMessage> messages,
        bool useWholePacketSpan,
        bool duplicate = false)
    {
        int encodedBytes = 0;
        DateTimeOffset now = _timeProvider.GetUtcNow();
        bool supportsProperties = ProtocolVersion.SupportsProperties();
        for (int index = 0; index < messages.Count; index++)
        {
            MqttZeroQueuedMessage message = messages[index];
            long diagnosticOrdinal = message.Lease.DiagnosticOrdinal;
            _orderingDiagnostics?.Observe(
                MqttZeroOrderingBoundary.WriteGate,
                diagnosticOrdinal);
            MqttZeroPublishView view = new(
                message.Lease.TopicSequence,
                message.Lease.PropertiesSequence,
                message.Lease.PayloadSequence,
                message.QualityOfServiceLevel,
                message.PacketIdentifier,
                duplicate,
                message.Retain,
                GetRemainingMessageExpiry(message.ExpiresAt, now),
                null,
                message.SubscriptionIdentifiers,
                null);
            if (useWholePacketSpan)
            {
                MqttZeroPublishWritePlan plan =
                    MqttPublishPacketCodec.CreateWritePlan(
                        view,
                        ProtocolVersion);
                if (plan.EncodedLength > MaximumPacketSize)
                {
                    throw new InvalidOperationException(
                        "The outbound MQTT packet exceeds the client maximum packet size.");
                }

                _ = MqttPublishPacketCodec.EncodeContiguousToWriter(
                    view,
                    ProtocolVersion,
                    plan,
                    _bufferWriter,
                    _writer);
                _orderingDiagnostics?.Observe(
                    MqttZeroOrderingBoundary.PipeAdvance,
                    diagnosticOrdinal);
                encodedBytes += plan.EncodedLength;
                continue;
            }

            int encodedLength;
            int propertyLength = -1;
            if (supportsProperties &&
                message.IsEncodedLengthValidFor(MaximumPacketSize))
            {
                encodedLength = message.EncodedLength;
            }
            else
            {
                propertyLength = supportsProperties
                    ? MqttPublishPacketCodec.GetPropertyLength(view)
                    : 0;
                encodedLength = MqttPublishPacketCodec.GetEncodedLength(
                    view,
                    ProtocolVersion,
                    propertyLength);
            }

            if (encodedLength > MaximumPacketSize)
            {
                throw new InvalidOperationException(
                    "The outbound MQTT packet exceeds the client maximum packet size.");
            }

            if (supportsProperties &&
                messages.Count == 1 &&
                message.Lease.Payload.Length >= 64 * 1024)
            {
                MqttZeroPublishPacketBuffer buffer =
                    MqttPublishPacketCodec.EncodeHeader(
                        view,
                        _bufferWriter);
                Span<byte> destination =
                    _writer.GetSpan(encodedLength);
                buffer.Header.Span.CopyTo(destination);
                int offset = buffer.Header.Length;
                foreach (ReadOnlyMemory<byte> segment in buffer.Payload)
                {
                    segment.Span.CopyTo(destination[offset..]);
                    offset += segment.Length;
                }

                if (offset != encodedLength)
                {
                    throw new InvalidOperationException(
                        "The contiguous PUBLISH encoding length is inconsistent.");
                }

                _writer.Advance(encodedLength);
            }
            else if (message.Lease.Payload.Length < 64 * 1024 &&
                message.Lease.Properties.IsEmpty)
            {
                _ = MqttPublishPacketCodec.EncodeToWriter(
                    view, ProtocolVersion,
                    _bufferWriter,
                    _writer);
            }
            else
            {
                if (propertyLength >= 0)
                {
                    MqttPublishPacketCodec.Encode(
                        view, ProtocolVersion,
                        _writer,
                        propertyLength);
                }
                else
                {
                    MqttPublishPacketCodec.Encode(
                        view, ProtocolVersion,
                        _writer);
                }
            }

            _orderingDiagnostics?.Observe(
                MqttZeroOrderingBoundary.PipeAdvance,
                diagnosticOrdinal);
            encodedBytes += encodedLength;
        }

        return encodedBytes;
    }

    /// <summary>
    /// Mark发布批次Sent。
    /// </summary>
    /// <param name="messageCount">消息数量。</param>
    /// <param name="encodedBytes">encoded字节数。</param>
    private void MarkPublishBatchSent(
        int messageCount,
        int encodedBytes)
    {
        Interlocked.Add(ref _packetsSent, messageCount);
        Interlocked.Add(ref _bytesSent, encodedBytes);
        Interlocked.Add(ref _messagesSent, messageCount);
        EmitWriterDiagnosticsIfDue();
    }

    /// <summary>
    /// 达到采样间隔时输出当前目标写入器统计。
    /// </summary>
    private void EmitWriterDiagnosticsIfDue()
    {
        MqttZeroPipeWriterDiagnostics? diagnostics =
            _writerDiagnostics;
        if (diagnostics == null)
        {
            return;
        }

        const int Interval = 4096;
        long messages = Interlocked.Read(ref _messagesSent);
        long previous = Volatile.Read(
            ref _lastWriterDiagnosticsMessages);
        if (messages - previous < Interval)
        {
            return;
        }

        if (Interlocked.CompareExchange(
                ref _lastWriterDiagnosticsMessages,
                messages,
                previous) != previous)
        {
            return;
        }

        MqttZeroPipeWriterDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        double averageFlushMicroseconds = snapshot.FlushCount == 0
            ? 0
            : snapshot.FlushTicks * 1_000_000d /
                System.Diagnostics.Stopwatch.Frequency /
                snapshot.FlushCount;
        Console.Error.WriteLine(
            FormattableString.Invariant(
                $"WRITER_DIAG connection={ConnectionId} remote={RemoteEndPoint} messages={messages} get-span={snapshot.GetSpanCount} zero-hint={snapshot.ZeroHintCount} max-request={snapshot.MaximumRequestedBytes} max-returned={snapshot.MaximumReturnedBytes} advances={snapshot.AdvanceCount} advanced-bytes={snapshot.AdvancedBytes} write-async={snapshot.WriteAsyncCount} max-write-async={snapshot.MaximumWriteAsyncBytes} flushes={snapshot.FlushCount} avg-flush-us={averageFlushMicroseconds:F2}"));
    }

    /// <summary>
    /// 刷出Output。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    internal async ValueTask<FlushResult> FlushOutputAsync(
        CancellationToken cancellationToken)
    {
        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            return await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 发送发布。
    /// </summary>
    /// <param name="lease">租约。</param>
    /// <param name="qualityOfServiceLevel">服务质量ServiceLevel。</param>
    /// <param name="retain">保留。</param>
    /// <param name="subscriptionIdentifier">订阅标识符。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="duplicate">对应的 duplicate。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendPublishAsync(
        MqttZeroMessageLease lease,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        bool retain,
        uint? subscriptionIdentifier,
        ushort packetIdentifier,
        bool duplicate,
        CancellationToken cancellationToken)
    {
        await SendPublishWithIdentifiersAsync(
            lease,
            qualityOfServiceLevel,
            retain,
            subscriptionIdentifier.HasValue
                ? new[] { subscriptionIdentifier.Value }
                : ReadOnlyMemory<uint>.Empty,
            packetIdentifier,
            duplicate,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// 发送发布With标识符。
    /// </summary>
    /// <param name="lease">租约。</param>
    /// <param name="qualityOfServiceLevel">服务质量ServiceLevel。</param>
    /// <param name="retain">保留。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="duplicate">对应的 duplicate。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendPublishWithIdentifiersAsync(
        MqttZeroMessageLease lease,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        bool retain,
        ReadOnlyMemory<uint> subscriptionIdentifiers,
        ushort packetIdentifier,
        bool duplicate,
        CancellationToken cancellationToken)
    {
        await WritePublishPacketAsync(
            lease.TopicSequence,
            lease.PropertiesSequence,
            lease.PayloadSequence,
            qualityOfServiceLevel,
            packetIdentifier,
            duplicate,
            retain,
            lease.ExpiresAt,
            subscriptionIdentifiers,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Exceeds最大报文大小。
    /// </summary>
    /// <param name="lease">租约。</param>
    /// <param name="qualityOfServiceLevel">服务质量ServiceLevel。</param>
    /// <param name="retain">保留。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    internal bool ExceedsMaximumPacketSize(
        MqttZeroMessageLease lease,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        bool retain,
        ReadOnlyMemory<uint> subscriptionIdentifiers)
    {
        return GetPublishEncodedLength(
            lease,
            qualityOfServiceLevel,
            retain,
            subscriptionIdentifiers) > MaximumPacketSize;
    }

    /// <summary>
    /// 获取发布Encoded长度。
    /// </summary>
    /// <param name="lease">租约。</param>
    /// <param name="qualityOfServiceLevel">服务质量ServiceLevel。</param>
    /// <param name="retain">保留。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <returns>计算得到的数值。</returns>
    internal int GetPublishEncodedLength(
        MqttZeroMessageLease lease,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        bool retain,
        ReadOnlyMemory<uint> subscriptionIdentifiers)
    {
        return GetPublishEncodedLength(
            lease.TopicSequence,
            lease.PropertiesSequence,
            lease.PayloadSequence,
            qualityOfServiceLevel,
            0,
            false,
            retain,
            GetRemainingMessageExpiry(lease.ExpiresAt),
            subscriptionIdentifiers);
    }

    /// <summary>
    /// 发送Pub确认。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public ValueTask SendPubAckAsync(
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        return SendAcknowledgementAsync(
            MqttPacketType.PubAck,
            packetIdentifier,
            reasonCode,
            cancellationToken,
            waitForWrite: false);
    }

    /// <summary>
    /// 发送带可选原因字符串的 PUBACK。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="reasonString">可选原因字符串。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal ValueTask SendPubAckWithReasonAsync(
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        string? reasonString,
        CancellationToken cancellationToken)
    {
        return SendAcknowledgementWithReasonAsync(
            MqttPacketType.PubAck,
            packetIdentifier,
            reasonCode,
            reasonString,
            cancellationToken);
    }

    /// <summary>
    /// 发送带 QoS 1 阶段诊断的 PUBACK。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="publishReceivedTimestampTicks">PUBLISH 接收时间；0 表示未启用诊断。</param>
    /// <param name="inboundQueuedTimestampTicks">入站入队时间；0 表示未启用诊断。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal ValueTask SendPubAckWithDiagnosticsAsync(
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        long publishReceivedTimestampTicks,
        long inboundQueuedTimestampTicks,
        CancellationToken cancellationToken)
    {
        return SendAcknowledgementAsync(
            MqttPacketType.PubAck,
            packetIdentifier,
            reasonCode,
            cancellationToken,
            waitForWrite: false,
            publishReceivedTimestampTicks:
                publishReceivedTimestampTicks,
            inboundQueuedTimestampTicks:
                inboundQueuedTimestampTicks);
    }

    /// <summary>
    /// 发送PubRec。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public ValueTask SendPubRecAsync(
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        return SendAcknowledgementAsync(
            MqttPacketType.PubRec,
            packetIdentifier,
            reasonCode,
            cancellationToken);
    }

    /// <summary>
    /// 发送带可选原因字符串的 PUBREC。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="reasonString">可选原因字符串。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal ValueTask SendPubRecWithReasonAsync(
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        string? reasonString,
        CancellationToken cancellationToken)
    {
        return SendAcknowledgementWithReasonAsync(
            MqttPacketType.PubRec,
            packetIdentifier,
            reasonCode,
            reasonString,
            cancellationToken);
    }

    /// <summary>
    /// 发送PubRel。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public ValueTask SendPubRelAsync(
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        return SendAcknowledgementAsync(
            MqttPacketType.PubRel,
            packetIdentifier,
            reasonCode,
            cancellationToken,
            coalesceOnShard: true);
    }

    /// <summary>
    /// 发送PubRelWithoutWaiting。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal ValueTask SendPubRelWithoutWaitingAsync(
        ushort packetIdentifier,
        CancellationToken cancellationToken)
    {
        return SendAcknowledgementAsync(
            MqttPacketType.PubRel,
            packetIdentifier,
            MqttReasonCode.Success,
            cancellationToken,
            waitForWrite: false,
            coalesceOnShard: true);
    }

    /// <summary>
    /// 发送PubComp。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public ValueTask SendPubCompAsync(
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        return SendAcknowledgementAsync(
            MqttPacketType.PubComp,
            packetIdentifier,
            reasonCode,
            cancellationToken,
            coalesceOnShard: true);
    }

    /// <summary>
    /// 发送一条确认报文。
    /// </summary>
    /// <param name="packetType">报文类型。</param>
    /// <param name="packetIdentifier">报文标识符，不能为 0。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <param name="waitForWrite">是否等待写出。</param>
    /// <param name="coalesceOnShard">是否在分片上合并。</param>
    /// <param name="publishReceivedTimestampTicks">PUBLISH 接收时间。</param>
    /// <param name="inboundQueuedTimestampTicks">入站入队时间。</param>
    /// <returns>表示异步操作的任务。</returns>
    private ValueTask SendAcknowledgementAsync(
        MqttPacketType packetType,
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken,
        bool waitForWrite = true,
        bool coalesceOnShard = false,
        long publishReceivedTimestampTicks = 0,
        long inboundQueuedTimestampTicks = 0)
    {
        ArgumentOutOfRangeException.ThrowIfZero(packetIdentifier);
        return SendAckDirectAsync(
            MqttPacketHeader.GetFirstByte(packetType),
            packetIdentifier,
            reasonCode,
            cancellationToken,
            waitForWrite,
            coalesceOnShard,
            publishReceivedTimestampTicks,
            inboundQueuedTimestampTicks);
    }

    /// <summary>
    /// 发送带可选原因字符串的确认报文。
    /// </summary>
    /// <param name="packetType">报文类型。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="reasonString">可选原因字符串。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask SendAcknowledgementWithReasonAsync(
        MqttPacketType packetType,
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        string? reasonString,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(reasonString) ||
            !RequestProblemInformation ||
            !ProtocolVersion.SupportsProperties())
        {
            await SendAcknowledgementAsync(
                packetType,
                packetIdentifier,
                reasonCode,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        MqttPacket packet = packetType switch
        {
            MqttPacketType.PubAck => new MqttPubAckPacket
            {
                PacketIdentifier = packetIdentifier,
                ReasonCode = reasonCode,
                ReasonString = reasonString
            },
            MqttPacketType.PubRec => new MqttPubRecPacket
            {
                PacketIdentifier = packetIdentifier,
                ReasonCode = reasonCode,
                ReasonString = reasonString
            },
            _ => throw new ArgumentOutOfRangeException(nameof(packetType))
        };
        int encodedLength = MqttPacketCodec.GetEncodedLength(
            packet,
            ProtocolVersion);
        if (encodedLength > MaximumPacketSize)
        {
            await SendAcknowledgementAsync(
                packetType,
                packetIdentifier,
                reasonCode,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        await SendControlPacketAsync(
            packet,
            encodedLength,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// 发送PingResp。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendPingRespAsync(CancellationToken cancellationToken)
    {
        if (MaximumPacketSize < 2)
        {
            throw new InvalidOperationException(
                "The outbound MQTT packet exceeds the client maximum packet size.");
        }

        MqttZeroEgressControlFrame? frame =
            TryRentEgressControlFrame(2);
        if (frame != null)
        {
            Span<byte> destination = frame.Writer.GetSpan(2);
            destination[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.PingResp);
            destination[1] = 0;
            frame.Writer.Advance(2);
            await PostControlFrameAsync(frame, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            BeginControlWrite();
            try
            {
                Span<byte> header = _writer.GetSpan(2);
                header[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.PingResp);
                header[1] = 0;
                _writer.Advance(2);
                _ = await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
                MarkPacketSent(2, false);
            }
            finally
            {
                EndControlWrite();
            }
        }
    }

    /// <summary>
    /// 发送Sub确认。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendSubAckAsync(
        MqttSubAckPacket packet,
        CancellationToken cancellationToken)
    {
        int encodedLength = PrepareSubAck(packet);
        EnsureControlPacketFits(encodedLength);

        await SendControlPacketAsync(packet, encodedLength, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// 在修改会话状态前预检 SUBACK 是否可发送。
    /// </summary>
    /// <param name="packet">报文。</param>
    internal void EnsureSubAckCanBeSent(MqttSubAckPacket packet)
    {
        EnsureControlPacketFits(PrepareSubAck(packet));
    }

    /// <summary>
    /// 裁剪 SUBACK 可选属性并计算最终报文大小。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <returns>报文大小。</returns>
    private int PrepareSubAck(MqttSubAckPacket packet)
    {
        int encodedLength = MqttPacketCodec.GetEncodedLength(
            packet,
            ProtocolVersion);
        if (encodedLength > MaximumPacketSize &&
            (packet.ReasonString != null || packet.UserProperties.Count > 0))
        {
            packet.ReasonString = null;
            packet.UserProperties = Array.Empty<MqttUserProperty>();
            encodedLength = MqttPacketCodec.GetEncodedLength(
                packet,
                ProtocolVersion);
        }

        return encodedLength;
    }

    /// <summary>
    /// 发送Unsub确认。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendUnsubAckAsync(
        MqttUnsubAckPacket packet,
        CancellationToken cancellationToken)
    {
        int encodedLength = PrepareUnsubAck(packet);
        EnsureControlPacketFits(encodedLength);

        await SendControlPacketAsync(packet, encodedLength, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// 在修改会话状态前预检 UNSUBACK 是否可发送。
    /// </summary>
    /// <param name="packet">报文。</param>
    internal void EnsureUnsubAckCanBeSent(MqttUnsubAckPacket packet)
    {
        EnsureControlPacketFits(PrepareUnsubAck(packet));
    }

    /// <summary>
    /// 裁剪 UNSUBACK 可选属性并计算最终报文大小。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <returns>报文大小。</returns>
    private int PrepareUnsubAck(MqttUnsubAckPacket packet)
    {
        int encodedLength = MqttPacketCodec.GetEncodedLength(
            packet,
            ProtocolVersion);
        if (encodedLength > MaximumPacketSize &&
            (packet.ReasonString != null || packet.UserProperties.Count > 0))
        {
            packet.ReasonString = null;
            packet.UserProperties = Array.Empty<MqttUserProperty>();
            encodedLength = MqttPacketCodec.GetEncodedLength(
                packet,
                ProtocolVersion);
        }

        return encodedLength;
    }

    /// <summary>
    /// 发送Conn确认。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendConnAckAsync(
        MqttConnAckPacket packet,
        CancellationToken cancellationToken)
    {
        if (!RequestProblemInformation)
        {
            packet.ReasonString = null;
            packet.UserProperties = Array.Empty<MqttUserProperty>();
        }

        int encodedLength = MqttPacketCodec.GetEncodedLength(
            packet,
            ProtocolVersion);
        if (encodedLength > MaximumPacketSize &&
            (packet.ReasonString != null || packet.UserProperties.Count > 0))
        {
            packet.ReasonString = null;
            packet.UserProperties = Array.Empty<MqttUserProperty>();
            encodedLength = MqttPacketCodec.GetEncodedLength(
                packet,
                ProtocolVersion);
        }

        if (encodedLength > MaximumPacketSize)
        {
            throw new InvalidOperationException(
                "The outbound MQTT packet exceeds the client maximum packet size.");
        }

        MqttZeroEgressControlFrame? frame =
            TryRentEgressControlFrame(encodedLength);
        if (frame != null)
        {
            MqttPacketCodec.Encode(
                packet, ProtocolVersion,
                frame.Writer);
            await PostControlFrameAsync(frame, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            BeginControlWrite();
            try
            {
                MqttPacketCodec.Encode(packet, ProtocolVersion, _writer);
                _ = await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
                MarkPacketSent(encodedLength, false);
            }
            finally
            {
                EndControlWrite();
            }
        }
    }

    /// <summary>
    /// 发送断开。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask SendDisconnectAsync(
        MqttDisconnectPacket packet,
        CancellationToken cancellationToken)
    {
        if (!RequestProblemInformation)
        {
            packet.ReasonString = null;
            packet.ServerReference = null;
            packet.UserProperties = Array.Empty<MqttUserProperty>();
        }

        int encodedLength = MqttPacketCodec.GetEncodedLength(
            packet,
            ProtocolVersion);
        if (encodedLength > MaximumPacketSize &&
            (packet.ReasonString != null ||
                packet.ServerReference != null ||
                packet.UserProperties.Count > 0))
        {
            packet.ReasonString = null;
            packet.ServerReference = null;
            packet.UserProperties = Array.Empty<MqttUserProperty>();
            encodedLength = MqttPacketCodec.GetEncodedLength(
                packet,
                ProtocolVersion);
        }

        if (encodedLength > MaximumPacketSize)
        {
            throw new InvalidOperationException(
                "The outbound MQTT packet exceeds the client maximum packet size.");
        }

        MqttZeroEgressControlFrame? frame =
            TryRentEgressControlFrame(encodedLength);
        if (frame != null)
        {
            MqttPacketCodec.Encode(
                packet, ProtocolVersion,
                frame.Writer);
            await PostControlFrameAsync(frame, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            BeginControlWrite();
            try
            {
                MqttPacketCodec.Encode(packet, ProtocolVersion, _writer);
                _ = await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
                MarkPacketSent(encodedLength, false);
            }
            finally
            {
                EndControlWrite();
            }
        }
    }

    /// <summary>
    /// 写入发布报文。
    /// </summary>
    /// <param name="topic">主题。</param>
    /// <param name="properties">属性。</param>
    /// <param name="payload">负载。</param>
    /// <param name="qualityOfServiceLevel">服务质量ServiceLevel。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="duplicate">对应的 duplicate。</param>
    /// <param name="retain">保留。</param>
    /// <param name="expiresAt">对应的 expiresAt。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask WritePublishPacketAsync(
        ReadOnlySequence<byte> topic,
        ReadOnlySequence<byte> properties,
        ReadOnlySequence<byte> payload,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        ushort packetIdentifier,
        bool duplicate,
        bool retain,
        DateTimeOffset? expiresAt,
        ReadOnlyMemory<uint> subscriptionIdentifiers,
        CancellationToken cancellationToken)
    {
        uint? remainingExpiry = GetRemainingMessageExpiry(expiresAt);
        int propertyLength = 0;
        int encodedLength;
        {
            MqttZeroPublishView measureView = new(
                topic,
                properties,
                payload,
                qualityOfServiceLevel,
                packetIdentifier,
                duplicate,
                retain,
                remainingExpiry,
                null,
                subscriptionIdentifiers,
                null);
            if (ProtocolVersion.SupportsProperties())
            {
                propertyLength = MqttPublishPacketCodec.GetPropertyLength(measureView);
            }

            encodedLength = MqttPublishPacketCodec.GetEncodedLength(
                measureView,
                ProtocolVersion,
                propertyLength);
        }

        if (encodedLength > MaximumPacketSize)
        {
            throw new InvalidOperationException(
                "The outbound MQTT packet exceeds the client maximum packet size.");
        }

        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            MqttZeroPublishView view = new(
                topic,
                properties,
                payload,
                qualityOfServiceLevel,
                packetIdentifier,
                duplicate,
                retain,
                remainingExpiry,
                null,
                subscriptionIdentifiers,
                null);
            if (AllowPacketFragmentation)
            {
                MqttPublishPacketCodec.Encode(
                    view, ProtocolVersion,
                    _writer,
                    propertyLength);
            }
            else
            {
                using MqttZeroPooledBufferWriter packetWriter = new(
                    _bufferPool,
                    encodedLength);
                MqttPublishPacketCodec.Encode(
                    view, ProtocolVersion,
                    packetWriter,
                    propertyLength);
                _ = await _writer.WriteAsync(
                    packetWriter.WrittenMemory,
                    cancellationToken).ConfigureAwait(false);
            }

            _ = await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        MarkPacketSent(encodedLength, true);
    }

    /// <summary>
    /// 获取发布Encoded长度。
    /// </summary>
    /// <param name="topic">主题。</param>
    /// <param name="properties">属性。</param>
    /// <param name="payload">负载。</param>
    /// <param name="qualityOfServiceLevel">服务质量ServiceLevel。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="duplicate">对应的 duplicate。</param>
    /// <param name="retain">保留。</param>
    /// <param name="remainingExpiry">对应的 remainingExpiry。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <returns>计算得到的数值。</returns>
    private int GetPublishEncodedLength(
        ReadOnlySequence<byte> topic,
        ReadOnlySequence<byte> properties,
        ReadOnlySequence<byte> payload,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        ushort packetIdentifier,
        bool duplicate,
        bool retain,
        uint? remainingExpiry,
        ReadOnlyMemory<uint> subscriptionIdentifiers)
    {
        MqttZeroPublishView view = new(
            topic,
            properties,
            payload,
            qualityOfServiceLevel,
            packetIdentifier,
            duplicate,
            retain,
            remainingExpiry,
            null,
            subscriptionIdentifiers,
            null);
        return MqttPublishPacketCodec.GetEncodedLength(
            view,
            ProtocolVersion);
    }

    /// <summary>
    /// Mark报文Sent。
    /// </summary>
    /// <param name="byteCount">字节数量。</param>
    /// <param name="applicationMessage">application消息。</param>
    private void MarkPacketSent(int byteCount, bool applicationMessage)
    {
        Interlocked.Increment(ref _packetsSent);
        Interlocked.Add(ref _bytesSent, byteCount);
        if (applicationMessage)
        {
            Interlocked.Increment(ref _messagesSent);
        }
    }

    /// <summary>
    /// Begin控制写入。
    /// </summary>
    private void BeginControlWrite()
    {
        Interlocked.Increment(ref _pendingControlWrites);
    }

    /// <summary>
    /// End控制写入。
    /// </summary>
    private void EndControlWrite()
    {
        Interlocked.Decrement(ref _pendingControlWrites);
    }

    /// <summary>
    /// Enter写入。
    /// </summary>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private async ValueTask<MqttZeroWriteLease> EnterWriteAsync(
        CancellationToken cancellationToken)
    {
        await _writeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        if (Interlocked.Increment(ref _writersInFlight) != 1)
        {
            Interlocked.Decrement(ref _writersInFlight);
            _writeGate.Release();
            throw new InvalidOperationException(
                "Concurrent writes to one MQTT connection are not allowed.");
        }

        return new MqttZeroWriteLease(this);
    }

    /// <summary>
    /// 以限时方式获取写门，供不在会话分片上的写入方使用。持门超过超时说明对端已停止读取，
    /// 此时直接中止连接，避免整个分片排在它后面等待。
    /// </summary>
    private async ValueTask<MqttZeroWriteLease?> TryEnterWriteAsync(
        CancellationToken cancellationToken)
    {
        bool acquired = await _writeGate
            .WaitAsync(WriteGateTimeout, cancellationToken)
            .ConfigureAwait(false);
        if (!acquired)
        {
            return null;
        }

        if (Interlocked.Increment(ref _writersInFlight) != 1)
        {
            Interlocked.Decrement(ref _writersInFlight);
            _writeGate.Release();
            throw new InvalidOperationException(
                "Concurrent writes to one MQTT connection are not allowed.");
        }

        return new MqttZeroWriteLease(this);
    }

    /// <summary>
    /// 释放写入。
    /// </summary>
    internal void ReleaseWrite()
    {
        Interlocked.Decrement(ref _writersInFlight);
        _writeGate.Release();
    }

    /// <summary>
    /// 获取Remaining消息Expiry。
    /// </summary>
    /// <param name="expiresAt">对应的 expiresAt。</param>
    /// <returns>对应的结果。</returns>
    private uint? GetRemainingMessageExpiry(DateTimeOffset? expiresAt)
    {
        return GetRemainingMessageExpiry(expiresAt, _timeProvider.GetUtcNow());
    }

    /// <summary>
    /// 获取剩余消息过期间隔。
    /// </summary>
    /// <param name="expiresAt">过期时间。</param>
    /// <param name="now">当前时间。</param>
    /// <returns>剩余秒数；没有过期时间时为 null。</returns>
    private static uint? GetRemainingMessageExpiry(
        DateTimeOffset? expiresAt,
        DateTimeOffset now)
    {
        if (!expiresAt.HasValue)
        {
            return null;
        }

        double remainingSeconds =
            Math.Ceiling((expiresAt.Value - now).TotalSeconds);
        if (remainingSeconds <= 0)
        {
            return 0;
        }

        return (uint)Math.Min(remainingSeconds, uint.MaxValue);
    }

    /// <summary>
    /// 发送控制报文。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="encodedLength">编码长度。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask SendControlPacketAsync(
        MqttPacket packet,
        int encodedLength,
        CancellationToken cancellationToken)
    {
        EnsureControlPacketFits(encodedLength);
        MqttZeroEgressControlFrame? frame =
            TryRentEgressControlFrame(encodedLength);
        if (frame != null)
        {
            MqttPacketCodec.Encode(
                packet, ProtocolVersion,
                frame.Writer);
            await PostControlFrameAsync(frame, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        await SendControlPacketDirectAsync(
            packet,
            encodedLength,
            cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// 校验控制报文不超过客户端声明的大小上限。
    /// </summary>
    /// <param name="encodedLength">编码长度。</param>
    private void EnsureControlPacketFits(int encodedLength)
    {
        if (encodedLength > MaximumPacketSize)
        {
            throw new InvalidOperationException(
                "The outbound MQTT packet exceeds the client maximum packet size.");
        }
    }

    /// <summary>
    /// 发送控制报文Direct。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="encodedLength">编码长度。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask SendControlPacketDirectAsync(
        MqttPacket packet,
        int encodedLength,
        CancellationToken cancellationToken)
    {
        if (encodedLength > MaximumPacketSize)
        {
            throw new InvalidOperationException(
                "The outbound MQTT packet exceeds the client maximum packet size.");
        }

        using (await EnterWriteAsync(cancellationToken).ConfigureAwait(false))
        {
            BeginControlWrite();
            try
            {
                MqttPacketCodec.Encode(packet, ProtocolVersion, _writer);
                _ = await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
                MarkPacketSent(encodedLength, false);
            }
            finally
            {
                EndControlWrite();
            }
        }
    }

    /// <summary>
    /// 发送确认Direct。
    /// </summary>
    /// <param name="firstByte">第一个字节。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <param name="waitForWrite">wait写入。</param>
    /// <param name="coalesceOnShard">coalesceOn分片。</param>
    /// <param name="publishReceivedTimestampTicks">PUBLISH 接收时间；0 表示未启用诊断。</param>
    /// <param name="inboundQueuedTimestampTicks">入站入队时间；0 表示未启用诊断。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask SendAckDirectAsync(
        byte firstByte,
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken,
        bool waitForWrite = true,
        bool coalesceOnShard = false,
        long publishReceivedTimestampTicks = 0,
        long inboundQueuedTimestampTicks = 0)
    {
        bool includeReason =
            ProtocolVersion.SupportsReasonCodes() &&
            reasonCode != MqttReasonCode.Success;
        int encodedLength = includeReason ? 6 : 4;
        if (encodedLength > MaximumPacketSize)
        {
            throw new InvalidOperationException(
                "The outbound MQTT packet exceeds the client maximum packet size.");
        }

        MqttZeroEgressControlFrame? frame =
            TryRentEgressControlFrame(encodedLength);
        if (frame != null)
        {
            Span<byte> destination = frame.Writer.GetSpan(encodedLength);
            WriteAcknowledgement(
                destination,
                firstByte,
                packetIdentifier,
                includeReason,
                reasonCode);
            frame.Writer.Advance(encodedLength);
            frame.SetQos1PubAckTiming(
                publishReceivedTimestampTicks,
                inboundQueuedTimestampTicks);
            frame.MarkQos1PubAckSubmitted(
                publishReceivedTimestampTicks != 0
                    ? System.Diagnostics.Stopwatch.GetTimestamp()
                    : 0);
            bool actorOwned = await PostControlFrameAsync(
                frame,
                cancellationToken,
                waitForWrite,
                coalesceOnShard)
                .ConfigureAwait(false);
            if (publishReceivedTimestampTicks != 0)
            {
                MqttZeroFanoutDiagnostics? diagnostics =
                    _egress?.Diagnostics;
                if (actorOwned)
                {
                    diagnostics?.RecordQos1PubAckQueued();
                }
                else
                {
                    diagnostics?.RecordQos1PubAckDirect();
                }
            }

            return;
        }

        MqttZeroWriteLease? ackLease =
            await TryEnterWriteAsync(cancellationToken).ConfigureAwait(false);
        if (ackLease == null)
        {
            Abort();
            return;
        }

        using (ackLease.Value)
        {
            long queuedTimestampTicks =
                publishReceivedTimestampTicks != 0
                    ? System.Diagnostics.Stopwatch.GetTimestamp()
                    : 0;
            long writeStartedTimestampTicks =
                queuedTimestampTicks != 0
                    ? System.Diagnostics.Stopwatch.GetTimestamp()
                    : 0;
            BeginControlWrite();
            try
            {
                Span<byte> destination = _writer.GetSpan(encodedLength);
                WriteAcknowledgement(
                    destination,
                    firstByte,
                    packetIdentifier,
                    includeReason,
                    reasonCode);
                _writer.Advance(encodedLength);
                _ = await _writer.FlushAsync(cancellationToken).ConfigureAwait(false);
                MarkPacketSent(encodedLength, false);
                if (queuedTimestampTicks != 0)
                {
                    MqttZeroFanoutDiagnostics? diagnostics =
                        _egress?.Diagnostics;
                    if (diagnostics != null)
                    {
                        diagnostics.RecordQos1PubAckQueueWait(
                            writeStartedTimestampTicks -
                            queuedTimestampTicks);
                        diagnostics.RecordQos1PubAckWrite(
                            System.Diagnostics.Stopwatch.GetTimestamp() -
                            writeStartedTimestampTicks);
                        diagnostics.RecordQos1PubAckDirect();
                    }
                }
            }
            finally
            {
                EndControlWrite();
            }
        }
    }

    /// <summary>
    /// 写入确认。
    /// </summary>
    /// <param name="destination">对应的 destination。</param>
    /// <param name="firstByte">第一个字节。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="includeReason">include原因。</param>
    /// <param name="reasonCode">原因代码。</param>
    private static void WriteAcknowledgement(
        Span<byte> destination,
        byte firstByte,
        ushort packetIdentifier,
        bool includeReason,
        MqttReasonCode reasonCode)
    {
        destination[0] = firstByte;
        destination[1] = includeReason ? (byte)4 : (byte)2;
        BinaryPrimitives.WriteUInt16BigEndian(destination[2..], packetIdentifier);
        if (includeReason)
        {
            destination[4] = (byte)reasonCode;
            destination[5] = 0;
        }
    }

    /// <summary>
    /// 关闭。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask CloseAsync(
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        await CloseAsync(
            reasonCode,
            reasonString: null,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// 关闭连接并发送可选原因字符串。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="reasonString">可选原因字符串。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal async ValueTask CloseAsync(
        MqttReasonCode reasonCode,
        string? reasonString,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        CloseReasonCode = reasonCode;
        DisconnectType = reasonCode switch
        {
            MqttReasonCode.KeepAliveTimeout => MqttZeroDisconnectType.KeepAliveTimeout,
            MqttReasonCode.SessionTakenOver => MqttZeroDisconnectType.SessionTakenOver,
            MqttReasonCode.ServerShuttingDown => MqttZeroDisconnectType.ServerShutdown,
            _ => MqttZeroDisconnectType.ProtocolError
        };
        try
        {
            await SendDisconnectAsync(
                new MqttDisconnectPacket
                {
                    ReasonCode = reasonCode,
                    ReasonString = reasonString
                },
                cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
        }
        catch (InvalidOperationException)
        {
        }
        finally
        {
            try
            {
                _closed.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    /// <summary>
    /// 中止。
    /// </summary>
    public void Abort()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        try
        {
            _closed.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }

        try
        {
            _writer.CancelPendingFlush();
        }
        catch (InvalidOperationException)
        {
        }
    }

    /// <summary>
    /// 尝试租用出站控制帧。
    /// </summary>
    /// <param name="encodedLength">encoded长度。</param>
    /// <returns>对应的结果。</returns>
    private MqttZeroEgressControlFrame? TryRentEgressControlFrame(
        int encodedLength)
    {
        MqttZeroSessionEgress? egress = _egress;
        if (egress == null || egress.IsStopping)
        {
            return null;
        }

        return _controlFrames.Rent(encodedLength);
    }

    /// <summary>
    /// 投递控制帧。
    /// </summary>
    /// <param name="frame">帧。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <param name="waitForWrite">wait写入。</param>
    /// <param name="coalesceOnShard">coalesceOn分片。</param>
    /// <returns>控制帧由 Egress Actor 接管时为 <see langword="true"/>。</returns>
    private async ValueTask<bool> PostControlFrameAsync(
        MqttZeroEgressControlFrame frame,
        CancellationToken cancellationToken,
        bool waitForWrite = true,
        bool coalesceOnShard = false)
    {
        bool ownsFrame = true;
        try
        {
            MqttZeroSessionEgress egress = _egress ??
                throw new ObjectDisposedException(nameof(MqttZeroSessionEgress));
            ownsFrame = !await egress.PostControlAsync(
                frame,
                cancellationToken,
                waitForWrite,
                coalesceOnShard).ConfigureAwait(false);
        }
        finally
        {
            if (ownsFrame)
            {
                frame.Release();
            }
        }

        return !ownsFrame;
    }

    /// <summary>
    /// 释放。
    /// </summary>
    /// <returns>表示异步操作的任务。</returns>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _closed.Cancel();
        _closed.Dispose();
        _controlFrames.Dispose();
        _inboundTopicAliases?.Dispose();
        _inboundTopicAliases = null;
        bool gateAcquired = await TryEnterWriteGateAsync().ConfigureAwait(false);
        try
        {
            await _writer.CompleteAsync().ConfigureAwait(false);
        }
        finally
        {
            if (gateAcquired)
            {
                _writeGate.Release();
                _writeGate.Dispose();
            }
        }
    }

    /// <summary>
    /// 尝试Enter写入Gate。
    /// </summary>
    /// <returns>异步操作的结果。</returns>
    private async ValueTask<bool> TryEnterWriteGateAsync()
    {
        try
        {
            return await _writeGate
                .WaitAsync(TimeSpan.FromSeconds(1))
                .ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return false;
        }
    }
}


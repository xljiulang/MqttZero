using MqttZero.Protocol;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace MqttZero.BrokerBenchmarks;

internal sealed class RawMqttClient : IBenchmarkMqttClient
{
    private static readonly bool OrderingDiagnosticsEnabled =
        AppContext.TryGetSwitch(
            MqttZero.Server.MqttZeroBrokerDiagnostics
                .FanoutAppContextSwitchName,
            out bool orderingDiagnosticsEnabled) &&
        orderingDiagnosticsEnabled;

    /// <summary>
    /// 单次报文写出的上限；写入被取消会让 PipeWriter 停在半途，因此只按超时中止。
    /// </summary>
    private static readonly TimeSpan WriteTimeout = TimeSpan.FromSeconds(10);

    private readonly ConcurrentDictionary<ushort, TaskCompletionSource<MqttPacket>>
        _pendingPackets = new();
    private readonly ConcurrentDictionary<ushort, long>
        _pendingAcknowledgementTimestamps = new();
    private readonly ConcurrentDictionary<ushort, long>
        _pendingWriteTimestamps = new();
    private readonly ConcurrentDictionary<ushort, byte> _inboundQos2 = new();
    private readonly BenchmarkDeliveryTracker _delivery;
    private readonly RawMqttClientOptions _options;
    private readonly TimeSpan _receiveDelay;
    private readonly MqttProtocolVersion _protocolVersion;
    private readonly object _timingLock = new();
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private MqttZeroLatencyHistogram? _acknowledgementTiming;
    private MqttZeroLatencyHistogram? _publishWriteTiming;
    private MqttZeroLatencyHistogram? _resumeTiming;
    private MqttZeroLatencyHistogram? _qos2Turnaround;
    private RawMqttClientPublishTiming? _publishTiming;
    private CancellationTokenSource? _lifetime;
    private TaskCompletionSource<MqttConnAckPacket>? _connectCompletion;
    private TaskCompletionSource? _pauseConfirmed;
    private PipeReader? _reader;
    private Task? _receiveTask;
    private TaskCompletionSource? _resumeSignal;
    private Socket? _socket;
    private NetworkStream? _stream;
    private PipeWriter? _writer;
    private int _connected;
    private int _disposed;
    private long _receiveReadCycle;
    private int _paused;
    private int _nextPacketIdentifier;
    private long _sentMessages;

    public RawMqttClient(
        RawMqttClientOptions options,
        BenchmarkDeliveryTracker? delivery = null,
        TimeSpan receiveDelay = default)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _delivery = delivery ?? new BenchmarkDeliveryTracker();
        _receiveDelay = receiveDelay;
        if (options.ProtocolVersion == MqttProtocolVersion.Unknown)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                options.ProtocolVersion,
                "The raw benchmark client requires a known MQTT protocol version.");
        }

        _protocolVersion = options.ProtocolVersion;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.Port);
        if (options.TrackAcknowledgementTiming)
        {
            ResetAcknowledgementTiming();
        }
    }

    public bool IsConnected
    {
        get
        {
            return Volatile.Read(ref _connected) != 0;
        }
    }

    public long ReceivedMessageCount
    {
        get
        {
            return _delivery.ReceivedMessages;
        }
    }

    public long SentMessageCount
    {
        get
        {
            return Interlocked.Read(ref _sentMessages);
        }
    }

    public BenchmarkDeliveryTracker Delivery
    {
        get
        {
            return _delivery;
        }
    }

    /// <summary>
    /// 获取客户端 QoS1 确认分段耗时快照。
    /// </summary>
    /// <returns>未启用诊断时返回 <see langword="null"/>。</returns>
    internal RawMqttClientAcknowledgementTimingSnapshot?
        GetAcknowledgementTimingSnapshot()
    {
        lock (_timingLock)
        {
            if (_publishWriteTiming == null ||
                _acknowledgementTiming == null ||
                _resumeTiming == null)
            {
                return null;
            }

            return new RawMqttClientAcknowledgementTimingSnapshot(
                _publishWriteTiming.Count,
                _publishWriteTiming.GetPercentileMicroseconds(0.50),
                _publishWriteTiming.GetPercentileMicroseconds(0.95),
                _publishWriteTiming.GetPercentileMicroseconds(0.99),
                _acknowledgementTiming.GetPercentileMicroseconds(0.50),
                _acknowledgementTiming.GetPercentileMicroseconds(0.95),
                _acknowledgementTiming.GetPercentileMicroseconds(0.99),
                _resumeTiming.GetPercentileMicroseconds(0.50),
                _resumeTiming.GetPercentileMicroseconds(0.95),
                _resumeTiming.GetPercentileMicroseconds(0.99),
                _resumeTiming.MaxMicroseconds);
        }
    }

    /// <summary>
    /// 清理 QoS1 确认分段耗时，使后续样本只包含新的测量窗口。
    /// </summary>
    internal void ResetAcknowledgementTiming()
    {
        if (!_options.TrackAcknowledgementTiming)
        {
            return;
        }

        lock (_timingLock)
        {
            _publishWriteTiming?.Dispose();
            _acknowledgementTiming?.Dispose();
            _resumeTiming?.Dispose();
            _publishWriteTiming = new MqttZeroLatencyHistogram();
            _acknowledgementTiming = new MqttZeroLatencyHistogram();
            _resumeTiming = new MqttZeroLatencyHistogram();
            _pendingWriteTimestamps.Clear();
            _pendingAcknowledgementTimestamps.Clear();
        }
    }

    /// <summary>
    /// 挂接 QoS 2 订阅端回执耗时直方图，传 <see langword="null"/> 停止采集。
    /// </summary>
    /// <param name="histogram">由调用方持有的直方图。</param>
    internal void AttachQos2Turnaround(MqttZeroLatencyHistogram? histogram)
    {
        Volatile.Write(ref _qos2Turnaround, histogram);
    }

    /// <summary>
    /// 获取 QoS 2 订阅端回执耗时快照。
    /// </summary>
    /// <returns>未采集到样本时返回 <see langword="null"/>。</returns>
    internal RawMqttClientQos2TurnaroundSnapshot? GetQos2TurnaroundSnapshot()
    {
        MqttZeroLatencyHistogram? histogram =
            Volatile.Read(ref _qos2Turnaround);
        if (histogram == null || histogram.Count == 0)
        {
            return null;
        }

        return new RawMqttClientQos2TurnaroundSnapshot(
            histogram.Count,
            histogram.GetPercentileMicroseconds(0.50),
            histogram.GetPercentileMicroseconds(0.95),
            histogram.GetPercentileMicroseconds(0.99),
            histogram.MaxMicroseconds);
    }

    /// <summary>
    /// 挂接 QoS 2 发布分段计时，传 <see langword="null"/> 停止采集。
    /// </summary>
    /// <param name="timing">由调用方持有并释放的计时器。</param>
    internal void AttachPublishTiming(RawMqttClientPublishTiming? timing)
    {
        Volatile.Write(ref _publishTiming, timing);
    }

    public async ValueTask ConnectAsync(
        string clientId,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        if (IsConnected)
        {
            throw new InvalidOperationException(
                "The raw MQTT client is already connected.");
        }

        string effectiveClientId = string.IsNullOrEmpty(clientId)
            ? _options.ClientId ??
                throw new ArgumentException(
                    "A client identifier is required.",
                    nameof(clientId))
            : clientId;
        // Loopback ACK timing is invalid without TCP_NODELAY because small
        // PUBACK packets can otherwise trigger the delayed-ACK timer.
        _socket = new Socket(SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true
        };
        try
        {
            await _socket.ConnectAsync(
                new DnsEndPoint(_options.Host, _options.Port),
                cancellationToken).ConfigureAwait(false);
            NetworkStream stream = new(_socket, ownsSocket: false);
            _stream = stream;
            _reader = PipeReader.Create(
                stream,
                new StreamPipeReaderOptions(leaveOpen: true));
            _writer = PipeWriter.Create(
                stream,
                new StreamPipeWriterOptions(leaveOpen: true));
            _lifetime = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken);
            _connectCompletion = CreateCompletion<MqttConnAckPacket>();
            Volatile.Write(ref _connected, 1);
            _receiveTask = ReceiveLoopAsync(_lifetime.Token);

            MqttConnectPacket packet = new()
            {
                CleanStart = true,
                ClientId = new ReadOnlySequence<byte>(
                    Encoding.UTF8.GetBytes(effectiveClientId)),
                KeepAliveSeconds = _options.KeepAliveSeconds,
                ProtocolVersion = _protocolVersion
            };
            await SendPacketAsync(
                packet,
                cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            MqttConnAckPacket connAck = await _connectCompletion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            if (connAck.ReasonCode != MqttReasonCode.Success)
            {
                throw new InvalidOperationException(
                    $"MQTT CONNECT failed with {connAck.ReasonCode}.");
            }
        }
        catch
        {
            await DisposeConnectionAsync().ConfigureAwait(false);
            throw;
        }
    }

    public async ValueTask SubscribeAsync(
        string topicFilter,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        CancellationToken cancellationToken)
    {
        ThrowIfNotConnected();
        ushort packetIdentifier = RentPacketIdentifier();
        TaskCompletionSource<MqttPacket> completion =
            CreateCompletion<MqttPacket>();
        if (!_pendingPackets.TryAdd(packetIdentifier, completion))
        {
            throw new InvalidOperationException(
                "The MQTT packet identifier is already pending.");
        }

        try
        {
            MqttSubscribePacket packet = new()
            {
                PacketIdentifier = packetIdentifier,
                Subscriptions =
                [
                    new MqttSubscriptionRequest
                    {
                        TopicFilter = new ReadOnlySequence<byte>(
                            Encoding.UTF8.GetBytes(topicFilter)),
                        QualityOfServiceLevel = qualityOfServiceLevel
                    }
                ]
            };
            await SendPacketAsync(
                packet,
                cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            MqttPacket result = await completion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            MqttSubAckPacket subAck = result as MqttSubAckPacket ??
                throw new InvalidOperationException(
                    "The broker returned an unexpected packet for SUBSCRIBE.");
            if (subAck.ReasonCodes.Length == 0 ||
                ContainsFailureReasonCode(subAck.ReasonCodes.Span))
            {
                throw new InvalidOperationException(
                    "The broker rejected the benchmark subscription.");
            }
        }
        finally
        {
            _pendingPackets.TryRemove(packetIdentifier, out _);
        }
    }

    public async ValueTask PublishAsync(
        string topic,
        ReadOnlyMemory<byte> payload,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        uint? messageExpiryInterval = null,
        CancellationToken cancellationToken = default)
    {
        if (messageExpiryInterval.HasValue)
        {
            throw new NotSupportedException(
                "The raw benchmark client does not support message expiry.");
        }

        ThrowIfNotConnected();
        if (qualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce)
        {
            await SendPacketAsync(
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>(
                        Encoding.UTF8.GetBytes(topic)),
                    Payload = new ReadOnlySequence<byte>(payload),
                    QualityOfServiceLevel = qualityOfServiceLevel
                },
                cancellationToken: cancellationToken).ConfigureAwait(false);
            Interlocked.Increment(ref _sentMessages);
            return;
        }

        RawMqttClientPublishTiming? publishTiming =
            qualityOfServiceLevel == MqttQualityOfServiceLevel.ExactlyOnce
                ? Volatile.Read(ref _publishTiming)
                : null;
        publishTiming?.RecordEnter();
        ushort packetIdentifier = RentPacketIdentifier();
        TaskCompletionSource<MqttPacket> completion =
            CreateCompletion<MqttPacket>();
        if (!_pendingPackets.TryAdd(packetIdentifier, completion))
        {
            throw new InvalidOperationException(
                "The MQTT packet identifier is already pending.");
        }

        try
        {
            long publishStarted = _publishWriteTiming == null
                ? 0
                : Stopwatch.GetTimestamp();
            await SendPacketAsync(
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>(
                        Encoding.UTF8.GetBytes(topic)),
                    Payload = new ReadOnlySequence<byte>(payload),
                    QualityOfServiceLevel = qualityOfServiceLevel,
                    PacketIdentifier = packetIdentifier
                },
                publishTiming,
                cancellationToken).ConfigureAwait(false);
            if (publishStarted != 0)
            {
                long written = Stopwatch.GetTimestamp();
                _publishWriteTiming!.RecordTicks(written - publishStarted);
                _pendingWriteTimestamps[packetIdentifier] = written;
            }

            Interlocked.Increment(ref _sentMessages);
            MqttPacket result = await completion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            publishTiming?.RecordAck();
            if (qualityOfServiceLevel == MqttQualityOfServiceLevel.AtLeastOnce)
            {
                long resumed = Stopwatch.GetTimestamp();
                if (_pendingWriteTimestamps.TryGetValue(
                        packetIdentifier,
                        out long written) &&
                    _pendingAcknowledgementTimestamps.TryGetValue(
                        packetIdentifier,
                        out long acknowledged))
                {
                    _acknowledgementTiming!.RecordTicks(
                        acknowledged - written);
                    _resumeTiming!.RecordTicks(resumed - acknowledged);
                }

                MqttPubAckPacket pubAck = result as MqttPubAckPacket ??
                    throw new InvalidOperationException(
                        "The broker returned an unexpected packet for PUBLISH.");
                if ((byte)pubAck.ReasonCode >= 0x80)
                {
                    throw new InvalidOperationException(
                        $"MQTT PUBLISH failed with {pubAck.ReasonCode}.");
                }

                return;
            }

            MqttPubRecPacket pubRec = result as MqttPubRecPacket ??
                throw new InvalidOperationException(
                    "The broker returned an unexpected packet for Qos 2 PUBLISH.");
            if ((byte)pubRec.ReasonCode >= 0x80)
            {
                throw new InvalidOperationException(
                    $"MQTT PUBLISH failed with {pubRec.ReasonCode}.");
            }

            _pendingPackets.TryRemove(packetIdentifier, out _);
            completion = CreateCompletion<MqttPacket>();
            if (!_pendingPackets.TryAdd(packetIdentifier, completion))
            {
                throw new InvalidOperationException(
                    "The MQTT packet identifier is already pending.");
            }

            await SendPacketAsync(
                new MqttPubRelPacket
                {
                    PacketIdentifier = packetIdentifier,
                    ReasonCode = MqttReasonCode.Success
                },
                cancellationToken: cancellationToken).ConfigureAwait(false);
            MqttPacket completionResult = await completion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            MqttPubCompPacket pubComp = completionResult as MqttPubCompPacket ??
                throw new InvalidOperationException(
                    "The broker returned an unexpected packet for PUBREL.");
            if ((byte)pubComp.ReasonCode >= 0x80)
            {
                throw new InvalidOperationException(
                    $"MQTT PUBREL failed with {pubComp.ReasonCode}.");
            }
        }
        finally
        {
            _pendingWriteTimestamps.TryRemove(packetIdentifier, out _);
            _pendingAcknowledgementTimestamps.TryRemove(
                packetIdentifier,
                out _);
            _pendingPackets.TryRemove(packetIdentifier, out _);
        }
    }

    public async ValueTask UnsubscribeAsync(
        string topicFilter,
        CancellationToken cancellationToken)
    {
        ThrowIfNotConnected();
        ushort packetIdentifier = RentPacketIdentifier();
        TaskCompletionSource<MqttPacket> completion =
            CreateCompletion<MqttPacket>();
        if (!_pendingPackets.TryAdd(packetIdentifier, completion))
        {
            throw new InvalidOperationException(
                "The MQTT packet identifier is already pending.");
        }

        try
        {
            MqttUnsubscribePacket packet = new()
            {
                PacketIdentifier = packetIdentifier,
                TopicFilters =
                [
                    new ReadOnlySequence<byte>(
                        Encoding.UTF8.GetBytes(topicFilter))
                ]
            };
            await SendPacketAsync(
                packet,
                cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            MqttPacket result = await completion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            if (result is not MqttUnsubAckPacket unsubAck)
            {
                throw new InvalidOperationException(
                    "The broker returned an unexpected packet for UNSUBSCRIBE.");
            }

            if (unsubAck.ReasonCodes.Length > 0 &&
                ContainsFailureReasonCode(unsubAck.ReasonCodes.Span))
            {
                throw new InvalidOperationException(
                    "The broker rejected the benchmark unsubscribe.");
            }
        }
        finally
        {
            _pendingPackets.TryRemove(packetIdentifier, out _);
        }
    }

    public void PauseReading()
    {
        TaskCompletionSource confirmed = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource resume = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref _pauseConfirmed, confirmed);
        Volatile.Write(ref _resumeSignal, resume);
        Interlocked.Exchange(ref _paused, 1);
    }

    public Task WaitForPauseAsync(CancellationToken cancellationToken)
    {
        TaskCompletionSource? confirmed =
            Volatile.Read(ref _pauseConfirmed);
        return confirmed == null
            ? Task.CompletedTask
            : confirmed.Task.WaitAsync(cancellationToken);
    }

    public void ResumeReading()
    {
        if (Interlocked.Exchange(ref _paused, 0) == 0)
        {
            return;
        }

        TaskCompletionSource? resume = Volatile.Read(ref _resumeSignal);
        Volatile.Write(ref _resumeSignal, null);
        resume?.TrySetResult();
    }

    public async ValueTask DisconnectAsync(
        CancellationToken cancellationToken)
    {
        if (!IsConnected)
        {
            return;
        }

        try
        {
            await SendPacketAsync(
                new MqttDisconnectPacket
                {
                    ReasonCode = MqttReasonCode.Success
                },
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await DisposeConnectionAsync().ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await DisposeConnectionAsync().ConfigureAwait(false);
        lock (_timingLock)
        {
            _publishWriteTiming?.Dispose();
            _acknowledgementTiming?.Dispose();
            _resumeTiming?.Dispose();
            _publishWriteTiming = null;
            _acknowledgementTiming = null;
            _resumeTiming = null;
        }

        _writeLock.Dispose();
    }

    private async Task ReceiveLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            PipeReader reader = _reader ??
                throw new InvalidOperationException(
                    "The raw MQTT reader is not initialized.");
            while (!cancellationToken.IsCancellationRequested)
            {
                if (Volatile.Read(ref _paused) != 0)
                {
                    TaskCompletionSource? confirmed =
                        Volatile.Read(ref _pauseConfirmed);
                    TaskCompletionSource? resume =
                        Volatile.Read(ref _resumeSignal);
                    confirmed?.TrySetResult();
                    if (resume != null)
                    {
                        await resume.Task.WaitAsync(cancellationToken)
                            .ConfigureAwait(false);
                    }

                    continue;
                }

                ReadResult result = await reader.ReadAsync(cancellationToken)
                    .ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;
                long readCycle = ++_receiveReadCycle;
                long consumedBytes = 0;
                while (true)
                {
                    ReadOnlySequence<byte> remaining =
                        buffer.Slice(consumedBytes);
                    if (remaining.IsEmpty)
                    {
                        break;
                    }

                    if (MqttPacketCodec.TryDecode(
                            remaining, _protocolVersion,
                            out MqttPacket? packet,
                            out long consumed))
                    {
                        long anomalyCountBefore =
                            OrderingDiagnosticsEnabled
                                ? GetDeliveryAnomalyCount()
                                : 0;
                        consumedBytes += consumed;
                        await ProcessPacketAsync(
                            packet!,
                            cancellationToken).ConfigureAwait(false);
                        if (OrderingDiagnosticsEnabled &&
                            GetDeliveryAnomalyCount() != anomalyCountBefore)
                        {
                            long segmentCount = 0;
                            foreach (ReadOnlyMemory<byte> _ in buffer)
                            {
                                segmentCount++;
                            }

                            Console.Error.WriteLine(
                                FormattableString.Invariant(
                                    $"RECEIVE_DIAG read-cycle={readCycle} packet-offset={consumedBytes - consumed} consumed={consumed} buffer-length={buffer.Length} segments={segmentCount} single-segment={buffer.IsSingleSegment} read-completed={result.IsCompleted}"));
                        }

                        continue;
                    }

                    if (MqttPacketCodec.TryGetPacketLength(
                            remaining,
                            out long packetLength,
                            out bool complete) &&
                        complete)
                    {
                        throw new InvalidOperationException(
                            $"The broker sent a malformed MQTT packet. " +
                            $"length={remaining.Length}, " +
                            $"packetLength={packetLength}, " +
                            $"head={Convert.ToHexString(remaining.Slice(0, Math.Min(32, (int)remaining.Length)).ToArray())}");
                    }

                    break;
                }

                reader.AdvanceTo(
                    buffer.GetPosition(consumedBytes),
                    buffer.End);
                if (result.IsCompleted)
                {
                    throw new IOException(
                        "The broker closed the raw MQTT connection.");
                }
            }
        }
        catch (OperationCanceledException)
            when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            FailPending(exception);
            _connectCompletion?.TrySetException(exception);
        }
        finally
        {
            Volatile.Write(ref _connected, 0);
        }
    }

    /// <summary>
    /// 获取当前连接的序号异常总数。
    /// </summary>
    /// <returns>序号回退、重复和无法解析数量之和。</returns>
    private long GetDeliveryAnomalyCount()
    {
        return _delivery.SequenceRegressions +
            _delivery.DuplicateSequenceMessages +
            _delivery.UnsequencedMessages;
    }

    private async ValueTask ProcessPacketAsync(
        MqttPacket packet,
        CancellationToken cancellationToken)
    {
        switch (packet)
        {
            case MqttConnAckPacket connAck:
                _connectCompletion?.TrySetResult(connAck);
                break;
            case MqttSubAckPacket subAck:
                CompletePending(subAck.PacketIdentifier, subAck);
                break;
            case MqttUnsubAckPacket unsubAck:
                CompletePending(unsubAck.PacketIdentifier, unsubAck);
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
            case MqttPubRelPacket pubRel:
                _inboundQos2.TryRemove(pubRel.PacketIdentifier, out _);
                await SendPacketAsync(
                    new MqttPubCompPacket
                    {
                        PacketIdentifier = pubRel.PacketIdentifier,
                        ReasonCode = MqttReasonCode.Success
                    },
                    cancellationToken: cancellationToken).ConfigureAwait(false);
                break;
            case MqttPublishPacket publish:
                if (publish.QualityOfServiceLevel ==
                    MqttQualityOfServiceLevel.AtMostOnce)
                {
                    await RecordReceivedAsync(
                        publish.Payload,
                        cancellationToken).ConfigureAwait(false);
                }
                else if (publish.QualityOfServiceLevel ==
                    MqttQualityOfServiceLevel.AtLeastOnce)
                {
                    await RecordReceivedAsync(
                        publish.Payload,
                        cancellationToken).ConfigureAwait(false);
                    await SendPacketAsync(
                        new MqttPubAckPacket
                        {
                            PacketIdentifier = publish.PacketIdentifier,
                            ReasonCode = MqttReasonCode.Success
                        },
                        cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    MqttZeroLatencyHistogram? turnaround =
                        Volatile.Read(ref _qos2Turnaround);
                    long readAt = turnaround == null
                        ? 0
                        : Stopwatch.GetTimestamp();
                    bool firstDelivery = _inboundQos2.TryAdd(
                        publish.PacketIdentifier,
                        0);
                    if (firstDelivery)
                    {
                        await RecordReceivedAsync(
                            publish.Payload,
                            cancellationToken).ConfigureAwait(false);
                    }

                    await SendPacketAsync(
                        new MqttPubRecPacket
                        {
                            PacketIdentifier = publish.PacketIdentifier,
                            ReasonCode = MqttReasonCode.Success
                        },
                        cancellationToken: cancellationToken).ConfigureAwait(false);
                    if (turnaround != null)
                    {
                        turnaround.RecordTicks(
                            Stopwatch.GetTimestamp() - readAt);
                    }
                }

                break;
            case MqttDisconnectPacket disconnect:
                throw new InvalidOperationException(
                    $"The broker disconnected the raw client with {disconnect.ReasonCode}.");
        }
    }

    private async ValueTask RecordReceivedAsync(
        ReadOnlySequence<byte> payload,
        CancellationToken cancellationToken)
    {
        _delivery.OnMessageReceived(payload);
        if (_receiveDelay > TimeSpan.Zero)
        {
            await Task.Delay(
                _receiveDelay,
                cancellationToken).ConfigureAwait(false);
        }
    }

    private async ValueTask SendPacketAsync(
        MqttPacket packet,
        RawMqttClientPublishTiming? timing = null,
        CancellationToken cancellationToken = default)
    {
        // 取消只作用于等待写锁与等待确认：正在进行的写出若被取消，
        // PipeWriter 可能停在半途，后续写入会直接失败或永远挂起。
        using CancellationTokenSource writeTimeout = new(WriteTimeout);
        CancellationToken writeToken = writeTimeout.Token;
        if (_options.DirectWrite)
        {
            NetworkStream stream = _stream ??
                throw new InvalidOperationException(
                    "The raw MQTT stream is not initialized.");
            await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                timing?.RecordLocked();
                ArrayBufferWriter<byte> buffer = new(8192);
                MqttPacketCodec.Encode(packet, _protocolVersion, buffer);
                await stream.WriteAsync(
                    buffer.WrittenMemory,
                    writeToken).ConfigureAwait(false);
                await stream.FlushAsync(writeToken)
                    .ConfigureAwait(false);
                timing?.RecordWritten();
            }
            finally
            {
                _writeLock.Release();
            }

            return;
        }

        PipeWriter writer = _writer ??
            throw new InvalidOperationException(
                "The raw MQTT writer is not initialized.");
        await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            timing?.RecordLocked();
            MqttPacketCodec.Encode(packet, _protocolVersion, writer);
            FlushResult result = await writer.FlushAsync(writeToken)
                .ConfigureAwait(false);
            timing?.RecordWritten();
            if (result.IsCompleted)
            {
                throw new IOException(
                    "The broker closed the raw MQTT connection.");
            }
        }
        finally
        {
            _writeLock.Release();
        }
    }

    private ushort RentPacketIdentifier()
    {
        for (int attempt = 0; attempt < ushort.MaxValue; attempt++)
        {
            int candidate = Interlocked.Increment(ref _nextPacketIdentifier);
            ushort packetIdentifier = (ushort)candidate;
            if (packetIdentifier != 0 &&
                !_pendingPackets.ContainsKey(packetIdentifier))
            {
                return packetIdentifier;
            }
        }

        throw new InvalidOperationException(
            "No MQTT packet identifier is available.");
    }

    private void CompletePending(
        ushort packetIdentifier,
        MqttPacket packet)
    {
        if (_pendingPackets.TryGetValue(
                packetIdentifier,
                out TaskCompletionSource<MqttPacket>? completion))
        {
            if (_pendingWriteTimestamps.ContainsKey(packetIdentifier))
            {
                _pendingAcknowledgementTimestamps[packetIdentifier] =
                    Stopwatch.GetTimestamp();
            }

            completion.TrySetResult(packet);
        }
    }

    private void FailPending(Exception exception)
    {
        foreach (TaskCompletionSource<MqttPacket> completion in
            _pendingPackets.Values)
        {
            completion.TrySetException(exception);
        }
    }

    private void ThrowIfNotConnected()
    {
        if (!IsConnected)
        {
            throw new InvalidOperationException(
                "The raw MQTT client is not connected.");
        }
    }

    private static bool ContainsFailureReasonCode(ReadOnlySpan<byte> reasonCodes)
    {
        for (int index = 0; index < reasonCodes.Length; index++)
        {
            if (reasonCodes[index] >= 0x80)
            {
                return true;
            }
        }

        return false;
    }

    private async ValueTask DisposeConnectionAsync()
    {
        Volatile.Write(ref _connected, 0);
        CancellationTokenSource? lifetime = _lifetime;
        if (lifetime != null)
        {
            try
            {
                await lifetime.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
            }
        }

        if (_writer != null)
        {
            try
            {
                await _writer.CompleteAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        if (_reader != null)
        {
            try
            {
                await _reader.CompleteAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        _socket?.Dispose();
        if (_stream != null)
        {
            try
            {
                await _stream.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        if (_receiveTask != null)
        {
            try
            {
                await _receiveTask.ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        lifetime?.Dispose();
        _lifetime = null;
        _reader = null;
        _writer = null;
        _socket = null;
        _stream = null;
        _receiveTask = null;
        _connectCompletion = null;
    }

    private static TaskCompletionSource<T> CreateCompletion<T>()
    {
        return new TaskCompletionSource<T>(
            TaskCreationOptions.RunContinuationsAsynchronously);
    }
}

using MqttZero.Protocol;
using System.Collections.Concurrent;
using System.Diagnostics;

namespace MqttZero.BrokerBenchmarks;

internal static class BenchmarkLoadRunner
{
    /// <summary>
    /// 未投递数据允许占用的最大字节数。
    /// </summary>
    internal const long DefaultMaxPendingBytes = 4 * 1024 * 1024;

    internal static bool ShouldPause(
        long publishedMessages,
        long receivedMessages,
        int subscribers,
        int maxPendingMessages)
    {
        long advertisedDeliveries = checked(
            publishedMessages * subscribers);
        return advertisedDeliveries >
            receivedMessages + maxPendingMessages;
    }

    /// <summary>
    /// 按未投递字节数判断是否应暂停发布。
    /// </summary>
    /// <param name="publishedMessages">已发布消息数。</param>
    /// <param name="receivedMessages">已接收投递数。</param>
    /// <param name="subscribers">订阅者数量。</param>
    /// <param name="payloadSize">Payload 字节数。</param>
    /// <param name="maxPendingBytes">未投递字节预算；默认 4 MiB。</param>
    /// <returns>需要暂停时为 <see langword="true"/>。</returns>
    internal static bool ShouldPauseByBytes(
        long publishedMessages,
        long receivedMessages,
        int subscribers,
        int payloadSize,
        long maxPendingBytes = DefaultMaxPendingBytes)
    {
        long advertisedDeliveries = publishedMessages * subscribers;
        long pendingDeliveries = advertisedDeliveries - receivedMessages;
        if (pendingDeliveries <= 0)
        {
            return false;
        }

        return pendingDeliveries * payloadSize > maxPendingBytes;
    }

    internal static long CalculateAdvertisedDeliveries(
        long completedPublishes,
        int subscribers)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(completedPublishes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(subscribers);
        return checked(completedPublishes * subscribers);
    }

    public static async ValueTask<BrokerBenchmarkResult> RunAsync(
        int port,
        BenchmarkRunOptions options,
        IBenchmarkMqttClientFactory clientFactory,
        Action<BenchmarkRunProgress>? progress = null,
        TimeSpan? drainTimeout = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(clientFactory);
        ArgumentOutOfRangeException.ThrowIfNegative(
            options.MessageExpirySeconds);
        ArgumentOutOfRangeException.ThrowIfNegative(
            options.SubscriberDelayMicroseconds);
        ArgumentOutOfRangeException.ThrowIfNegative(
            options.IdleConnections);
        TimeSpan effectiveDrainTimeout =
            drainTimeout ?? TimeSpan.FromSeconds(30);
        uint? messageExpiryInterval =
            options.MessageExpirySeconds > 0
                ? (uint)options.MessageExpirySeconds
                : null;

        MqttQualityOfServiceLevel qualityOfServiceLevel = GetQos(options.Qos);
        List<IBenchmarkMqttClient> subscriberClients = [];
        List<IBenchmarkMqttClient> publisherClients = [];
        List<IBenchmarkMqttClient> idleClients = [];
        List<BenchmarkDeliveryTracker> subscriberTrackers = [];
        long receivedMessages = 0;
        long failedOperations = 0;
        long publishedMessages = 0;
        long publishSequence = 0;
        long receivedMessageBaseline = 0;
        long sentMessageBaseline = 0;
        ConcurrentQueue<string> errors = new();
        long setupStarted = Stopwatch.GetTimestamp();
        // 投递到达即唤醒等待中的发布者，避免用 1 ms 定时轮询把吞吐钳在 ~125 msg/s。
        using SemaphoreSlim deliverySignal = new(0, int.MaxValue);
        void SignalDelivery()
        {
            if (deliverySignal.CurrentCount < 1024)
            {
                deliverySignal.Release();
            }
        }

        async ValueTask WaitForDeliveryAsync(CancellationToken token)
        {
            await deliverySignal
                .WaitAsync(TimeSpan.FromMilliseconds(2), token)
                .ConfigureAwait(false);
        }

        try
        {
            for (int index = 0; index < options.Subscribers; index++)
            {
                IBenchmarkMqttClient subscriber = clientFactory.Create();
                subscriberClients.Add(subscriber);
                subscriberTrackers.Add(subscriber.Delivery);
                subscriber.Delivery.SubscriberIndex = index;
                subscriber.Delivery.OnDelivered = SignalDelivery;
                await subscriber.ConnectAsync(
                    $"subscriber-{index}",
                    cancellationToken).ConfigureAwait(false);
                await subscriber.SubscribeAsync(
                    "bench/topic",
                    qualityOfServiceLevel,
                    cancellationToken).ConfigureAwait(false);
            }

            for (int index = 0; index < options.Publishers; index++)
            {
                IBenchmarkMqttClient publisher = clientFactory.Create();
                publisherClients.Add(publisher);
                await publisher.ConnectAsync(
                    $"publisher-{index}",
                    cancellationToken).ConfigureAwait(false);
            }

            for (int index = 0; index < options.IdleConnections; index++)
            {
                IBenchmarkMqttClient idle = clientFactory.Create();
                idleClients.Add(idle);
                await idle.ConnectAsync(
                    $"idle-{index}",
                    cancellationToken).ConfigureAwait(false);
            }

            long connectionSetupCompleted = Stopwatch.GetTimestamp();
            byte[][] payloads = new byte[Math.Max(1, options.Publishers)][];
            for (int index = 0; index < payloads.Length; index++)
            {
                payloads[index] = new byte[options.PayloadSize];
            }

            long NextSequence()
            {
                return Interlocked.Increment(ref publishSequence);
            }

            bool ShouldPause(long publishedMessages)
            {
                long received = Interlocked.Read(ref receivedMessages);
                return BenchmarkLoadRunner.ShouldPause(
                        publishedMessages,
                        received,
                        options.Subscribers,
                        options.MaxPendingMessages) ||
                    BenchmarkLoadRunner.ShouldPauseByBytes(
                        publishedMessages,
                        received,
                        options.Subscribers,
                        options.PayloadSize,
                        options.MaxPendingBytes);
            }

            long CountReceived()
            {
                long total = 0;
                for (int index = 0; index < subscriberClients.Count; index++)
                {
                    total += subscriberClients[index].ReceivedMessageCount;
                }

                long current = Math.Max(
                    0,
                    total - Interlocked.Read(ref receivedMessageBaseline));
                Interlocked.Exchange(ref receivedMessages, current);
                return current;
            }

            long CountSent()
            {
                long total = 0;
                for (int index = 0; index < publisherClients.Count; index++)
                {
                    total += publisherClients[index].SentMessageCount;
                }

                return Math.Max(
                    0,
                    total - Interlocked.Read(ref sentMessageBaseline));
            }

            void ReportProgress(
                string stage,
                long publishedMessages)
            {
                progress?.Invoke(new BenchmarkRunProgress(
                    stage,
                    publishedMessages,
                    CountReceived(),
                    Interlocked.Read(ref failedOperations)));
            }

            long warmupStarted = Stopwatch.GetTimestamp();
            ReportProgress("connected", 0);
            using CancellationTokenSource warmup = new(
                TimeSpan.FromSeconds(options.WarmupSeconds));
            using CancellationTokenSource warmupTail =
                CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken);
            warmupTail.CancelAfter(
                TimeSpan.FromSeconds(options.WarmupSeconds) +
                effectiveDrainTimeout);
            int warmupAbandonedPublishes = await RunPublishersAsync(
                publisherClients,
                payloads,
                qualityOfServiceLevel,
                () => ShouldPause(
                    Interlocked.Read(ref publishedMessages)),
                CountReceived,
                null,
                exception =>
                {
                    Interlocked.Increment(ref failedOperations);
                    errors.Enqueue(exception.ToString());
                },
                () => Interlocked.Increment(ref publishedMessages),
                NextSequence,
                messageExpiryInterval,
                waitForDelivery: WaitForDeliveryAsync,
                publishInterval: GetPublishInterval(options),
                verifyPayloadPattern: options.VerifyPayloadPattern,
                stopToken: warmup.Token,
                cancellationToken: warmupTail.Token)
                .ConfigureAwait(false);
            if (warmupAbandonedPublishes > 0 &&
                !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"Publisher warmup tail timed out. " +
                    $"Abandoned={warmupAbandonedPublishes}, " +
                    $"Published={Interlocked.Read(ref publishedMessages)}, " +
                    $"Subscribers={options.Subscribers}, " +
                    $"Qos={options.Qos}, " +
                    $"Payload={options.PayloadSize}.");
            }

            long warmupPublishingCompleted = Stopwatch.GetTimestamp();
            long warmupDrainStarted = Stopwatch.GetTimestamp();
            try
            {
                await WaitForSubscriberDrainAsync(
                    CalculateAdvertisedDeliveries(
                        Interlocked.Read(ref publishedMessages),
                        options.Subscribers),
                    CountReceived,
                    warmupTail.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
                when (!cancellationToken.IsCancellationRequested)
            {
                long sent = CountSent();
                throw new TimeoutException(
                    $"Subscriber warmup drain timed out. " +
                    $"Advertised={sent * options.Subscribers}, " +
                    $"Received={CountReceived()}, " +
                    $"Published={Interlocked.Read(ref publishedMessages)}, " +
                    $"Sent={sent}, " +
                    $"Subscribers={options.Subscribers}, " +
                    $"Qos={options.Qos}, " +
                    $"Payload={options.PayloadSize}.");
            }
            await Task.Delay(
                TimeSpan.FromMilliseconds(100),
                cancellationToken).ConfigureAwait(false);
            long warmupDrainCompleted = Stopwatch.GetTimestamp();
            long warmupPublishedMessages =
                Interlocked.Read(ref publishedMessages);
            long warmupReceivedMessages = CountReceived();
            Interlocked.Exchange(
                ref receivedMessageBaseline,
                warmupReceivedMessages);
            Interlocked.Exchange(ref sentMessageBaseline, CountSent());
            Interlocked.Exchange(ref publishedMessages, 0);
            ReportProgress("warmup-complete", warmupPublishedMessages);

            using MqttZeroLatencyHistogram latencyHistogram = new();
            using MqttZeroLatencyHistogram deliveryHistogram = new();
            using MqttZeroLatencyHistogram qos2TurnaroundHistogram = new();
            foreach (BenchmarkDeliveryTracker tracker in subscriberTrackers)
            {
                tracker.AttachLatency(deliveryHistogram);
            }

            if (options.Qos == 2)
            {
                foreach (IBenchmarkMqttClient subscriber in subscriberClients)
                {
                    if (subscriber is RawMqttClient rawSubscriber)
                    {
                        rawSubscriber.AttachQos2Turnaround(
                            qos2TurnaroundHistogram);
                    }
                }
            }

            RawMqttClient? timingPublisher =
                publisherClients.Count == 1
                    ? publisherClients[0] as RawMqttClient
                    : null;
            timingPublisher?.ResetAcknowledgementTiming();
            using RawMqttClientPublishTiming qos2PublishTiming = new();
            if (options.Qos == 2)
            {
                timingPublisher?.AttachPublishTiming(qos2PublishTiming);
            }

            long measuredPublishes = 0;
            long windowPublishes = 0;
            long windowEnded = 0;
            int windowOpen = 1;
            BenchmarkLoadSnapshot loadBeforeMeasurement =
                BenchmarkObservationCapture.CreateLoadSnapshot();
            ReportProgress("measurement-start", 0);
            long measurementStarted = Stopwatch.GetTimestamp();
            using CancellationTokenSource measurementStop = new(
                TimeSpan.FromSeconds(options.MeasurementSeconds));
            using CancellationTokenSource measurementTail =
                CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken);
            measurementTail.CancelAfter(
                TimeSpan.FromSeconds(options.MeasurementSeconds) +
                effectiveDrainTimeout);
            using CancellationTokenRegistration windowClosed =
                measurementStop.Token.Register(() =>
                {
                    Volatile.Write(ref windowOpen, 0);
                    Volatile.Write(ref windowEnded, Stopwatch.GetTimestamp());
                    Volatile.Write(
                        ref windowPublishes,
                        Interlocked.Read(ref measuredPublishes));
                });
            using CancellationTokenSource progressCancellation = new();
            Task progressTask = progress == null
                ? Task.CompletedTask
                : MonitorMeasurementProgressAsync(
                    progress,
                    () => Interlocked.Read(ref measuredPublishes),
                    CountReceived,
                    () => Interlocked.Read(ref failedOperations),
                    progressCancellation.Token);

            void RecordMeasurementLatency(long ticks)
            {
                if (Volatile.Read(ref windowOpen) == 1)
                {
                    latencyHistogram.RecordTicks(ticks);
                }
            }

            void RecordMeasurementPublish()
            {
                Interlocked.Increment(ref measuredPublishes);
                if (Volatile.Read(ref windowOpen) == 1)
                {
                    Interlocked.Increment(ref windowPublishes);
                }
            }

            try
            {
                int abandonedPublishes = await RunPublishersAsync(
                    publisherClients,
                    payloads,
                    qualityOfServiceLevel,
                    () => ShouldPause(
                        Interlocked.Read(ref measuredPublishes)),
                    CountReceived,
                    RecordMeasurementLatency,
                    exception =>
                    {
                        Interlocked.Increment(ref failedOperations);
                        errors.Enqueue(exception.ToString());
                    },
                    RecordMeasurementPublish,
                    NextSequence,
                    messageExpiryInterval,
                    waitForDelivery: WaitForDeliveryAsync,
                    publishInterval: GetPublishInterval(options),
                    verifyPayloadPattern: options.VerifyPayloadPattern,
                    stopToken: measurementStop.Token,
                    cancellationToken: measurementTail.Token)
                    .ConfigureAwait(false);
                if (abandonedPublishes > 0 &&
                    !cancellationToken.IsCancellationRequested)
                {
                    throw new TimeoutException(
                        $"Publisher measurement tail timed out. " +
                        $"Abandoned={abandonedPublishes}, " +
                        $"Published={Interlocked.Read(ref measuredPublishes)}, " +
                        $"Subscribers={options.Subscribers}, " +
                        $"Qos={options.Qos}, " +
                        $"Payload={options.PayloadSize}.");
                }
            }
            finally
            {
                foreach (BenchmarkDeliveryTracker tracker in subscriberTrackers)
                {
                    tracker.AttachLatency(null);
                }

                foreach (IBenchmarkMqttClient subscriber in subscriberClients)
                {
                    if (subscriber is RawMqttClient rawSubscriber)
                    {
                        rawSubscriber.AttachQos2Turnaround(null);
                    }
                }

                timingPublisher?.AttachPublishTiming(null);
                progressCancellation.Cancel();
                try
                {
                    await progressTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                    when (progressCancellation.IsCancellationRequested)
                {
                }
            }

            long measurementWindowEnded = Volatile.Read(ref windowEnded);
            if (measurementWindowEnded == 0)
            {
                measurementWindowEnded = Stopwatch.GetTimestamp();
            }

            double measurementWindowSeconds = Stopwatch.GetElapsedTime(
                measurementStarted,
                measurementWindowEnded).TotalSeconds;
            long measurementWindowPublishes =
                Interlocked.Read(ref windowPublishes);
            long measuredSent = CountSent();
            long measurementReceived = CountReceived();
            ReportProgress(
                "measurement-complete",
                Interlocked.Read(ref measuredPublishes));
            long measurementDrainStarted = Stopwatch.GetTimestamp();
            try
            {
                await WaitForSubscriberDrainAsync(
                    CalculateAdvertisedDeliveries(
                        measuredPublishes,
                        options.Subscribers),
                    CountReceived,
                    measurementTail.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
                when (!cancellationToken.IsCancellationRequested)
            {
                long advertised = measuredSent * options.Subscribers;
                throw new TimeoutException(
                    $"Subscriber measurement drain timed out. " +
                    $"Advertised={advertised}, " +
                    $"Received={CountReceived()}, " +
                    $"Published={Interlocked.Read(ref measuredPublishes)}, " +
                    $"Sent={measuredSent}, " +
                    $"Subscribers={options.Subscribers}, " +
                    $"Qos={options.Qos}, " +
                    $"Payload={options.PayloadSize}.");
            }

            long measurementDrainCompleted = Stopwatch.GetTimestamp();
            long measurementReceivedCompleted = CountReceived();
            ReportProgress(
                "measurement-drained",
                Interlocked.Read(ref measuredPublishes));
            double endToEndSeconds = Stopwatch.GetElapsedTime(
                measurementStarted,
                measurementDrainCompleted).TotalSeconds;
            BenchmarkLoadObservation loadObservation =
                BenchmarkObservationCapture.CaptureLoadDelta(
                    loadBeforeMeasurement);
            long totalPublishedMessages =
                warmupPublishedMessages + measuredPublishes;
            long minimumMaxSequence = long.MaxValue;
            long sequenceRegressions = 0;
            long duplicateDeliveries = 0;
            long unsequencedDeliveries = 0;
            List<BenchmarkSequenceAnomaly> sequenceAnomalies = [];
            for (int index = 0; index < subscriberTrackers.Count; index++)
            {
                BenchmarkDeliveryTracker tracker = subscriberTrackers[index];
                minimumMaxSequence = Math.Min(
                    minimumMaxSequence,
                    tracker.MaxSequence);
                sequenceRegressions += tracker.SequenceRegressions;
                duplicateDeliveries +=
                    tracker.DuplicateSequenceMessages;
                unsequencedDeliveries += tracker.UnsequencedMessages;
                foreach (BenchmarkSequenceAnomaly anomaly in
                    tracker.SequenceAnomalies)
                {
                    if (sequenceAnomalies.Count >= 8)
                    {
                        break;
                    }

                    sequenceAnomalies.Add(anomaly);
                }
            }

            if (subscriberTrackers.Count == 0)
            {
                minimumMaxSequence = totalPublishedMessages;
            }

            return new BrokerBenchmarkResult
            {
                TargetPacketSize = options.TargetPacketSize,
                EncodedPacketSize = BenchmarkPacketSizing.GetEncodedLength(
                    options.PayloadSize,
                    options.Qos,
                    options.ProtocolVersion),
                PublishedMessages = measuredPublishes,
                Publishers = options.Publishers,
                IdleConnections = options.IdleConnections,
                ReceivedMessages = measurementReceived,
                MeasurementReceivedMessages =
                    measurementReceivedCompleted,
                MeasurementSentMessages = measuredSent,
                FailedOperations = Interlocked.Read(ref failedOperations),
                WarmupPublishedMessages = warmupPublishedMessages,
                WarmupReceivedMessages = warmupReceivedMessages,
                EndToEndThroughputPerSecond =
                    endToEndSeconds > 0
                        ? measuredPublishes / endToEndSeconds
                        : 0,
                DrainRatio = endToEndSeconds > 0
                    ? Stopwatch.GetElapsedTime(
                        measurementDrainStarted,
                        measurementDrainCompleted).TotalSeconds /
                        endToEndSeconds
                    : 0,
                PublishCallLatencyP50Microseconds =
                    latencyHistogram.GetPercentileMicroseconds(0.50),
                PublishCallLatencyP95Microseconds =
                    latencyHistogram.GetPercentileMicroseconds(0.95),
                PublishCallLatencyP99Microseconds =
                    latencyHistogram.GetPercentileMicroseconds(0.99),
                PublishCallLatencyMaxMicroseconds =
                    latencyHistogram.MaxMicroseconds,
                DeliveryLatencyP50Microseconds =
                    deliveryHistogram.GetPercentileMicroseconds(0.50),
                DeliveryLatencyP95Microseconds =
                    deliveryHistogram.GetPercentileMicroseconds(0.95),
                DeliveryLatencyP99Microseconds =
                    deliveryHistogram.GetPercentileMicroseconds(0.99),
                DeliveryLatencyMaxMicroseconds =
                    deliveryHistogram.MaxMicroseconds,
                SequenceRegressions = sequenceRegressions,
                DuplicateDeliveryMessages = duplicateDeliveries,
                MissingDeliveryMessages = Math.Max(
                    0,
                    totalPublishedMessages - minimumMaxSequence),
                UnsequencedDeliveryMessages = unsequencedDeliveries,
                SequenceAnomalies = sequenceAnomalies,
                LoadObservation = loadObservation,
                ConnectionSetupMilliseconds = Stopwatch.GetElapsedTime(
                    setupStarted,
                    connectionSetupCompleted).TotalMilliseconds,
                WarmupMilliseconds = Stopwatch.GetElapsedTime(
                    warmupStarted,
                    warmupPublishingCompleted).TotalMilliseconds,
                MeasurementMilliseconds =
                    measurementWindowSeconds * 1000,
                PublishWindowThroughputPerSecond =
                    measurementWindowSeconds > 0
                        ? measurementWindowPublishes /
                            measurementWindowSeconds
                        : 0,
                WarmupDrainMilliseconds = Stopwatch.GetElapsedTime(
                    warmupDrainStarted,
                    warmupDrainCompleted).TotalMilliseconds,
                MeasurementDrainMilliseconds = Stopwatch.GetElapsedTime(
                    measurementDrainStarted,
                    measurementDrainCompleted).TotalMilliseconds,
                ClientAcknowledgementTiming =
                    timingPublisher?.GetAcknowledgementTimingSnapshot(),
                ClientQos2TurnaroundTiming =
                    qos2TurnaroundHistogram.Count > 0
                        ? new RawMqttClientQos2TurnaroundSnapshot(
                            qos2TurnaroundHistogram.Count,
                            qos2TurnaroundHistogram
                                .GetPercentileMicroseconds(0.50),
                            qos2TurnaroundHistogram
                                .GetPercentileMicroseconds(0.95),
                            qos2TurnaroundHistogram
                                .GetPercentileMicroseconds(0.99),
                            qos2TurnaroundHistogram.MaxMicroseconds)
                        : null,
                ClientQos2PublishTiming =
                    qos2PublishTiming.GetSnapshot(),
                FirstError = errors.TryPeek(out string? firstError)
                    ? firstError
                    : null
            };
        }
        finally
        {
            await DisposeClientsAsync(
                publisherClients,
                subscriberClients,
                idleClients).ConfigureAwait(false);
        }
    }

    // stopToken 只停止发起新发布（窗口到期），cancellationToken 是外部取消与尾部预算。
    // 返回值是未完成的在途发布数量，调用方据此把超预算的阶段判为无效。
    internal static async ValueTask<int> RunPublishersAsync(
        List<IBenchmarkMqttClient> publishers,
        byte[][] payloads,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        Func<bool> shouldPause,
        Func<long> getReceivedMessages,
        Action<long>? recordLatency,
        Action<Exception> recordFailure,
        Action recordPublish,
        Func<long> nextSequence,
        uint? messageExpiryInterval,
        Func<CancellationToken, ValueTask>? waitForDelivery = null,
        TimeSpan? publishInterval = null,
        bool verifyPayloadPattern = false,
        CancellationToken stopToken = default,
        CancellationToken cancellationToken = default)
    {
        int abandonedPublishes = 0;
        Task[] tasks = new Task[publishers.Count];
        for (int index = 0; index < publishers.Count; index++)
        {
            IBenchmarkMqttClient publisher = publishers[index];
            byte[] payload = payloads[index % payloads.Length];
            tasks[index] = Task.Run(
                async () =>
                {
                    while (!stopToken.IsCancellationRequested)
                    {
                        while (!stopToken.IsCancellationRequested &&
                            shouldPause())
                        {
                            _ = getReceivedMessages();
                            try
                            {
                                if (waitForDelivery != null)
                                {
                                    await waitForDelivery(stopToken)
                                        .ConfigureAwait(false);
                                }
                                else
                                {
                                    await Task.Delay(
                                        TimeSpan.FromMilliseconds(1),
                                        stopToken).ConfigureAwait(false);
                                }
                            }
                            catch (OperationCanceledException)
                                when (stopToken.IsCancellationRequested)
                            {
                                return;
                            }
                        }

                        if (stopToken.IsCancellationRequested)
                        {
                            return;
                        }

                        long sequence = nextSequence();
                        BenchmarkDeliveryEnvelope.Write(
                            payload,
                            sequence,
                            Stopwatch.GetTimestamp());
                        if (verifyPayloadPattern)
                        {
                            BenchmarkDeliveryEnvelope.WritePattern(
                                payload,
                                sequence);
                        }
                        long started = Stopwatch.GetTimestamp();
                        try
                        {
                            await publisher.PublishAsync(
                                "bench/topic",
                                payload,
                                qualityOfServiceLevel,
                                messageExpiryInterval,
                                cancellationToken).ConfigureAwait(false);
                            recordLatency?.Invoke(
                                Stopwatch.GetTimestamp() - started);
                            recordPublish();
                            if (publishInterval is { } interval &&
                                interval > TimeSpan.Zero)
                            {
                                await Task.Delay(
                                    interval,
                                    stopToken).ConfigureAwait(false);
                            }
                        }
                        catch (OperationCanceledException)
                            when (stopToken.IsCancellationRequested &&
                                !cancellationToken.IsCancellationRequested)
                        {
                            return;
                        }
                        catch (OperationCanceledException)
                            when (cancellationToken.IsCancellationRequested)
                        {
                            Interlocked.Increment(ref abandonedPublishes);
                            return;
                        }
                        catch (Exception exception)
                        {
                            recordFailure(exception);
                        }
                    }
                },
                cancellationToken);
        }

        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
            when (cancellationToken.IsCancellationRequested)
        {
        }

        return abandonedPublishes;
    }

    private static TimeSpan? GetPublishInterval(
        BenchmarkRunOptions options)
    {
        return options.PublishIntervalMilliseconds > 0
            ? TimeSpan.FromMilliseconds(
                options.PublishIntervalMilliseconds)
            : null;
    }

    private static async Task MonitorMeasurementProgressAsync(
        Action<BenchmarkRunProgress> progress,
        Func<long> getPublishedMessages,
        Func<long> getReceivedMessages,
        Func<long> getFailedOperations,
        CancellationToken cancellationToken)
    {
        using PeriodicTimer timer = new(TimeSpan.FromSeconds(5));
        while (await timer.WaitForNextTickAsync(cancellationToken)
            .ConfigureAwait(false))
        {
            progress(new BenchmarkRunProgress(
                "measurement",
                getPublishedMessages(),
                getReceivedMessages(),
                getFailedOperations()));
        }
    }

    private static async Task WaitForSubscriberDrainAsync(
        long advertisedMessages,
        Func<long> getReceivedMessages,
        CancellationToken deadlineToken)
    {
        while (getReceivedMessages() < advertisedMessages)
        {
            await Task.Delay(
                TimeSpan.FromMilliseconds(1),
                deadlineToken).ConfigureAwait(false);
        }
    }

    private static async ValueTask DisposeClientsAsync(
        IReadOnlyList<IBenchmarkMqttClient> publishers,
        IReadOnlyList<IBenchmarkMqttClient> subscribers,
        IReadOnlyList<IBenchmarkMqttClient> idleClients)
    {
        foreach (IBenchmarkMqttClient client in
            publishers.Concat(subscribers).Concat(idleClients))
        {
            try
            {
                if (client.IsConnected)
                {
                    using CancellationTokenSource disconnectTimeout = new(
                        TimeSpan.FromSeconds(5));
                    await client.DisconnectAsync(
                        disconnectTimeout.Token).ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
            }

            try
            {
                await client.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }
    }

    private static MqttQualityOfServiceLevel GetQos(int qos)
    {
        return qos switch
        {
            0 => MqttQualityOfServiceLevel.AtMostOnce,
            1 => MqttQualityOfServiceLevel.AtLeastOnce,
            2 => MqttQualityOfServiceLevel.ExactlyOnce,
            _ => throw new InvalidOperationException(
                $"Unsupported QoS value: {qos}.")
        };
    }

}

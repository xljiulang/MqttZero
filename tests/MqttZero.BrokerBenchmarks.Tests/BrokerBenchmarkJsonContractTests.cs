using System.Text.Json;
using System.Reflection;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class BrokerBenchmarkJsonContractTests
{
    [Fact]
    public void ResultJsonSeparatesAcceptanceAndDeliveryMetrics()
    {
        BrokerBenchmarkResult result = new()
        {
            LoadObservation = new BenchmarkLoadObservation(
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0),
            TargetPacketSize = 8 * 1024,
            EncodedPacketSize = 8 * 1024,
            SequenceAnomalies =
            [
                new BenchmarkSequenceAnomaly(
                    SubscriberIndex: 3,
                    PreviousMaxSequence: 10,
                    ReceivedSequence: 9,
                    Shortfall: 1,
                    PreviousMaxPublishTimestamp: 1_000,
                    ReceivedPublishTimestamp: 900,
                    PayloadPatternValid: false,
                    IsDuplicate: false)
            ],
            ClientAcknowledgementTiming =
                new RawMqttClientAcknowledgementTimingSnapshot(
                    Count: 1,
                    WriteP50Microseconds: 1,
                    WriteP95Microseconds: 1,
                    WriteP99Microseconds: 1,
                    AckP50Microseconds: 2,
                    AckP95Microseconds: 2,
                    AckP99Microseconds: 2,
                    ResumeP50Microseconds: 3,
                    ResumeP95Microseconds: 3,
                    ResumeP99Microseconds: 3,
                    MaximumResumeMicroseconds: 4)
        };

        string json = JsonSerializer.Serialize(
            result,
            BrokerBenchmarkJsonContext.Default.BrokerBenchmarkResult);
        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;

        Assert.True(
            root.TryGetProperty(
                "EndToEndThroughputPerSecond",
                out _));
        Assert.True(
            root.TryGetProperty(
                "PublishCallLatencyP99Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "MeasurementReceivedMessages",
                out _));
        Assert.True(
            root.TryGetProperty(
                "MeasurementSentMessages",
                out _));
        Assert.True(
            root.TryGetProperty(
                "MeasurementDrainMilliseconds",
                out _));
        Assert.Equal(
            8 * 1024,
            root.GetProperty("TargetPacketSize").GetInt32());
        Assert.Equal(
            8 * 1024,
            root.GetProperty("EncodedPacketSize").GetInt32());
        Assert.False(
            root.GetProperty("SequenceAnomalies")[0]
                .GetProperty("PayloadPatternValid")
                .GetBoolean());
        Assert.True(
            root.GetProperty("ClientAcknowledgementTiming")
                .TryGetProperty("ResumeP99Microseconds", out _));
    }

    [Fact]
    public void BrokerAbJsonIncludesCpuAffinity()
    {
        BrokerAbReport report = new(
            new BenchmarkEnvironmentInfo(
                OsDescription: "Linux",
                OsVersion: "test",
                RuntimeVersion: ".NET test",
                ProcessArchitecture: "X64",
                RuntimeIdentifier: "linux-x64",
                ProcessorCount: 4,
                Runtime: new BenchmarkRuntimeSnapshot(
                    false,
                    false,
                    false,
                    1,
                    1,
                    1,
                    1),
                Topology: new BenchmarkTopologyInfo(1, 1, 1, 1),
                Egress: new BenchmarkEgressOptions(1, 1, 1),
                CpuAffinity: BenchmarkCpuAffinity.Create("0-1", "2-3")),
            Baseline: new BrokerAbVariantInfo(
                "baseline",
                "baseline.dll",
                "1111111",
                new BenchmarkTopologyOptions(1, 1),
                new BenchmarkEgressOptions(1, 1, 1),
                null),
            Candidate: new BrokerAbVariantInfo(
                "candidate",
                "candidate.dll",
                "2222222",
                new BenchmarkTopologyOptions(1, 1),
                new BenchmarkEgressOptions(1, 1, 1),
                null),
            Qos: 1,
            Subscribers: 100,
            PayloadSize: 16 * 1024,
            TargetPacketSize: 16 * 1024,
            Rounds: [],
            Summary: new BrokerAbSummary(
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                "end-to-end",
                0,
                false,
                "test"));

        string json = JsonSerializer.Serialize(
            report,
            BrokerBenchmarkJsonContext.Default.BrokerAbReport);
        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement affinity = document.RootElement
            .GetProperty("Environment")
            .GetProperty("CpuAffinity");

        Assert.Equal(
            "0-1",
            affinity.GetProperty("BrokerCpuSet").GetString());
        Assert.Equal(
            "2-3",
            affinity.GetProperty("ClientCpuSet").GetString());
    }

    [Fact]
    public void OutboundJsonIncludesFinalDrainContract()
    {
        OutboundBenchmarkResult result = new(
            PublishedMessages: 1,
            ReceivedMessages: 1,
            ExpectedReceivedMessages: 1,
            FailedOperations: 0,
            ThroughputPerSecond: 1,
            EndToEndThroughputPerSecond: 1,
            MeasurementDrainMilliseconds: 0,
            WaitP50Microseconds: 0,
            WaitP99Microseconds: 0,
            PublishP50Microseconds: 0,
            PublishP99Microseconds: 0,
            FirstError: null,
            Diagnostics: null!);

        string json = JsonSerializer.Serialize(
            result,
            BrokerBenchmarkJsonContext.Default.OutboundBenchmarkResult);
        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;

        Assert.True(
            root.TryGetProperty(
                "ExpectedReceivedMessages",
                out _));
        Assert.True(
            root.TryGetProperty(
                "EndToEndThroughputPerSecond",
                out _));
        Assert.True(
            root.TryGetProperty(
                "MeasurementDrainMilliseconds",
                out _));
    }

    [Fact]
    public void MemoryJsonIncludesBrokerOwnershipAndWaveMetrics()
    {
        MemoryBenchmarkResult result = new(
            [
                new MemoryWaveResult(
                    Wave: 1,
                    PublishedMessages: 10,
                    ReceivedMessages: 1000,
                    FailedOperations: 0,
                    MeasurementDrainMilliseconds: 1,
                    Snapshot: new BenchmarkMemorySnapshot(
                        AllocatedBytes: 1,
                        ManagedHeapBytes: 1,
                        WorkingSetBytes: 1,
                        PrivateMemoryBytes: 1,
                        Gen0CollectionCount: 0,
                        Gen1CollectionCount: 0,
                        Gen2CollectionCount: 0,
                        BufferRentedBytes: 1,
                        BufferCachedBytes: 1,
                        BufferCommittedBytes: 2,
                        RoutePlanAvailableCount: 1,
                        RoutePlanInUseCount: 0,
                        RoutePlanRetainedBytes: 1,
                        SharedCursorCount: 0,
                        ObjectPools: new MqttZero.Server.
                            MqttZeroObjectPoolSnapshot(
                                LeaseCount: 0,
                                QueuedMessageCount: 0,
                                PublishContextCount: 0,
                                InboundWorkCount: 0,
                                InboundShardWorkCount: 0,
                                FanoutOperationCount: 0,
                                FanoutBatchWorkCount: 0,
                                FanoutScheduledBatchCount: 0,
                                AcknowledgementWorkCount: 0,
                                AcknowledgementShardWorkCount: 0,
                                ControlPostWorkCount: 0))),
            ],
            new MemoryRunInfo(
                Mode: "tcp",
                BrokerAssembly: null,
                BrokerCommit: null,
                BufferQuotaBytes: 0,
                ProbeMilliseconds: 100,
                Qos: 1,
                Subscribers: 100,
                PayloadSize: 65536,
                MessagesPerWave: 100,
                PeakBufferCommittedBytes: 0,
                PeakManagedHeapBytes: 0,
                PeakWorkingSetBytes: 0,
                KestrelMemoryPool: new BenchmarkKestrelMemoryPoolInfo(
                    Enabled: true,
                    MaxBufferSizeBytes: 128 * 1024,
                    PartitionCount: 8,
                    BlocksPerPartition: 32,
                    BucketCount: 8,
                    MaxOwnedCapacityBytes: 66_846_720L)));

        string json = JsonSerializer.Serialize(
            result,
            BrokerBenchmarkJsonContext.Default.MemoryBenchmarkResult);
        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;
        JsonElement wave = root.GetProperty("Waves")[0];
        JsonElement snapshot = wave.GetProperty("Snapshot");
        JsonElement kestrelMemoryPool = root
            .GetProperty("Run")
            .GetProperty("KestrelMemoryPool");

        Assert.True(snapshot.TryGetProperty("BufferCommittedBytes", out _));
        Assert.True(snapshot.TryGetProperty("RoutePlanRetainedBytes", out _));
        Assert.True(snapshot.TryGetProperty("ManagedHeapBytes", out _));
        Assert.True(snapshot.TryGetProperty("PrivateMemoryBytes", out _));
        Assert.True(snapshot.TryGetProperty("ObjectPools", out _));
        Assert.True(kestrelMemoryPool.GetProperty("Enabled").GetBoolean());
        Assert.Equal(
            128 * 1024,
            kestrelMemoryPool
                .GetProperty("MaxBufferSizeBytes")
                .GetInt32());
        Assert.Equal(
            8,
            kestrelMemoryPool
                .GetProperty("PartitionCount")
                .GetInt32());
        Assert.Equal(
            32,
            kestrelMemoryPool
                .GetProperty("BlocksPerPartition")
                .GetInt32());
        Assert.Equal(
            8,
            kestrelMemoryPool
                .GetProperty("BucketCount")
                .GetInt32());
        Assert.Equal(
            66_846_720L,
            kestrelMemoryPool
                .GetProperty("MaxOwnedCapacityBytes")
                .GetInt64());
    }

    [Fact]
    public void FanoutJsonIncludesQos1PublishAcknowledgementStages()
    {
        ConstructorInfo constructor = Assert.Single(
            typeof(BenchmarkFanoutDiagnostics).GetConstructors());
        object?[] arguments = constructor
            .GetParameters()
            .Select(parameter =>
                parameter.ParameterType.IsValueType
                    ? Activator.CreateInstance(parameter.ParameterType)
                    : null)
            .ToArray();
        BenchmarkFanoutDiagnostics diagnostics =
            Assert.IsType<BenchmarkFanoutDiagnostics>(
                constructor.Invoke(arguments));

        string json = JsonSerializer.Serialize(diagnostics);
        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;

        Assert.True(root.TryGetProperty("Qos1PublishAckCount", out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PublishToInboundQueuedP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1InboundQueuedToPubAckSubmittedP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PublishToPubAckSubmittedP95Microseconds",
                out _));
        Assert.True(root.TryGetProperty("Qos1PubAckDirectCount", out _));
        Assert.True(root.TryGetProperty("Qos1PubAckFallbackCount", out _));
        Assert.True(root.TryGetProperty("Qos1PubAckFailureCount", out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PubAckQueueWaitP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PubAckWriteP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PublishDecodeP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1DecodedToInboundQueuedP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "TransportAcceptedToFirstPublishDecodeP95Microseconds",
                out _));
    }

    [Fact]
    public void MemoryProbeJsonIncludesQos1PublishAcknowledgementStages()
    {
        ConstructorInfo constructor = Assert.Single(
            typeof(BrokerMemoryProbeSnapshot).GetConstructors());
        object?[] arguments = constructor
            .GetParameters()
            .Select(parameter =>
                parameter.ParameterType.IsValueType
                    ? Activator.CreateInstance(parameter.ParameterType)
                    : null)
            .ToArray();
        BrokerMemoryProbeSnapshot snapshot =
            Assert.IsType<BrokerMemoryProbeSnapshot>(
                constructor.Invoke(arguments));

        string json = JsonSerializer.Serialize(
            snapshot,
            BrokerMemoryProbeJsonContext.Default
                .BrokerMemoryProbeSnapshot);
        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;

        Assert.True(root.TryGetProperty("Qos1PublishAckCount", out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PublishToPubAckSubmittedP95Microseconds",
                out _));
        Assert.True(root.TryGetProperty("Qos1PubAckDirectCount", out _));
        Assert.True(root.TryGetProperty("Qos1PubAckFallbackCount", out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PubAckWriteP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PublishDecodeP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "TransportAcceptedToFirstPublishDecodeP95Microseconds",
                out _));
    }

    [Fact]
    public void ControlProbeJsonIncludesQos1PublishAcknowledgementStages()
    {
        ConstructorInfo constructor = Assert.Single(
            typeof(BrokerControlProbeSnapshot).GetConstructors());
        object?[] arguments = constructor
            .GetParameters()
            .Select(parameter =>
                parameter.ParameterType.IsValueType
                    ? Activator.CreateInstance(parameter.ParameterType)
                    : null)
            .ToArray();
        BrokerControlProbeSnapshot snapshot =
            Assert.IsType<BrokerControlProbeSnapshot>(
                constructor.Invoke(arguments));

        string json = JsonSerializer.Serialize(
            snapshot,
            BrokerControlProbeJsonContext.Default
                .BrokerControlProbeSnapshot);
        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;

        Assert.True(root.TryGetProperty("Qos1PublishAckCount", out _));
        Assert.True(root.TryGetProperty("Qos1PubAckDirectCount", out _));
        Assert.True(root.TryGetProperty("Qos1PubAckQueuedCount", out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PubAckQueueWaitP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PubAckWriteP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1PublishDecodeP95Microseconds",
                out _));
        Assert.True(
            root.TryGetProperty(
                "Qos1DecodedToInboundQueuedP95Microseconds",
                out _));
    }

    [Fact]
    public void SingleSubscriberRttJsonIncludesLatencyAndIntegrity()
    {
        SingleSubscriberRttResult result = new(
            PayloadBytes: 32,
            WarmupMessages: 1,
            MeasuredMessages: 2,
            ReceivedPublishes: 2,
            Complete: true,
            MissingMessages: 0,
            DuplicateMessages: 0,
            SequenceRegressions: 0,
            AverageLatencyMicroseconds: 3,
            LatencyP50Microseconds: 2,
            LatencyP95Microseconds: 4,
            LatencyP99Microseconds: 5,
            AllocatedBytes: 6);

        string json = JsonSerializer.Serialize(
            result,
            BrokerBenchmarkJsonContext.Default
                .SingleSubscriberRttResult);
        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;

        Assert.True(root.TryGetProperty("LatencyP99Microseconds", out _));
        Assert.True(root.TryGetProperty("AllocatedBytes", out _));
        Assert.True(root.TryGetProperty("Complete", out _));
        Assert.True(root.TryGetProperty("MissingMessages", out _));
    }
}

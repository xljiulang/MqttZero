using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks;

internal sealed class BenchmarkMqttClientFactory :
    IBenchmarkMqttClientFactory
{
    private readonly int _port;
    private readonly Func<BenchmarkDeliveryTracker> _trackerFactory;
    private readonly TimeSpan _receiveDelay;
    private readonly bool _directWrite;
    private readonly bool _trackAcknowledgementTiming;
    private readonly MqttProtocolVersion _protocolVersion;

    public BenchmarkMqttClientFactory(
        int port,
        MqttProtocolVersion protocolVersion,
        Func<BenchmarkDeliveryTracker>? trackerFactory = null,
        TimeSpan receiveDelay = default,
        bool directWrite = false,
        bool trackAcknowledgementTiming = false,
        bool verifyPayloadPattern = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(port);
        _port = port;
        _receiveDelay = receiveDelay;
        _directWrite = directWrite;
        _trackAcknowledgementTiming = trackAcknowledgementTiming;
        _protocolVersion = protocolVersion;
        _trackerFactory = trackerFactory ??
            (() => new BenchmarkDeliveryTracker(
                verifyPayloadPattern: verifyPayloadPattern));
    }

    public IBenchmarkMqttClient Create()
    {
        BenchmarkDeliveryTracker tracker = _trackerFactory();
        return new RawMqttClient(
            new RawMqttClientOptions
            {
                Host = "127.0.0.1",
                Port = _port,
                ProtocolVersion = _protocolVersion,
                DirectWrite = _directWrite,
                TrackAcknowledgementTiming =
                    _trackAcknowledgementTiming
            },
            tracker,
            _receiveDelay);
    }
}

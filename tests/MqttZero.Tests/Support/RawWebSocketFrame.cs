namespace MqttZero.Tests.Support;

internal sealed record RawWebSocketFrame(
    bool Fin,
    int Opcode,
    byte[] Payload);

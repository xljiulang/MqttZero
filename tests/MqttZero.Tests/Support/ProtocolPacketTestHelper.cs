using System.Buffers;
using MqttZero.Protocol;

namespace MqttZero.Tests.Support
{
    internal static class ProtocolPacketTestHelper
    {
        public static byte[] Encode(MqttPacket packet)
        {
            return Encode(packet, MqttProtocolVersion.V500);
        }

        public static byte[] Encode(
            MqttPacket packet,
            MqttProtocolVersion version)
        {
            ArrayBufferWriter<byte> writer = new();
            MqttPacketCodec.Encode(packet, version, writer);
            return writer.WrittenSpan.ToArray();
        }
    }
}

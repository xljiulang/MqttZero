using System.Buffers.Binary;

namespace MqttZero.Protocol;

/// <summary>
/// 编码 PUBACK、PUBREC、PUBREL、PUBCOMP 的最简 4 字节或 6 字节形态。
/// </summary>
internal static class MqttZeroAcknowledgementEncoder
{
    /// <summary>
    /// 获取确认报文的编码总长度。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>带原因码时 6 字节，否则 4 字节。</returns>
    public static int GetLength(
        MqttProtocolVersion version,
        MqttReasonCode reasonCode)
    {
        return IncludeReason(version, reasonCode) ? 6 : 4;
    }

    /// <summary>
    /// 把确认报文写入目标缓冲。
    /// </summary>
    /// <param name="destination">目标缓冲，长度不小于 <see cref="GetLength"/>。</param>
    /// <param name="packetType">报文类型。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="version">协议版本。</param>
    public static void Write(
        Span<byte> destination,
        MqttPacketType packetType,
        ushort packetIdentifier,
        MqttReasonCode reasonCode,
        MqttProtocolVersion version)
    {
        bool includeReason = IncludeReason(version, reasonCode);
        destination[0] = MqttPacketHeader.GetFirstByte(packetType);
        destination[1] = includeReason ? (byte)4 : (byte)2;
        BinaryPrimitives.WriteUInt16BigEndian(destination[2..], packetIdentifier);
        if (includeReason)
        {
            destination[4] = (byte)reasonCode;
            destination[5] = 0;
        }
    }

    /// <summary>
    /// 判断是否需要写入原因码。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>需要写入原因码时为 <see langword="true"/>。</returns>
    private static bool IncludeReason(
        MqttProtocolVersion version,
        MqttReasonCode reasonCode)
    {
        return version.SupportsReasonCodes() &&
            reasonCode != MqttReasonCode.Success;
    }
}

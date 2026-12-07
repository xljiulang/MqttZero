using System.Net;
using System.Net.Sockets;
using System.Text;

namespace MqttZero.Tests.Support;

internal sealed class RawWebSocketClient : IDisposable
{
    private readonly TcpClient _client;
    private readonly NetworkStream _stream;

    private RawWebSocketClient(TcpClient client)
    {
        _client = client;
        _stream = client.GetStream();
    }

    public static async Task<RawWebSocketClient> ConnectAsync(
        int port,
        string path,
        CancellationToken cancellationToken)
    {
        TcpClient client = new();
        await client.ConnectAsync(IPAddress.Loopback, port, cancellationToken);
        RawWebSocketClient ws = new(client);
        await ws.HandshakeAsync(path, cancellationToken);
        return ws;
    }

    private async Task HandshakeAsync(
        string path,
        CancellationToken cancellationToken)
    {
        string key = Convert.ToBase64String(Guid.NewGuid().ToByteArray());
        string request =
            $"GET {path} HTTP/1.1\r\n" +
            "Host: 127.0.0.1\r\n" +
            "Upgrade: websocket\r\n" +
            "Connection: Upgrade\r\n" +
            $"Sec-WebSocket-Key: {key}\r\n" +
            "Sec-WebSocket-Version: 13\r\n" +
            "Sec-WebSocket-Protocol: mqtt\r\n\r\n";
        await _stream.WriteAsync(
            Encoding.ASCII.GetBytes(request),
            cancellationToken);

        List<byte> header = [];
        byte[] one = new byte[1];
        while (true)
        {
            int read = await _stream.ReadAsync(one, cancellationToken);
            if (read == 0)
            {
                throw new EndOfStreamException("Handshake closed early.");
            }

            header.Add(one[0]);
            int count = header.Count;
            if (count >= 4 &&
                header[count - 4] == 13 &&
                header[count - 3] == 10 &&
                header[count - 2] == 13 &&
                header[count - 1] == 10)
            {
                break;
            }
        }

        string response = Encoding.ASCII.GetString(header.ToArray());
        if (!response.StartsWith("HTTP/1.1 101", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(response);
        }
    }

    public async Task SendBinaryAsync(
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
    {
        byte[] frame = BuildMaskedFrame(payload.Span);
        await _stream.WriteAsync(frame, cancellationToken);
    }

    private static byte[] BuildMaskedFrame(ReadOnlySpan<byte> payload)
    {
        int headerLength = payload.Length < 126
            ? 2
            : payload.Length <= 0xFFFF
                ? 4
                : 10;
        byte[] frame = new byte[headerLength + 4 + payload.Length];
        frame[0] = 0x82;
        int offset;
        if (payload.Length < 126)
        {
            frame[1] = (byte)(0x80 | payload.Length);
            offset = 2;
        }
        else if (payload.Length <= 0xFFFF)
        {
            frame[1] = 0x80 | 126;
            frame[2] = (byte)(payload.Length >> 8);
            frame[3] = (byte)payload.Length;
            offset = 4;
        }
        else
        {
            frame[1] = 0x80 | 127;
            long length = payload.Length;
            for (int index = 0; index < 8; index++)
            {
                frame[2 + index] =
                    (byte)(length >> (56 - index * 8));
            }

            offset = 10;
        }

        frame[offset] = 0x12;
        frame[offset + 1] = 0x34;
        frame[offset + 2] = 0x56;
        frame[offset + 3] = 0x78;
        for (int index = 0; index < payload.Length; index++)
        {
            frame[offset + 4 + index] =
                (byte)(payload[index] ^ frame[offset + index % 4]);
        }

        return frame;
    }

    public async Task<RawWebSocketFrame> ReadFrameAsync(
        CancellationToken cancellationToken)
    {
        byte[] header = new byte[2];
        await ReadExactlyAsync(header, cancellationToken);
        bool fin = (header[0] & 0x80) != 0;
        int opcode = header[0] & 0x0F;
        bool masked = (header[1] & 0x80) != 0;
        long length = header[1] & 0x7F;
        if (length == 126)
        {
            byte[] extended = new byte[2];
            await ReadExactlyAsync(extended, cancellationToken);
            length = (extended[0] << 8) | extended[1];
        }
        else if (length == 127)
        {
            byte[] extended = new byte[8];
            await ReadExactlyAsync(extended, cancellationToken);
            length = 0;
            for (int index = 0; index < 8; index++)
            {
                length = (length << 8) | extended[index];
            }
        }

        byte[] mask = new byte[4];
        if (masked)
        {
            await ReadExactlyAsync(mask, cancellationToken);
        }

        byte[] payload = new byte[length];
        await ReadExactlyAsync(payload, cancellationToken);
        if (masked)
        {
            for (int index = 0; index < payload.Length; index++)
            {
                payload[index] ^= mask[index % 4];
            }
        }

        return new RawWebSocketFrame(fin, opcode, payload);
    }

    private async Task ReadExactlyAsync(
        Memory<byte> destination,
        CancellationToken cancellationToken)
    {
        int offset = 0;
        while (offset < destination.Length)
        {
            int read = await _stream.ReadAsync(
                destination[offset..],
                cancellationToken);
            if (read == 0)
            {
                throw new EndOfStreamException();
            }

            offset += read;
        }
    }

    public void Dispose()
    {
        _stream.Dispose();
        _client.Dispose();
    }
}

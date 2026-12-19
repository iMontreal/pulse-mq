using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;

namespace PulseMq.Core.Protocol;

public enum FrameOpCode : byte
{
    Publish = 0x01,
    PublishBatch = 0x02,
    Poll = 0x04,
    Ack = 0x05,
    Nack = 0x06,
    Ping = 0x07,
    Stats = 0x08,

    ResponseOk = 0x80,
    ResponseMessages = 0x81,
    ResponseStats = 0x82,
    ResponsePong = 0x83,
    ResponseError = 0xFF
}

public sealed record PulseFrame(
    FrameOpCode OpCode,
    ulong CorrelationId,
    ReadOnlyMemory<byte> Payload);

public static class BinaryFrameCodec
{
    public const ushort Magic = 0x504D; // 'P','M'
    public const byte ProtocolVersion = 1;
    public const int HeaderSize = 20; // 2 magic + 1 ver + 1 op + 8 corrId + 4 len + 4 crc32
    public const int MaxPayloadBytes = 4 * 1024 * 1024;

    public static void WriteFrame(IBufferWriter<byte> writer, FrameOpCode opCode, ulong correlationId, ReadOnlySpan<byte> payload)
    {
        if (payload.Length > MaxPayloadBytes)
        {
            throw new InvalidOperationException($"Payload size {payload.Length} exceeds max {MaxPayloadBytes} bytes.");
        }

        Span<byte> header = writer.GetSpan(HeaderSize);
        BinaryPrimitives.WriteUInt16BigEndian(header[0..2], Magic);
        header[2] = ProtocolVersion;
        header[3] = (byte)opCode;
        BinaryPrimitives.WriteUInt64BigEndian(header[4..12], correlationId);
        BinaryPrimitives.WriteInt32BigEndian(header[12..16], payload.Length);

        uint crc = Crc32.Compute(header[0..16], payload);
        BinaryPrimitives.WriteUInt32BigEndian(header[16..20], crc);
        writer.Advance(HeaderSize);

        if (!payload.IsEmpty)
        {
            Span<byte> bodySpan = writer.GetSpan(payload.Length);
            payload.CopyTo(bodySpan);
            writer.Advance(payload.Length);
        }
    }

    public static async ValueTask<bool> TryWriteAndFlushAsync(PipeWriter writer, FrameOpCode opCode, ulong correlationId, ReadOnlyMemory<byte> payload, CancellationToken ct = default)
    {
        WriteFrame(writer, opCode, correlationId, payload.Span);
        FlushResult res = await writer.FlushAsync(ct);
        return !res.IsCanceled && !res.IsCompleted;
    }

    public static bool TryParseFrame(ref ReadOnlySequence<byte> buffer, out PulseFrame? frame)
    {
        frame = null;
        if (buffer.Length < HeaderSize) return false;

        Span<byte> header = stackalloc byte[HeaderSize];
        buffer.Slice(0, HeaderSize).CopyTo(header);

        ushort magic = BinaryPrimitives.ReadUInt16BigEndian(header[0..2]);
        if (magic != Magic)
        {
            throw new InvalidDataException($"Invalid frame magic: 0x{magic:X4}");
        }

        byte version = header[2];
        if (version != ProtocolVersion)
        {
            throw new InvalidDataException($"Unsupported frame version: {version}");
        }

        var op = (FrameOpCode)header[3];
        ulong corrId = BinaryPrimitives.ReadUInt64BigEndian(header[4..12]);
        int payloadLen = BinaryPrimitives.ReadInt32BigEndian(header[12..16]);
        uint expectedCrc = BinaryPrimitives.ReadUInt32BigEndian(header[16..20]);

        if (payloadLen < 0 || payloadLen > MaxPayloadBytes)
        {
            throw new InvalidDataException($"Illegal frame payload length: {payloadLen}");
        }

        long totalLen = HeaderSize + (long)payloadLen;
        if (buffer.Length < totalLen) return false;

        byte[] payloadArr = payloadLen == 0 ? [] : new byte[payloadLen];
        if (payloadLen > 0)
        {
            buffer.Slice(HeaderSize, payloadLen).CopyTo(payloadArr);
        }

        uint actualCrc = Crc32.Compute(header[0..16], payloadArr);
        if (actualCrc != expectedCrc)
        {
            throw new InvalidDataException($"Frame CRC32 mismatch: expected 0x{expectedCrc:X8}, got 0x{actualCrc:X8}");
        }

        buffer = buffer.Slice(totalLen);
        frame = new PulseFrame(op, corrId, payloadArr);
        return true;
    }
}

using System.Buffers;
using System.Buffers.Binary;
using System.Text;

namespace PulseMq.Core.Protocol;

public sealed record DeliveredMessage(
    string Topic,
    ulong Offset,
    long TimestampUtcTicks,
    int DeliveryAttempt,
    string Key,
    byte[] Body);

public static class PayloadCodec
{
    // Publish payload: [2B topicLen][topicUtf8][2B keyLen][keyUtf8][4B bodyLen][body]
    public static byte[] EncodePublish(string topic, string key, ReadOnlySpan<byte> body)
    {
        byte[] t = Encoding.UTF8.GetBytes(topic);
        byte[] k = Encoding.UTF8.GetBytes(key);
        var buf = new byte[2 + t.Length + 2 + k.Length + 4 + body.Length];
        int p = 0;
        BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(p, 2), (ushort)t.Length); p += 2;
        t.CopyTo(buf, p); p += t.Length;
        BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(p, 2), (ushort)k.Length); p += 2;
        k.CopyTo(buf, p); p += k.Length;
        BinaryPrimitives.WriteInt32BigEndian(buf.AsSpan(p, 4), body.Length); p += 4;
        body.CopyTo(buf.AsSpan(p));
        return buf;
    }

    public static (string Topic, string Key, byte[] Body) DecodePublish(ReadOnlySpan<byte> span)
    {
        int p = 0;
        ushort tLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
        string topic = Encoding.UTF8.GetString(span.Slice(p, tLen)); p += tLen;
        ushort kLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
        string key = Encoding.UTF8.GetString(span.Slice(p, kLen)); p += kLen;
        int bLen = BinaryPrimitives.ReadInt32BigEndian(span.Slice(p, 4)); p += 4;
        byte[] body = span.Slice(p, bLen).ToArray();
        return (topic, key, body);
    }

    // Batch publish: [4B count][item1_len][item1_payload]...
    public static byte[] EncodePublishBatch(IReadOnlyList<(string Topic, string Key, byte[] Body)> items)
    {
        var writer = new ArrayBufferWriter<byte>(items.Count * 128);
        Span<byte> cntBuf = writer.GetSpan(4);
        BinaryPrimitives.WriteInt32BigEndian(cntBuf, items.Count);
        writer.Advance(4);
        foreach (var (t, k, b) in items)
        {
            byte[] enc = EncodePublish(t, k, b);
            Span<byte> lenBuf = writer.GetSpan(4);
            BinaryPrimitives.WriteInt32BigEndian(lenBuf, enc.Length);
            writer.Advance(4);
            Span<byte> dst = writer.GetSpan(enc.Length);
            enc.CopyTo(dst);
            writer.Advance(enc.Length);
        }
        return writer.WrittenSpan.ToArray();
    }

    public static List<(string Topic, string Key, byte[] Body)> DecodePublishBatch(ReadOnlySpan<byte> span)
    {
        int p = 0;
        int cnt = BinaryPrimitives.ReadInt32BigEndian(span.Slice(p, 4)); p += 4;
        if (cnt < 0 || cnt > 10_000) throw new InvalidDataException($"Illegal batch count {cnt}");
        var list = new List<(string, string, byte[])>(cnt);
        for (int i = 0; i < cnt; i++)
        {
            int len = BinaryPrimitives.ReadInt32BigEndian(span.Slice(p, 4)); p += 4;
            list.Add(DecodePublish(span.Slice(p, len)));
            p += len;
        }
        return list;
    }

    // Poll request: [2B topicLen][topic][2B groupLen][group][4B maxMessages][4B leaseMs]
    public static byte[] EncodePoll(string topic, string group, int maxMessages, int leaseMs)
    {
        byte[] t = Encoding.UTF8.GetBytes(topic);
        byte[] g = Encoding.UTF8.GetBytes(group);
        var buf = new byte[2 + t.Length + 2 + g.Length + 8];
        int p = 0;
        BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(p, 2), (ushort)t.Length); p += 2;
        t.CopyTo(buf, p); p += t.Length;
        BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(p, 2), (ushort)g.Length); p += 2;
        g.CopyTo(buf, p); p += g.Length;
        BinaryPrimitives.WriteInt32BigEndian(buf.AsSpan(p, 4), maxMessages); p += 4;
        BinaryPrimitives.WriteInt32BigEndian(buf.AsSpan(p, 4), leaseMs);
        return buf;
    }

    public static (string Topic, string Group, int MaxMessages, int LeaseMs) DecodePoll(ReadOnlySpan<byte> span)
    {
        int p = 0;
        ushort tLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
        string topic = Encoding.UTF8.GetString(span.Slice(p, tLen)); p += tLen;
        ushort gLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
        string group = Encoding.UTF8.GetString(span.Slice(p, gLen)); p += gLen;
        int max = BinaryPrimitives.ReadInt32BigEndian(span.Slice(p, 4)); p += 4;
        int leaseMs = BinaryPrimitives.ReadInt32BigEndian(span.Slice(p, 4));
        return (topic, group, max, leaseMs);
    }

    // Ack / Nack: [2B topicLen][topic][2B groupLen][group][8B offset][2B reasonLen][reason]
    public static byte[] EncodeAckOrNack(string topic, string group, ulong offset, string reason = "")
    {
        byte[] t = Encoding.UTF8.GetBytes(topic);
        byte[] g = Encoding.UTF8.GetBytes(group);
        byte[] r = Encoding.UTF8.GetBytes(reason);
        var buf = new byte[2 + t.Length + 2 + g.Length + 8 + 2 + r.Length];
        int p = 0;
        BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(p, 2), (ushort)t.Length); p += 2;
        t.CopyTo(buf, p); p += t.Length;
        BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(p, 2), (ushort)g.Length); p += 2;
        g.CopyTo(buf, p); p += g.Length;
        BinaryPrimitives.WriteUInt64BigEndian(buf.AsSpan(p, 8), offset); p += 8;
        BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(p, 2), (ushort)r.Length); p += 2;
        r.CopyTo(buf, p);
        return buf;
    }

    public static (string Topic, string Group, ulong Offset, string Reason) DecodeAckOrNack(ReadOnlySpan<byte> span)
    {
        int p = 0;
        ushort tLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
        string topic = Encoding.UTF8.GetString(span.Slice(p, tLen)); p += tLen;
        ushort gLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
        string group = Encoding.UTF8.GetString(span.Slice(p, gLen)); p += gLen;
        ulong offset = BinaryPrimitives.ReadUInt64BigEndian(span.Slice(p, 8)); p += 8;
        ushort rLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
        string reason = Encoding.UTF8.GetString(span.Slice(p, rLen));
        return (topic, group, offset, reason);
    }

    public static byte[] EncodeMessages(IReadOnlyList<DeliveredMessage> msgs)
    {
        var writer = new ArrayBufferWriter<byte>(msgs.Count * 128 + 4);
        Span<byte> cnt = writer.GetSpan(4);
        BinaryPrimitives.WriteInt32BigEndian(cnt, msgs.Count);
        writer.Advance(4);

        foreach (var m in msgs)
        {
            byte[] t = Encoding.UTF8.GetBytes(m.Topic);
            byte[] k = Encoding.UTF8.GetBytes(m.Key);
            int total = 2 + t.Length + 8 + 8 + 4 + 2 + k.Length + 4 + m.Body.Length;
            Span<byte> buf = writer.GetSpan(total);
            int p = 0;
            BinaryPrimitives.WriteUInt16BigEndian(buf.Slice(p, 2), (ushort)t.Length); p += 2;
            t.CopyTo(buf.Slice(p)); p += t.Length;
            BinaryPrimitives.WriteUInt64BigEndian(buf.Slice(p, 8), m.Offset); p += 8;
            BinaryPrimitives.WriteInt64BigEndian(buf.Slice(p, 8), m.TimestampUtcTicks); p += 8;
            BinaryPrimitives.WriteInt32BigEndian(buf.Slice(p, 4), m.DeliveryAttempt); p += 4;
            BinaryPrimitives.WriteUInt16BigEndian(buf.Slice(p, 2), (ushort)k.Length); p += 2;
            k.CopyTo(buf.Slice(p)); p += k.Length;
            BinaryPrimitives.WriteInt32BigEndian(buf.Slice(p, 4), m.Body.Length); p += 4;
            m.Body.CopyTo(buf.Slice(p));
            writer.Advance(total);
        }

        return writer.WrittenSpan.ToArray();
    }

    public static List<DeliveredMessage> DecodeMessages(ReadOnlySpan<byte> span)
    {
        int p = 0;
        int cnt = BinaryPrimitives.ReadInt32BigEndian(span.Slice(p, 4)); p += 4;
        var list = new List<DeliveredMessage>(cnt);
        for (int i = 0; i < cnt; i++)
        {
            ushort tLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
            string topic = Encoding.UTF8.GetString(span.Slice(p, tLen)); p += tLen;
            ulong offset = BinaryPrimitives.ReadUInt64BigEndian(span.Slice(p, 8)); p += 8;
            long ts = BinaryPrimitives.ReadInt64BigEndian(span.Slice(p, 8)); p += 8;
            int attempt = BinaryPrimitives.ReadInt32BigEndian(span.Slice(p, 4)); p += 4;
            ushort kLen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(p, 2)); p += 2;
            string key = Encoding.UTF8.GetString(span.Slice(p, kLen)); p += kLen;
            int bLen = BinaryPrimitives.ReadInt32BigEndian(span.Slice(p, 4)); p += 4;
            byte[] body = span.Slice(p, bLen).ToArray(); p += bLen;
            list.Add(new DeliveredMessage(topic, offset, ts, attempt, key, body));
        }
        return list;
    }
}

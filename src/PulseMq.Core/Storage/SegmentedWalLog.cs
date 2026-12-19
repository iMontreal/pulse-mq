using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using PulseMq.Core.Protocol;

namespace PulseMq.Core.Storage;

public sealed record WalEntry(
    ulong Offset,
    long TimestampUtcTicks,
    string Key,
    byte[] Body);

public sealed record WalSegmentInfo(
    string FileName,
    ulong BaseOffset,
    long SizeBytes,
    int RecordCount);

public sealed record TopicWalRecoveryReport(
    int SegmentCount,
    ulong NextOffset,
    long TotalDiskBytes,
    long TruncatedCorruptBytes,
    IReadOnlyList<WalEntry> Entries,
    IReadOnlyList<WalSegmentInfo> Segments);

/// <summary>
/// Tek tek CRC32 doğrulamalı, segmentlere bölünebilen (rollover) ve yarım kalmış
/// çökme sonlarını (torn writes) kurtarabilen Write-Ahead Log motoru.
/// </summary>
public sealed class SegmentedWalLog : IDisposable
{
    private const uint RecordMagic = 0x57414C31; // "WAL1"
    private const int RecordHeaderSize = 32;     // 4 magic + 8 offset + 8 ts + 4 kLen + 4 bLen + 4 crc32

    private readonly string _topicDir;
    private readonly long _segmentMaxBytes;
    private readonly bool _fsyncOnWrite;
    private readonly object _ioGate = new();

    private FileStream? _activeStream;
    private string _activeSegmentPath = string.Empty;
    private ulong _activeBaseOffset;
    private int _activeRecordCount;
    private ulong _nextOffset;
    private long _truncatedTailBytes;

    public SegmentedWalLog(string topicDir, long segmentMaxBytes = 4 * 1024 * 1024, bool fsyncOnWrite = false)
    {
        _topicDir = Path.GetFullPath(topicDir);
        Directory.CreateDirectory(_topicDir);
        _segmentMaxBytes = Math.Max(1024, segmentMaxBytes);
        _fsyncOnWrite = fsyncOnWrite;
    }

    public ulong NextOffset => Volatile.Read(ref _nextOffset);
    public long TruncatedTailBytes => Volatile.Read(ref _truncatedTailBytes);

    public TopicWalRecoveryReport RecoverAndOpen()
    {
        lock (_ioGate)
        {
            CloseActive();
            var entries = new List<WalEntry>();
            var segInfos = new List<WalSegmentInfo>();
            long totalDiskBytes = 0;
            long truncatedBytes = 0;
            ulong nextOffset = 0;

            string[] files = Directory.GetFiles(_topicDir, "seg-*.wal")
                .OrderBy(f => Path.GetFileName(f), StringComparer.Ordinal)
                .ToArray();

            Span<byte> hdr = stackalloc byte[RecordHeaderSize];
            foreach (string file in files)
            {
                string name = Path.GetFileName(file);
                ulong baseOff = ParseSegmentOffset(name);
                long validLen = 0;
                int segRecords = 0;

                using (var fs = new FileStream(file, FileMode.Open, FileAccess.ReadWrite, FileShare.Read))
                {
                    while (fs.Position + RecordHeaderSize <= fs.Length)
                    {
                        long recStart = fs.Position;
                        int readHdr = ReadExactly(fs, hdr);
                        if (readHdr != RecordHeaderSize) break;

                        uint magic = BinaryPrimitives.ReadUInt32BigEndian(hdr[0..4]);
                        if (magic != RecordMagic) break;

                        ulong off = BinaryPrimitives.ReadUInt64BigEndian(hdr[4..12]);
                        long ts = BinaryPrimitives.ReadInt64BigEndian(hdr[12..20]);
                        int kLen = BinaryPrimitives.ReadInt32BigEndian(hdr[20..24]);
                        int bLen = BinaryPrimitives.ReadInt32BigEndian(hdr[24..28]);
                        uint expectedCrc = BinaryPrimitives.ReadUInt32BigEndian(hdr[28..32]);

                        if (kLen < 0 || kLen > 65536 || bLen < 0 || bLen > BinaryFrameCodec.MaxPayloadBytes) break;
                        long needed = (long)kLen + bLen;
                        if (fs.Position + needed > fs.Length) break;

                        byte[] keyBuf = kLen == 0 ? [] : new byte[kLen];
                        byte[] bodyBuf = bLen == 0 ? [] : new byte[bLen];
                        if (kLen > 0 && ReadExactly(fs, keyBuf) != kLen) break;
                        if (bLen > 0 && ReadExactly(fs, bodyBuf) != bLen) break;

                        uint actualCrc = ComputeRecordCrc(hdr[0..28], keyBuf, bodyBuf);
                        if (actualCrc != expectedCrc) break;

                        entries.Add(new WalEntry(off, ts, Encoding.UTF8.GetString(keyBuf), bodyBuf));
                        segRecords++;
                        validLen = fs.Position;
                        if (off >= nextOffset) nextOffset = off + 1;
                    }

                    if (validLen < fs.Length)
                    {
                        truncatedBytes += fs.Length - validLen;
                        fs.SetLength(validLen);
                        fs.Flush(true);
                    }
                }

                totalDiskBytes += validLen;
                segInfos.Add(new WalSegmentInfo(name, baseOff, validLen, segRecords));
            }

            _nextOffset = nextOffset;
            _truncatedTailBytes = truncatedBytes;

            if (files.Length == 0)
            {
                OpenNewSegmentLocked(0);
            }
            else
            {
                _activeSegmentPath = files[^1];
                var last = segInfos[^1];
                _activeBaseOffset = last.BaseOffset;
                _activeRecordCount = last.RecordCount;
                _activeStream = new FileStream(_activeSegmentPath, FileMode.Open, FileAccess.ReadWrite, FileShare.Read, 4096);
                _activeStream.Seek(0, SeekOrigin.End);
            }

            return new TopicWalRecoveryReport(segInfos.Count == 0 ? 1 : segInfos.Count, nextOffset, totalDiskBytes, truncatedBytes, entries, segInfos);
        }
    }

    public WalEntry Append(string key, ReadOnlySpan<byte> body)
    {
        lock (_ioGate)
        {
            if (_activeStream is null)
            {
                throw new ObjectDisposedException(nameof(SegmentedWalLog));
            }

            byte[] keyBytes = string.IsNullOrEmpty(key) ? [] : Encoding.UTF8.GetBytes(key);
            byte[] bodyCopy = body.ToArray();
            long recordBytes = RecordHeaderSize + (long)keyBytes.Length + bodyCopy.Length;

            if (_activeStream.Length > 0 && _activeStream.Length + recordBytes > _segmentMaxBytes)
            {
                RollSegmentLocked();
            }

            ulong offset = _nextOffset;
            long ts = DateTime.UtcNow.Ticks;

            byte[] frame = new byte[recordBytes];
            Span<byte> hdr = frame.AsSpan(0, RecordHeaderSize);
            BinaryPrimitives.WriteUInt32BigEndian(hdr[0..4], RecordMagic);
            BinaryPrimitives.WriteUInt64BigEndian(hdr[4..12], offset);
            BinaryPrimitives.WriteInt64BigEndian(hdr[12..20], ts);
            BinaryPrimitives.WriteInt32BigEndian(hdr[20..24], keyBytes.Length);
            BinaryPrimitives.WriteInt32BigEndian(hdr[24..28], bodyCopy.Length);
            uint crc = ComputeRecordCrc(hdr[0..28], keyBytes, bodyCopy);
            BinaryPrimitives.WriteUInt32BigEndian(hdr[28..32], crc);

            keyBytes.CopyTo(frame, RecordHeaderSize);
            bodyCopy.CopyTo(frame, RecordHeaderSize + keyBytes.Length);

            _activeStream.Write(frame, 0, frame.Length);
            _activeStream.Flush(_fsyncOnWrite);

            _activeRecordCount++;
            _nextOffset = offset + 1;
            return new WalEntry(offset, ts, key, bodyCopy);
        }
    }

    public IReadOnlyList<WalSegmentInfo> GetSegmentsSnapshot()
    {
        lock (_ioGate)
        {
            return Directory.GetFiles(_topicDir, "seg-*.wal")
                .OrderBy(f => Path.GetFileName(f), StringComparer.Ordinal)
                .Select(f => new FileInfo(f))
                .Select(fi => new WalSegmentInfo(fi.Name, ParseSegmentOffset(fi.Name), fi.Length, -1))
                .ToList();
        }
    }

    public long GetTotalDiskBytes()
    {
        lock (_ioGate)
        {
            return Directory.GetFiles(_topicDir, "seg-*.wal").Sum(f => new FileInfo(f).Length);
        }
    }

    private void RollSegmentLocked()
    {
        CloseActive();
        OpenNewSegmentLocked(_nextOffset);
    }

    private void OpenNewSegmentLocked(ulong baseOffset)
    {
        _activeBaseOffset = baseOffset;
        _activeRecordCount = 0;
        _activeSegmentPath = Path.Combine(_topicDir, $"seg-{baseOffset:D16}.wal");
        _activeStream = new FileStream(_activeSegmentPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.Read, 4096);
        _activeStream.Seek(0, SeekOrigin.End);
    }

    private void CloseActive()
    {
        if (_activeStream is not null)
        {
            _activeStream.Flush();
            _activeStream.Dispose();
            _activeStream = null;
        }
    }

    private static ulong ParseSegmentOffset(string fileName)
    {
        string stem = Path.GetFileNameWithoutExtension(fileName);
        if (stem.StartsWith("seg-", StringComparison.OrdinalIgnoreCase) &&
            ulong.TryParse(stem.AsSpan(4), NumberStyles.Integer, CultureInfo.InvariantCulture, out ulong v))
        {
            return v;
        }
        return 0;
    }

    private static int ReadExactly(Stream s, Span<byte> buffer)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int n = s.Read(buffer[total..]);
            if (n <= 0) break;
            total += n;
        }
        return total;
    }

    private static uint ComputeRecordCrc(ReadOnlySpan<byte> hdr28, ReadOnlySpan<byte> key, ReadOnlySpan<byte> body)
    {
        uint seed = Crc32.Compute(hdr28);
        if (!key.IsEmpty) seed = Crc32.Compute(key, seed);
        if (!body.IsEmpty) seed = Crc32.Compute(body, seed);
        return seed;
    }

    public void Dispose()
    {
        lock (_ioGate)
        {
            CloseActive();
        }
    }
}

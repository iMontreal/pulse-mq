using System.Collections.Concurrent;
using System.Globalization;
using PulseMq.Core.Protocol;
using PulseMq.Core.Storage;

namespace PulseMq.Core.Broker;

public sealed record ConsumerGroupSnapshot(
    string GroupName,
    ulong NextCursorOffset,
    int PendingAckCount,
    long AckedTotal,
    long NackedTotal,
    long RedeliveredTotal,
    long LagMessages);

public sealed record TopicStatsSnapshot(
    string TopicName,
    ulong HighWatermarkOffset,
    int SegmentCount,
    long WalDiskBytes,
    long TruncatedRecoveryBytes,
    long DeadLetterCount,
    IReadOnlyList<ConsumerGroupSnapshot> ConsumerGroups);

public sealed class TopicPartition : IDisposable
{
    private sealed class ConsumerGroupState
    {
        public required string Name;
        public ulong NextCursor;
        public readonly Dictionary<ulong, InFlightItem> InFlight = new();
        public long AckedTotal;
        public long NackedTotal;
        public long RedeliveredTotal;
    }

    private sealed class InFlightItem
    {
        public required WalEntry Entry;
        public int Attempts;
        public DateTime LeaseExpiresUtc;
        public bool QueuedForRedelivery;
    }

    private readonly string _topicName;
    private readonly string _topicDir;
    private readonly string _checkpointDir;
    private readonly SegmentedWalLog _wal;
    private readonly int _maxDeliveries;
    private readonly Action<string, string, byte[], string>? _dlqSink;
    private readonly object _gate = new();

    private readonly List<WalEntry> _log = [];
    private readonly Dictionary<string, ConsumerGroupState> _groups = new(StringComparer.Ordinal);
    private long _truncatedRecoveryBytes;
    private long _deadLetterCount;

    public TopicPartition(
        string topicName,
        string dataRoot,
        long segmentMaxBytes = 4 * 1024 * 1024,
        bool fsyncOnWrite = false,
        int maxDeliveries = 3,
        Action<string, string, byte[], string>? dlqSink = null)
    {
        _topicName = topicName;
        string safe = SanitizeName(topicName);
        _topicDir = Path.Combine(dataRoot, "topics", safe);
        _checkpointDir = Path.Combine(_topicDir, "checkpoints");
        Directory.CreateDirectory(_checkpointDir);

        _maxDeliveries = Math.Max(1, maxDeliveries);
        _dlqSink = dlqSink;
        _wal = new SegmentedWalLog(_topicDir, segmentMaxBytes, fsyncOnWrite);

        Recover();
    }

    public string Name => _topicName;

    private void Recover()
    {
        lock (_gate)
        {
            TopicWalRecoveryReport rep = _wal.RecoverAndOpen();
            _log.Clear();
            _log.AddRange(rep.Entries);
            _truncatedRecoveryBytes = rep.TruncatedCorruptBytes;

            foreach (string file in Directory.GetFiles(_checkpointDir, "*.chk"))
            {
                string group = Uri.UnescapeDataString(Path.GetFileNameWithoutExtension(file));
                string txt = File.ReadAllText(file).Trim();
                if (ulong.TryParse(txt, NumberStyles.Integer, CultureInfo.InvariantCulture, out ulong cursor))
                {
                    _groups[group] = new ConsumerGroupState { Name = group, NextCursor = cursor };
                }
            }
        }
    }

    public ulong Append(string key, ReadOnlySpan<byte> body)
    {
        lock (_gate)
        {
            WalEntry entry = _wal.Append(key, body);
            _log.Add(entry);
            return entry.Offset;
        }
    }

    public IReadOnlyList<DeliveredMessage> Poll(string groupName, int maxMessages, int leaseTimeoutMs)
    {
        if (maxMessages <= 0) maxMessages = 16;
        if (leaseTimeoutMs <= 0) leaseTimeoutMs = 5000;

        DateTime now = DateTime.UtcNow;
        var result = new List<DeliveredMessage>(Math.Min(maxMessages, 256));
        var toDlq = new List<(InFlightItem Item, string Reason)>();

        lock (_gate)
        {
            ConsumerGroupState grp = GetOrCreateGroupLocked(groupName);

            // 1. Önce kira süresi dolan veya Nack edilmiş kayıtları yeniden dağıt
            foreach (var kv in grp.InFlight.OrderBy(k => k.Key).ToList())
            {
                if (result.Count >= maxMessages) break;
                var item = kv.Value;
                if (item.QueuedForRedelivery || item.LeaseExpiresUtc <= now)
                {
                    if (item.Attempts >= _maxDeliveries)
                    {
                        grp.InFlight.Remove(kv.Key);
                        toDlq.Add((item, $"MaxDeliveries ({_maxDeliveries}) exceeded"));
                        continue;
                    }

                    item.Attempts++;
                    item.QueuedForRedelivery = false;
                    item.LeaseExpiresUtc = now.AddMilliseconds(leaseTimeoutMs);
                    grp.RedeliveredTotal++;
                    result.Add(new DeliveredMessage(_topicName, item.Entry.Offset, item.Entry.TimestampUtcTicks, item.Attempts, item.Entry.Key, item.Entry.Body));
                }
            }

            // 2. Henüz teslim edilmemiş sıradaki kayıtları WAL önbelleğinden dağıt
            while (result.Count < maxMessages && grp.NextCursor < (ulong)_log.Count)
            {
                WalEntry entry = _log[(int)grp.NextCursor];
                grp.NextCursor++;
                var flight = new InFlightItem
                {
                    Entry = entry,
                    Attempts = 1,
                    LeaseExpiresUtc = now.AddMilliseconds(leaseTimeoutMs)
                };
                grp.InFlight[entry.Offset] = flight;
                result.Add(new DeliveredMessage(_topicName, entry.Offset, entry.TimestampUtcTicks, 1, entry.Key, entry.Body));
            }
        }

        foreach (var (item, reason) in toDlq)
        {
            Interlocked.Increment(ref _deadLetterCount);
            _dlqSink?.Invoke(_topicName, item.Entry.Key, item.Entry.Body, reason);
        }

        return result;
    }

    public bool Ack(string groupName, ulong offset)
    {
        lock (_gate)
        {
            ConsumerGroupState grp = GetOrCreateGroupLocked(groupName);
            if (!grp.InFlight.Remove(offset)) return false;

            grp.AckedTotal++;
            ulong committedFloor = grp.InFlight.Count == 0
                ? grp.NextCursor
                : grp.InFlight.Keys.Min();
            PersistCheckpointLocked(groupName, committedFloor);
            return true;
        }
    }

    public bool Nack(string groupName, ulong offset, string reason)
    {
        InFlightItem? deadLetter = null;
        lock (_gate)
        {
            ConsumerGroupState grp = GetOrCreateGroupLocked(groupName);
            if (!grp.InFlight.TryGetValue(offset, out var item)) return false;

            grp.NackedTotal++;
            if (item.Attempts >= _maxDeliveries)
            {
                grp.InFlight.Remove(offset);
                deadLetter = item;
                ulong committedFloor = grp.InFlight.Count == 0 ? grp.NextCursor : grp.InFlight.Keys.Min();
                PersistCheckpointLocked(groupName, committedFloor);
            }
            else
            {
                item.QueuedForRedelivery = true;
            }
        }

        if (deadLetter is not null)
        {
            Interlocked.Increment(ref _deadLetterCount);
            _dlqSink?.Invoke(_topicName, deadLetter.Entry.Key, deadLetter.Entry.Body, string.IsNullOrWhiteSpace(reason) ? "Consumer Nack limit reached" : reason);
        }
        return true;
    }

    public TopicStatsSnapshot GetStats()
    {
        lock (_gate)
        {
            ulong hw = (ulong)_log.Count;
            var segs = _wal.GetSegmentsSnapshot();
            var groups = _groups.Values
                .OrderBy(g => g.Name, StringComparer.Ordinal)
                .Select(g => new ConsumerGroupSnapshot(
                    g.Name,
                    g.NextCursor,
                    g.InFlight.Count,
                    g.AckedTotal,
                    g.NackedTotal,
                    g.RedeliveredTotal,
                    (long)(hw > g.NextCursor ? hw - g.NextCursor : 0) + g.InFlight.Count))
                .ToList();

            return new TopicStatsSnapshot(
                _topicName,
                hw,
                segs.Count,
                _wal.GetTotalDiskBytes(),
                _truncatedRecoveryBytes,
                Volatile.Read(ref _deadLetterCount),
                groups);
        }
    }

    private ConsumerGroupState GetOrCreateGroupLocked(string groupName)
    {
        if (!_groups.TryGetValue(groupName, out var grp))
        {
            grp = new ConsumerGroupState { Name = groupName, NextCursor = 0 };
            _groups[groupName] = grp;
        }
        return grp;
    }

    private void PersistCheckpointLocked(string groupName, ulong committedOffset)
    {
        string path = Path.Combine(_checkpointDir, $"{Uri.EscapeDataString(groupName)}.chk");
        File.WriteAllText(path, committedOffset.ToString(CultureInfo.InvariantCulture));
    }

    private static string SanitizeName(string topic) =>
        string.Concat(topic.Select(c => char.IsLetterOrDigit(c) || c is '-' or '_' or '.' ? c : '_'));

    public void Dispose() => _wal.Dispose();
}

public sealed class PulseBrokerEngine : IDisposable
{
    private readonly string _dataRoot;
    private readonly long _segmentMaxBytes;
    private readonly bool _fsyncOnWrite;
    private readonly int _maxDeliveries;
    private readonly ConcurrentDictionary<string, Lazy<TopicPartition>> _topics = new(StringComparer.OrdinalIgnoreCase);

    private long _publishedTotal;
    private long _deliveredTotal;
    private long _ackedTotal;
    private long _dlqRoutedTotal;

    public PulseBrokerEngine(string? dataRoot = null, long segmentMaxBytes = 4 * 1024 * 1024, bool fsyncOnWrite = false, int maxDeliveries = 3)
    {
        _dataRoot = Path.GetFullPath(dataRoot ?? DefaultDataRoot);
        _segmentMaxBytes = segmentMaxBytes;
        _fsyncOnWrite = fsyncOnWrite;
        _maxDeliveries = maxDeliveries;
        Directory.CreateDirectory(Path.Combine(_dataRoot, "topics"));

        foreach (string dir in Directory.GetDirectories(Path.Combine(_dataRoot, "topics")))
        {
            string name = Path.GetFileName(dir);
            GetOrCreateTopic(name);
        }
    }

    public static string DefaultDataRoot => Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
        "PulseMq");

    public TopicPartition GetOrCreateTopic(string topicName)
    {
        string clean = topicName.Trim();
        if (string.IsNullOrWhiteSpace(clean)) throw new ArgumentException("Topic cannot be empty.", nameof(topicName));

        var lazy = _topics.GetOrAdd(clean, name => new Lazy<TopicPartition>(
            () => new TopicPartition(name, _dataRoot, _segmentMaxBytes, _fsyncOnWrite, _maxDeliveries, RouteToDeadLetter),
            LazyThreadSafetyMode.ExecutionAndPublication));
        return lazy.Value;
    }

    public ulong Publish(string topic, string key, ReadOnlySpan<byte> body)
    {
        ulong offset = GetOrCreateTopic(topic).Append(key, body);
        Interlocked.Increment(ref _publishedTotal);
        return offset;
    }

    public IReadOnlyList<DeliveredMessage> Poll(string topic, string group, int maxMessages, int leaseMs)
    {
        var msgs = GetOrCreateTopic(topic).Poll(group, maxMessages, leaseMs);
        if (msgs.Count > 0) Interlocked.Add(ref _deliveredTotal, msgs.Count);
        return msgs;
    }

    public bool Ack(string topic, string group, ulong offset)
    {
        bool ok = GetOrCreateTopic(topic).Ack(group, offset);
        if (ok) Interlocked.Increment(ref _ackedTotal);
        return ok;
    }

    public bool Nack(string topic, string group, ulong offset, string reason) =>
        GetOrCreateTopic(topic).Nack(group, offset, reason);

    private void RouteToDeadLetter(string sourceTopic, string key, byte[] body, string reason)
    {
        if (sourceTopic.EndsWith(".dlq", StringComparison.OrdinalIgnoreCase)) return;
        string dlqTopic = $"{sourceTopic}.dlq";
        GetOrCreateTopic(dlqTopic).Append($"{key}|DLQ:{reason}", body);
        Interlocked.Increment(ref _dlqRoutedTotal);
    }

    public BrokerStatsSnapshot GetBrokerStats()
    {
        var topicStats = _topics.Values
            .Where(l => l.IsValueCreated)
            .Select(l => l.Value)
            .OrderBy(t => t.Name, StringComparer.Ordinal)
            .Select(t => t.GetStats())
            .ToList();
        return new BrokerStatsSnapshot(
            _dataRoot,
            Volatile.Read(ref _publishedTotal),
            Volatile.Read(ref _deliveredTotal),
            Volatile.Read(ref _ackedTotal),
            Volatile.Read(ref _dlqRoutedTotal),
            topicStats.Sum(t => t.WalDiskBytes),
            topicStats);
    }

    public void Dispose()
    {
        foreach (var l in _topics.Values)
        {
            if (l.IsValueCreated) l.Value.Dispose();
        }
        _topics.Clear();
    }
}

public sealed record BrokerStatsSnapshot(
    string DataRoot,
    long PublishedTotal,
    long DeliveredTotal,
    long AckedTotal,
    long DlqRoutedTotal,
    long TotalWalDiskBytes,
    IReadOnlyList<TopicStatsSnapshot> Topics);

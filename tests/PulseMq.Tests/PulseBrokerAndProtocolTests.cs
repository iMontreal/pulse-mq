using System.Buffers;
using System.Net;
using System.Text;
using PulseMq.Client;
using PulseMq.Core.Broker;
using PulseMq.Core.Protocol;
using PulseMq.Core.Storage;
using PulseMq.Server;
using Xunit;

namespace PulseMq.Tests;

public sealed class PulseBrokerAndProtocolTests : IDisposable
{
    private readonly string _tempDir;

    public PulseBrokerAndProtocolTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"pulse_mq_test_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            Directory.Delete(_tempDir, recursive: true);
        }
    }

    [Fact]
    public void BinaryFrameCodec_HandlesFragmentedSegments_AndRejectsCrcTamper()
    {
        byte[] payload = Encoding.UTF8.GetBytes("meridian-binary-payload-01");
        var writer = new ArrayBufferWriter<byte>();
        BinaryFrameCodec.WriteFrame(writer, FrameOpCode.Publish, 4242UL, payload);
        byte[] wire = writer.WrittenSpan.ToArray();

        // Çok parçalı ReadOnlySequence simülasyonu (TCP parça bölünmesi)
        var first = new MemorySegment<byte>(wire.AsMemory(0, 7));
        var second = first.Append(wire.AsMemory(7, 13));
        var third = second.Append(wire.AsMemory(20));
        var seq = new ReadOnlySequence<byte>(first, 0, third, wire.Length - 20);

        Assert.True(BinaryFrameCodec.TryParseFrame(ref seq, out var parsed));
        Assert.Equal(0L, seq.Length);
        Assert.NotNull(parsed);
        Assert.Equal(FrameOpCode.Publish, parsed!.OpCode);
        Assert.Equal(4242UL, parsed.CorrelationId);
        Assert.Equal(payload, parsed.Payload.ToArray());

        // 1 bit bozulduğunda CRC32 reddetmeli
        byte[] corrupted = wire.ToArray();
        corrupted[^1] ^= 0x01;
        var badSeq = new ReadOnlySequence<byte>(corrupted);
        Assert.Throws<InvalidDataException>(() => BinaryFrameCodec.TryParseFrame(ref badSeq, out _));
    }

    [Fact]
    public void SegmentedWal_RollsSegments_AndRecoversCleanlyFromTornCrashTail()
    {
        string topicDir = Path.Combine(_tempDir, "wal-crash-test");
        using (var wal = new SegmentedWalLog(topicDir, segmentMaxBytes: 1024))
        {
            wal.RecoverAndOpen();
            for (int i = 0; i < 30; i++)
            {
                wal.Append($"K-{i}", Encoding.UTF8.GetBytes(new string('A', 64) + $"#{i}"));
            }
            Assert.True(wal.GetSegmentsSnapshot().Count >= 2);
        }

        // Son segmentin kuyruğuna yarım kesilmiş elektrik kesintisi çöpü ekle
        string lastSeg = Directory.GetFiles(topicDir, "seg-*.wal").OrderBy(x => x).Last();
        long originalLen = new FileInfo(lastSeg).Length;
        using (var fs = new FileStream(lastSeg, FileMode.Append, FileAccess.Write))
        {
            fs.Write([0x57, 0x41, 0x4C, 0x31, 0x00, 0x99, 0xAB, 0xCD, 0xEF, 0x12]); // Yarım WAL kaydı
        }

        using (var recoveredWal = new SegmentedWalLog(topicDir, segmentMaxBytes: 1024))
        {
            TopicWalRecoveryReport rep = recoveredWal.RecoverAndOpen();
            Assert.Equal(30, rep.Entries.Count);
            Assert.Equal(10L, rep.TruncatedCorruptBytes);
            Assert.Equal(30UL, rep.NextOffset);
            Assert.Equal(originalLen, new FileInfo(lastSeg).Length);

            var after = recoveredWal.Append("K-30", Encoding.UTF8.GetBytes("post-crash-ok"));
            Assert.Equal(30UL, after.Offset);
        }
    }

    [Fact]
    public void BrokerPartition_EnforcesLeaseRedelivery_CheckpointPersistence_AndDeadLetterQueue()
    {
        string root = Path.Combine(_tempDir, "broker-dlq");
        using (var engine = new PulseBrokerEngine(root, segmentMaxBytes: 4096, maxDeliveries: 3))
        {
            engine.Publish("jobs", "J1", Encoding.UTF8.GetBytes("first-job"));
            engine.Publish("jobs", "J2", Encoding.UTF8.GetBytes("poison-pill"));

            // İlk çekimde J1 Ack edilir, J2 Nack edilir
            var batch1 = engine.Poll("jobs", "workers", 10, leaseMs: 60);
            Assert.Equal(2, batch1.Count);
            Assert.True(engine.Ack("jobs", "workers", batch1[0].Offset));
            Assert.True(engine.Nack("jobs", "workers", batch1[1].Offset, "DB timeout"));

            // 2. ve 3. deneme sonra MaxDeliveries (3) dolduğunda jobs.dlq'ya aktarılmalı
            var r2 = engine.Poll("jobs", "workers", 10, leaseMs: 60);
            Assert.Single(r2);
            Assert.Equal(2, r2[0].DeliveryAttempt);
            Assert.True(engine.Nack("jobs", "workers", r2[0].Offset, "DB timeout 2"));

            var r3 = engine.Poll("jobs", "workers", 10, leaseMs: 60);
            Assert.Single(r3);
            Assert.Equal(3, r3[0].DeliveryAttempt);
            Assert.True(engine.Nack("jobs", "workers", r3[0].Offset, "Fatal poison pill"));

            Assert.Empty(engine.Poll("jobs", "workers", 10, leaseMs: 60));

            var dlqMsgs = engine.Poll("jobs.dlq", "dlq-auditors", 10, leaseMs: 5000);
            Assert.Single(dlqMsgs);
            Assert.Equal("poison-pill", Encoding.UTF8.GetString(dlqMsgs[0].Body));
        }

        // Restart sonrası checkpoint (offset 2) korunduğu için J1 ve J2 tekrar okunmamalı
        using (var restarted = new PulseBrokerEngine(root))
        {
            Assert.Empty(restarted.Poll("jobs", "workers", 10, leaseMs: 5000));
            ulong next = restarted.Publish("jobs", "J3", Encoding.UTF8.GetBytes("after-restart"));
            Assert.Equal(2UL, next);
            var batch = restarted.Poll("jobs", "workers", 10, leaseMs: 5000);
            Assert.Single(batch);
            Assert.Equal("after-restart", Encoding.UTF8.GetString(batch[0].Body));
        }
    }

    [Fact]
    public async Task TcpServerAndPipelinedClient_HandleConcurrentPublishesAndPollsLosslessly()
    {
        string root = Path.Combine(_tempDir, "tcp-live");
        using var engine = new PulseBrokerEngine(root);
        await using var server = new PulseTcpServer(engine, IPAddress.Loopback, 0);
        server.Start();

        await using var c1 = new PulseTcpClient();
        await using var c2 = new PulseTcpClient();
        await c1.ConnectAsync("127.0.0.1", server.ListeningPort);
        await c2.ConnectAsync("127.0.0.1", server.ListeningPort);
        await c1.PingAsync();

        // Aynı bağlantı üzerinde eşzamanlı pipelined yayın
        var pubTasks = Enumerable.Range(0, 100).Select(i =>
            (i % 2 == 0 ? c1 : c2).PublishAsync("telemetry", $"S-{i}", Encoding.UTF8.GetBytes($"val-{i}")));
        await Task.WhenAll(pubTasks);

        int acked = 0;
        while (acked < 100)
        {
            var batch = await c2.PollAsync("telemetry", "ingestors", 25, 5000);
            if (batch.Count == 0) break;
            foreach (var m in batch)
            {
                Assert.True(await c2.AckAsync("telemetry", "ingestors", m.Offset));
                acked++;
            }
        }

        Assert.Equal(100, acked);
        Assert.Equal(100L, engine.GetBrokerStats().AckedTotal);
    }

    private sealed class MemorySegment<T> : ReadOnlySequenceSegment<T>
    {
        public MemorySegment(ReadOnlyMemory<T> memory) => Memory = memory;
        public MemorySegment<T> Append(ReadOnlyMemory<T> memory)
        {
            var seg = new MemorySegment<T>(memory) { RunningIndex = RunningIndex + Memory.Length };
            Next = seg;
            return seg;
        }
    }
}

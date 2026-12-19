using System.Diagnostics;
using PulseMq.Client;

string host = args.Length > 0 ? args[0] : "127.0.0.1";
int port = args.Length > 1 && int.TryParse(args[1], out int p) ? p : 9100;
int singleFrames = args.Length > 2 && int.TryParse(args[2], out int n) ? n : 2000;
int payloadSize = args.Length > 3 && int.TryParse(args[3], out int sz) ? sz : 256;

byte[] body = new byte[payloadSize];
Random.Shared.NextBytes(body);

await using var cli = new PulseTcpClient();
await cli.ConnectAsync(host, port);
await cli.PingAsync();

// 1. Tekli pipelined TCP frame throughput + RTT histogramı
var rtts = new double[singleFrames];
var swSingle = Stopwatch.StartNew();
for (int i = 0; i < singleFrames; i++)
{
    long t0 = Stopwatch.GetTimestamp();
    await cli.PublishAsync("bench.stream", $"KEY-{i}", body);
    rtts[i] = Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
}
swSingle.Stop();
Array.Sort(rtts);
double singleRate = singleFrames / Math.Max(0.0005, swSingle.Elapsed.TotalSeconds);

// 2. 10.000 mesaj batch publish throughput
const int batchTotal = 10_000;
const int batchChunk = 500;
var batchItems = Enumerable.Range(0, batchChunk).Select(i => ("bench.batch", $"BK-{i}", body)).ToList();
var swBatch = Stopwatch.StartNew();
for (int sent = 0; sent < batchTotal; sent += batchChunk)
{
    await cli.PublishBatchAsync(batchItems);
}
swBatch.Stop();
double batchRate = batchTotal / Math.Max(0.0005, swBatch.Elapsed.TotalSeconds);
double batchMb = (batchTotal * (double)payloadSize) / (1024.0 * 1024.0) / Math.Max(0.0005, swBatch.Elapsed.TotalSeconds);

Console.WriteLine($"PulseMQ Binary TCP Wire Benchmark @ {host}:{port} (payload={payloadSize} B)");
Console.WriteLine($"  Single-Frame WAL Publish : {singleFrames} msgs in {swSingle.Elapsed.TotalMilliseconds:N1} ms -> {singleRate:N0} msg/sec");
Console.WriteLine($"  Single-Frame RTT Latency : p50={rtts[(int)(singleFrames * 0.50)]:N3} ms | p95={rtts[(int)(singleFrames * 0.95)]:N3} ms | p99={rtts[(int)(singleFrames * 0.99)]:N3} ms");
Console.WriteLine($"  Batched Wire WAL Publish : {batchTotal} msgs in {swBatch.Elapsed.TotalMilliseconds:N1} ms -> {batchRate:N0} msg/sec ({batchMb:N2} MiB/sec)");

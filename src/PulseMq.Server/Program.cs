using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using PulseMq.Client;
using PulseMq.Core.Broker;
using PulseMq.Core.Protocol;

namespace PulseMq.Server;

public sealed class PulseTcpServer : IAsyncDisposable
{
    private readonly PulseBrokerEngine _engine;
    private readonly TcpListener _listener;
    private readonly CancellationTokenSource _cts = new();
    private Task? _acceptTask;
    private int _activeConnections;
    private long _framesProcessed;

    public PulseTcpServer(PulseBrokerEngine engine, IPAddress address, int port)
    {
        _engine = engine;
        _listener = new TcpListener(address, port);
    }

    public int ListeningPort => ((IPEndPoint)_listener.LocalEndpoint).Port;
    public int ActiveConnections => Volatile.Read(ref _activeConnections);
    public long FramesProcessed => Volatile.Read(ref _framesProcessed);

    public void Start()
    {
        _listener.Start(backlog: 512);
        _acceptTask = Task.Run(() => AcceptLoopAsync(_cts.Token), CancellationToken.None);
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (SocketException)
            {
                break;
            }

            client.NoDelay = true;
            _ = Task.Run(() => HandleClientAsync(client, ct), CancellationToken.None);
        }
    }

    private async Task HandleClientAsync(TcpClient client, CancellationToken ct)
    {
        Interlocked.Increment(ref _activeConnections);
        try
        {
            await using NetworkStream stream = client.GetStream();
            var reader = PipeReader.Create(stream);
            var writer = PipeWriter.Create(stream);
            var writeGate = new SemaphoreSlim(1, 1);

            while (!ct.IsCancellationRequested)
            {
                ReadResult read = await reader.ReadAsync(ct);
                ReadOnlySequence<byte> buffer = read.Buffer;

                while (BinaryFrameCodec.TryParseFrame(ref buffer, out PulseFrame? frame))
                {
                    if (frame is null) continue;
                    Interlocked.Increment(ref _framesProcessed);
                    var (op, respPayload) = ExecuteFrame(frame);

                    await writeGate.WaitAsync(ct);
                    try
                    {
                        await BinaryFrameCodec.TryWriteAndFlushAsync(writer, op, frame.CorrelationId, respPayload, ct);
                    }
                    finally
                    {
                        writeGate.Release();
                    }
                }

                reader.AdvanceTo(buffer.Start, buffer.End);
                if (read.IsCompleted) break;
            }

            await reader.CompleteAsync();
            await writer.CompleteAsync();
        }
        catch (OperationCanceledException)
        {
        }
        catch (IOException)
        {
        }
        catch (InvalidDataException)
        {
            // Hatalı magic veya CRC32 gönderen istemci bağlantısı düşürülür
        }
        finally
        {
            Interlocked.Decrement(ref _activeConnections);
            client.Dispose();
        }
    }

    private (FrameOpCode Op, byte[] Payload) ExecuteFrame(PulseFrame frame)
    {
        try
        {
            switch (frame.OpCode)
            {
                case FrameOpCode.Ping:
                    return (FrameOpCode.ResponsePong, []);

                case FrameOpCode.Publish:
                {
                    var (topic, key, body) = PayloadCodec.DecodePublish(frame.Payload.Span);
                    ulong off = _engine.Publish(topic, key, body);
                    var buf = new byte[8];
                    BinaryPrimitives.WriteUInt64BigEndian(buf, off);
                    return (FrameOpCode.ResponseOk, buf);
                }

                case FrameOpCode.PublishBatch:
                {
                    var items = PayloadCodec.DecodePublishBatch(frame.Payload.Span);
                    ulong lastOff = 0;
                    foreach (var (t, k, b) in items)
                    {
                        lastOff = _engine.Publish(t, k, b);
                    }
                    var buf = new byte[8];
                    BinaryPrimitives.WriteUInt64BigEndian(buf, lastOff);
                    return (FrameOpCode.ResponseOk, buf);
                }

                case FrameOpCode.Poll:
                {
                    var (topic, group, max, leaseMs) = PayloadCodec.DecodePoll(frame.Payload.Span);
                    var msgs = _engine.Poll(topic, group, max, leaseMs);
                    return (FrameOpCode.ResponseMessages, PayloadCodec.EncodeMessages(msgs));
                }

                case FrameOpCode.Ack:
                {
                    var (topic, group, off, _) = PayloadCodec.DecodeAckOrNack(frame.Payload.Span);
                    bool ok = _engine.Ack(topic, group, off);
                    return (FrameOpCode.ResponseOk, [ok ? (byte)1 : (byte)0]);
                }

                case FrameOpCode.Nack:
                {
                    var (topic, group, off, reason) = PayloadCodec.DecodeAckOrNack(frame.Payload.Span);
                    bool ok = _engine.Nack(topic, group, off, reason);
                    return (FrameOpCode.ResponseOk, [ok ? (byte)1 : (byte)0]);
                }

                case FrameOpCode.Stats:
                {
                    byte[] json = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(_engine.GetBrokerStats()));
                    return (FrameOpCode.ResponseStats, json);
                }

                default:
                    return (FrameOpCode.ResponseError, Encoding.UTF8.GetBytes($"Unknown OpCode: {frame.OpCode}"));
            }
        }
        catch (Exception ex)
        {
            return (FrameOpCode.ResponseError, Encoding.UTF8.GetBytes(ex.Message));
        }
    }

    public async ValueTask DisposeAsync()
    {
        _cts.Cancel();
        _listener.Stop();
        if (_acceptTask is not null)
        {
            try { await _acceptTask; } catch { }
        }
        _cts.Dispose();
    }
}

public static class PulseServerHost
{
    public const string DefaultHttpUrl = "http://127.0.0.1:5166";
    public const int DefaultTcpPort = 9100;

    public static (WebApplication App, PulseTcpServer TcpServer, PulseBrokerEngine Engine) BuildHost(
        string[] args,
        string? dataRoot = null,
        string? httpUrl = null,
        int? tcpPort = null,
        long segmentMaxBytes = 2 * 1024 * 1024,
        bool fsyncOnWrite = false,
        int maxDeliveries = 3)
    {
        var cleanArgs = args.Where(a => !string.Equals(a, "--no-browser", StringComparison.OrdinalIgnoreCase)).ToArray();
        var options = new WebApplicationOptions { Args = cleanArgs, ContentRootPath = AppContext.BaseDirectory };
        var builder = WebApplication.CreateBuilder(options);
        builder.WebHost.UseUrls(httpUrl ?? DefaultHttpUrl);
        builder.Services.ConfigureHttpJsonOptions(o =>
        {
            o.SerializerOptions.PropertyNamingPolicy = null;
            o.SerializerOptions.Converters.Add(new JsonStringEnumConverter());
        });

        var engine = new PulseBrokerEngine(dataRoot ?? Environment.GetEnvironmentVariable("PULSE_DATA_DIR") ?? PulseBrokerEngine.DefaultDataRoot, segmentMaxBytes, fsyncOnWrite, maxDeliveries);
        var tcpServer = new PulseTcpServer(engine, IPAddress.Loopback, tcpPort ?? DefaultTcpPort);
        tcpServer.Start();

        builder.Services.AddSingleton(engine);
        builder.Services.AddSingleton(tcpServer);

        var app = builder.Build();
        app.UseDefaultFiles();
        app.UseStaticFiles();

        app.Lifetime.ApplicationStopping.Register(() =>
        {
            tcpServer.DisposeAsync().AsTask().GetAwaiter().GetResult();
            engine.Dispose();
        });

        app.MapGet("/health", () => Results.Ok(new
        {
            status = "ok",
            tcpPort = tcpServer.ListeningPort,
            activeConnections = tcpServer.ActiveConnections
        }));

        app.MapGet("/api/broker/stats", () =>
        {
            var stats = engine.GetBrokerStats();
            return Results.Ok(new
            {
                TcpPort = tcpServer.ListeningPort,
                ActiveConnections = tcpServer.ActiveConnections,
                FramesProcessed = tcpServer.FramesProcessed,
                Stats = stats
            });
        });

        app.MapPost("/api/broker/publish-tcp", async (PublishHttpInput req) =>
        {
            await using var cli = new PulseTcpClient();
            await cli.ConnectAsync("127.0.0.1", tcpServer.ListeningPort);
            ulong offset = await cli.PublishAsync(req.Topic, req.Key ?? "key", Encoding.UTF8.GetBytes(req.Body ?? ""));
            return Results.Ok(new { Offset = offset, Via = $"TCP:{tcpServer.ListeningPort} Binary PMv1+CRC32" });
        });

        app.MapPost("/api/broker/poll-tcp", async (PollHttpInput req) =>
        {
            await using var cli = new PulseTcpClient();
            await cli.ConnectAsync("127.0.0.1", tcpServer.ListeningPort);
            var msgs = await cli.PollAsync(req.Topic, req.Group, req.MaxMessages, req.LeaseMs);
            return Results.Ok(msgs.Select(m => new
            {
                m.Topic,
                m.Offset,
                m.DeliveryAttempt,
                m.Key,
                BodyText = Encoding.UTF8.GetString(m.Body),
                m.TimestampUtcTicks
            }));
        });

        app.MapPost("/api/broker/ack-tcp", async (AckHttpInput req) =>
        {
            await using var cli = new PulseTcpClient();
            await cli.ConnectAsync("127.0.0.1", tcpServer.ListeningPort);
            bool ok = await cli.AckAsync(req.Topic, req.Group, req.Offset);
            return Results.Ok(new { Acked = ok });
        });

        app.MapPost("/api/broker/nack-tcp", async (NackHttpInput req) =>
        {
            await using var cli = new PulseTcpClient();
            await cli.ConnectAsync("127.0.0.1", tcpServer.ListeningPort);
            bool ok = await cli.NackAsync(req.Topic, req.Group, req.Offset, req.Reason ?? "nack");
            return Results.Ok(new { Nacked = ok });
        });

        app.MapPost("/api/broker/burst-tcp", async (BurstHttpInput req) =>
        {
            int count = Math.Clamp(req.Count, 1, 5000);
            int payloadBytes = Math.Clamp(req.PayloadBytes, 32, 8192);
            byte[] payload = Encoding.UTF8.GetBytes(("{\"burst\":true,\"pad\":\"" + new string('x', payloadBytes) + "\"}")[..payloadBytes]);

            await using var cli = new PulseTcpClient();
            await cli.ConnectAsync("127.0.0.1", tcpServer.ListeningPort);
            var sw = Stopwatch.StartNew();
            var items = Enumerable.Range(0, count).Select(i => (req.Topic, $"K-{i}", payload)).ToList();
            ulong lastOffset = await cli.PublishBatchAsync(items);
            sw.Stop();

            double sec = Math.Max(0.0005, sw.Elapsed.TotalSeconds);
            return Results.Ok(new
            {
                Count = count,
                LastOffset = lastOffset,
                ElapsedMs = Math.Round(sw.Elapsed.TotalMilliseconds, 2),
                MsgsPerSec = Math.Round(count / sec, 0),
                MbPerSec = Math.Round((count * payloadBytes) / (1024.0 * 1024.0) / sec, 2)
            });
        });

        return (app, tcpServer, engine);
    }

    public sealed record PublishHttpInput(string Topic, string? Key, string? Body);
    public sealed record PollHttpInput(string Topic, string Group, int MaxMessages = 10, int LeaseMs = 5000);
    public sealed record AckHttpInput(string Topic, string Group, ulong Offset);
    public sealed record NackHttpInput(string Topic, string Group, ulong Offset, string? Reason);
    public sealed record BurstHttpInput(string Topic = "orders.events", int Count = 1000, int PayloadBytes = 256);
}

public partial class Program
{
    public static void Main(string[] args)
    {
        var (app, tcpServer, _) = PulseServerHost.BuildHost(args);
        bool noBrowser = args.Any(a => string.Equals(a, "--no-browser", StringComparison.OrdinalIgnoreCase));
        if (!noBrowser)
        {
            app.Lifetime.ApplicationStarted.Register(() =>
            {
                try { Process.Start(new ProcessStartInfo(PulseServerHost.DefaultHttpUrl) { UseShellExecute = true }); } catch { }
            });
        }
        Console.WriteLine($"PulseMQ Binary TCP Broker listening on 127.0.0.1:{tcpServer.ListeningPort}, Telemetry UI on {PulseServerHost.DefaultHttpUrl}");
        app.Run();
    }
}

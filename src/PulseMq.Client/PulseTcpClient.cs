using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Sockets;
using PulseMq.Core.Protocol;

namespace PulseMq.Client;

public sealed class PulseTcpClient : IAsyncDisposable
{
    private readonly TcpClient _tcp = new();
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly ConcurrentDictionary<ulong, TaskCompletionSource<PulseFrame>> _pending = new();
    private readonly CancellationTokenSource _disposeCts = new();

    private NetworkStream? _stream;
    private PipeReader? _reader;
    private PipeWriter? _writer;
    private Task? _readLoop;
    private ulong _corrSeq;

    public async Task ConnectAsync(string host, int port, CancellationToken ct = default)
    {
        _tcp.NoDelay = true;
        await _tcp.ConnectAsync(host, port, ct);
        _stream = _tcp.GetStream();
        _reader = PipeReader.Create(_stream);
        _writer = PipeWriter.Create(_stream);
        _readLoop = Task.Run(() => ReadLoopAsync(_disposeCts.Token), CancellationToken.None);
    }

    public async Task<ulong> PublishAsync(string topic, string key, ReadOnlyMemory<byte> body, CancellationToken ct = default)
    {
        byte[] payload = PayloadCodec.EncodePublish(topic, key, body.Span);
        PulseFrame resp = await SendRequestAsync(FrameOpCode.Publish, payload, ct);
        EnsureOk(resp);
        return BinaryPrimitives.ReadUInt64BigEndian(resp.Payload.Span);
    }

    public async Task<ulong> PublishBatchAsync(IReadOnlyList<(string Topic, string Key, byte[] Body)> items, CancellationToken ct = default)
    {
        byte[] payload = PayloadCodec.EncodePublishBatch(items);
        PulseFrame resp = await SendRequestAsync(FrameOpCode.PublishBatch, payload, ct);
        EnsureOk(resp);
        return BinaryPrimitives.ReadUInt64BigEndian(resp.Payload.Span);
    }

    public async Task<IReadOnlyList<DeliveredMessage>> PollAsync(string topic, string group, int maxMessages = 16, int leaseMs = 5000, CancellationToken ct = default)
    {
        byte[] payload = PayloadCodec.EncodePoll(topic, group, maxMessages, leaseMs);
        PulseFrame resp = await SendRequestAsync(FrameOpCode.Poll, payload, ct);
        EnsureOk(resp, FrameOpCode.ResponseMessages);
        return PayloadCodec.DecodeMessages(resp.Payload.Span);
    }

    public async Task<bool> AckAsync(string topic, string group, ulong offset, CancellationToken ct = default)
    {
        byte[] payload = PayloadCodec.EncodeAckOrNack(topic, group, offset);
        PulseFrame resp = await SendRequestAsync(FrameOpCode.Ack, payload, ct);
        EnsureOk(resp);
        return resp.Payload.Length > 0 && resp.Payload.Span[0] == 1;
    }

    public async Task<bool> NackAsync(string topic, string group, ulong offset, string reason = "", CancellationToken ct = default)
    {
        byte[] payload = PayloadCodec.EncodeAckOrNack(topic, group, offset, reason);
        PulseFrame resp = await SendRequestAsync(FrameOpCode.Nack, payload, ct);
        EnsureOk(resp);
        return resp.Payload.Length > 0 && resp.Payload.Span[0] == 1;
    }

    public async Task PingAsync(CancellationToken ct = default)
    {
        PulseFrame resp = await SendRequestAsync(FrameOpCode.Ping, ReadOnlyMemory<byte>.Empty, ct);
        EnsureOk(resp, FrameOpCode.ResponsePong);
    }

    private async Task<PulseFrame> SendRequestAsync(FrameOpCode op, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        if (_writer is null) throw new InvalidOperationException("Client is not connected.");

        ulong corrId = Interlocked.Increment(ref _corrSeq);
        var tcs = new TaskCompletionSource<PulseFrame>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[corrId] = tcs;

        try
        {
            await _writeLock.WaitAsync(ct);
            try
            {
                await BinaryFrameCodec.TryWriteAndFlushAsync(_writer, op, corrId, payload, ct);
            }
            finally
            {
                _writeLock.Release();
            }

            return await tcs.Task.WaitAsync(ct);
        }
        catch
        {
            _pending.TryRemove(corrId, out _);
            throw;
        }
    }

    private async Task ReadLoopAsync(CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested && _reader is not null)
            {
                ReadResult result = await _reader.ReadAsync(ct);
                ReadOnlySequence<byte> buf = result.Buffer;

                while (BinaryFrameCodec.TryParseFrame(ref buf, out PulseFrame? frame))
                {
                    if (frame is not null && _pending.TryRemove(frame.CorrelationId, out var tcs))
                    {
                        tcs.TrySetResult(frame);
                    }
                }

                _reader.AdvanceTo(buf.Start, buf.End);
                if (result.IsCompleted) break;
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            foreach (var kv in _pending)
            {
                if (_pending.TryRemove(kv.Key, out var tcs)) tcs.TrySetException(ex);
            }
        }
        finally
        {
            foreach (var kv in _pending)
            {
                if (_pending.TryRemove(kv.Key, out var tcs)) tcs.TrySetCanceled();
            }
        }
    }

    private static void EnsureOk(PulseFrame frame, FrameOpCode expected = FrameOpCode.ResponseOk)
    {
        if (frame.OpCode == FrameOpCode.ResponseError)
        {
            throw new InvalidOperationException($"Broker error: {System.Text.Encoding.UTF8.GetString(frame.Payload.Span)}");
        }
        if (frame.OpCode != expected)
        {
            throw new InvalidDataException($"Unexpected response OpCode {frame.OpCode}, expected {expected}.");
        }
    }

    public async ValueTask DisposeAsync()
    {
        _disposeCts.Cancel();
        try { if (_writer is not null) await _writer.CompleteAsync(); } catch { }
        try { if (_reader is not null) await _reader.CompleteAsync(); } catch { }
        _tcp.Dispose();
        if (_readLoop is not null)
        {
            try { await _readLoop; } catch { }
        }
        _disposeCts.Dispose();
        _writeLock.Dispose();
    }
}

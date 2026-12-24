using System.Buffers;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Benchmarks;

/// <summary>
/// In-process Wire 3 server on a real loopback socket: answers CONNECT with HELLO and every
/// request with a canned final response on the same correlation. It serves one client, and reads
/// and writes in bulk so that the client's side of the socket dominates the measurement.
/// </summary>
sealed class LoopbackTcpBroker : IAsyncDisposable
{
    const int LengthPrefixSize = 4;

    readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    readonly CancellationTokenSource _stopping = new();
    readonly Func<ushort, byte[]> _responsePayload;
    readonly Task _serving;

    internal LoopbackTcpBroker(int responsePayloadSize = 64)
        : this(FixedPayload(responsePayloadSize))
    {
    }

    internal LoopbackTcpBroker(Func<ushort, byte[]> responsePayload)
    {
        _responsePayload = responsePayload;
        _listener.Start();
        Url = new Uri($"tcp://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}");
        _serving = ServeAsync(_stopping.Token);
    }

    internal Uri Url { get; }

    static Func<ushort, byte[]> FixedPayload(int size)
    {
        var payload = new byte[size];
        return _ => payload;
    }

    public async ValueTask DisposeAsync()
    {
        await _stopping.CancelAsync().ConfigureAwait(false);
        await _serving.ConfigureAwait(false);
        _listener.Dispose();
        _stopping.Dispose();
    }

    async Task ServeAsync(CancellationToken ct)
    {
        try
        {
            using var client = await _listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
            client.NoDelay = true;
            await AnswerAsync(client.GetStream(), ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The benchmark has finished.
        }
        catch (IOException)
        {
            // The client closed the connection.
        }
    }

    async Task AnswerAsync(NetworkStream stream, CancellationToken ct)
    {
        var input = new byte[256 * 1024];
        var output = new ArrayBufferWriter<byte>(input.Length);
        var buffered = 0;

        while (true)
        {
            var bytesRead = await stream.ReadAsync(input.AsMemory(buffered), ct).ConfigureAwait(false);

            if (bytesRead == 0)
            {
                return;
            }

            buffered += bytesRead;
            var consumed = Answer(input.AsSpan(0, buffered), output);
            input.AsSpan(consumed, buffered - consumed).CopyTo(input);
            buffered -= consumed;

            if (output.WrittenCount > 0)
            {
                await stream.WriteAsync(output.WrittenMemory, ct).ConfigureAwait(false);
                output.ResetWrittenCount();
            }
        }
    }

    int Answer(ReadOnlySpan<byte> input, ArrayBufferWriter<byte> output)
    {
        var consumed = 0;

        while (input.Length - consumed >= LengthPrefixSize)
        {
            var frameLength = (int)BinaryPrimitives.ReadUInt32BigEndian(input[consumed..]);

            if (input.Length - consumed - LengthPrefixSize < frameLength)
            {
                break;
            }

            var frame = input.Slice(consumed + LengthPrefixSize, frameLength);
            consumed += LengthPrefixSize + frameLength;

            if (!FrameCodec.TryReadHeader(frame, out var messageType, out _, out var correlationId, out _))
            {
                throw new InvalidOperationException("The client sent an incomplete frame.");
            }

            if (messageType == MessageTypes.Connect)
            {
                var hello = LoopbackTransport.HelloFrame();
                BinaryPrimitives.WriteUInt32BigEndian(output.GetSpan(LengthPrefixSize), (uint)hello.Length);
                output.Advance(LengthPrefixSize);
                output.Write(hello);
            }
            else if (correlationId != 0)
            {
                WriteResponse(output, messageType, correlationId);
            }
        }

        return consumed;
    }

    void WriteResponse(ArrayBufferWriter<byte> output, ushort messageType, ulong correlationId)
    {
        var payload = _responsePayload(messageType);
        var frameLength = FrameCodec.MaxEncodedSize(payload.Length);
        var destination = output.GetSpan(LengthPrefixSize + frameLength);
        BinaryPrimitives.WriteUInt32BigEndian(destination, (uint)frameLength);
        FrameCodec.EncodeInto(
            messageType, payload, destination[LengthPrefixSize..], FrameCodec.ResponseFinalFlag, correlationId);
        output.Advance(LengthPrefixSize + frameLength);
    }
}

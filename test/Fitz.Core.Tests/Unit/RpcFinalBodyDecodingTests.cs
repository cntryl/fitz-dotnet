using System.Runtime.ExceptionServices;
using System.Text;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcFinalBodyDecodingTests
{
    [Theory]
    [InlineData("")]
    [InlineData("done")]
    [InlineData("{\"ok\":true}")]
    [InlineData("\u0001")]
    public async Task ShouldRaiseNoExceptionGivenSuccessfulFinalBodyWhenResponseArrives(string body)
    {
        // Arrange
        using var harness = new RpcCallHarness();
        List<Exception> raised = [];
        harness.OnRequest = () =>
        {
            raised = ExceptionsDuring(() => harness.Respond(0, Encoding.UTF8.GetBytes(body), isEnd: true));
            return Task.CompletedTask;
        };
        var received = new StringBuilder();

        // Act
        await foreach (var frame in harness.Call())
            received.Append(Encoding.UTF8.GetString(frame.Body.Span));

        // Assert
        Assert.Equal(body, received.ToString());
        Assert.Empty(raised);
    }

    [Fact]
    public void ShouldTreatBodyAsDataGivenMalformedErrorFrameWhenDecoding()
    {
        // Arrange
        var valid = RpcWire.EncodeTerminalError(FitzErrorCodes.RpcTimeout, "late", errorClass: 7, effect: 1);
        var unknownEffect = valid.ToArray();
        unknownEffect[4] = 3;
        var malformed = Enumerable.Range(0, valid.Length).Select(length => valid[..length]).ToList();
        malformed.Add([.. valid, 0]);
        malformed.Add(unknownEffect);

        // Act
        var decoded = malformed.Select(static body => RpcWire.TryDecodeTerminalError(body));

        // Assert
        Assert.All(decoded, static error => Assert.Null(error));
        Assert.All(malformed, static body => Assert.Throws<ProtocolException>(() => { _ = ResponseError.Read(body); }));
    }

    [Fact]
    public void ShouldKeepEveryFieldGivenErrorFrameWhenDecoding()
    {
        // Arrange
        var body = RpcWire.EncodeTerminalError(FitzErrorCodes.RpcTimeout, "late", errorClass: 11, effect: 2);

        // Act
        var error = RpcWire.TryDecodeTerminalError(body);

        // Assert
        Assert.NotNull(error);
        Assert.Equal("late", error.Message);
        Assert.Equal("TIMEOUT", error.Code);
        Assert.Equal(FitzErrorCodes.RpcTimeout, error.DomainCode);
        Assert.Equal((byte)6, error.ErrorClass);
        Assert.Equal((byte)2, error.ErrorEffect);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task ShouldReturnTerminalErrorCreditGivenPausedCallWhenObservedOrEnded(bool observe, bool cancel)
    {
        // Arrange
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token);
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url), () => transport);
        using var rpc = new RpcClient(connection);
        var terminalBody = RpcWire.EncodeTerminalError(FitzErrorCodes.RpcTimeout, "worker timed out", errorClass: 6, effect: 2);
        transport.AfterSend = count =>
        {
            var request = FrameCodec.DecodeStrict(transport.SentFrames[count - 1]);

            if (request.MessageType == MessageTypes.RpcRequest)
            {
                Reply(transport, request, 0, "accepted"u8, isEnd: false);
                Reply(transport, request, 1, terminalBody, isEnd: true);
            }
        };
        await connection.ConnectAsync(deadline.Token);
        var call = rpc.CallStreamingAsync("rpc://prod/app/test", "request"u8.ToArray(), ct: caller.Token);
        var frames = call.GetAsyncEnumerator(deadline.Token);
        Assert.True(await frames.MoveNextAsync());
        Assert.Equal(RpcCancellationOutcome.NotRequested, await call.Cancellation.WaitAsync(deadline.Token));

        // Act
        var retained = connection.ReceiveBudget.Used;

        if (cancel)
        {
            await caller.CancelAsync();
            Assert.Equal(0, connection.ReceiveBudget.Used);
        }

        var error = observe ? await Record.ExceptionAsync(() => frames.MoveNextAsync().AsTask()) : null;
        await frames.DisposeAsync();

        // Assert
        Assert.Equal(BufferBudget.FrameCharge(2 * terminalBody.Length), retained);
        Assert.Equal(0, connection.ReceiveBudget.Used);

        if (observe)
        {
            Assert.Equal("worker timed out", Assert.IsType<RpcException>(error).Message);
        }
    }

    [Fact]
    public async Task ShouldKeepAcceptedResponseGivenNextFrameExceedsSharedReceiveBudget()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            MaxFrameSize = 512,
            MaxBufferedReceiveBytes = 2560,
        }, () => transport);
        using var rpc = new RpcClient(connection);
        var forwarded = new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.AfterSend = count =>
        {
            var sent = FrameCodec.DecodeStrict(transport.SentFrames[count - 1]);

            if (sent.MessageType == MessageTypes.RpcRequest)
            {
                Reply(transport, sent, 0, "first"u8, isEnd: false);
                forwarded.TrySetResult(sent);
            }
        };
        await connection.ConnectAsync(deadline.Token);
        var call = rpc.CallStreamingAsync("rpc://prod/app/test", ReadOnlyMemory<byte>.Empty);
        await using var frames = call.GetAsyncEnumerator(deadline.Token);
        Assert.True(await frames.MoveNextAsync());
        var request = await forwarded.Task.WaitAsync(deadline.Token);
        Assert.True(connection.ReceiveBudget.TryTake(1600, control: false, out var held));
        using var credit = held;
        var processed = HeldSendTransport.Signal();
        using var probe = connection.RegisterNotificationHandler(MessageTypes.RpcLifecycle, _ => processed.TrySetResult());

        // Act
        var body = new byte[128];
        Reply(transport, request, 1, body, isEnd: false);
        Reply(transport, request, 2, body, isEnd: false);
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcLifecycle, [0]));
        await processed.Task.WaitAsync(deadline.Token);

        // Assert
        Assert.True(await frames.MoveNextAsync());
        Assert.Equal(1UL, frames.Current.Sequence);
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(() => frames.MoveNextAsync().AsTask());
    }

    [Fact]
    public async Task ShouldCancelPausedRpcGivenSharedReceiveBudgetReclaimsItsUnreadFrame()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            MaxFrameSize = 512,
            MaxBufferedReceiveBytes = 2560,
        }, () => transport);
        using var rpc = new RpcClient(connection);
        var forwarded = new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.AfterSend = count =>
        {
            var sent = FrameCodec.DecodeStrict(transport.SentFrames[count - 1]);

            if (sent.MessageType == MessageTypes.RpcRequest)
            {
                Reply(transport, sent, 0, "first"u8, isEnd: false);
                forwarded.TrySetResult(sent);
            }
            else if (sent.MessageType == MessageTypes.RpcCancel)
            {
                cancelled.TrySetResult(sent);
            }
        };
        await connection.ConnectAsync(deadline.Token);
        var call = rpc.CallStreamingAsync("rpc://prod/app/test", ReadOnlyMemory<byte>.Empty);
        await using var frames = call.GetAsyncEnumerator(deadline.Token);
        Assert.True(await frames.MoveNextAsync());
        var request = await forwarded.Task.WaitAsync(deadline.Token);
        var processed = HeldSendTransport.Signal();
        using var probe = connection.RegisterNotificationHandler(MessageTypes.RpcLifecycle, _ => processed.TrySetResult());
        Reply(transport, request, 1, new byte[128], isEnd: false);
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcLifecycle, [0]));
        await processed.Task.WaitAsync(deadline.Token);
        Assert.Equal(BufferBudget.FrameCharge(128), connection.ReceiveBudget.Used);

        // Act
        Assert.True(connection.ReceiveBudget.TryTake(1920, control: false, out var held));
        using var credit = held;

        // Assert
        var cancel = await cancelled.Task.WaitAsync(deadline.Token);
        Assert.Equal(RpcWire.CancelRequest, cancel.Payload.Span[0]);
        Assert.Equal(request.Payload.Span[..16].ToArray(), cancel.Payload.Span.Slice(1, 16).ToArray());
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(() => frames.MoveNextAsync().AsTask());
    }

    static void Reply(
        TestQueuedTransport transport,
        Frame request,
        ulong sequence,
        ReadOnlySpan<byte> body,
        bool isEnd
    )
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteBytes(request.Payload.Span[..16]);
        writer.WriteU64(sequence);
        writer.WriteU8(isEnd ? (byte)1 : (byte)0);
        writer.WriteLengthPrefixed(body);
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcResponse, writer.WrittenSpan));
    }

    // The harness delivers on the calling thread, so other tests' exceptions are left out.
    static List<Exception> ExceptionsDuring(Action action)
    {
        var thread = Environment.CurrentManagedThreadId;
        var raised = new List<Exception>();

        void OnFirstChance(object? sender, FirstChanceExceptionEventArgs args)
        {
            if (Environment.CurrentManagedThreadId == thread)
                raised.Add(args.Exception);
        }

        AppDomain.CurrentDomain.FirstChanceException += OnFirstChance;

        try
        {
            action();
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= OnFirstChance;
        }

        return raised;
    }
}

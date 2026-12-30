using System.Threading.Channels;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Stream;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class StreamReadFilterReferenceTests
{
    const string Global = "stream://**";
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);
    static readonly byte[] HandleA = Enumerable.Range(0, 16).Select(static value => (byte)value).ToArray();
    static readonly byte[] HandleB = Enumerable.Range(16, 16).Select(static value => (byte)value).ToArray();
    static readonly byte[] EmptyPage = StreamReplaySessionTests.Page(0, more: false);

    [Theory]
    [InlineData(0U, 256)]
    [InlineData(6U, 256)]
    [InlineData(7U, 0)]
    public async Task ShouldUseInlineGivenRegistrationUnavailableWhenReading(uint capability, int capacity)
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(capability);
        broker.QueueResponse(MessageTypes.StreamRead, EmptyPage);
        await using var client = broker.CreateClient(capacity);
        await client.ConnectAsync(deadline.Token);

        // Act
        await ReadOneAsync(client, Filter("skip"), deadline.Token);

        // Assert
        Assert.Equal([MessageTypes.Connect, MessageTypes.StreamRead], broker.Frames.Select(static frame => frame.MessageType));
    }

    [Fact]
    public async Task ShouldReuseHandleGivenLargeFilterWhenReadingAcrossReplays()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        await using var legacy = new FilterBroker(0);
        legacy.QueueResponse(MessageTypes.StreamRead, EmptyPage);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleA));
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleB));

        for (var i = 0; i < 3; i++)
        {
            broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        }


        await using var client = broker.CreateClient();
        await client.ConnectAsync(deadline.Token);
        await using var legacyClient = legacy.CreateClient();
        await legacyClient.ConnectAsync(deadline.Token);
        var large = new StreamFilterSet
        {
            Clauses = Enumerable.Range(0, 1670).Select(static value => Exclude($"events.excluded.{value}")).ToArray(),
        };

        // Act
        await ReadOneAsync(client, large, deadline.Token);
        await ReadOneAsync(client, large, deadline.Token);
        await ReadOneAsync(client, Filter("other"), deadline.Token);
        await ReadOneAsync(legacyClient, large, deadline.Token);

        // Assert
        Assert.Equal([MessageTypes.Connect, MessageTypes.StreamRegisterReadFilter, MessageTypes.StreamReadWithFilter,
            MessageTypes.StreamReadWithFilter, MessageTypes.StreamRegisterReadFilter, MessageTypes.StreamReadWithFilter],
            broker.Frames.Select(static frame => frame.MessageType));
        Assert.Equal(40708, FrameCodec.MaxEncodedSize(legacy.Frames[1].Payload.Length));
        Assert.Equal(73, FrameCodec.MaxEncodedSize(broker.Frames[2].Payload.Length));
        Assert.Equal(broker.Frames[2].Payload.Length, broker.Frames[5].Payload.Length);
        Assert.Equal(broker.Frames[2].Payload.ToArray(), broker.Frames[3].Payload.ToArray());
        Assert.Equal(1670u, new BinaryBufferReader(broker.Frames[1].Payload[6..]).ReadU32());
        Assert.Equal(new byte[] { 0, 6, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0, 7 },
            broker.Frames[0].Payload.Span[^26..].ToArray());
    }

    [Fact]
    public async Task ShouldMatchBrokerVectorsGivenRegisterContinuationAndRelease()
    {
        // Arrange
        const string selector = "stream://*/events/*";
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleA));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, StreamReplaySessionTests.Page(20, more: true, fingerprint: 42, watermark: 100));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        broker.QueueResponse(MessageTypes.StreamReleaseReadFilter, Success([]));
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleB));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        await using var client = broker.CreateClient(capacity: 1);
        await client.ConnectAsync(deadline.Token);
        var options = new StreamReadOptions { Filter = Filter("known-v1"), BatchSize = 48, MaxBytes = 512 };

        // Act
        await foreach (var _ in client.Stream.ReadAsync(selector, 0, StreamReadMode.Replay, options, deadline.Token))
        {
        }

        await ReadOneAsync(client, Filter("next"), deadline.Token);

        // Assert
        AssertVector(broker.Frames[1], "stream_register_read_filter_request");
        AssertVector(broker.Frames[3], "stream_read_with_filter_continuation_request");
        AssertVector(broker.Frames[4], "stream_release_read_filter_request");
    }

    [Fact]
    public async Task ShouldRegisterOnReplacementGivenDisconnectDuringRegistration()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var before = new FilterBroker(7);
        await using var after = new FilterBroker(7);
        after.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleB));
        after.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        var attempts = 0;
        await using var client = new FitzClient(new ClientConfig(before.Url)
        {
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.FromMilliseconds(1)),
            TransportFactory = _ => Interlocked.Increment(ref attempts) == 1 ? before : after,
        });
        await client.ConnectAsync(deadline.Token);
        var read = ReadOneAsync(client, Filter("skip"), deadline.Token);
        _ = await before.NextAsync(MessageTypes.StreamRegisterReadFilter, deadline.Token);

        // Act
        before.QueueClosed();
        await read;

        // Assert
        Assert.Equal([MessageTypes.Connect, MessageTypes.StreamRegisterReadFilter], before.Frames.Select(static frame => frame.MessageType));
        Assert.Equal([MessageTypes.Connect, MessageTypes.StreamRegisterReadFilter, MessageTypes.StreamReadWithFilter],
            after.Frames.Select(static frame => frame.MessageType));
        var wire = after.Frames[^1].Payload;
        Assert.Equal(HandleB, wire.Span.Slice(wire.Length - 18, 16).ToArray());
    }

    [Fact]
    public async Task ShouldShareRegistrationGivenIdenticalFiltersWhenFirstWaiterCancels()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        await using var client = broker.CreateClient();
        await client.ConnectAsync(deadline.Token);
        var first = ReadOneAsync(client, Filter("skip"), cancel.Token);
        var register = await broker.NextAsync(MessageTypes.StreamRegisterReadFilter, deadline.Token);
        var second = ReadOneAsync(client, Filter("skip"), deadline.Token);

        // Act
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);
        broker.QueueResponse(register.MessageType, Success(HandleA), correlationId: register.CorrelationId);
        await second;

        // Assert
        Assert.Single(broker.Frames, static frame => frame.MessageType == MessageTypes.StreamRegisterReadFilter);
        Assert.Single(broker.Frames, static frame => frame.MessageType == MessageTypes.StreamReadWithFilter);
    }

    [Fact]
    public async Task ShouldUseNewRegistrationGivenChangedClausesOnTheSameFilterObject()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleA));
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleB));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        await using var client = broker.CreateClient();
        await client.ConnectAsync(deadline.Token);
        StreamFilterClause[] clauses = [Exclude("before")];
        var filter = new StreamFilterSet { Clauses = clauses };
        await ReadOneAsync(client, filter, deadline.Token);

        // Act
        clauses[0] = Exclude("after");
        await ReadOneAsync(client, filter, deadline.Token);

        // Assert
        var registrations = broker.Frames.Where(static frame => frame.MessageType == MessageTypes.StreamRegisterReadFilter).ToArray();
        Assert.Equal(2, registrations.Length);
        Assert.True(registrations[0].Payload.Span.EndsWith("before"u8));
        Assert.True(registrations[1].Payload.Span.EndsWith("after"u8));
    }

    [Fact]
    public async Task ShouldKeepBorrowGivenCanceledPrefetchWhenAnotherFilterNeedsSpace()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleA));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, StreamReplaySessionTests.Page(40, more: true));
        await using var client = broker.CreateClient(capacity: 1);
        await client.ConnectAsync(deadline.Token);
        var first = client.Stream.ReadAsync(Global, 0, StreamReadMode.Replay, Options(Filter("first")), deadline.Token)
            .GetAsyncEnumerator(deadline.Token);
        Assert.True(await first.MoveNextAsync());
        _ = await broker.NextAsync(MessageTypes.StreamReadWithFilter, deadline.Token);
        var prefetch = await broker.NextAsync(MessageTypes.StreamReadWithFilter, deadline.Token);

        // Act
        await first.DisposeAsync();
        broker.QueueResponse(MessageTypes.StreamRead, EmptyPage);
        await ReadOneAsync(client, Filter("second"), deadline.Token);
        var releasedBeforeReply = broker.Frames.Any(static frame => frame.MessageType == MessageTypes.StreamReleaseReadFilter);
        broker.QueueResponse(prefetch.MessageType, EmptyPage, correlationId: prefetch.CorrelationId);
        // A correlated request behind the late response establishes that the receive loop processed it.
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        await ReadOneAsync(client, Filter("first"), deadline.Token);
        broker.QueueResponse(MessageTypes.StreamReleaseReadFilter, Success([]));
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleB));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        await ReadOneAsync(client, Filter("second"), deadline.Token);

        // Assert
        Assert.False(releasedBeforeReply);
        var release = Assert.Single(broker.Frames, static frame => frame.MessageType == MessageTypes.StreamReleaseReadFilter);
        Assert.Equal(HandleA, release.Payload.ToArray());
        Assert.Equal(2, broker.Frames.Count(static frame => frame.MessageType == MessageTypes.StreamRegisterReadFilter));
    }

    [Fact]
    public async Task ShouldPreserveContinuationGivenInvalidReferenceAndRegistrationQuotaWhenPrefetching()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleA));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, StreamReplaySessionTests.Page(40, more: true, fingerprint: 77));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, Error(2059, 9));
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Error(2060, 4));
        broker.QueueResponse(MessageTypes.StreamRead, StreamReplaySessionTests.Page(41, more: false, fingerprint: 77));
        await using var client = broker.CreateClient();
        await client.ConnectAsync(deadline.Token);
        await using var pages = client.Stream.ReadAsync(Global, 0, StreamReadMode.Replay, Options(Filter("skip")), deadline.Token)
            .GetAsyncEnumerator(deadline.Token);

        // Act
        Assert.True(await pages.MoveNextAsync());
        var next = pages.Current.NextOffset;
        Assert.True(await pages.MoveNextAsync());

        // Assert
        Assert.Equal(next, pages.Current.FromOffset);
        var rejected = broker.Frames[^3];
        var inline = broker.Frames[^1];
        Assert.Equal(MessageTypes.StreamReadWithFilter, rejected.MessageType);
        Assert.Equal(MessageTypes.StreamRead, inline.MessageType);
        var prefix = 4 + Global.Length + 8 + 8 + 1 + 8;
        Assert.Equal(rejected.Payload[..prefix].ToArray(), inline.Payload[..prefix].ToArray());
        Assert.Equal(rejected.Payload[^18..].ToArray(), inline.Payload[^18..].ToArray());
        Assert.Equal(broker.Frames[1].Payload.ToArray(), broker.Frames[^2].Payload.ToArray());
    }

    [Theory]
    [InlineData(2055)]
    [InlineData(2056)]
    public async Task ShouldSurfaceTypedErrorGivenRejectedFilterWhenRegistering(ushort code)
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Error(code, 9));
        await using var client = broker.CreateClient();
        await client.ConnectAsync(deadline.Token);

        // Act
        var error = await Assert.ThrowsAsync<StreamException>(() => ReadOneAsync(client, Filter("skip"), deadline.Token));

        // Assert
        Assert.Equal((uint)code, error.DomainCode);
        Assert.Equal([MessageTypes.Connect, MessageTypes.StreamRegisterReadFilter], broker.Frames.Select(static frame => frame.MessageType));
    }

    [Fact]
    public async Task ShouldTimeOutPageGivenRegistrationBlocksRecoveryWithRetriesDisabled()
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleA));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, Error(2059, 9));
        await using var connection = new FitzConnection(new ClientConfig(broker.Url)
        {
            Timeout = TimeSpan.FromSeconds(1),
            Retry = new RetryOptions(Enabled: false),
            Heartbeat = new HeartbeatOptions(Enabled: false),
        }, () => broker, time);
        await using var stream = new Cntryl.Fitz.Domains.Stream.StreamClient(connection);
        await connection.ConnectAsync(deadline.Token);

        // Act
        var page = stream.ReadAsync(Global, 0, StreamReadMode.Replay, Options(Filter("skip")), deadline.Token)
            .FirstAsync(deadline.Token).AsTask();
        _ = await broker.NextAsync(MessageTypes.StreamRegisterReadFilter, deadline.Token);
        _ = await broker.NextAsync(MessageTypes.StreamRegisterReadFilter, deadline.Token);
        time.Advance(TimeSpan.FromSeconds(1));
        var error = await Record.ExceptionAsync(() => page.WaitAsync(Deadline));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.Single(broker.Frames, static frame => frame.MessageType == MessageTypes.StreamReadWithFilter);
    }

    [Theory]
    [InlineData(0U, false)]
    [InlineData(7U, false)]
    [InlineData(7U, true)]
    public async Task ShouldResumeFilteredReplayGivenDisconnectWhenReadingContinuation(uint capability, bool quotaRejected)
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var before = new FilterBroker(capability);
        await using var after = new FilterBroker(capability, sessionId: 2);
        var nextReadType = capability == 7 ? MessageTypes.StreamReadWithFilter : MessageTypes.StreamRead;
        var firstReadType = quotaRejected ? MessageTypes.StreamRead : nextReadType;

        if (capability == 7)
        {
            before.QueueResponse(MessageTypes.StreamRegisterReadFilter, quotaRejected ? Error(2060, 4) : Success(HandleA));
            after.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleB));
        }

        before.QueueResponse(firstReadType, StreamReplaySessionTests.Page(40, more: true, fingerprint: 77));
        after.QueueResponse(nextReadType, StreamReplaySessionTests.Page(60, more: false));
        var attempts = 0;
        await using var client = new FitzClient(new ClientConfig(before.Url)
        {
            Timeout = TimeSpan.FromSeconds(1),
            Retry = new RetryOptions(Backoff: TimeSpan.FromSeconds(10), MaxBackoff: TimeSpan.FromSeconds(10)),
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.FromMilliseconds(1)),
            TransportFactory = _ => Interlocked.Increment(ref attempts) == 1 ? before : after,
        });
        await client.ConnectAsync(deadline.Token);
        await using var pages = client.Stream.ReadAsync(Global, 0, StreamReadMode.Replay, Options(Filter("skip")), deadline.Token)
            .GetAsyncEnumerator(deadline.Token);
        Assert.True(await pages.MoveNextAsync());
        _ = await before.NextAsync(firstReadType, deadline.Token);
        _ = await before.NextAsync(firstReadType, deadline.Token);

        // Act
        var resumed = pages.MoveNextAsync().AsTask();
        before.QueueClosed();

        // Assert
        Assert.True(await resumed);
        Assert.True(pages.Current.CaughtUp);
        Assert.Equal(41UL, pages.Current.FromOffset);
        Assert.Equal(61UL, pages.Current.NextOffset);
        var wire = Assert.Single(after.Frames, frame => frame.MessageType == nextReadType).Payload;
        Assert.Equal(41UL, new BinaryBufferReader(wire[(4 + Global.Length)..]).ReadU64());
        Assert.Equal(new byte[2], wire[^2..].ToArray());
    }

    [Theory]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, false)]
    [InlineData(false, true, true)]
    public async Task ShouldClassifyReadEndGivenDelayedRegistration(bool quotaRejected, bool waitsForSlot, bool callerCancels)
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var guard = new CancellationTokenSource(Deadline);
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(guard.Token);
        await using var broker = new FilterBroker(7);
        var admissionWaiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waits = 0;
        var meter = new MeterRecorder
        {
            OnGauge = (name, value) =>
            {
                if (name == "fitz.request_gate.queued" && value == 1 && Interlocked.Increment(ref waits) == 2)
                {
                    admissionWaiting.TrySetResult();
                }
            },
        };
        await using var connection = new FitzConnection(new ClientConfig(broker.Url)
        {
            Timeout = TimeSpan.FromSeconds(1),
            MaxInFlightRequests = 1,
            Heartbeat = new HeartbeatOptions(Enabled: false),
            Observability = new FitzObservabilityOptions(Meter: meter),
        }, () => broker, time);
        await using var stream = new StreamClient(connection);
        await connection.ConnectAsync(guard.Token);
        var page = stream.ReadAsync(Global, 0, StreamReadMode.Replay, Options(Filter("skip")), caller.Token)
            .FirstAsync(caller.Token).AsTask();
        var registration = await broker.NextAsync(MessageTypes.StreamRegisterReadFilter, guard.Token);
        time.Advance(TimeSpan.FromMilliseconds(250));
        var held = waitsForSlot
            ? connection.RequestInSessionAsync(MessageTypes.QueueReserve, ReadOnlyMemory<byte>.Empty, TimeSpan.FromSeconds(5), ct: guard.Token).AsTask()
            : null;
        broker.QueueResponse(registration.MessageType, quotaRejected ? Error(2060, 4) : Success(HandleA), correlationId: registration.CorrelationId);
        var written = await broker.NextAsync(waitsForSlot ? MessageTypes.QueueReserve : MessageTypes.StreamReadWithFilter, guard.Token);

        if (waitsForSlot)
        {
            await admissionWaiting.Task.WaitAsync(guard.Token);
        }

        // Act
        if (callerCancels)
        {
            await caller.CancelAsync();
        }
        else
        {
            time.Advance(TimeSpan.FromMilliseconds(750));
        }

        var error = await Record.ExceptionAsync(() => page.WaitAsync(guard.Token));
        broker.QueueResponse(written.MessageType, [0], correlationId: written.CorrelationId);

        if (held is not null)
        {
            await held;
        }

        // Assert
        if (callerCancels)
        {
            Assert.IsAssignableFrom<OperationCanceledException>(error);
            Assert.Empty(meter.Named("fitz.request.timeout"));
        }
        else
        {
            Assert.IsType<RequestTimeoutException>(error);
            Assert.Equal(waitsForSlot, FitzRequestOutcome.WasNotSent(error));
        }

        Assert.Equal(waitsForSlot ? 0 : 1,
            broker.Frames.Count(static frame => frame.MessageType is MessageTypes.StreamRead or MessageTypes.StreamReadWithFilter));
    }

    [Fact]
    public async Task ShouldShareQuotaRetryGivenConsecutiveInlinePagesAndExpiredCooldown()
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Error(2060, 4));
        broker.QueueResponse(MessageTypes.StreamRead, StreamReplaySessionTests.Page(40, more: true));
        broker.QueueResponse(MessageTypes.StreamRead, StreamReplaySessionTests.Page(60, more: false));
        await using var connection = new FitzConnection(new ClientConfig(broker.Url)
        {
            Heartbeat = new HeartbeatOptions(Enabled: false),
        }, () => broker, time);
        await using var stream = new StreamClient(connection);
        await connection.ConnectAsync(deadline.Token);
        var exclusion = new string('x', 256 * 1024);
        var options = Options(Filter(exclusion));

        // Act
        var pages = await stream.ReadAsync(Global, 0, StreamReadMode.Replay, options, deadline.Token).ToArrayAsync(deadline.Token);
        _ = await broker.NextAsync(MessageTypes.StreamRegisterReadFilter, deadline.Token);
        time.Advance(TimeSpan.FromSeconds(30));
        var first = stream.ReadAsync(Global, 0, StreamReadMode.Replay, options, deadline.Token).FirstAsync(deadline.Token).AsTask();
        var registration = await broker.NextAsync(MessageTypes.StreamRegisterReadFilter, deadline.Token);
        var second = stream.ReadAsync(Global, 0, StreamReadMode.Replay, Options(Filter(exclusion)), deadline.Token)
            .FirstAsync(deadline.Token).AsTask();
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        broker.QueueResponse(registration.MessageType, Success(HandleA), correlationId: registration.CorrelationId);
        await Task.WhenAll(first, second);

        // Assert
        Assert.Equal([41UL, 61UL], pages.Select(static page => page.NextOffset));
        Assert.Equal([MessageTypes.Connect, MessageTypes.StreamRegisterReadFilter, MessageTypes.StreamRead,
            MessageTypes.StreamRead, MessageTypes.StreamRegisterReadFilter, MessageTypes.StreamReadWithFilter,
            MessageTypes.StreamReadWithFilter], broker.Frames.Select(static frame => frame.MessageType));
    }

    [Fact]
    public async Task ShouldEvictRejectedEntryGivenLiveRegistrationWhenCacheIsFull()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleA));
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Error(2060, 4));
        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleB));
        broker.QueueResponse(MessageTypes.StreamRead, EmptyPage);

        for (var i = 0; i < 3; i++)
        {
            broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        }

        await using var client = broker.CreateClient(capacity: 2);
        await client.ConnectAsync(deadline.Token);
        var hot = Filter("hot");
        await ReadOneAsync(client, hot, deadline.Token);
        await ReadOneAsync(client, Filter("rejected"), deadline.Token);

        // Act
        await ReadOneAsync(client, Filter("new"), deadline.Token);
        await ReadOneAsync(client, hot, deadline.Token);

        // Assert
        Assert.DoesNotContain(broker.Frames, static frame => frame.MessageType == MessageTypes.StreamReleaseReadFilter);
        Assert.Equal(3, broker.Frames.Count(static frame => frame.MessageType == MessageTypes.StreamRegisterReadFilter));
        Assert.Equal(HandleA, broker.Frames[^1].Payload.Span[^18..^2].ToArray());
    }

    [Fact]
    public async Task ShouldUseInlineReadGivenTooLittleSendBudgetForFilterRegistration()
    {
        // Arrange
        using var deadline = new CancellationTokenSource(Deadline);
        await using var broker = new FilterBroker(7);
        await using var connection = new FitzConnection(new ClientConfig(broker.Url)
        {
            MaxFrameSize = 512,
            MaxBufferedSendBytes = 3840,
        }, () => broker);
        await using var stream = new StreamClient(connection);
        await connection.ConnectAsync(deadline.Token);
        var options = Options(Filter("skip"));
        Assert.True(connection.TryReserveSendBuffer(2220, out var credit));
        broker.QueueResponse(MessageTypes.StreamRead, EmptyPage);

        // Act
        using (credit)
        {
            await stream.ReadAsync(Global, 0, StreamReadMode.Replay, options, deadline.Token).FirstAsync(deadline.Token);
        }

        broker.QueueResponse(MessageTypes.StreamRegisterReadFilter, Success(HandleA));
        broker.QueueResponse(MessageTypes.StreamReadWithFilter, EmptyPage);
        await stream.ReadAsync(Global, 0, StreamReadMode.Replay, options, deadline.Token).FirstAsync(deadline.Token);

        // Assert
        Assert.Equal([MessageTypes.Connect, MessageTypes.StreamRead, MessageTypes.StreamRegisterReadFilter,
            MessageTypes.StreamReadWithFilter], broker.Frames.Select(static frame => frame.MessageType));
    }

    static void AssertVector(Frame actual, string name)
    {
        var fixture = Path.Combine(AppContext.BaseDirectory, "Fixtures", "wire3_vectors.txt");
        var line = File.ReadLines(fixture).Single(line => line.StartsWith(name + " ", StringComparison.Ordinal));
        var expected = FrameCodec.DecodeStrict(Convert.FromHexString(line[(name.Length + 1)..]));
        Assert.Equal(expected.MessageType, actual.MessageType);
        Assert.Equal(expected.Flags, actual.Flags);
        Assert.Equal(expected.Payload.ToArray(), actual.Payload.ToArray());
    }

    static Task<StreamReadBatch> ReadOneAsync(FitzClient client, StreamFilterSet filter, CancellationToken ct) =>
        client.Stream.ReadAsync(Global, 0, StreamReadMode.Replay, Options(filter), ct).FirstAsync(ct).AsTask();

    static StreamReadOptions Options(StreamFilterSet filter) => new() { Filter = filter, BatchSize = 1, MaxBytes = 512 };

    static StreamFilterSet Filter(string value) => new() { Clauses = [Exclude(value)] };

    static StreamFilterClause Exclude(string value) => new() { Kind = StreamFilterClauseKind.NotEquals, Value = value };

    static byte[] Success(ReadOnlySpan<byte> bytes)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU8(0);
        writer.WriteLengthPrefixed(bytes);
        return writer.Build();
    }

    static byte[] Error(ushort code, byte @class)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(1);
        writer.WriteU16(code);
        writer.WriteU8(@class);
        writer.WriteU8(0);
        writer.WriteString("test broker");
        return writer.Build();
    }

    sealed class FilterBroker : TestQueuedTransport
    {
        readonly Channel<Frame> _sent = Channel.CreateUnbounded<Frame>();

        internal FilterBroker(uint capability, ulong sessionId = 1)
        {
            AutoHello = false;
            AfterSend = count =>
            {
                var frame = FrameCodec.DecodeStrict(SentFrames[count - 1]);
                _sent.Writer.TryWrite(frame);

                if (frame.MessageType == MessageTypes.Connect)
                {
                    QueueIncomingFrame(ConnectionNegotiationTests.HelloFrame(capability, sessionId));
                }
            };
        }

        internal Frame[] Frames => SentFrames.Select(static bytes => FrameCodec.DecodeStrict(bytes)).ToArray();

        internal FitzClient CreateClient(int capacity = 256) => new(new ClientConfig(Url)
        {
            MaxStreamReadFilterCacheEntries = capacity,
            TransportFactory = _ => this,
        });

        internal async Task<Frame> NextAsync(ushort type, CancellationToken ct)
        {
            while (true)
            {
                var frame = await _sent.Reader.ReadAsync(ct);

                if (frame.MessageType == type)
                {
                    return frame;
                }
            }
        }
    }
}

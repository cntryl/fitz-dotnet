using System.Text;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Stream;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Integration;

[Trait("Category", "Integration")]
public sealed class StreamReadFilterInteropTests
{
    const string Selector = "stream://**";
    static readonly string[] ExpectedBodies = ["untagged", "unknown-version", "other-event"];

    [Theory]
    [InlineData("FITZ_STREAM_FILTER_REF_TCP")]
    [InlineData("FITZ_STREAM_FILTER_REF_WS")]
    public async Task ShouldPreservePageAndCursorGivenInlineAndReferencedReadsOnOneSnapshot(string endpoint)
    {
        // Arrange
        var address = Environment.GetEnvironmentVariable(endpoint);
        Assert.SkipUnless(Uri.TryCreate(address, UriKind.Absolute, out var uri), $"Set {endpoint} to a broker with capability 7.");
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = deadline.Token;
        var timeout = TimeSpan.FromSeconds(5);
        await using var connection = new FitzConnection(new ClientConfig(uri!), () => uri!.Scheme == "tcp"
            ? new TcpTransport(uri, timeout, FitzLimits.MaxFrameSize)
            : new WebSocketTransport(uri, timeout, FitzLimits.MaxFrameSize));
        await using var stream = new StreamClient(connection);
        await connection.ConnectAsync(ct);
        Assert.True(connection.Capabilities.SupportsCapability(ServerCapabilities.StreamReadFilterReference));
        var tail = await stream.ReadAsync(Selector, 0, StreamReadMode.Replay, ct: ct).LastAsync(ct);
        var route = IntegrationFixture.CreateUniqueRoute("stream");
        var session = await stream.BeginAsync(route, ct: ct);
        await using (session)
        {
            await session.AppendAsync(0, "excluded"u8.ToArray(), discriminator: "known-v1", ct: ct);
            await session.AppendAsync(1, "untagged"u8.ToArray(), ct: ct);
            await session.AppendAsync(2, "unknown-version"u8.ToArray(), discriminator: "known-v2", ct: ct);
            await session.AppendAsync(3, "other-event"u8.ToArray(), discriminator: "other-v1", ct: ct);
            await session.CommitAsync(StreamCommitMode.Sync, ct);
        }

        var filter = new StreamFilterSet { Clauses = [new StreamFilterClause { Kind = StreamFilterClauseKind.NotEquals, Value = "known-v1" }] };
        var (encoding, credit) = StreamReadFilterEncoding.TryCreate(filter, connection, FitzLimits.MaxFrameSize - FrameCodec.MaxHeaderSize);
        using var filterCredit = credit;
        var encoded = Assert.IsType<StreamReadFilterEncoding>(encoding);
        var handle = StreamReadFilterHandle.Read(await connection.RequestAsync(
            MessageTypes.StreamRegisterReadFilter, encoded.Registration, ct));
        var offset = tail.NextOffset;
        StreamReadPage first;

        do
        {
            first = await PageAsync(connection, encoded, null, offset, null, ct);

            if (first.Items.Count == 0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(10), ct);
            }
        } while (first.Items.Count == 0);

        // Act
        var cursor = (StreamReadCursor?)null;
        var bodies = new List<string>();
        var sawFilter = false;
        var pages = 0;
        StreamReadCursor? captured = null;
        do
        {
            var inline = await PageAsync(connection, encoded, null, offset, cursor, ct);
            var referenced = await PageAsync(connection, encoded, handle, offset, cursor, ct);
            Assert.Equal(inline.Cursor, referenced.Cursor);
            Assert.Equal(inline.Items.Select(Describe), referenced.Items.Select(Describe));
            captured ??= referenced.Cursor;

            if (referenced.Cursor.HasMore)
            {
                Assert.NotNull(referenced.Cursor.CursorFingerprint);
                Assert.NotNull(referenced.Cursor.CapturedWatermark);
                Assert.Equal(captured.CapturedWatermark, referenced.Cursor.CapturedWatermark);
            }

            foreach (var item in referenced.Items.Where(item => item.Route == route))
            {
                if (item.Record is { } record)
                {
                    bodies.Add(Encoding.UTF8.GetString(record.Body.Span));
                }
                else
                {
                    sawFilter |= item.Reason == StreamFilteredReason.ServerFilter;
                }
            }

            // Advance with a continuation produced by alternating wire operations on this session.
            var accepted = pages++ % 2 == 0 ? inline : referenced;
            offset = accepted.NextOffset(StreamSelectorScope.Global, offset);
            cursor = accepted.Cursor;
        } while (cursor.HasMore);

        var sdkBodies = new List<string>();

        await foreach (var batch in stream.ReadAsync(Selector, tail.NextOffset, StreamReadMode.Replay,
            new StreamReadOptions { Filter = filter, BatchSize = 48, MaxBytes = 192 }, ct))
        {
            sdkBodies.AddRange(batch.Records.Where(record => record.Route == route).Select(static record => Encoding.UTF8.GetString(record.Body.Span)));
        }

        // Assert

        Assert.True(pages > 1);
        Assert.True(sawFilter);
        Assert.Equal(ExpectedBodies, bodies);
        Assert.Equal(bodies, sdkBodies);
    }

    static (string Route, StreamReadItemKind Kind, ulong Offset, ulong From, ulong To, StreamFilteredReason? Reason,
        ulong? Global, string? Body) Describe(StreamReadItem item) =>
        (item.Route, item.Kind, item.Offset, item.FromOffset, item.ToOffset, item.Reason,
            item.Record?.GlobalOffset, item.Record is { } record ? Encoding.UTF8.GetString(record.Body.Span) : null);

    static async Task<StreamReadPage> PageAsync(
        FitzConnection connection,
        StreamReadFilterEncoding encoding,
        StreamReadFilterHandle? handle,
        ulong offset,
        StreamReadCursor? cursor,
        CancellationToken ct
    )
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteString(Selector);
        writer.WriteU64(offset);
        writer.WriteU64(48);
        writer.WriteU8(1);
        writer.WriteU64(192);

        if (handle is { } reference)
        {
            writer.WriteU64(reference.High);
            writer.WriteU64(reference.Low);
        }
        else
        {
            writer.WriteU8(1);
            writer.WriteLengthPrefixed(encoding.Filter);
        }

        if (cursor is not null)
        {
            writer.WriteU8(1);
            writer.WriteU64(cursor.CursorFingerprint!.Value);
            writer.WriteU8(1);
            writer.WriteU64(cursor.CapturedWatermark!.Value);
        }

        var response = await connection.RequestAsync(handle.HasValue ? MessageTypes.StreamReadWithFilter : MessageTypes.StreamRead,
            writer.WrittenMemory, ct);
        return StreamWireHelpers.ReadReadPage(StreamWireHelpers.ReadOptionalPayload(response, "READ"), "READ", Selector);
    }
}

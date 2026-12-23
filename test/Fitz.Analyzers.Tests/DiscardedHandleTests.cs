using static Cntryl.Fitz.Analyzers.Tests.AnalyzerHarness;

namespace Cntryl.Fitz.Analyzers.Tests;

public sealed class DiscardedHandleTests
{
    [Theory]
    [InlineData("client.Kv.SubscribeAsync(\"kv://a/b/*\")", "subscription")]
    [InlineData("client.Queue.SubscribeAsync(\"queue://a/b/*\")", "subscription")]
    [InlineData("client.Lease.SubscribeAsync(\"lease://a/b/*\")", "subscription")]
    [InlineData("client.Notice.SubscribeAsync(\"notice://a/b/*\")", "subscription")]
    [InlineData("client.Schedule.SubscribeAsync(\"schedule://a/b/c/*\")", "subscription")]
    [InlineData("client.Stream.SubscribeAsync(\"stream://a/b/*\")", "subscription")]
    [InlineData("client.Kv.BeginAsync(\"kv://a/b/c\")", "transaction")]
    [InlineData("client.Lease.AcquireAsync(\"lease://a/b/c\", TimeSpan.FromSeconds(30))", "lease")]
    [InlineData("client.Lease.ObserveAsync(\"lease://a/b/*\")", "observer")]
    [InlineData("client.Rpc.RegisterWorkerAsync(\"rpc://a/*\", (_, _, _) => ValueTask.CompletedTask)", "registration")]
    [InlineData("client.Stream.BeginAsync(\"stream://a/b/c\")", "session")]
    public async Task ShouldReportDiscardedHandleGivenOperationThatReturnsOneWhenAnalyzing(string call, string handleName)
    {
        // Arrange
        // Act
        var diagnostics = await GetDiagnosticsAsync(Source($"await {call};"));

        // Assert
        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal(FitzDiagnostics.DiscardedHandleId, diagnostic.Id);
        Assert.Equal(handleName, diagnostic.Properties["HandleName"]);
    }

    [Theory]
    [InlineData("await client.Lease.AcquireAsync(\"lease://a/b/c\", ttl).ConfigureAwait(false);")]
    [InlineData("_ = await client.Lease.AcquireAsync(\"lease://a/b/c\", ttl).ConfigureAwait(false);")]
    [InlineData("await client.Lease.AcquireAsync(\"lease://a/b/c\", ttl).ConfigureAwait(ConfigureAwaitOptions.ForceYielding);")]
    [InlineData("await AcquireAsync().ConfigureAwait(false);")]
    public async Task ShouldReportDiscardedHandleGivenConfigureAwaitWhenAnalyzing(string statement)
    {
        // Arrange
        // Act
        var diagnostics = await GetDiagnosticsAsync(Source(statement));

        // Assert
        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal(FitzDiagnostics.DiscardedHandleId, diagnostic.Id);
        Assert.Equal("lease", diagnostic.Properties["HandleName"]);
    }

    [Fact]
    public async Task ShouldReportNothingGivenConfigureAwaitOnRetainedHandleOrPlainResultWhenAnalyzing()
    {
        // Arrange
        // Act
        var diagnostics = await GetDiagnosticsAsync(Source("""
            await using var lease = await client.Lease.AcquireAsync("lease://a/b/c", ttl).ConfigureAwait(false);
            await client.Lease.QueryAsync("lease://a/b/c").ConfigureAwait(false);
            await client.Notice.PublishAsync("notice://a/b/c", default).ConfigureAwait(false);
            """));

        // Assert
        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task ShouldKeepConfigureAwaitGivenDiscardedHandleWhenApplyingFix()
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAsync(Source(
            "await client.Lease.AcquireAsync(\"lease://a/b/c\", ttl).ConfigureAwait(false);"));

        // Assert
        Assert.Contains(
            "await using var lease = await client.Lease.AcquireAsync(\"lease://a/b/c\", ttl).ConfigureAwait(false);",
            fixedSource,
            StringComparison.Ordinal);
    }

    static string Source(string body) => $$"""
        class Consumer
        {
            static ValueTask<ILease> AcquireAsync() => throw new NotSupportedException();

            static async Task Run(FitzClient client, TimeSpan ttl)
            {
                {{body}}
            }
        }
        """;
}

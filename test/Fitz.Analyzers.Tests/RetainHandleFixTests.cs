using Microsoft.CodeAnalysis;
using static Cntryl.Fitz.Analyzers.Tests.AnalyzerHarness;

namespace Cntryl.Fitz.Analyzers.Tests;

/// <summary>
/// The harness compiles the source after every fix, so each of these also proves that the fixed
/// code builds. Layout is left to the formatter, so the assertions ignore whitespace.
/// </summary>
public sealed class RetainHandleFixTests
{
    const string Acquire = "await client.Lease.AcquireAsync(\"lease://a/b/c\", ttl)";

    [Theory]
    [InlineData("await RunAsync(async () => await client.Kv.BeginAsync(\"kv://a/b/c\"));")]
    [InlineData("await RunAsync(async () => _ = await client.Kv.BeginAsync(\"kv://a/b/c\"));")]
    [InlineData("Func<Task> begin = async () => await client.Kv.BeginAsync(\"kv://a/b/c\"); await RunAsync(begin);")]
    [InlineData("async Task BeginAsync() => await client.Kv.BeginAsync(\"kv://a/b/c\"); await RunAsync(BeginAsync);")]
    public async Task ShouldOfferNoFixGivenExpressionBodyWhenHandleIsDiscarded(string body)
    {
        // Arrange
        // Act
        var titles = await GetRetainFixTitlesAsync(Source(body));

        // Assert
        Assert.Empty(titles);
    }

    [Fact]
    public async Task ShouldLeaveOuterStatementAloneGivenExpressionBodiedLambdaWhenApplyingFixAll()
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAllAsync(Source($"""
            await RunAsync(async () => await client.Kv.BeginAsync("kv://a/b/c"));
            {Acquire};
            """));

        // Assert
        Assert.Contains(
            $"await RunAsync(async () => await client.Kv.BeginAsync(\"kv://a/b/c\")); await using var lease = {Acquire};",
            Flatten(fixedSource),
            StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("await RunAsync(async () => { ", " });")]
    [InlineData("async Task HoldAsync() { ", " } await HoldAsync();")]
    public async Task ShouldRetainInsideTheBodyGivenBlockBodiedFunctionWhenApplyingFix(string before, string after)
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAsync(Source($"{before}{Acquire};{after}"));

        // Assert
        Assert.Contains($"{before}await using var lease = {Acquire};{after}", Flatten(fixedSource), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ShouldHoldHandleForRestOfSectionGivenSwitchSectionWhenApplyingFix()
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAsync(Source($$"""
            switch (kind)
            {
                case 1:
                    Use(kind);
                    {{Acquire}};
                    await WorkAsync();
                    break;
                default:
                    break;
            }
            """));

        // Assert
        Assert.Contains(
            $"case 1: Use(kind); {{ await using var lease = {Acquire}; await WorkAsync(); break; }} default:",
            Flatten(fixedSource),
            StringComparison.Ordinal);
    }

    [Fact]
    public async Task ShouldShareOneBlockGivenTwoHandlesInSwitchSectionWhenApplyingFixAll()
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAllAsync(Source($$"""
            switch (kind)
            {
                case 1:
                    {{Acquire}};
                    {{Acquire}};
                    break;
                default:
                    {{Acquire}};
                    break;
            }
            """));

        // Assert
        var flattened = Flatten(fixedSource);
        Assert.Contains(
            $"case 1: {{ await using var lease = {Acquire}; await using var lease2 = {Acquire}; break; }}",
            flattened,
            StringComparison.Ordinal);
        Assert.Contains($"default: {{ await using var lease3 = {Acquire}; break; }}", flattened, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ShouldOfferNoFixGivenSwitchLocalSharedWithAnotherSectionWhenHandleIsDiscarded()
    {
        // Arrange
        // Act
        var titles = await GetRetainFixTitlesAsync(Source($$"""
            switch (kind)
            {
                case 1:
                    {{Acquire}};
                    var count = 1;
                    Use(count);
                    break;
                default:
                    count = 2;
                    Use(count);
                    break;
            }
            """));

        // Assert
        Assert.Empty(titles);
    }

    [Fact]
    public async Task ShouldOfferNoFixGivenGotoAcrossTheStatementWhenHandleIsDiscarded()
    {
        // Arrange
        // Act
        var titles = await GetRetainFixTitlesAsync(Source($"""
            if (enabled)
                goto done;
            {Acquire};
            done:
            await WorkAsync();
            """));

        // Assert
        Assert.Empty(titles);
    }

    [Theory]
    [InlineData("if (enabled) { var lease = 1; Use(lease); }")]
    [InlineData("foreach (var lease in new[] { 1 }) Use(lease);")]
    [InlineData("if (value is int lease) Use(lease);")]
    [InlineData("try { Use(kind); } catch (InvalidOperationException lease) { Use(lease); }")]
    public async Task ShouldPickAnotherNameGivenNestedScopeThatDeclaresItWhenApplyingFix(string following)
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAsync(Source($"{Acquire}; {following}"));

        // Assert
        Assert.Contains($"await using var lease2 = {Acquire};", Flatten(fixedSource), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("_ = " + Acquire + ";", "await using var lease = " + Acquire + ";")]
    [InlineData("_ = (" + Acquire + ");", "await using var lease = (" + Acquire + ");")]
    [InlineData("_ = " + Acquire + ".ConfigureAwait(false);", "await using var lease = " + Acquire + ".ConfigureAwait(false);")]
    [InlineData("if (enabled) _ = " + Acquire + ";", "if (enabled) { await using var lease = " + Acquire + "; }")]
    [InlineData("/* why */ _ = " + Acquire + "; /* note */", "/* why */ await using var lease = " + Acquire + "; /* note */")]
    public async Task ShouldReplaceTheDiscardGivenDiscardAssignmentWhenApplyingFix(string statement, string expected)
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAsync(Source(statement));

        // Assert
        Assert.Contains(expected, Flatten(fixedSource), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ShouldKeepOuterHandleInScopeGivenHandleDiscardedInsideItsCallbackWhenApplyingFixAll()
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAllAsync(Source($$"""
            await WorkAsync();
            await client.Rpc.RegisterWorkerAsync("rpc://a/*", async (_, _, _) =>
            {
                {{Acquire}};
            });
            await WorkAsync();
            """));

        // Assert
        Assert.Contains(
            "await WorkAsync(); await using var registration = await client.Rpc.RegisterWorkerAsync(\"rpc://a/*\", async (_, _, _) => " +
                $"{{ await using var lease = {Acquire}; }}); await WorkAsync();",
            Flatten(fixedSource),
            StringComparison.Ordinal);
    }

    [Fact]
    public async Task ShouldGiveEachHandleAUniqueNameGivenTopLevelStatementsWhenApplyingFixAll()
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAllAsync(
            $"""
            var ttl = TimeSpan.FromSeconds(30);
            await using var client = new FitzClient(new ClientConfig(new Uri("tcp://localhost:4190")));
            {Acquire};
            {Acquire};
            """,
            OutputKind.ConsoleApplication);

        // Assert
        Assert.Contains(
            $"await using var lease = {Acquire}; await using var lease2 = {Acquire};",
            Flatten(fixedSource),
            StringComparison.Ordinal);
    }

    [Fact]
    public async Task ShouldFixEveryStatementGivenMixedShapesInOneMethodWhenApplyingFixAll()
    {
        // Arrange
        // Act
        var fixedSource = await ApplyRetainFixAllAsync(Source($$"""
            await RunAsync(async () => await client.Kv.BeginAsync("kv://a/b/c"));
            await RunAsync(async () =>
            {
                {{Acquire}};
            });
            async Task HoldAsync()
            {
                _ = {{Acquire}};
            }
            await HoldAsync();
            switch (kind)
            {
                case 1:
                    {{Acquire}}.ConfigureAwait(false);
                    await WorkAsync();
                    break;
                default:
                    _ = await client.Kv.SubscribeAsync("kv://a/b/*");
                    break;
            }
            if (enabled)
                {{Acquire}};
            if (enabled)
            {
                var lease = 1;
                Use(lease);
            }
            """));

        // Assert
        var flattened = Flatten(fixedSource);
        Assert.Contains("await RunAsync(async () => await client.Kv.BeginAsync(\"kv://a/b/c\"));", flattened, StringComparison.Ordinal);
        Assert.Contains($"await using var lease2 = {Acquire};", flattened, StringComparison.Ordinal);
        Assert.Contains($"await using var lease3 = {Acquire};", flattened, StringComparison.Ordinal);
        Assert.Contains($"await using var lease4 = {Acquire}.ConfigureAwait(false);", flattened, StringComparison.Ordinal);
        Assert.Contains("await using var subscription = await client.Kv.SubscribeAsync(\"kv://a/b/*\");", flattened, StringComparison.Ordinal);
        Assert.Contains($"await using var lease5 = {Acquire};", flattened, StringComparison.Ordinal);
    }

    static string Flatten(string source) =>
        string.Join(' ', source.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));

    static string Source(string body) => $$"""
        class Consumer
        {
            static Task RunAsync(Func<Task> action) => action();

            static Task WorkAsync() => Task.CompletedTask;

            static void Use(object item) => GC.KeepAlive(item);

            static async Task Run(FitzClient client, TimeSpan ttl, bool enabled, object value, int kind)
            {
                {{body}}
            }
        }
        """;
}

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using Microsoft.CodeAnalysis;
using static Cntryl.Fitz.Analyzers.Tests.AnalyzerHarness;

namespace Cntryl.Fitz.Analyzers.Tests;

/// <summary>
/// The analyzer finds an address argument by method and parameter name, so a new method or a
/// renamed parameter would silently go unchecked. These tests compare its rules with the client
/// interfaces, and its verdicts with what a real client does with the same address.
/// </summary>
public sealed class ClientAddressParityTests
{
    static readonly string[] ClientInterfaces =
        ["IKvClient", "IQueueClient", "ILeaseClient", "INoticeClient", "IRpcClient", "IScheduleClient", "IStreamClient"];

    // Strings that are not addresses, and the DROP selectors, whose grammar is narrower than a
    // pattern's and is checked only by the client.
    static readonly string[] UncheckedParameters =
    [
        "IKvClient.DropAsync(selector)",
        "IScheduleClient.CreateAsync(cron)",
        "IScheduleClient.ListAsync(continuation)",
        "IStreamClient.DropAsync(selector)",
    ];

    static readonly AddressOperation[] AddressOperations =
    [
        new("Kv.BeginAsync({0})", "kv", (client, address) => client.Kv.BeginAsync(address)),
        new("Kv.SubscribeAsync({0})", "kv", (client, address) => client.Kv.SubscribeAsync(address)),
        new("Queue.EnqueueAsync({0}, default)", "queue", (client, address) => client.Queue.EnqueueAsync(address, default)),
        new("Queue.ReserveAsync({0}, TimeSpan.FromSeconds(1))", "queue",
            (client, address) => client.Queue.ReserveAsync(address, TimeSpan.FromSeconds(1))),
        new("Queue.SubscribeAsync({0})", "queue", (client, address) => client.Queue.SubscribeAsync(address)),
        new("Lease.AcquireAsync({0}, TimeSpan.FromSeconds(1))", "lease",
            (client, address) => client.Lease.AcquireAsync(address, TimeSpan.FromSeconds(1))),
        new("Lease.WithLeaseAsync({0}, TimeSpan.FromSeconds(1), _ => ValueTask.CompletedTask)", "lease",
            (client, address) => client.Lease.WithLeaseAsync(address, TimeSpan.FromSeconds(1), _ => ValueTask.CompletedTask)),
        new("Lease.QueryAsync({0})", "lease", (client, address) => client.Lease.QueryAsync(address)),
        new("Lease.SubscribeAsync({0})", "lease", (client, address) => client.Lease.SubscribeAsync(address)),
        new("Lease.ListAsync({0})", "lease", (client, address) => client.Lease.ListAsync(address)),
        new("Lease.ObserveAsync({0})", "lease", (client, address) => client.Lease.ObserveAsync(address)),
        new("Notice.PublishAsync({0}, default)", "notice", (client, address) => client.Notice.PublishAsync(address, default)),
        new("Notice.PublishWithAckAsync({0}, default)", "notice",
            (client, address) => client.Notice.PublishWithAckAsync(address, default)),
        new("Notice.SubscribeAsync({0})", "notice", (client, address) => client.Notice.SubscribeAsync(address)),
        new("Rpc.CallStreamingAsync({0}, default)", "rpc", CallAsync),
        new("Rpc.RegisterWorkerAsync({0}, (_, _, _) => ValueTask.CompletedTask)", "rpc",
            (client, address) => client.Rpc.RegisterWorkerAsync(address, (_, _, _) => ValueTask.CompletedTask)),
        new("Schedule.CreateAsync({0}, \"* * * * *\", ScheduleDeliveryMode.Broadcast, default)", "schedule",
            (client, address) => client.Schedule.CreateAsync(address, "* * * * *", ScheduleDeliveryMode.Broadcast, default)),
        new("Schedule.CancelAsync({0})", "schedule", (client, address) => client.Schedule.CancelAsync(address)),
        new("Schedule.ListBySelectorAsync({0})", "schedule", (client, address) => client.Schedule.ListBySelectorAsync(address)),
        new("Schedule.SubscribeAsync({0})", "schedule", (client, address) => client.Schedule.SubscribeAsync(address)),
        new("Stream.BeginAsync({0})", "stream", (client, address) => client.Stream.BeginAsync(address)),
        new("Stream.ReadAsync({0}, 0, StreamReadMode.Replay)", "stream", ReadAsync),
        new("Stream.PeekAsync({0})", "stream", (client, address) => client.Stream.PeekAsync(address)),
        new("Stream.MetadataAsync({0})", "stream", (client, address) => client.Stream.MetadataAsync(address)),
        new("Stream.SubscribeAsync({0})", "stream", (client, address) => client.Stream.SubscribeAsync(address)),
    ];

    static readonly string[] AddressTemplates =
    [
        "{s}://a",
        "{s}://a/b",
        "{s}://a/b/c",
        "{s}://a/b/c/d",
        "{s}://a/b/c/d/e",
        "{s}://**",
        "{s}://a/**",
        "{s}://a/b/*",
        "{s}://a/*/*",
        "{s}://a/*/c",
        "{s}://*/b/c",
        "{s}://a/b/c/*",
        "{s}://a/**/**",
        "{s}://a/b*/c",
        "{s}://a//c",
        "other://a/b/c",
        "",
    ];

    public static TheoryData<string> OperationCalls => [.. AddressOperations.Select(static operation => operation.Call)];

    [Fact]
    public async Task ShouldCheckEveryAddressParameterGivenClientInterfacesWhenAnalyzing()
    {
        // Arrange
        var compilation = await GetCompilationAsync("");
        var parameters = new List<string>();
        var source = new StringBuilder("static class Consumer\n{\n");

        foreach (var name in ClientInterfaces)
        {
            var client = compilation.GetTypeByMetadataName("Cntryl.Fitz." + name);
            Assert.NotNull(client);

            foreach (var method in client.GetMembers().OfType<IMethodSymbol>())
            {
                foreach (var parameter in method.Parameters.Where(static item => item.Type.SpecialType == SpecialType.System_String))
                {
                    source.Append(CallWithInvalidString(client, method, parameter, parameters.Count)).Append('\n');
                    parameters.Add($"{name}.{method.Name}({parameter.Name})");
                }
            }
        }

        source.Append("}\n");

        // Act
        var diagnostics = await GetDiagnosticsAsync(source.ToString());

        // Assert
        var reported = GetReportedAddresses(diagnostics);
        var notReported = parameters.Where((_, index) => !reported.Contains(InvalidString(index)));
        Assert.Equal<string>(UncheckedParameters, notReported.Order(StringComparer.Ordinal));
    }

    [Theory]
    [MemberData(nameof(OperationCalls))]
    public async Task ShouldAcceptWhatTheClientAcceptsGivenAddressCorpusWhenAnalyzing(string call)
    {
        // Arrange
        var operation = AddressOperations.Single(item => item.Call == call);
        var addresses = AddressTemplates
            .Select(template => template.Replace("{s}", operation.Scheme, StringComparison.Ordinal))
            .ToList();
        var rejectedByClient = new List<string>();

        foreach (var address in addresses)
        {
            if (await IsRejectedByClientAsync(operation, address))
            {
                rejectedByClient.Add(address);
            }
        }

        // Act
        var diagnostics = await GetDiagnosticsAsync(CallWithEachAddress(operation, addresses));

        // Assert
        Assert.Equal<string>(rejectedByClient.Order(StringComparer.Ordinal), GetReportedAddresses(diagnostics).Order(StringComparer.Ordinal));
        Assert.InRange(rejectedByClient.Count, 1, addresses.Count - 1);
    }

    [Theory]
    [InlineData("client.Schedule.EnumerateBySelectorAsync(\"schedule://a/b/c\")", FitzDiagnostics.InvalidPatternId)]
    [InlineData("client.Stream.MetadataAsync(\"stream://prod/a*b/c\")", FitzDiagnostics.InvalidPatternId)]
    [InlineData("client.Lease.SubscribeAsync(\"kv://a/b/c\")", FitzDiagnostics.InvalidPatternId)]
    [InlineData("client.Notice.PublishWithAckAsync(\"notice://a/b/*\", default)", FitzDiagnostics.InvalidRouteId)]
    public async Task ShouldReportTheRuleForTheOperationGivenInvalidAddressWhenAnalyzing(string call, string expectedId)
    {
        // Arrange
        // Act
        var diagnostics = await GetDiagnosticsAsync($$"""
            static class Consumer
            {
                static void Run(FitzClient client) => _ = {{call}};
            }
            """);

        // Assert
        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal(expectedId, diagnostic.Id);
    }

    /// <summary>
    /// Whether a client refuses the address itself. The client is never connected, and it validates
    /// the address before it looks at the connection, so a valid address fails for another reason.
    /// </summary>
    static async Task<bool> IsRejectedByClientAsync(AddressOperation operation, string address)
    {
        await using var client = new FitzClient(new ClientConfig(new Uri("tcp://127.0.0.1:1"))
        {
            Retry = new RetryOptions(Enabled: false),
        });
        var failure = await Record.ExceptionAsync(() => operation.Invoke(client, address));
        Assert.NotNull(failure);
        return failure is ArgumentException;
    }

    static async Task CallAsync(FitzClient client, string address)
    {
        await foreach (var _ in client.Rpc.CallStreamingAsync(address, default))
        {
        }
    }

    static async Task ReadAsync(FitzClient client, string address)
    {
        await foreach (var _ in client.Stream.ReadAsync(address, 0, StreamReadMode.Replay))
        {
        }
    }

    static List<string> GetReportedAddresses(ImmutableArray<Diagnostic> diagnostics) =>
    [
        .. diagnostics
            .Where(static item => item.Id is FitzDiagnostics.InvalidRouteId or FitzDiagnostics.InvalidPatternId)
            .Select(static item => item.GetMessage(CultureInfo.InvariantCulture).Split('\'')[1]),
    ];

    static string CallWithEachAddress(AddressOperation operation, List<string> addresses)
    {
        var calls = addresses.Select(address =>
            $"        _ = client.{operation.Call.Replace("{0}", $"\"{address}\"", StringComparison.Ordinal)};\n");
        return $$"""
            static class Consumer
            {
                static void Run(FitzClient client)
                {
            {{string.Concat(calls)}}
                }
            }
            """;
    }

    /// <summary>
    /// A method that calls <paramref name="method"/> with every argument named and typed, so the
    /// call binds to that overload whatever its signature becomes.
    /// </summary>
    static string CallWithInvalidString(INamedTypeSymbol client, IMethodSymbol method, IParameterSymbol target, int index)
    {
        var arguments = method.Parameters.Select(parameter => parameter.Name + ": " +
            (SymbolEqualityComparer.Default.Equals(parameter, target)
                ? $"\"{InvalidString(index)}\""
                : $"default({TypeName(parameter.Type)})"));
        var typeParameters = method.IsGenericMethod
            ? $"<{string.Join(", ", method.TypeParameters.Select(static item => item.Name))}>"
            : "";
        return $"    static void Call{index}{typeParameters}({TypeName(client)} client) => " +
            $"_ = client.{method.Name}{typeParameters}({string.Join(", ", arguments)});";
    }

    static string InvalidString(int index) => $"invalid {index}";

    static string TypeName(ITypeSymbol type) => type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);

    /// <summary>A client operation, as a consumer writes it and as the test calls it.</summary>
    sealed record AddressOperation(string Call, string Scheme, Func<FitzClient, string, Task> Invoke);
}

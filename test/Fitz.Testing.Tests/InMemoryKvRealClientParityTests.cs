namespace Cntryl.Fitz.Testing.Tests;

/// <summary>
/// Pins <see cref="InMemoryKvClient"/> to what the real client in Fitz.Core reports to its caller:
/// error classification, how failures are delivered, and how handles end.
/// </summary>
public sealed class InMemoryKvRealClientParityTests
{
    const string Route = "kv://tenant/app/entities";
    const string OtherRoute = "kv://tenant/app/other";

    // Used as routes and as subscription patterns.
    static readonly string[] Addresses =
    [
        Route,
        "kv://tenant/app/what?",
        "kv://tenant/a#pp/entities",
        "kv://ten?ant#/app/entities",
        "kv://tenant/app/ ",
        "kv://tenant/app/日本",
        $"kv://tenant/app/{new string('x', ushort.MaxValue)}",
        "kv://tenant/app",
        "kv://tenant/app/entities/extra",
        "kv://tenant//entities",
        "kv://tenant/app/",
        "kv://tenant/app/*",
        "kv://tenant/*/entities",
        "kv://*/*/*",
        "kv://tenant/**",
        "kv://**",
        "kv://tenant/**/**",
        "kv://tenant/app/entities/**",
        "kv://tenant/ap*p/entities",
        "kv://",
        "KV://tenant/app/entities",
        "queue://tenant/app/entities",
        "kv:/tenant/app/entities",
        "",
        " ",
        null!,
    ];

    // Classes and effects are those of docs/clients/spec/error-codes.md in the fitz repository.
    [Fact]
    public async Task ShouldClassifyBrokerErrorsLikeRealClientGivenEveryErrorTheFakeRaises()
    {
        // Arrange
        var client = new InMemoryKvClient();
        client.Seed(Route, Bytes("a"), Bytes("1"));
        await using var reader = await client.BeginAsync(Route, KvMode.ReadOnly);
        await using var writer = await client.BeginAsync(Route);
        await using var expired = await client.BeginAsync(OtherRoute);
        client.ExpireOpenTransactions(OtherRoute);
        (uint?, byte?, byte?, bool)[] expected =
        [
            (1053, 0, 0, true),
            (1055, 0, 0, false),
            (1002, 2, 0, false),
            (1054, 8, 0, false),
            (1050, 9, 0, false),
            (1053, 0, 0, true),
        ];

        // Act
        var beginConflict = await Assert.ThrowsAsync<KvException>(() => client.BeginAsync(Route));
        var keyExists = await Assert.ThrowsAsync<KvException>(() => writer.InsertAsync(Bytes("a"), Bytes("2")));
        var invalidRange = await Assert.ThrowsAsync<KvException>(() => writer.DeleteRangeAsync(Bytes("b"), Bytes("a")));
        var readOnlyWrite = await Assert.ThrowsAsync<KvException>(() => reader.PutAsync(Bytes("a"), Bytes("2")));
        var unknownTransaction = await Assert.ThrowsAsync<KvException>(() => expired.GetAsync(Bytes("a")));
        await writer.PutAsync(Bytes("a"), Bytes("2"));
        client.Seed(Route, Bytes("b"), Bytes("3"));
        var commitConflict = await Assert.ThrowsAsync<KvException>(() => writer.CommitAsync(KvDurability.Sync));
        KvException[] errors =
            [beginConflict, keyExists, invalidRange, readOnlyWrite, unknownTransaction, commitConflict];

        // Assert
        Assert.Equal(
            expected,
            errors.Select(static error =>
                (error.DomainCode, error.ErrorClass, error.ErrorEffect, Retryability.IsRetryable(error))));
    }

    [Fact]
    public async Task ShouldFaultCompletionGivenSubscriptionBufferOverflow()
    {
        // Arrange
        var client = new InMemoryKvClient(new InMemoryKvClientOptions { SubscriptionBufferCapacity = 1 });
        await using var subscription = await client.SubscribeAsync(Route);

        // Act
        client.Seed(Route, Bytes("a"), Bytes("1"));
        client.Seed(Route, Bytes("a"), Bytes("2"));

        // Assert
        Assert.True(subscription.Completion.IsFaulted);
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(() => subscription.Completion);
    }

    [Fact]
    public async Task ShouldCompleteSubscriptionGivenReset()
    {
        // Arrange
        var client = new InMemoryKvClient();
        await using var subscription = await client.SubscribeAsync(Route);

        // Act
        client.Reset();

        // Assert
        Assert.True(subscription.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldCompleteSubscriptionGivenUnsubscribe()
    {
        // Arrange
        var client = new InMemoryKvClient();
        await using var subscription = await client.SubscribeAsync(Route);
        var before = subscription.Completion.IsCompleted;

        // Act
        await subscription.UnsubscribeAsync();

        // Assert
        Assert.False(before);
        Assert.True(subscription.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldKeepNewSubscriptionGivenOldOneDisposedAfterReset()
    {
        // Arrange
        var client = new InMemoryKvClient();
        var old = await client.SubscribeAsync(Route);
        client.Reset();
        await using var current = await client.SubscribeAsync(Route);

        // Act
        await old.DisposeAsync();
        client.Seed(Route, Bytes("a"), Bytes("1"));

        // Assert
        await using var enumerator = current.GetAsyncEnumerator();
        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal(new KvNotification(Route, 1), enumerator.Current);
    }

    // src/Fitz.Core/Domains/Kv/KvTransaction.cs: a disconnect closes the handle, so an operation fails
    // locally and a rollback has nothing left to do.
    [Fact]
    public async Task ShouldCloseHandleAndAcceptRollbackGivenDisconnect()
    {
        // Arrange
        var client = new InMemoryKvClient();
        await using var transaction = await client.BeginAsync(Route);
        await transaction.PutAsync(Bytes("a"), Bytes("1"));

        // Act
        var disconnected = client.DisconnectOpenTransactions();
        client.ClearOperations();
        var get = await Record.ExceptionAsync(() => transaction.GetAsync(Bytes("a")));
        var commit = await Record.ExceptionAsync(() => transaction.CommitAsync(KvDurability.Sync));
        var rollback = await Record.ExceptionAsync(() => transaction.RollbackAsync());

        // Assert
        Assert.Equal(1, disconnected);
        AssertClosed(get);
        AssertClosed(commit);
        Assert.Null(rollback);
        Assert.Empty(client.Operations);
        Assert.Empty(client.Snapshot(Route));
        await using var next = await client.BeginAsync(Route);
        Assert.Equal(Route, next.Route);
    }

    // The broker had already forgotten this transaction, but the caller's handle was still open.
    [Fact]
    public async Task ShouldCloseHandleGivenDisconnectAfterExpiry()
    {
        // Arrange
        var client = new InMemoryKvClient();
        await using var transaction = await client.BeginAsync(Route);
        client.ExpireOpenTransactions();

        // Act
        var disconnected = client.DisconnectOpenTransactions();
        var get = await Record.ExceptionAsync(() => transaction.GetAsync(Bytes("a")));

        // Assert
        Assert.Equal(0, disconnected);
        AssertClosed(get);
    }

    [Fact]
    public async Task ShouldKeepSubscriptionAndCommittedDataGivenDisconnect()
    {
        // Arrange
        var client = new InMemoryKvClient();
        client.Seed(Route, Bytes("a"), Bytes("1"));
        await using var subscription = await client.SubscribeAsync(Route);

        // Act
        client.DisconnectOpenTransactions();
        client.Seed(Route, Bytes("b"), Bytes("2"));

        // Assert
        await using var enumerator = subscription.GetAsyncEnumerator();
        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal(2, client.Snapshot(Route).Count);
    }

    [Fact]
    public async Task ShouldReturnFaultedTaskGivenBrokerError()
    {
        // Arrange
        var client = new InMemoryKvClient();
        await using var first = await client.BeginAsync(Route);

        // Act
        var second = client.BeginAsync(Route);

        // Assert
        Assert.Equal(
            FitzErrorCodes.KvIsolationConflict,
            (await Assert.ThrowsAsync<KvException>(() => second)).DomainCode);
    }

    [Theory]
    [InlineData(KvTestOperation.Begin)]
    [InlineData(KvTestOperation.Get)]
    [InlineData(KvTestOperation.Put)]
    [InlineData(KvTestOperation.Insert)]
    [InlineData(KvTestOperation.Delete)]
    [InlineData(KvTestOperation.DeleteRange)]
    [InlineData(KvTestOperation.Scan)]
    [InlineData(KvTestOperation.Commit)]
    [InlineData(KvTestOperation.Rollback)]
    [InlineData(KvTestOperation.Subscribe)]
    [InlineData(KvTestOperation.GetBatch)]
    public async Task ShouldReturnFaultedTaskGivenInjectedFailure(KvTestOperation operation)
    {
        // Arrange
        var client = new InMemoryKvClient();
        await using var transaction = await client.BeginAsync(Route);
        client.FailNext(operation, "BACKEND_ERROR");

        // Act
        var pending = Start(client, transaction, operation);

        // Assert
        Assert.Equal("BACKEND_ERROR", (await Assert.ThrowsAsync<KvException>(() => pending)).Code);
    }

    [Fact]
    public async Task ShouldRecordOneOperationWithEveryLookupGivenBatchRead()
    {
        // Arrange
        var client = new InMemoryKvClient();
        client.Seed(Route, Bytes("a"), Bytes("1"));
        var key = Bytes("a");

        // Act
        var results = await client.GetBatchAsync([new(Route, key), new(OtherRoute, Bytes("b"))]);
        key[0] = 0;

        // Assert
        var operation = Assert.Single(client.Operations);
        Assert.Equal(KvTestOperation.GetBatch, operation.Operation);
        Assert.Equal(Route, operation.Route);
        Assert.Null(operation.TransactionId);
        Assert.Equal([Route, OtherRoute], operation.BatchRequests!.Select(static request => request.Route));
        Assert.Equal("a"u8.ToArray(), operation.BatchRequests![0].Key.ToArray());
        Assert.Equal("b"u8.ToArray(), operation.BatchRequests![1].Key.ToArray());
        Assert.IsType<KvFound>(results[0].Value);
        Assert.IsType<KvNotFound>(results[1].Value);
    }

    [Fact]
    public async Task ShouldFailOneBatchGivenFaultForAnyRouteInIt()
    {
        // Arrange
        var client = new InMemoryKvClient();
        client.FailNext(KvTestOperation.GetBatch, "BACKEND_ERROR", route: OtherRoute);
        KvGetBatchRequest[] unrelated = [new(Route, Bytes("a"))];
        KvGetBatchRequest[] matching = [new(Route, Bytes("a")), new(OtherRoute, Bytes("a"))];

        // Act
        var before = await Record.ExceptionAsync(() => client.GetBatchAsync(unrelated));
        var failed = await Record.ExceptionAsync(() => client.GetBatchAsync(matching));
        var after = await Record.ExceptionAsync(() => client.GetBatchAsync(matching));

        // Assert
        Assert.Null(before);
        Assert.Equal("BACKEND_ERROR", Assert.IsType<KvException>(failed).Code);
        Assert.Null(after);
        Assert.Equal(3, client.Operations.Count);
    }

    // src/Fitz.Core/Domains/Kv/KvClient.cs GetBatchCoreAsync: these never reach the broker.
    [Fact]
    public async Task ShouldRecordNothingGivenBatchTheRealClientDoesNotSend()
    {
        // Arrange
        var client = new InMemoryKvClient(new InMemoryKvClientOptions { MaxFrameSize = 128 });

        // Act
        var empty = await client.GetBatchAsync([]);
        var badRoute = await Record.ExceptionAsync(() => client.GetBatchAsync([new("kv://tenant/app", Bytes("a"))]));
        var tooLarge = await Record.ExceptionAsync(() => client.GetBatchAsync([new(Route, new byte[128])]));

        // Assert
        Assert.Empty(empty);
        Assert.Equal("requests", Assert.IsType<ArgumentException>(badRoute).ParamName);
        Assert.IsType<ProtocolException>(tooLarge);
        Assert.Empty(client.Operations);
    }

    [Fact]
    public async Task ShouldAcceptSameAddressesAsRealClientGivenRoutesAndPatterns()
    {
        // Arrange
        await using var real = new FitzClient(new ClientConfig(new Uri("ws://localhost:4190/ws")));
        var fake = new InMemoryKvClient();
        // The real client checks an address before the token, so an accepted one stops here, unconnected.
        var canceled = new CancellationToken(canceled: true);
        var expected = new List<string>();
        var actual = new List<string>();

        // Act
        foreach (var address in Addresses)
        {
            if (await AcceptsAsync(() => real.Kv.BeginAsync(address, KvMode.ReadOnly, canceled)))
                expected.Add($"route {address}");

            if (await AcceptsAsync(() => real.Kv.SubscribeAsync(address, canceled)))
                expected.Add($"pattern {address}");

            if (await AcceptsAsync(() => fake.BeginAsync(address, KvMode.ReadOnly)))
                actual.Add($"route {address}");

            if (await AcceptsAsync(() => fake.SubscribeAsync(address)))
                actual.Add($"pattern {address}");
        }

        // Assert
        Assert.Contains("route kv://tenant/app/what?", expected);
        Assert.Equal(expected, actual);
    }

    [Fact]
    public async Task ShouldDeliverNotificationGivenPatternWithReservedCharacters()
    {
        // Arrange
        const string reserved = "kv://tenant/app/what?";
        var client = new InMemoryKvClient();
        await using var subscription = await client.SubscribeAsync("kv://tenant/**/what?");

        // Act
        client.Seed(reserved, Bytes("a"), Bytes("1"));

        // Assert
        await using var enumerator = subscription.GetAsyncEnumerator();
        Assert.True(await enumerator.MoveNextAsync());
        Assert.Equal(reserved, enumerator.Current.Route);
    }

    static Task Start(InMemoryKvClient client, IKvTransaction transaction, KvTestOperation operation) => operation switch
    {
        KvTestOperation.Begin => client.BeginAsync(OtherRoute),
        KvTestOperation.Get => transaction.GetAsync(Bytes("a")),
        KvTestOperation.Put => transaction.PutAsync(Bytes("a"), Bytes("1")),
        KvTestOperation.Insert => transaction.InsertAsync(Bytes("a"), Bytes("1")),
        KvTestOperation.Delete => transaction.DeleteAsync(Bytes("a")),
        KvTestOperation.DeleteRange => transaction.DeleteRangeAsync(Bytes("a"), Bytes("b")),
        KvTestOperation.Scan => transaction.ScanAsync(new KvScanQuery()),
        KvTestOperation.Commit => transaction.CommitAsync(KvDurability.Sync),
        KvTestOperation.Rollback => transaction.RollbackAsync(),
        KvTestOperation.Subscribe => client.SubscribeAsync(Route),
        KvTestOperation.GetBatch => client.GetBatchAsync([new(Route, Bytes("a"))]),
        _ => throw new ArgumentOutOfRangeException(nameof(operation)),
    };

    // Both clients reject an address with an ArgumentException; anything later means it was accepted.
    static async Task<bool> AcceptsAsync(Func<Task> call) =>
        await Record.ExceptionAsync(call) is not ArgumentException;

    static void AssertClosed(Exception? error)
    {
        var closed = Assert.IsType<KvException>(error);
        Assert.Equal("TX_CLOSED", closed.Code);
        Assert.Null(closed.DomainCode);
    }

    static byte[] Bytes(string value) => System.Text.Encoding.UTF8.GetBytes(value);
}

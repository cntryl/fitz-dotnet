using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Cntryl.Keys;

namespace Cntryl.Fitz.Extensions;

/// <summary>
/// A bounded, index-backed KV directory. Primary records have stable keys; independently versioned
/// covering indexes provide ordered queries without materializing or sorting the directory.
/// </summary>
/// <typeparam name="T">Stored entity type.</typeparam>
/// <typeparam name="TKey">Strongly typed entity identity.</typeparam>
/// <remarks>
/// <para>
/// Every write helper maintains the primary record and every configured index generation inside the
/// caller's transaction, so commit the transaction to publish them together. Index rows store a full
/// copy of the entity (they are covering), which is what lets a query read one range and nothing else.
/// </para>
/// <para>
/// Cursors are base64 strings that carry a version byte, a 16-byte fingerprint of the route, directory,
/// index and query shape, and the last key returned. The fingerprint exists to catch accidental misuse,
/// such as replaying a cursor against a different route, index, direction or prefix. It is an unkeyed
/// hash: cursors are integrity-checked for accidental misuse, not authenticated, and a caller who can
/// construct one can only position a scan within data they are already allowed to query.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// // Entity, identity, and a source-generated JSON context (no reflection, trim and AOT safe).
/// public sealed record Team(Guid Id, string Name, int Rank);
///
/// [JsonSerializable(typeof(Team))]
/// public sealed partial class TeamJson : JsonSerializerContext;
///
/// // One covering index: teams ordered by rank, then name. Bump the generation to migrate it.
/// var byRank = new KvDirectoryIndex&lt;Team&gt;(
///     "by_rank", 1, static team => [team.Rank, team.Name]);
///
/// // Either construct directly ...
/// var teams = new KvDirectory&lt;Team, Guid&gt;(
///     "teams",                          // stable directory name, part of every key
///     TeamJson.Default.Team,            // source-generated JsonTypeInfo
///     static team => team.Id,           // entity -> identity
///     static id => [id],                // identity -> key parts (at least one)
///     [byRank]);                        // every index generation you maintain
///
/// // ... or use the builder, which calls the same constructor.
/// var sameTeams = KvDirectory
///     .Define("teams", TeamJson.Default.Team, static (Team team) => team.Id, static (Guid id) => [id])
///     .WithIndex(byRank)
///     .Build();
///
/// await using var tx = await client.BeginAsync("kv://acme/app/teams", KvMode.ReadWrite);
/// await teams.InsertAsync(tx, new Team(Guid.NewGuid(), "Falcons", 3));
/// await tx.CommitAsync(KvDurability.Sync);
///
/// var page = await teams.QueryAsync(client, "kv://acme/app/teams", byRank.Query().Take(20));
/// </code>
/// </example>
public sealed class KvDirectory<T, TKey>
{
    const byte CursorVersion = 1;
    const int FingerprintLength = 16;
    const int CursorHeaderLength = sizeof(byte) + FingerprintLength + sizeof(int);
    readonly string _name;
    readonly JsonTypeInfo<T> _valueTypeInfo;
    readonly Func<T, TKey> _identity;
    readonly Func<TKey, LexKeyPart[]> _identityKey;
    readonly KvDirectoryIndex<T>[] _indexes;
    readonly KvDirectoryOptions _options;

    /// <summary>Creates an immutable directory schema.</summary>
    /// <param name="name">Stable directory name. It is part of every key, so renaming it orphans existing data.</param>
    /// <param name="valueTypeInfo">Source-generated JSON metadata used to store and read entities.</param>
    /// <param name="identity">Selects an entity's identity.</param>
    /// <param name="identityKey">Maps an identity to its ordered key parts; must return at least one part.</param>
    /// <param name="indexes">Every index generation that writes must maintain.</param>
    /// <param name="options">Resource bounds; defaults are used when omitted.</param>
    /// <remarks>See the type remarks for a complete example, including the <see cref="KvDirectory.Define"/> builder.</remarks>
    public KvDirectory(
        string name,
        JsonTypeInfo<T> valueTypeInfo,
        Func<T, TKey> identity,
        Func<TKey, LexKeyPart[]> identityKey,
        IReadOnlyList<KvDirectoryIndex<T>> indexes,
        KvDirectoryOptions? options = null
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(valueTypeInfo);
        ArgumentNullException.ThrowIfNull(identity);
        ArgumentNullException.ThrowIfNull(identityKey);
        ArgumentNullException.ThrowIfNull(indexes);
        _options = options ?? new KvDirectoryOptions();

        if (_options.MaximumPageSize <= 0 || _options.MaximumPageSize == int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(options), "MaximumPageSize must be between 1 and Int32.MaxValue - 1.");

        if (_options.DefaultPageSize <= 0 || _options.DefaultPageSize > _options.MaximumPageSize)
            throw new ArgumentOutOfRangeException(nameof(options), "DefaultPageSize must be within MaximumPageSize.");

        if (_options.MaximumCursorBytes < CursorHeaderLength)
            throw new ArgumentOutOfRangeException(nameof(options), "MaximumCursorBytes is too small.");

        if (_options.MaximumSerializedValueBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "MaximumSerializedValueBytes must be positive.");

        if (_options.MaximumIndexGenerations < 0 || indexes.Count > _options.MaximumIndexGenerations)
            throw new ArgumentOutOfRangeException(nameof(indexes), "The schema exceeds MaximumIndexGenerations.");

        if (_options.MaximumIndexEntriesPerEntity <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "MaximumIndexEntriesPerEntity must be positive.");

        if (indexes.Any(static index => index is null))
            throw new ArgumentException("An index cannot be null.", nameof(indexes));

        var duplicate = indexes.GroupBy(static index => (index.Name, index.Generation))
            .FirstOrDefault(static group => group.Count() > 1);

        if (duplicate is not null)
        {
            throw new ArgumentException(
                $"Index '{duplicate.Key.Name}' generation {duplicate.Key.Generation} is duplicated.", nameof(indexes));
        }

        _name = name;
        _valueTypeInfo = valueTypeInfo;
        _identity = identity;
        _identityKey = identityKey;
        _indexes = [.. indexes];
    }

    /// <summary>Inserts a new primary record and every configured index generation without reading first.</summary>
    public async ValueTask InsertAsync(IKvTransaction transaction, T value, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(value);
        await InsertEncodedAsync(transaction, Encode(value), ct).ConfigureAwait(false);
    }

    static async ValueTask InsertEncodedAsync(IKvTransaction transaction, EncodedEntity value, CancellationToken ct)
    {
        await transaction.InsertAsync(value.Key, value.Bytes, ct).ConfigureAwait(false);
        await PutIndexesAsync(transaction, value.Indexes, value.Bytes, ct).ConfigureAwait(false);
    }

    /// <summary>Replaces a known previous value without reading, maintaining every configured index.</summary>
    /// <param name="transaction">The caller-owned read-write transaction.</param>
    /// <param name="previous">
    /// The value currently stored, exactly as it was last written. It is trusted and never verified.
    /// </param>
    /// <param name="current">The replacement. It must have the same identity as <paramref name="previous"/>.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <remarks>
    /// <b>Hazard.</b> The index rows to remove are derived from <paramref name="previous"/>, not read
    /// from the store. If <paramref name="previous"/> differs from what is stored (a stale copy, a value
    /// edited in memory, or one read before a concurrent change), the real rows are not deleted and
    /// orphaned index rows remain; queries then return the stale entity from those rows until the
    /// directory is rebuilt. Use <see cref="UpsertAsync(IKvTransaction, T, CancellationToken)"/> when you
    /// cannot guarantee <paramref name="previous"/>.
    /// </remarks>
    public async ValueTask ReplaceAsync(
        IKvTransaction transaction,
        T previous,
        T current,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(previous);
        ArgumentNullException.ThrowIfNull(current);
        await ReplaceEncodedAsync(transaction, previous, Encode(current), ct).ConfigureAwait(false);
    }

    async ValueTask ReplaceEncodedAsync(
        IKvTransaction transaction,
        T previous,
        EncodedEntity current,
        CancellationToken ct
    )
    {
        // Compare what is stored: an identity type such as byte[] has no value equality of its own.
        if (!PrimaryKey(_identity(previous)).Span.SequenceEqual(current.Key.Span))
            throw new ArgumentException("A replacement cannot change the entity identity.", nameof(current));

        // Every current row is written again because it holds the entity, so only a key that is gone
        // needs a delete. The comparison spans all indexes: a delete can never remove a current row.
        var removed = IndexKeys(previous).SelectMany(static keys => keys)
            .Except(current.Indexes.SelectMany(static keys => keys));

        foreach (var key in removed)
            await transaction.DeleteAsync(key.AsMemory(), ct).ConfigureAwait(false);

        await transaction.PutAsync(current.Key, current.Bytes, ct).ConfigureAwait(false);
        await PutIndexesAsync(transaction, current.Indexes, current.Bytes, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Conveniently inserts or replaces a value. This performs one primary-record read; use
    /// <see cref="InsertAsync"/> or <see cref="ReplaceAsync"/> when the caller knows the prior state.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The stored entry no longer deserializes with this directory's schema. Use
    /// <see cref="UpsertAsync(IKvTransaction, T, Func{ReadOnlyMemory{byte}, T}, CancellationToken)"/> to
    /// supply a reader for the old shape.
    /// </exception>
    public ValueTask UpsertAsync(IKvTransaction transaction, T value, CancellationToken ct = default) =>
        UpsertCoreAsync(transaction, value, null, ct);

    /// <summary>
    /// Inserts or replaces a value, reading the previous entry with a caller-supplied function. Use this
    /// to repair or migrate entries whose stored JSON no longer deserializes with the current schema:
    /// the function receives the stored bytes and returns the old value as <typeparamref name="T"/> so
    /// its index rows can be removed.
    /// </summary>
    /// <param name="transaction">The caller-owned read-write transaction.</param>
    /// <param name="value">The value to store.</param>
    /// <param name="readStored">Converts the stored bytes to the previously indexed value.</param>
    /// <param name="ct">Cancellation token.</param>
    public ValueTask UpsertAsync(
        IKvTransaction transaction,
        T value,
        Func<ReadOnlyMemory<byte>, T> readStored,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(readStored);
        return UpsertCoreAsync(transaction, value, readStored, ct);
    }

    async ValueTask UpsertCoreAsync(
        IKvTransaction transaction,
        T value,
        Func<ReadOnlyMemory<byte>, T>? readStored,
        CancellationToken ct
    )
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(value);
        // Encoded before the read, so a value that cannot be written sends nothing.
        var current = Encode(value);
        var existing = await transaction.GetAsync(current.Key, ct).ConfigureAwait(false);

        if (existing is KvFound { Value: var stored })
            await ReplaceEncodedAsync(transaction, ReadStored(stored, readStored), current, ct).ConfigureAwait(false);
        else
            await InsertEncodedAsync(transaction, current, ct).ConfigureAwait(false);
    }

    /// <summary>Deletes a known value and all its configured index rows without reading first.</summary>
    /// <remarks>
    /// The index rows to remove are derived from <paramref name="value"/>, so it must match what is
    /// stored; see the hazard described on <see cref="ReplaceAsync"/>.
    /// </remarks>
    public async ValueTask DeleteAsync(IKvTransaction transaction, T value, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(value);
        var indexes = IndexKeys(value);
        await DeleteIndexesAsync(transaction, indexes, ct).ConfigureAwait(false);
        await transaction.DeleteAsync(PrimaryKey(_identity(value)), ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Conveniently deletes by identity, performing one read to discover old index keys. This is a
    /// different operation from <see cref="DeleteAsync(IKvTransaction, T, CancellationToken)"/> and has its
    /// own name so that a directory whose entity and identity are the same type is not ambiguous.
    /// </summary>
    /// <param name="transaction">The caller-owned read-write transaction.</param>
    /// <param name="identity">The identity of the entity to delete. Nothing happens if it is absent.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="InvalidOperationException">
    /// The stored entry no longer deserializes with this directory's schema (typically after an
    /// incompatible change to <typeparamref name="T"/>). Recover with
    /// <see cref="DeleteByIdAsync(IKvTransaction, TKey, Func{ReadOnlyMemory{byte}, T}, CancellationToken)"/>.
    /// </exception>
    public ValueTask DeleteByIdAsync(IKvTransaction transaction, TKey identity, CancellationToken ct = default) =>
        DeleteByIdCoreAsync(transaction, identity, null, ct);

    /// <summary>
    /// Deletes by identity, reading the stored entry with a caller-supplied function so that entries
    /// whose JSON no longer deserializes with the current schema can still be removed together with
    /// their index rows.
    /// </summary>
    /// <param name="transaction">The caller-owned read-write transaction.</param>
    /// <param name="identity">The identity of the entity to delete. Nothing happens if it is absent.</param>
    /// <param name="readStored">Converts the stored bytes to the value that was indexed.</param>
    /// <param name="ct">Cancellation token.</param>
    public ValueTask DeleteByIdAsync(
        IKvTransaction transaction,
        TKey identity,
        Func<ReadOnlyMemory<byte>, T> readStored,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(readStored);
        return DeleteByIdCoreAsync(transaction, identity, readStored, ct);
    }

    async ValueTask DeleteByIdCoreAsync(
        IKvTransaction transaction,
        TKey identity,
        Func<ReadOnlyMemory<byte>, T>? readStored,
        CancellationToken ct
    )
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var existing = await transaction.GetAsync(PrimaryKey(identity), ct).ConfigureAwait(false);

        if (existing is KvFound { Value: var stored })
            await DeleteAsync(transaction, ReadStored(stored, readStored), ct).ConfigureAwait(false);
    }

    /// <summary>Reads one primary record through a caller-owned transaction.</summary>
    public async ValueTask<T?> GetAsync(IKvTransaction transaction, TKey identity, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var result = await transaction.GetAsync(PrimaryKey(identity), ct).ConfigureAwait(false);
        return result is KvFound { Value: var stored } ? Deserialize(stored) : default;
    }

    /// <summary>
    /// Reads one primary record. This is one request when the broker supports batch reads, and a short
    /// read-only transaction when it does not.
    /// </summary>
    public async ValueTask<T?> GetAsync(
        IKvClient client,
        string route,
        TKey identity,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrWhiteSpace(route);
        KvGetBatchRequest[] requests = [new(route, PrimaryKey(identity))];
        var results = await client.GetBatchAsync(requests, ct).ConfigureAwait(false);
        return results[0] is KvFound { Value: var stored } ? Deserialize(stored) : default;
    }

    /// <summary>
    /// Executes one bounded keyset query against a configured covering index through a caller-owned
    /// transaction. A read-write transaction sees its own staged writes. Cursors are bound to
    /// <see cref="IKvTransaction.Route"/>, so a cursor issued for one route is rejected on another.
    /// </summary>
    /// <exception cref="KvDirectoryQueryException">The query, limit, or cursor is invalid for this directory.</exception>
    public async ValueTask<KvDirectoryPage<T>> QueryAsync(
        IKvTransaction transaction,
        KvDirectoryQuery<T> query,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(query);
        var plan = Plan(transaction.Route, query);
        return await ExecuteAsync(transaction, plan, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes one bounded keyset query against a configured covering index in a short read-only
    /// transaction. The query and cursor are validated before the transaction is opened.
    /// </summary>
    public async ValueTask<KvDirectoryPage<T>> QueryAsync(
        IKvClient client,
        string route,
        KvDirectoryQuery<T> query,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrWhiteSpace(route);
        ArgumentNullException.ThrowIfNull(query);
        var plan = Plan(route, query);
        var transaction = await client.BeginAsync(route, KvMode.ReadOnly, ct).ConfigureAwait(false);
        await using (transaction.ConfigureAwait(false))
        {
            return await ExecuteAsync(transaction, plan, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Reads one bounded page in primary-key order through a caller-owned transaction. A read-write
    /// transaction sees its own staged writes. Cursors are bound to <see cref="IKvTransaction.Route"/>
    /// and this directory's primary rows, so a cursor issued for another route or query is rejected.
    /// </summary>
    /// <param name="transaction">The caller-owned transaction used for the scan.</param>
    /// <param name="limit">The maximum number of primary records to return.</param>
    /// <param name="cursor">An opaque continuation cursor from a previous primary page.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>Primary records in ascending key order and a cursor for the next page, if any.</returns>
    /// <exception cref="KvDirectoryQueryException">The limit or cursor is invalid for this directory.</exception>
    public async ValueTask<KvDirectoryPage<T>> QueryPrimaryAsync(
        IKvTransaction transaction,
        int limit,
        string? cursor = null,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var plan = PlanPrimary(transaction.Route, limit, cursor);
        return await ExecuteAsync(transaction, plan, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads one bounded page in primary-key order through a short read-only transaction. The limit
    /// and cursor are validated before the transaction is opened.
    /// </summary>
    /// <param name="client">The KV client used to open the read-only transaction.</param>
    /// <param name="route">The exact KV route containing the directory.</param>
    /// <param name="limit">The maximum number of primary records to return.</param>
    /// <param name="cursor">An opaque continuation cursor from a previous primary page.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>Primary records in ascending key order and a cursor for the next page, if any.</returns>
    public async ValueTask<KvDirectoryPage<T>> QueryPrimaryAsync(
        IKvClient client,
        string route,
        int limit,
        string? cursor = null,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrWhiteSpace(route);
        var plan = PlanPrimary(route, limit, cursor);
        var transaction = await client.BeginAsync(route, KvMode.ReadOnly, ct).ConfigureAwait(false);
        await using (transaction.ConfigureAwait(false))
        {
            return await ExecuteAsync(transaction, plan, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Backfills one configured index generation from stable primary records in a committed,
    /// resumable batch. Deploy the upgraded schema first so ordinary writes dual-write old and new generations.
    /// </summary>
    /// <remarks>
    /// This method deliberately has an <see cref="IKvClient"/> overload only and no
    /// <see cref="IKvTransaction"/> overload. Each call opens its own read-write transaction,
    /// indexes one bounded batch, and commits it, because a backfill is a loop of independently
    /// committed, resumable batches. A transaction overload would either commit the caller's
    /// transaction (surprising, and a read-write transaction holds the route's exclusive write lock
    /// on the broker) or leave a whole-directory write set in one transaction (unbounded). Call it
    /// repeatedly, passing <see cref="KvDirectoryBackfillPage.NextCursor"/> back, until it is
    /// <see langword="null"/>. Each batch holds the route's write lock only for its own duration, so
    /// concurrent writers can proceed between batches and dual-write both generations.
    /// </remarks>
    public async ValueTask<KvDirectoryBackfillPage> BackfillAsync(
        IKvClient client,
        string route,
        KvDirectoryIndex<T> index,
        int limit,
        KvDurability durability,
        string? cursor = null,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrWhiteSpace(route);
        ArgumentNullException.ThrowIfNull(index);
        index = Resolve(index, nameof(index));
        ValidateLimit(limit, nameof(limit));
        var primaryPrefix = PrimaryPrefix();
        var rangeStart = LexKey.EncodeFirst(primaryPrefix).AsMemory();
        var rangeEnd = LexKey.EncodeLast(primaryPrefix).AsMemory();
        var fingerprint = Fingerprint(route, index, false, [], "backfill");
        var cursorKey = DecodeCursor(cursor, fingerprint, nameof(cursor));
        ValidateCursorRange(cursorKey, rangeStart, rangeEnd, nameof(cursor));
        var scan = new KvScanQuery(
            cursorKey is null ? rangeStart : After(cursorKey.Value.Span), rangeEnd, (uint)(limit + 1));
        var transaction = await client.BeginAsync(route, KvMode.ReadWrite, ct).ConfigureAwait(false);
        await using (transaction.ConfigureAwait(false))
        {
            var records = new List<KvPair>(limit + 1);

            await foreach (var pair in transaction.ScanAllAsync(scan, ct).ConfigureAwait(false))
            {
                records.Add(pair);

                if (records.Count > limit)
                    break;
            }

            var processed = records.Take(limit).ToArray();
            // Built before the commit: a caller without the cursor could not continue after this page.
            var next = records.Count > limit ? EncodeCursor(fingerprint, processed[^1].Key) : null;

            foreach (var record in processed)
            {
                var value = Deserialize(record.Value);

                foreach (var key in IndexKeys(index, value))
                {
                    EnsureFitsCursor(key.AsMemory(), index);
                    await transaction.PutAsync(key.AsMemory(), record.Value, ct).ConfigureAwait(false);
                }
            }

            await transaction.CommitAsync(durability, ct).ConfigureAwait(false);
            return new KvDirectoryBackfillPage(processed.Length, next);
        }
    }

    /// <summary>
    /// Deletes every row for an obsolete index generation in one transactional range mutation.
    /// Call only after readers and writers have cut over to a newer generation.
    /// </summary>
    public ValueTask DeleteIndexGenerationAsync(
        IKvTransaction transaction,
        KvDirectoryIndex<T> index,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(index);
        var prefix = IndexPrefix(index, []);
        return new ValueTask(transaction.DeleteRangeAsync(
            LexKey.EncodeFirst(prefix).AsMemory(), LexKey.EncodeLast(prefix).AsMemory(), ct));
    }

    KvDirectoryIndex<T> Resolve(KvDirectoryIndex<T> requested, string paramName) =>
        _indexes.FirstOrDefault(index =>
            string.Equals(index.Name, requested.Name, StringComparison.Ordinal) &&
            index.Generation == requested.Generation)
        ?? throw new KvDirectoryQueryException(KvDirectoryQueryError.UnsupportedIndex,
            $"Index '{requested.Name}' generation {requested.Generation} is not configured.", paramName);

    void ValidateLimit(int limit, string paramName)
    {
        if (limit <= 0 || limit > _options.MaximumPageSize)
        {
            throw new KvDirectoryQueryException(KvDirectoryQueryError.InvalidLimit,
                $"The limit must be between 1 and {_options.MaximumPageSize}.", paramName);
        }
    }

    static async ValueTask PutIndexesAsync(
        IKvTransaction transaction,
        IReadOnlyList<LexKey[]> indexes,
        ReadOnlyMemory<byte> bytes,
        CancellationToken ct
    )
    {
        foreach (var index in indexes)
        {
            foreach (var key in index)
                await transaction.PutAsync(key.AsMemory(), bytes, ct).ConfigureAwait(false);
        }
    }

    static async ValueTask DeleteIndexesAsync(
        IKvTransaction transaction,
        IReadOnlyList<LexKey[]> indexes,
        CancellationToken ct
    )
    {
        foreach (var index in indexes)
        {
            foreach (var key in index)
                await transaction.DeleteAsync(key.AsMemory(), ct).ConfigureAwait(false);
        }
    }

    // Everything a write stores for one entity, worked out and checked before anything is sent.
    readonly record struct EncodedEntity(ReadOnlyMemory<byte> Key, byte[] Bytes, LexKey[][] Indexes);

    EncodedEntity Encode(T value)
    {
        var bytes = Serialize(value);
        var key = PrimaryKey(_identity(value));
        var indexes = IndexKeys(value);
        EnsureFitsCursor(key);

        for (var position = 0; position < _indexes.Length; position++)
        {
            foreach (var indexKey in indexes[position])
                EnsureFitsCursor(indexKey.AsMemory(), _indexes[position]);
        }

        return new EncodedEntity(key, bytes, indexes);
    }

    // Any row can be the last one of a page, and its key then becomes the cursor. Only writes check this,
    // so rows that are already stored with a longer key can still be read and deleted.
    void EnsureFitsCursor(ReadOnlyMemory<byte> key, KvDirectoryIndex<T>? index = null)
    {
        var maximum = _options.MaximumCursorBytes - CursorHeaderLength;

        if (key.Length <= maximum)
            return;

        var row = index is null ? "primary key" : $"key for index '{index.Name}'";
        throw new InvalidOperationException(
            $"The {row} is {key.Length} bytes long, but a page can only continue after a key of at most {maximum} " +
            $"bytes. Shorten the key or raise {nameof(KvDirectoryOptions)}.{nameof(KvDirectoryOptions.MaximumCursorBytes)}.");
    }

    ReadOnlyMemory<byte> PrimaryKey(TKey identity) =>
        LexKey.EncodeComposite(Combine(PrimaryPrefix(), IdentityParts(identity))).AsMemory();

    LexKeyPart[] PrimaryPrefix() => [_name, "record"];

    LexKey[][] IndexKeys(T value)
    {
        var result = new LexKey[_indexes.Length][];

        for (var position = 0; position < _indexes.Length; position++)
            result[position] = IndexKeys(_indexes[position], value);

        return result;
    }

    LexKey[] IndexKeys(KvDirectoryIndex<T> index, T value)
    {
        var selected = index.Select(value);

        if (selected.Count > _options.MaximumIndexEntriesPerEntity)
        {
            throw new InvalidOperationException(
                $"Index '{index.Name}' exceeds MaximumIndexEntriesPerEntity.");
        }

        var identity = IdentityParts(_identity(value));
        var result = new LexKey[selected.Count];

        for (var position = 0; position < selected.Count; position++)
        {
            var key = selected[position]
                ?? throw new InvalidOperationException($"Index '{index.Name}' returned a null key.");
            result[position] = LexKey.EncodeComposite(Combine(IndexPrefix(index, key), identity));
        }

        return result;
    }

    LexKeyPart[] IndexPrefix(KvDirectoryIndex<T> index, LexKeyPart[] suffix) =>
        Combine([_name, "index", index.Name, index.Generation], suffix);

    LexKeyPart[] IdentityParts(TKey identity)
    {
        var parts = _identityKey(identity)
            ?? throw new InvalidOperationException("The identity selector returned a null key.");

        if (parts.Length == 0)
            throw new InvalidOperationException("The identity selector must return at least one part.");

        return parts;
    }

    static LexKeyPart[] Combine(LexKeyPart[] first, LexKeyPart[] second)
    {
        var result = new LexKeyPart[first.Length + second.Length];
        first.CopyTo(result, 0);
        second.CopyTo(result, first.Length);
        return result;
    }

    byte[] Serialize(T value)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(value, _valueTypeInfo);

        if (bytes.Length > _options.MaximumSerializedValueBytes)
        {
            throw new InvalidOperationException(
                $"The serialized directory value exceeds {_options.MaximumSerializedValueBytes} bytes.");
        }

        return bytes;
    }

    T Deserialize(ReadOnlyMemory<byte> value) =>
        JsonSerializer.Deserialize(value.Span, _valueTypeInfo)
        ?? throw new InvalidOperationException("The stored directory entry could not be deserialized.");

    // Reads the entry a mutation is about to replace or delete. A schema change can leave rows that
    // no longer deserialize; say so and name the recovery overloads instead of leaking a JsonException.
    T ReadStored(ReadOnlyMemory<byte> value, Func<ReadOnlyMemory<byte>, T>? readStored)
    {
        if (readStored is not null)
        {
            return readStored(value) ?? throw new InvalidOperationException(
                "The stored-entry reader returned null.");
        }

        try
        {
            return Deserialize(value);
        }
        catch (JsonException error)
        {
            throw new InvalidOperationException(
                "The stored directory entry no longer deserializes with the current schema, so its index rows " +
                "cannot be derived. Use the UpsertAsync or DeleteByIdAsync overload that takes a stored-entry " +
                "reader to repair it.",
                error);
        }
    }

    QueryPlan Plan(string route, KvDirectoryQuery<T> query)
    {
        var index = Resolve(query.Index, nameof(query));
        var limit = query.Limit ?? _options.DefaultPageSize;
        ValidateLimit(limit, nameof(query));
        var prefix = IndexPrefix(index, query.Prefix);
        var rangeStart = LexKey.EncodeFirst(prefix).AsMemory();
        var rangeEnd = WholePartEnd(rangeStart.Span);
        var fingerprint = Fingerprint(route, index, query.IsDescending, query.Prefix, "query");
        var cursorKey = DecodeCursor(query.Cursor, fingerprint, nameof(query));
        ValidateCursorRange(cursorKey, rangeStart, rangeEnd, nameof(query));
        // Reverse bounds are directional: StartKey is the upper bound and EndKey the exclusive lower
        // bound. Neither the range end nor a cursor, which is the last key returned, may come back, so
        // start strictly below them. The prefix without its separator is the key just below rangeStart.
        var scan = query.IsDescending
            ? new KvScanQuery(
                cursorKey ?? rangeEnd, LexKey.EncodeComposite(prefix).AsMemory(), (uint)(limit + 1), Reverse: true,
                StartExclusive: true)
            : new KvScanQuery(cursorKey is null ? rangeStart : After(cursorKey.Value.Span), rangeEnd,
                (uint)(limit + 1));
        return new QueryPlan(scan, fingerprint, limit);
    }

    QueryPlan PlanPrimary(string route, int limit, string? cursor)
    {
        ValidateLimit(limit, nameof(limit));
        var primaryPrefix = PrimaryPrefix();
        var rangeStart = LexKey.EncodeFirst(primaryPrefix).AsMemory();
        var rangeEnd = LexKey.EncodeLast(primaryPrefix).AsMemory();
        var fingerprint = PrimaryFingerprint(route);
        var cursorKey = DecodeCursor(cursor, fingerprint, nameof(cursor));
        ValidateCursorRange(cursorKey, rangeStart, rangeEnd, nameof(cursor));
        var scan = new KvScanQuery(
            cursorKey is null ? rangeStart : After(cursorKey.Value.Span), rangeEnd, (uint)(limit + 1));
        return new QueryPlan(scan, fingerprint, limit);
    }

    async ValueTask<KvDirectoryPage<T>> ExecuteAsync(IKvTransaction transaction, QueryPlan plan, CancellationToken ct)
    {
        var matches = new List<KvPair>(plan.Limit + 1);

        await foreach (var pair in transaction.ScanAllAsync(plan.Scan, ct).ConfigureAwait(false))
        {
            matches.Add(pair);

            if (matches.Count > plan.Limit)
                break;
        }

        var hasMore = matches.Count > plan.Limit;
        var returned = matches.Take(plan.Limit).ToArray();
        var items = returned.Select(pair => Deserialize(pair.Value)).ToArray();
        var next = hasMore ? EncodeCursor(plan.Fingerprint, returned[^1].Key) : null;
        return new KvDirectoryPage<T>(items, next);
    }

    readonly record struct QueryPlan(KvScanQuery Scan, byte[] Fingerprint, int Limit);

    byte[] Fingerprint(
        string route,
        KvDirectoryIndex<T> index,
        bool descending,
        LexKeyPart[] prefix,
        string purpose
    )
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        Append(hash, purpose);
        Append(hash, route);
        Append(hash, _name);
        Append(hash, index.Name);
        Span<byte> scalar = stackalloc byte[5];
        BinaryPrimitives.WriteUInt32BigEndian(scalar, index.Generation);
        scalar[4] = descending ? (byte)1 : (byte)0;
        hash.AppendData(scalar);
        hash.AppendData(LexKey.EncodeComposite(prefix).AsSpan());
        return hash.GetHashAndReset()[..FingerprintLength];
    }

    byte[] PrimaryFingerprint(string route)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        Append(hash, "primary-query");
        Append(hash, route);
        Append(hash, _name);
        return hash.GetHashAndReset()[..FingerprintLength];
    }

    static void Append(IncrementalHash hash, string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        Span<byte> length = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(length, bytes.Length);
        hash.AppendData(length);
        hash.AppendData(bytes);
    }

    string EncodeCursor(byte[] fingerprint, ReadOnlyMemory<byte> key)
    {
        var payload = new byte[CursorHeaderLength + key.Length];
        payload[0] = CursorVersion;
        fingerprint.CopyTo(payload, 1);
        BinaryPrimitives.WriteInt32BigEndian(payload.AsSpan(1 + FingerprintLength), key.Length);
        key.Span.CopyTo(payload.AsSpan(CursorHeaderLength));

        if (payload.Length > _options.MaximumCursorBytes)
            throw new InvalidOperationException("The generated cursor exceeds MaximumCursorBytes.");

        return Convert.ToBase64String(payload);
    }

    ReadOnlyMemory<byte>? DecodeCursor(string? cursor, byte[] expectedFingerprint, string paramName)
    {
        if (cursor is null)
            return null;

        if (cursor.Length > _options.MaximumCursorBytes * 2L)
            throw InvalidCursor("The cursor exceeds the configured limit.", paramName);

        try
        {
            var payload = Convert.FromBase64String(cursor);

            if (payload.Length > _options.MaximumCursorBytes ||
                payload.Length < CursorHeaderLength ||
                payload[0] != CursorVersion)
            {
                throw InvalidCursor("The cursor has an invalid format or version.", paramName);
            }
            // The fingerprint is an unkeyed hash of non-secret query inputs. It detects a cursor used
            // against the wrong route, index, direction or prefix; it does not authenticate the cursor,
            // so there is no secret to protect from timing and an ordinary comparison is correct.

            var fingerprint = payload.AsSpan(1, FingerprintLength);

            if (!fingerprint.SequenceEqual(expectedFingerprint))
            {
                throw new KvDirectoryQueryException(KvDirectoryQueryError.CursorMismatch,
                    "The cursor belongs to a different directory query.", paramName);
            }

            var keyLength = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(1 + FingerprintLength));

            if (keyLength <= 0 || keyLength != payload.Length - CursorHeaderLength)
                throw InvalidCursor("The cursor key length is invalid.", paramName);

            return payload.AsMemory(CursorHeaderLength, keyLength);
        }
        catch (FormatException error)
        {
            throw InvalidCursor("The cursor is not valid Base64.", paramName, error);
        }
        catch (OverflowException error)
        {
            throw InvalidCursor("The cursor exceeds the configured limit.", paramName, error);
        }
    }

    static KvDirectoryQueryException InvalidCursor(string message, string paramName, Exception? inner = null) =>
        new(KvDirectoryQueryError.InvalidCursor, message, paramName, inner);

    static void ValidateCursorRange(
        ReadOnlyMemory<byte>? cursorKey,
        ReadOnlyMemory<byte> rangeStart,
        ReadOnlyMemory<byte> rangeEnd,
        string paramName
    )
    {
        if (cursorKey is not { } key)
            return;

        if (key.Span.SequenceCompareTo(rangeStart.Span) < 0 || key.Span.SequenceCompareTo(rangeEnd.Span) >= 0)
            throw InvalidCursor("The cursor key falls outside the selected query range.", paramName);
    }

    // rangeStart ends with the separator that follows the last prefix part. A longer value has some other
    // byte there, and no byte sorts below the separator, so the next byte value ends the range.
    static ReadOnlyMemory<byte> WholePartEnd(ReadOnlySpan<byte> rangeStart)
    {
        var result = rangeStart.ToArray();
        result[^1]++;
        return result;
    }

    static byte[] After(ReadOnlySpan<byte> key)
    {
        var result = new byte[key.Length + 1];
        key.CopyTo(result);
        return result;
    }
}

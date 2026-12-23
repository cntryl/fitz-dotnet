namespace Cntryl.Fitz;

/// <summary>
/// Provides entry points for starting KV transactions.
/// </summary>
public interface IKvClient
{
    /// <summary>Deletes committed KV data within the selected scope.</summary>
    /// <param name="selector">A realm wildcard, area wildcard, or exact resource selector.</param>
    /// <param name="durability">The required persistence policy for the deletion.</param>
    /// <param name="ct">Cancellation token for dispatch and waiting for the response.</param>
    /// <returns>A task that completes when the broker acknowledges the deletion.</returns>
    /// <remarks>
    /// The outcome can be indeterminate after dispatch if the response is lost.
    /// Reconcile the selected scope before retrying.
    /// </remarks>
    Task DropAsync(string selector, KvDurability durability, CancellationToken ct = default) =>
        throw new NotSupportedException("This KV client does not implement scoped DROP.");

    /// <summary>
    /// Begins a KV transaction for a route.
    /// </summary>
    /// <param name="route">Target KV route.</param>
    /// <param name="mode">Transaction mode.</param>
    /// <param name="ct">Cancellation token for the operation.</param>
    /// <returns>A transaction handle used for KV operations.</returns>
    Task<IKvTransaction> BeginAsync(
        string route,
        KvMode mode = KvMode.ReadWrite,
        CancellationToken ct = default
    );

    /// <summary>Reads keys from multiple concrete resources in request order.</summary>
    /// <param name="requests">The route and key for each lookup. Empty input returns an empty list.</param>
    /// <param name="ct">Cancellation token for the requests.</param>
    /// <returns>One found or missing result for each input item, in the same order.</returns>
    /// <remarks>
    /// <para>Fitz uses one broker snapshot when capability 3 is negotiated. Requests larger than 1,024
    /// items are split. After a truncated response the rest is requested in parts of about the size that fitted.
    /// Each request has its own snapshot.</para>
    /// <para>Without capability 3, this default implementation reads each item in its own read-only transaction.
    /// That fallback does not provide a cross-resource snapshot. Check <see cref="IFitzClient.CapabilityIds"/>
    /// to choose behavior explicitly.</para>
    /// </remarks>
    async Task<IReadOnlyList<KvGetResult>> GetBatchAsync(
        IReadOnlyList<KvGetBatchRequest> requests,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(requests);

        if (requests.Count == 0)
            return Array.Empty<KvGetResult>();

        var results = new KvGetResult[requests.Count];

        for (var index = 0; index < requests.Count; index++)
        {
            ct.ThrowIfCancellationRequested();
            var request = requests[index] ?? throw new ArgumentException("Batch requests cannot contain null items.", nameof(requests));
            ArgumentException.ThrowIfNullOrWhiteSpace(request.Route);
            var transaction = await BeginAsync(request.Route, KvMode.ReadOnly, ct).ConfigureAwait(false);

            await using (transaction.ConfigureAwait(false))
            {
                results[index] = await transaction.GetAsync(request.Key, ct).ConfigureAwait(false);
                await transaction.RollbackAsync(ct).ConfigureAwait(false);
            }
        }

        return Array.AsReadOnly(results);
    }

    /// <summary>
    /// Subscribes to key changes on routes matching a pattern.
    /// </summary>
    /// <param name="pattern">
    /// An exact <c>kv://realm/area/resource</c> route, or a whole-segment <c>*</c>/<c>**</c>
    /// pattern capable of matching three segments. Wildcard patterns consume the broker's
    /// per-domain registration quota; exact routes do not.
    /// </param>
    /// <param name="ct">Cancellation token for the subscribe request.</param>
    /// <returns>
    /// A handle that yields notifications by <c>await foreach</c> and unsubscribes on disposal.
    /// </returns>
    Task<KvSubscription> SubscribeAsync(
        string pattern,
        CancellationToken ct = default
    );
}

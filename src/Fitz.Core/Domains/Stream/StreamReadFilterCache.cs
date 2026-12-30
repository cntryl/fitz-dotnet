using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Domains.Stream;

sealed class StreamReadFilterCache : IDisposable
{
    static readonly TimeSpan QuotaRetryDelay = TimeSpan.FromSeconds(30);

    readonly FitzConnection _connection;
    readonly IDisposable _disconnect;
    readonly Lock _gate = new();
    readonly Dictionary<StreamReadFilterEncoding, Entry> _entries = [with(StreamReadFilterEncoding.Equality.Instance)];
    readonly LinkedList<Entry> _lru = new();
    readonly ConditionalWeakTable<StreamFilterSet, Entry> _hints = [];
    CancellationToken _session;
    Task<bool>? _eviction;
    long _bytes;
    bool _disposed;

    internal StreamReadFilterCache(FitzConnection connection)
    {
        _connection = connection;
        _disconnect = connection.OnDisconnect(OnDisconnect);
    }

    internal StreamReadFilterEncoding? FindEncoding(StreamFilterSet filter, CancellationToken session)
    {
        StreamReadFilterEncoding? encoding;

        lock (_gate)
        {
            encoding = _session == session && _hints.TryGetValue(filter, out var entry) ? entry.Encoding : null;
        }

        return encoding is not null && encoding.Matches(filter) ? encoding : null;
    }

    internal async ValueTask<Borrow?> BorrowAsync(
        StreamReadFilterEncoding encoding,
        StreamFilterSet source,
        CancellationToken session,
        CancellationToken ct
    )
    {
        if (encoding.Bytes > _connection.MaxStreamReadFilterCacheBytes)
        {
            return null;
        }

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            Entry? register = null;
            List<Entry>? victims = null;
            TaskCompletionSource<bool>? evict = null;
            Task<Registration>? registration = null;
            Task<bool>? eviction = null;

            lock (_gate)
            {
                if (!UseSession(session))
                {
                    throw ConnectionException.BeforeSend("The Stream READ session ended.");
                }

                if (_entries.TryGetValue(encoding, out var entry))
                {
                    if (entry.State == EntryState.Ready)
                    {
                        _lru.Remove(entry.Node);
                        _lru.AddLast(entry.Node);
                        RememberSource(entry, source);
                        entry.Readers++;
                        return new Borrow(this, entry, entry.Handle, entry.Version);
                    }

                    if (entry.State == EntryState.QuotaRejected && _connection.Time.GetElapsedTime(entry.RejectedAt) < QuotaRetryDelay)
                    {
                        RememberSource(entry, source);
                        return null;
                    }

                    if (entry.State is EntryState.Invalid or EntryState.QuotaRejected)
                    {
                        entry.BeginRegistration();
                        register = entry;
                    }

                    if (entry.State == EntryState.Registering)
                    {
                        registration = entry.Registration.Task;
                    }
                    else
                    {
                        // A retired or uncertain key can still name a live handle. Inline READ
                        // avoids racing a new registration with the old handle's release.
                        return null;
                    }
                }
                else if (Fits(encoding))
                {
                    register = new Entry(encoding, source, session);
                    _entries.Add(encoding, register);
                    _lru.AddLast(register.Node);
                    _bytes += encoding.Bytes;
                    _hints.AddOrUpdate(source, register);
                    registration = register.Registration.Task;
                }
                else if (_eviction is not null)
                {
                    eviction = _eviction;
                }
                else if (ChooseVictims(encoding) is { } selected)
                {
                    victims = selected;
                    evict = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                    eviction = _eviction = evict.Task;
                }
                else
                {
                    return null;
                }
            }

            if (register is not null)
            {
                _ = RegisterAsync(register);
            }

            if (evict is not null)
            {
                _ = EvictAsync(victims!, evict);
            }

            if (registration is not null)
            {
                var result = await registration.WaitAsync(ct).ConfigureAwait(false);

                if (result.Error is { } error)
                {
                    ExceptionDispatchInfo.Throw(error);
                }


                if (!result.Ready)
                {
                    return null;
                }
            }
            else if (!await eviction!.WaitAsync(ct).ConfigureAwait(false))
            {
                return null;
            }
        }
    }

    void RememberSource(Entry entry, StreamFilterSet source)
    {
        if (entry.Source.TryGetTarget(out var previous))
        {
            if (ReferenceEquals(previous, source))
            {
                return;
            }

            if (_hints.TryGetValue(previous, out var hint) && ReferenceEquals(hint, entry))
            {
                _hints.Remove(previous);
            }
        }

        entry.Source.SetTarget(source);
        _hints.AddOrUpdate(source, entry);
    }

    bool UseSession(CancellationToken session)
    {
        if (_disposed || session.IsCancellationRequested)
        {
            return false;
        }

        if (_session != session)
        {
            Clear();
            _session = session;
        }

        return true;
    }

    bool Fits(StreamReadFilterEncoding encoding) => _entries.Count < _connection.MaxStreamReadFilterCacheEntries &&
        encoding.Bytes <= _connection.MaxStreamReadFilterCacheBytes - _bytes;

    List<Entry>? ChooseVictims(StreamReadFilterEncoding encoding)
    {
        var count = _entries.Count;
        var bytes = _bytes;
        var victims = new List<Entry>();

        foreach (var entry in _lru)
        {
            if (entry.Readers != 0 || entry.State is not (EntryState.Ready or EntryState.Invalid or EntryState.QuotaRejected))
            {
                continue;
            }

            count--;
            bytes -= entry.Encoding.Bytes;
            victims.Add(entry);

            if (count < _connection.MaxStreamReadFilterCacheEntries && encoding.Bytes <= _connection.MaxStreamReadFilterCacheBytes - bytes)
            {
                foreach (var victim in victims)
                {
                    victim.State = EntryState.Retiring;
                }

                return victims;
            }
        }


        return null;
    }

    async Task RegisterAsync(Entry entry)
    {
        var completion = entry.Registration;
        var wire = new TaskCompletionSource<RegistrationResponse?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var settlement = new RequestSettlement(reply => wire.TrySetResult(reply is { } data ? DecodeRegistration(data) : null));
        Exception? failure = null;

        try
        {
            await _connection.RequestOnSessionTrackedAsync(MessageTypes.StreamRegisterReadFilter, entry.Encoding.Registration,
                settlement, entry.Session, entry.Session).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            failure = entry.Session.IsCancellationRequested
                ? new ConnectionException("The Stream READ session ended during filter registration.", error)
                : error;
        }

        if (!wire.Task.IsCompleted)
        {
            lock (_gate)
            {
                if (Owns(entry))
                {
                    entry.State = EntryState.Uncertain;
                }
            }

            completion.TrySetResult(new Registration(false, failure));
        }

        var response = await wire.Task.ConfigureAwait(false);
        var handle = response?.Handle;
        var knownAbsent = response?.KnownAbsent ?? true;

        if (response is { } decoded)
        {
            failure = decoded.Error;
        }

        lock (_gate)
        {
            if (Owns(entry))
            {
                if (handle is { } registered)
                {
                    entry.Handle = registered;
                    entry.HasHandle = true;
                    entry.State = EntryState.Ready;
                    _lru.Remove(entry.Node);
                    _lru.AddLast(entry.Node);
                }
                else if (knownAbsent && response.HasValue && failure is null)
                {
                    entry.State = EntryState.QuotaRejected;
                    entry.RejectedAt = _connection.Time.GetTimestamp();
                    // This entry has no broker handle and can be reclaimed ahead of live registrations.
                    _lru.Remove(entry.Node);
                    _lru.AddFirst(entry.Node);
                }
                else if (knownAbsent)
                {
                    Remove(entry);
                }
                else
                {
                    entry.State = EntryState.Uncertain;
                }
            }
        }

        completion.TrySetResult(new Registration(handle.HasValue, failure));
    }

    static RegistrationResponse DecodeRegistration(ReadOnlyMemory<byte> response)
    {
        try
        {
            return new RegistrationResponse(StreamReadFilterHandle.Read(response), false, null);
        }
        catch (StreamException error) when (error.ErrorEffect == 0)
        {
            return new RegistrationResponse(null, true,
                error is { DomainCode: FitzErrorCodes.StreamFilterRegistrationLimit, ErrorClass: 4 } ? null : error);
        }
        catch (FitzException error)
        {
            return new RegistrationResponse(null, false, error);
        }
    }

    readonly record struct RegistrationResponse(StreamReadFilterHandle? Handle, bool KnownAbsent, Exception? Error);

    async Task EvictAsync(List<Entry> victims, TaskCompletionSource<bool> completion)
    {
        var success = true;

        try
        {
            foreach (var victim in victims)
            {
                if (success)
                {
                    success = await ReleaseAsync(victim).ConfigureAwait(false);
                }
                else
                {
                    RestoreVictim(victim);
                }
            }
        }
        finally
        {
            lock (_gate)
            {
                if (ReferenceEquals(_eviction, completion.Task))
                {
                    _eviction = null;
                }
            }

            completion.TrySetResult(success);
        }
    }

    async Task<bool> ReleaseAsync(Entry entry)
    {
        if (!entry.HasHandle)
        {
            lock (_gate)
            {
                if (Owns(entry))
                {
                    Remove(entry);
                }
            }

            return true;
        }

        var wire = new TaskCompletionSource<ReleaseResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var settlement = new RequestSettlement(reply => wire.TrySetResult(DecodeRelease(reply)));

        try
        {
            var writer = _connection.CreateWriter(control: true);

            try
            {
                entry.Handle.Write(ref writer);
                await _connection.RequestOnSessionTrackedAsync(MessageTypes.StreamReleaseReadFilter, writer.WrittenMemory,
                    settlement, entry.Session, entry.Session).ConfigureAwait(false);
            }
            finally
            {
                writer.Dispose();
            }
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            settlement.EndIfUnattached();
            // The caller can fall back to inline reads while a late release is still outstanding.
            if (!wire.Task.IsCompleted)
            {
                _ = FinishReleaseAsync(entry, wire.Task);
                return false;
            }
        }

        return await FinishReleaseAsync(entry, wire.Task).ConfigureAwait(false);
    }

    static ReleaseResult DecodeRelease(ReadOnlyMemory<byte>? response)
    {
        if (response is not { } reply)
        {
            return ReleaseResult.StillRegistered;
        }

        try
        {
            return StreamWireHelpers.ReadOptionalPayload(reply, "RELEASE_READ_FILTER").IsEmpty
                ? ReleaseResult.Released : ReleaseResult.Uncertain;
        }
        catch (StreamException error) when (error.ErrorEffect == 0)
        {
            return ReleaseResult.StillRegistered;
        }
        catch (FitzException)
        {
            return ReleaseResult.Uncertain;
        }
    }

    enum ReleaseResult { Uncertain, StillRegistered, Released }

    async Task<bool> FinishReleaseAsync(Entry entry, Task<ReleaseResult> wire)
    {
        var result = await wire.ConfigureAwait(false);

        if (result == ReleaseResult.StillRegistered)
        {
            RestoreVictim(entry);
        }

        if (result != ReleaseResult.Released)
        {
            return false;
        }

        lock (_gate)
        {
            if (Owns(entry))
            {
                Remove(entry);
            }
        }

        return true;
    }

    void RestoreVictim(Entry entry)
    {
        lock (_gate)
        {
            if (Owns(entry))
            {
                entry.State = entry.HasHandle ? EntryState.Ready : EntryState.Invalid;
            }
        }
    }

    bool Owns(Entry entry) => !_disposed && !entry.Session.IsCancellationRequested && _session == entry.Session &&
        _entries.TryGetValue(entry.Encoding, out var current) && ReferenceEquals(current, entry);

    void Remove(Entry entry)
    {
        _entries.Remove(entry.Encoding);
        _lru.Remove(entry.Node);
        _bytes -= entry.Encoding.Bytes;

        if (entry.Source.TryGetTarget(out var source) &&
            _hints.TryGetValue(source, out var current) && ReferenceEquals(current, entry))
        {
            _hints.Remove(source);
        }
    }

    void OnDisconnect()
    {
        lock (_gate)
        {
            if (_session.IsCancellationRequested)
            {
                Clear();
            }
        }
    }

    void Clear()
    {
        _entries.Clear();
        _lru.Clear();
        _hints.Clear();
        _bytes = 0;
        _eviction = null;
        _session = default;
    }

    public void Dispose()
    {
        _disconnect.Dispose();

        lock (_gate)
        {
            _disposed = true;
            Clear();
        }
    }

    internal enum EntryState { Registering, Ready, Invalid, Retiring, Uncertain, QuotaRejected }

    internal readonly record struct Registration(bool Ready, Exception? Error);

    internal sealed class Entry
    {
        internal Entry(StreamReadFilterEncoding encoding, StreamFilterSet source, CancellationToken session)
        {
            Encoding = encoding;
            Session = session;
            Source = new WeakReference<StreamFilterSet>(source);
            Node = new LinkedListNode<Entry>(this);
        }

        internal StreamReadFilterEncoding Encoding { get; }
        internal CancellationToken Session { get; }
        internal WeakReference<StreamFilterSet> Source { get; }
        internal LinkedListNode<Entry> Node { get; }
        internal EntryState State { get; set; }
        internal StreamReadFilterHandle Handle { get; set; }
        internal bool HasHandle { get; set; }
        internal long RejectedAt { get; set; }
        internal int Version { get; private set; }
        internal int Readers { get; set; }
        internal TaskCompletionSource<Registration> Registration { get; private set; } = NewRegistration();

        internal void BeginRegistration()
        {
            State = EntryState.Registering;
            Version++;
            Registration = NewRegistration();
        }

        static TaskCompletionSource<Registration> NewRegistration() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal sealed class Borrow(
        StreamReadFilterCache cache,
        Entry entry,
        StreamReadFilterHandle handle,
        int version) : IDisposable
    {
        bool _returned;
        internal StreamReadFilterHandle Handle => handle;

        internal void Invalidate()
        {
            lock (cache._gate)
            {
                if (cache.Owns(entry) && entry.State == EntryState.Ready && entry.Version == version)
                {
                    entry.HasHandle = false;
                    entry.State = EntryState.Invalid;
                }
            }
        }

        public void Dispose()
        {
            lock (cache._gate)
            {
                if (!_returned)
                {
                    _returned = true;
                    entry.Readers--;
                }
            }
        }
    }
}

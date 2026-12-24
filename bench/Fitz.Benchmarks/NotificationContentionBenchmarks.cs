using BenchmarkDotNet.Attributes;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Benchmarks;

/// <summary>
/// Cost per request and notification pair when a sender competes with the receive loop for
/// the multiplexer lock. The receive loop copies the notification and completes a request.
/// </summary>
[SimpleJob]
[MemoryDiagnoser]
[ThreadingDiagnoser]
[PlainExporter]
public class NotificationContentionBenchmarks : IDisposable
{
    const int BatchSize = 64;
    readonly Multiplexer _mux = new();
    readonly SemaphoreSlim _delivered = new(0);
    readonly byte[] _frame = [1];
    readonly byte[] _response = [0];
    IDisposable _registration = null!;
    byte[] _payload = null!;
    ulong _nextId;

    /// <summary>Notification payload size in bytes.</summary>
    [Params(128, 100_000)]
    public int PayloadSize { get; set; }

    /// <summary>Registers one queued notification handler.</summary>
    [GlobalSetup]
    public void Setup()
    {
        _mux.SetConnected();
        _payload = new byte[PayloadSize];
        _registration = _mux.RegisterNotificationHandler(MessageTypes.NoticeNotify, _ => _delivered.Release());
    }

    /// <summary>Runs a bounded batch of requests alongside notification delivery.</summary>
    [Benchmark(OperationsPerInvoke = BatchSize)]
    public async Task RequestsDuringNotifications()
    {
        var receiving = Task.Run(Receive);

        for (var i = 0; i < BatchSize; i++)
        {
            var id = ++_nextId;
            var request = _mux.RequestAsync(MessageTypes.KvGet, _frame, static (_, _) => Task.CompletedTask, TimeSpan.FromSeconds(5), id);
            _mux.DispatchCorrelated(id, _response);
            await request.ConfigureAwait(false);
        }

        await receiving.ConfigureAwait(false);

        // Drain this batch before starting the next one so the queue cannot overflow.
        for (var i = 0; i < BatchSize; i++)
        {
            if (!await _delivered.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false))
                throw new TimeoutException("The notification pump did not finish the batch.");
        }
    }

    void Receive()
    {
        for (var i = 0; i < BatchSize; i++)
            _mux.DispatchNotification(MessageTypes.NoticeNotify, _payload);
    }

    /// <summary>Stops notification delivery and releases the multiplexer.</summary>
    [GlobalCleanup]
    public void Cleanup() => Dispose();

    /// <inheritdoc />
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Releases managed resources during cleanup.</summary>
    /// <param name="disposing">Whether to release managed resources.</param>
    protected virtual void Dispose(bool disposing)
    {
        if (disposing)
        {
            _registration.Dispose();
            _mux.Dispose();
            _delivered.Dispose();
        }
    }
}

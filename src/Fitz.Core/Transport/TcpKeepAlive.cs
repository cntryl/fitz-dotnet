namespace Cntryl.Fitz;

/// <summary>
/// TCP socket limits derived from <see cref="HeartbeatOptions"/>. A <see langword="null"/> value
/// is left to the platform.
/// </summary>
/// <param name="IntervalSeconds">Idle time before the first probe, and time between probes.</param>
/// <param name="RetryCount">Unanswered probes before the connection is dropped.</param>
/// <param name="UserTimeoutMilliseconds">How long sent data may stay unacknowledged. Linux only.</param>
readonly record struct TcpKeepAlive(int? IntervalSeconds, int? RetryCount, int? UserTimeoutMilliseconds)
{
    // The largest values Linux accepts; it rejects the whole option beyond them.
    const int MaxIntervalSeconds = 32_767;
    const int MaxRetryCount = 127;

    static readonly TimeSpan DefaultInterval = TimeSpan.FromSeconds(10);
    static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);

    internal static TcpKeepAlive From(HeartbeatOptions heartbeat)
    {
        var interval = heartbeat.Interval ?? DefaultInterval;
        var timeout = heartbeat.Timeout ?? DefaultTimeout;

        if (interval == Timeout.InfiniteTimeSpan)
            return default;

        var seconds = (int)Math.Clamp(Math.Ceiling(interval.TotalSeconds), 1, MaxIntervalSeconds);

        // The platform's own retry count could drop a short interval sooner than the default would.
        if (timeout == Timeout.InfiniteTimeSpan)
            return new TcpKeepAlive(seconds, MaxRetryCount, null);

        var retries = Math.Max(1, Math.Ceiling(timeout / interval));

        // Unacknowledged data gets as long as an idle connection: one idle period, then the probes.
        var silence = (1 + retries) * seconds * 1000;
        return new TcpKeepAlive(seconds, (int)Math.Min(retries, MaxRetryCount), (int)Math.Min(silence, int.MaxValue));
    }
}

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
    static readonly TimeSpan DefaultInterval = TimeSpan.FromSeconds(10);
    static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);

    internal static TcpKeepAlive From(HeartbeatOptions heartbeat)
    {
        var interval = heartbeat.Interval ?? DefaultInterval;
        var timeout = heartbeat.Timeout ?? DefaultTimeout;
        return new TcpKeepAlive(
            Math.Max(1, checked((int)Math.Ceiling(interval.TotalSeconds))),
            Math.Max(1, checked((int)Math.Ceiling(timeout.TotalSeconds / interval.TotalSeconds))),
            null);
    }
}

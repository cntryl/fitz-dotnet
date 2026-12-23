namespace Cntryl.Fitz.Connection;

/// <summary>The time limits of one request.</summary>
/// <param name="Timeout">
/// The whole deadline, counted from when the request asked for a slot, or
/// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/>.
/// </param>
/// <param name="Waited">How much of the deadline the wait for a slot has used.</param>
/// <param name="BrokerHold">How long the broker may hold the request on purpose before it answers.</param>
/// <param name="Caller">
/// The caller's own token. If the request runs under another token, that one also ends at the
/// deadline of the whole operation, so the request needs no timer.
/// </param>
readonly record struct RequestDeadline(TimeSpan Timeout, TimeSpan Waited, TimeSpan BrokerHold, CancellationToken Caller);

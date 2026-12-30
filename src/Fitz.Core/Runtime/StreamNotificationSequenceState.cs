namespace Cntryl.Fitz.Runtime;

sealed class StreamNotificationSequenceState
{
    ulong? _expected;
    ulong? _previousExpected;
    bool _enabled;
    bool _reconnected;

    internal void Register(ulong? nextSequence, bool enabled, bool restored)
    {
        _previousExpected = _expected;
        _enabled = enabled;
        _expected = enabled ? nextSequence : null;
        _reconnected = enabled && restored;
    }

    internal StreamNotificationGap? Observe(ulong? received)
    {
        if (!_enabled)
            return null;

        if (received is not { } sequence)
        {
            var reason = _reconnected
                ? StreamNotificationGapReason.Reconnected
                : StreamNotificationGapReason.MissingSequence;
            var expected = _reconnected ? _previousExpected : _expected;
            _reconnected = false;
            return new StreamNotificationGap(reason, expected, null);
        }

        if (_reconnected)
        {
            _reconnected = false;
            SetNext(sequence);
            return new StreamNotificationGap(StreamNotificationGapReason.Reconnected, _previousExpected, sequence);
        }

        StreamNotificationGap? gap = null;

        if (_expected is { } expectedSequence && expectedSequence != sequence)
            gap = new StreamNotificationGap(StreamNotificationGapReason.SequenceDiscontinuity, expectedSequence, sequence);

        SetNext(sequence);
        return gap;
    }

    void SetNext(ulong sequence) => _expected = sequence == ulong.MaxValue ? null : sequence + 1;
}

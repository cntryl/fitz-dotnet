using System.Text;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Stream;

// A page keeps one encoding through its retries, even if the next page sees a changed filter.
sealed class StreamReadFilterEncoding(byte[] registration, StreamFilterClause[] clauses, long bytes)
{
    internal byte[] Registration { get; } = registration;
    internal ReadOnlySpan<byte> Filter => Registration.AsSpan(sizeof(uint));
    internal long Bytes { get; } = bytes;
    internal int Hash { get; } = HashBytes(registration);

    internal static (StreamReadFilterEncoding? Encoding, BufferBudget.Credit Credit) TryCreate(
        StreamFilterSet source,
        FitzConnection connection,
        int payloadLimit
    )
    {
        var clauses = source.Clauses;
        var bytes = Measure(clauses, payloadLimit);

        if (bytes > connection.MaxStreamReadFilterCacheBytes || !connection.TryReserveSendBuffer(bytes, out var credit))
        {
            return default;
        }

        try
        {
            var snapshot = new StreamFilterClause[clauses.Count];

            for (var i = 0; i < snapshot.Length; i++)
            {
                var clause = clauses[i];
                snapshot[i] = clause.Kind == StreamFilterClauseKind.AnyOf
                    ? new StreamFilterClause { Kind = clause.Kind, Values = clause.Values.ToArray() }
                    : new StreamFilterClause { Kind = clause.Kind, Value = clause.Value };
            }

            var writer = connection.CreateWriter();

            try
            {
                writer.WriteU32(0);
                StreamWireHelpers.WriteFilterSet(ref writer, snapshot);
                writer.FinishLengthPrefixed(0);
                return (new StreamReadFilterEncoding(writer.Build(), snapshot, bytes), credit);
            }
            finally
            {
                writer.Dispose();
            }
        }
        catch (RequestQueueFullException)
        {
            // A registration is optional. The inline page may still fit within the budget.
            credit.Dispose();
            return default;
        }
        catch
        {
            credit.Dispose();
            throw;
        }
    }

    static long Measure(IReadOnlyList<StreamFilterClause> clauses, int payloadLimit)
    {
        const int clauseHeader = 1 + sizeof(uint);
        const int registrationHeader = sizeof(uint) + 2 + sizeof(uint);
        long payloadBytes = registrationHeader;
        var retainedBytes = 256L + 64L * clauses.Count;

        if (clauses.Count * (long)clauseHeader > payloadLimit - payloadBytes)
        {
            throw FilterTooLarge();
        }

        foreach (var clause in clauses)
        {
            payloadBytes += clauseHeader;

            if (clause.Kind == StreamFilterClauseKind.AnyOf)
            {
                if (clause.Values.Count * (long)sizeof(uint) > payloadLimit - payloadBytes)
                {
                    throw FilterTooLarge();
                }

                foreach (var value in clause.Values)
                {
                    payloadBytes += sizeof(uint) + (long)Encoding.UTF8.GetByteCount(value);
                    retainedBytes += 32L + 2L * value.Length;

                    if (payloadBytes > payloadLimit)
                    {
                        throw FilterTooLarge();
                    }
                }
            }
            else
            {
                var value = clause.Value ?? string.Empty;
                payloadBytes += Encoding.UTF8.GetByteCount(value);
                retainedBytes += 24L + 2L * value.Length;
            }

            if (payloadBytes > payloadLimit)
            {
                throw FilterTooLarge();
            }
        }

        return retainedBytes + payloadBytes;
    }

    static ProtocolException FilterTooLarge() => ProtocolException.BeforeSend("The Stream READ filter exceeds the frame limit.");

    internal bool Matches(StreamFilterSet source)
    {
        var current = source.Clauses;

        if (current.Count != clauses.Length)
        {
            return false;
        }


        for (var i = 0; i < clauses.Length; i++)
        {
            var expected = clauses[i];
            var actual = current[i];

            if (actual.Kind != expected.Kind)
            {
                return false;
            }


            if (expected.Kind == StreamFilterClauseKind.AnyOf)
            {
                if (actual.Values.Count != expected.Values.Count)
                {
                    return false;
                }

                for (var j = 0; j < actual.Values.Count; j++)
                {
                    if (!string.Equals(actual.Values[j], expected.Values[j], StringComparison.Ordinal))
                    {
                        return false;
                    }
                }
            }
            else if (!string.Equals(actual.Value ?? string.Empty, expected.Value, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    static int HashBytes(ReadOnlySpan<byte> value)
    {
        var hash = new HashCode();
        hash.AddBytes(value);
        return hash.ToHashCode();
    }

    internal sealed class Equality : IEqualityComparer<StreamReadFilterEncoding>
    {
        internal static readonly Equality Instance = new();

        public bool Equals(StreamReadFilterEncoding? left, StreamReadFilterEncoding? right) =>
            ReferenceEquals(left, right) || (left is not null && right is not null &&
                left.Hash == right.Hash && left.Registration.AsSpan().SequenceEqual(right.Registration));

        public int GetHashCode(StreamReadFilterEncoding value) => value.Hash;
    }
}

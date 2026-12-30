using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Domains.Stream;

// A page keeps one encoding through its retries, even if the next page sees a changed filter.
sealed class StreamReadFilterEncoding(byte[] registration, StreamFilterClause[] clauses, long bytes)
{
    internal byte[] Registration { get; } = registration;
    internal ReadOnlySpan<byte> Filter => Registration.AsSpan(sizeof(uint));
    internal long Bytes { get; } = bytes;
    internal int Hash { get; } = HashBytes(registration);

    internal static StreamReadFilterEncoding Create(StreamFilterSet source, int payloadLimit)
    {
        var count = source.Clauses.Count;
        const int minimumClauseBytes = 5;

        if (count > (payloadLimit - 10) / minimumClauseBytes)
        {
            throw ProtocolException.BeforeSend("The Stream READ filter exceeds the frame limit.");
        }


        var snapshot = new StreamFilterClause[count];
        var bytes = 256L + 64L * count;
        var remainingOperands = payloadLimit / sizeof(uint);

        for (var i = 0; i < count; i++)
        {
            var clause = source.Clauses[i];

            if (clause.Kind == StreamFilterClauseKind.AnyOf)
            {
                remainingOperands -= clause.Values.Count;

                if (remainingOperands < 0)
                {
                    throw ProtocolException.BeforeSend("The Stream READ filter exceeds the frame limit.");
                }


                var values = new string[clause.Values.Count];

                for (var j = 0; j < values.Length; j++)
                {
                    var value = clause.Values[j];
                    ArgumentNullException.ThrowIfNull(value);
                    values[j] = value;
                    bytes += 32L + 2L * value.Length;
                }


                snapshot[i] = new StreamFilterClause { Kind = clause.Kind, Values = values };
            }
            else
            {
                var value = clause.Value ?? string.Empty;
                bytes += 24L + 2L * value.Length;
                snapshot[i] = new StreamFilterClause { Kind = clause.Kind, Value = value };
            }
        }


        var writer = new BinaryBufferWriter(payloadLimit);

        try
        {
            writer.WriteU32(0);
            StreamWireHelpers.WriteFilterSet(ref writer, snapshot);
            var encoded = writer.Build();
            System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(encoded, (uint)(encoded.Length - sizeof(uint)));
            return new StreamReadFilterEncoding(encoded, snapshot, bytes + encoded.Length);
        }
        finally
        {
            writer.Dispose();
        }
    }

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
